package batchsum

// Tests compare streaming aggregation against a straightforward reference that
// reads every shard fully and recomputes.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
)

// recJSON builds one result line.
func recJSON(id string, status int, errValue any, usage map[string]int64, bodyText string) []byte {
	var b strings.Builder
	b.WriteString(`{"custom_id":`)
	enc, _ := json.Marshal(id)
	b.Write(enc)
	b.WriteString(`,"response":{"status_code":`)
	fmt.Fprintf(&b, "%d", status)
	b.WriteString(`,"body":{"output":`)
	out, _ := json.Marshal(bodyText)
	b.Write(out)
	if usage != nil {
		b.WriteString(`,"usage":{`)
		keys := make([]string, 0, len(usage))
		for k := range usage {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for i, k := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "%q:%d", k, usage[k])
		}
		b.WriteByte('}')
	}
	b.WriteString(`}}`)
	b.WriteByte(',')
	b.WriteString(`"error":`)
	switch v := errValue.(type) {
	case nil:
		b.WriteString("null")
	case string:
		e, _ := json.Marshal(v)
		b.Write(e)
	default:
		e, _ := json.Marshal(v)
		b.Write(e)
	}
	b.WriteByte('}')
	return []byte(b.String())
}

type posKey struct{ shard, line int64 }

func (a posKey) less(b posKey) bool {
	if a.shard != b.shard {
		return a.shard < b.shard
	}
	return a.line < b.line
}

// refRec is what the reference keeps per candidate line.
type refRec struct {
	success  bool
	status   int64
	hasStat  bool
	usage    int64
	response []byte
}

// refWinner is the recomputed final state of one id.
type refWinner struct {
	id         string
	success    bool
	successPos posKey
	failurePos posKey
	successRec refRec
	failureRec refRec
}

// reference recomputes the whole aggregate from complete shard contents, in
// shard order and line order.
type reference struct {
	ids      map[string]*refWinner
	order    []string
	counts   map[int64]int64
	records  int64
	failures int64
}

func splitLines(data []byte) [][]byte {
	var out [][]byte
	start := 0
	for i := 0; i < len(data); i++ {
		if data[i] == '\n' {
			out = append(out, data[start:i])
			start = i + 1
		}
	}
	if start < len(data) {
		out = append(out, data[start:])
	}
	return out
}

func buildReference(shards [][]byte) *reference {
	r := &reference{ids: map[string]*refWinner{}, counts: map[int64]int64{}}
	for si, data := range shards {
		var lineNo int64
		for _, line := range splitLines(data) {
			lineNo++
			var lr lineRec
			if !validLine(line) {
				continue
			}
			if reason := parseLine(line, &lr); reason != "" {
				continue
			}
			r.records++
			if lr.hasStatus {
				r.counts[lr.status]++
			}
			if !lr.success() {
				r.failures++
			}
			id := string(lr.id)
			w := r.ids[id]
			if w == nil {
				w = &refWinner{id: id}
				r.ids[id] = w
				r.order = append(r.order, id)
			}
			p := posKey{shard: int64(si), line: lineNo}
			rec := refRec{
				success:  lr.success(),
				status:   lr.status,
				hasStat:  lr.hasStatus,
				usage:    lr.usage,
				response: append([]byte(nil), lr.response...),
			}
			if rec.success {
				if !w.success || p.less(w.successPos) {
					w.success = true
					w.successPos = p
					w.successRec = rec
				}
			} else {
				if w.failurePos == (posKey{}) || !p.less(w.failurePos) {
					w.failurePos = p
					w.failureRec = rec
				}
			}
		}
	}
	return r
}

// final returns the winner record for id: the best success if any, else the
// latest failure.
func (r *reference) final(w *refWinner) (*refRec, bool) {
	if w.success {
		return &w.successRec, true
	}
	return &w.failureRec, false
}

func (r *reference) usageTotal() *big.Int {
	total := new(big.Int)
	for _, w := range r.ids {
		if w.success {
			total.Add(total, big.NewInt(w.successRec.usage))
		}
	}
	return total
}

// runStreaming feeds shards through the aggregator, splitting each shard into
// arbitrary chunks, and returns the last delivered result per id plus stats.
func runStreaming(t *testing.T, shards [][]byte, chunkSeed int64, concurrency bool) (map[string]Result, Stats) {
	t.Helper()
	last := map[string]Result{}
	var mu sync.Mutex
	agg, err := New(Options{AutoFinalize: true, Emit: func(r Result) error {
		mu.Lock()
		last[r.CustomID] = r
		mu.Unlock()
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer agg.Close()

	agg.DeclareShards(func() []int {
		out := make([]int, len(shards))
		for i := range out {
			out[i] = i
		}
		return out
	}())
	rng := rand.New(rand.NewSource(chunkSeed))
	feed := func(si int, data []byte) error {
		sh, err := agg.NewShard(si)
		if err != nil {
			return err
		}
		for off := 0; off < len(data); {
			n := rng.Intn(97) + 1
			if off+n > len(data) {
				n = len(data) - off
			}
			if err := sh.Write(data[off : off+n]); err != nil {
				return err
			}
			off += n
		}
		return sh.Close()
	}
	if concurrency {
		var wg sync.WaitGroup
		errs := make([]error, len(shards))
		for i := range shards {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				errs[i] = feed(i, shards[i])
			}(i)
		}
		wg.Wait()
		for _, e := range errs {
			if e != nil {
				t.Fatal(e)
			}
		}
	} else {
		for i := range shards {
			if err := feed(i, shards[i]); err != nil {
				t.Fatal(err)
			}
		}
	}
	st, err := agg.Stats()
	if err != nil {
		t.Fatal(err)
	}
	return last, st
}

// TestStreamingMatchesReference builds random shards with heavy retries and
// compares the streaming aggregate with the whole-file recomputation.
func TestStreamingMatchesReference(t *testing.T) {
	for seed := int64(0); seed < 8; seed++ {
		shards := generateShards(rand.New(rand.NewSource(seed)), 6, 400, 40)
		ref := buildReference(shards)
		for _, concurrent := range []bool{false, true} {
			last, st := runStreaming(t, shards, seed*7+1, concurrent)
			if st.Records != ref.records || st.Failures != ref.failures {
				t.Fatalf("seed %d concurrent %v: records/failures %d/%d want %d/%d",
					seed, concurrent, st.Records, st.Failures, ref.records, ref.failures)
			}
			if len(st.StatusCounts) != len(ref.counts) {
				t.Fatalf("seed %d: status map size %d want %d", seed, len(st.StatusCounts), len(ref.counts))
			}
			for k, v := range ref.counts {
				if st.StatusCounts[k] != v {
					t.Fatalf("seed %d: status %d count %d want %d", seed, k, st.StatusCounts[k], v)
				}
			}
			if st.UsageTotal.Cmp(ref.usageTotal()) != 0 {
				t.Fatalf("seed %d: usage total %s want %s", seed, st.UsageTotal, ref.usageTotal())
			}
			if len(last) != len(ref.ids) {
				t.Fatalf("seed %d: delivered ids %d want %d", seed, len(last), len(ref.ids))
			}
			for id, w := range ref.ids {
				rec, success := ref.final(w)
				got, ok := last[id]
				if !ok {
					t.Fatalf("seed %d: no delivery for id %q", seed, id)
				}
				if got.Success != success {
					t.Fatalf("seed %d id %q: success %v want %v", seed, id, got.Success, success)
				}
				if got.StatusCode != rec.status {
					t.Fatalf("seed %d id %q: status %d want %d", seed, id, got.StatusCode, rec.status)
				}
				if got.Usage != rec.usage {
					t.Fatalf("seed %d id %q: usage %d want %d", seed, id, got.Usage, rec.usage)
				}
				if !bytes.Equal(got.Response, rec.response) {
					t.Fatalf("seed %d id %q: response %q want %q", seed, id, got.Response, rec.response)
				}
			}
		}
	}
}

// generateShards produces nShards shards of roughly linesPerShard lines over a
// shared id space, with heavy retries and varied status/error usage.
func generateShards(rng *rand.Rand, nShards, linesPerShard, nIDs int) [][]byte {
	ids := make([]string, nIDs)
	for i := range ids {
		switch i % 5 {
		case 0:
			ids[i] = fmt.Sprintf("req-%d", i)
		case 1:
			ids[i] = fmt.Sprintf("请求-%d", i)
		case 2:
			ids[i] = ""
		case 3:
			ids[i] = fmt.Sprintf("a\"b\\c%d", i)
		default:
			ids[i] = fmt.Sprintf("id_%d", i)
		}
	}
	out := make([][]byte, nShards)
	for si := 0; si < nShards; si++ {
		var buf bytes.Buffer
		for j := 0; j < linesPerShard; j++ {
			id := ids[rng.Intn(len(ids))]
			var line []byte
			switch rng.Intn(10) {
			case 0:
				// malformed JSON
				line = []byte(`{"custom_id":` + `"` + id + `"` + `,"response":{`)
			case 1:
				line = []byte(`{"response":{"status_code":200}}`) // missing id
			case 2:
				line = []byte(`{"custom_id":123,"response":{"status_code":200}}`) // wrong type
			default:
				status := 200
				switch rng.Intn(6) {
				case 0:
					status = 429
				case 1:
					status = 500
				case 2:
					status = 400
				}
				var errVal any
				if rng.Intn(4) == 0 {
					errVal = "boom"
				}
				var usage map[string]int64
				if rng.Intn(3) != 0 {
					usage = map[string]int64{"total_tokens": int64(rng.Intn(50))}
				}
				line = recJSON(id, status, errVal, usage, fmt.Sprintf("out-%d-%d", si, j))
				// Occasionally make it a 200 with a non-empty error (not success).
			}
			buf.Write(line)
			buf.WriteByte('\n')
		}
		out[si] = buf.Bytes()
	}
	return out
}
