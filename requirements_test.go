package batchsum

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"strings"
	"sync"
	"testing"
)

// collect runs the aggregator over shards split into chunks and returns every
// delivery in order, plus diags and stats.
func collect(t *testing.T, shards [][]byte, chunkSeed int64, auto bool) ([]Result, []Diag, Stats) {
	t.Helper()
	var (
		mu    sync.Mutex
		res   []Result
		diags []Diag
	)
	agg, err := New(Options{
		AutoFinalize: auto,
		Emit: func(r Result) error {
			mu.Lock()
			res = append(res, r)
			mu.Unlock()
			return nil
		},
		OnDiag: func(d Diag) {
			mu.Lock()
			diags = append(diags, d)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer agg.Close()
	agg.DeclareShards(rangeInts(len(shards)))
	rng := rand.New(rand.NewSource(chunkSeed))
	for i := range shards {
		sh, err := agg.NewShard(i)
		if err != nil {
			t.Fatal(err)
		}
		data := shards[i]
		for off := 0; off < len(data); {
			n := rng.Intn(211) + 1
			if off+n > len(data) {
				n = len(data) - off
			}
			if err := sh.Write(data[off : off+n]); err != nil {
				t.Fatal(err)
			}
			off += n
		}
		if err := sh.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if !auto {
		if err := agg.Finalize(); err != nil {
			t.Fatal(err)
		}
	}
	st, err := agg.Stats()
	if err != nil {
		t.Fatal(err)
	}
	return res, diags, st
}

func rangeInts(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

// lastPerID applies deliveries by keeping the most recent result per id, which
// is how a consumer merges corrections.
func lastPerID(res []Result) map[string]Result {
	m := map[string]Result{}
	for _, r := range res {
		m[r.CustomID] = r
	}
	return m
}

// TestCorrectionDelivered checks that a better-ranked success arriving afterwards
// produces a correction in the same Write call that completes its line.
func TestCorrectionDelivered(t *testing.T) {
	line0 := recJSON("x", 200, nil, map[string]int64{"total_tokens": 10}, "early")
	line1 := recJSON("x", 500, nil, nil, "fail")
	line2 := recJSON("x", 200, nil, map[string]int64{"total_tokens": 20}, "late")

	// Shard 1 (the "later"-ranked shard) arrives first; shard 0 arrives after.
	shardLate := append(append(line0, '\n')) // not used; build explicitly below
	_ = shardLate
	s1 := append(append([]byte{}, line1...), '\n')
	s1 = append(s1, append(line2, '\n')...)
	s0 := append([]byte{}, line0...)
	s0 = append(s0, '\n')

	var mu sync.Mutex
	var out []Result
	agg, err := New(Options{AutoFinalize: true, Emit: func(r Result) error {
		mu.Lock()
		out = append(out, r)
		mu.Unlock()
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer agg.Close()
	agg.DeclareShards([]int{0, 1})

	sh1, _ := agg.NewShard(1)
	_ = sh1.Write(s1)
	_ = sh1.Close()

	// Now shard 0's success ranks earlier than the shard-1 success already
	// delivered, so a correction is required.
	sh0, _ := agg.NewShard(0)
	if err := sh0.Write(s0); err != nil {
		t.Fatal(err)
	}
	if err := sh0.Close(); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(out) != 2 {
		t.Fatalf("want 2 deliveries, got %d: %+v", len(out), out)
	}
	if out[0].Correction {
		t.Fatalf("first delivery should not be a correction")
	}
	if !out[1].Correction {
		t.Fatalf("second delivery should be a correction")
	}
	if out[1].Usage != 10 || string(out[1].Response) != `{"status_code":200,"body":{"output":"early","usage":{"total_tokens":10}}}` {
		t.Fatalf("correction payload wrong: %+v", out[1])
	}
}

// TestResendNoDoubleCount re-sends a shard from the beginning (and from a
// mid-stream cut) and checks counters are not inflated.
func TestResendNoDoubleCount(t *testing.T) {
	shard := []byte{}
	for i := 0; i < 50; i++ {
		line := recJSON(fmt.Sprintf("id-%d", i%10), 200, nil,
			map[string]int64{"total_tokens": int64(i)}, fmt.Sprintf("b%d", i))
		shard = append(shard, line...)
		shard = append(shard, '\n')
	}
	// reference
	ref := buildReference([][]byte{shard})
	_, _, st := collect(t, [][]byte{shard}, 1, true)
	if st.Records != ref.records || st.Failures != ref.failures {
		t.Fatalf("baseline mismatch")
	}

	// Now feed shard in two attempts: first half, then restart from 0 and feed
	// the whole thing. Counters must equal the baseline.
	var mu sync.Mutex
	var out []Result
	agg, err := New(Options{AutoFinalize: true, Emit: func(r Result) error {
		mu.Lock()
		out = append(out, r)
		mu.Unlock()
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer agg.Close()
	agg.DeclareShards([]int{0})
	sh, _ := agg.NewShard(0)
	cut := len(shard) / 3
	if err := sh.Write(shard[:cut]); err != nil {
		t.Fatal(err)
	}
	// interrupted; resend from the start
	sh.Restart()
	if err := sh.Write(shard); err != nil {
		t.Fatal(err)
	}
	if err := sh.Close(); err != nil {
		t.Fatal(err)
	}
	st2, _ := agg.Stats()
	if st2.Records != ref.records || st2.Failures != ref.failures {
		t.Fatalf("resend inflated counters: records=%d failures=%d want %d/%d",
			st2.Records, st2.Failures, ref.records, ref.failures)
	}
	if st2.UsageTotal.Cmp(ref.usageTotal()) != 0 {
		t.Fatalf("resend usage total %s want %s", st2.UsageTotal, ref.usageTotal())
	}
	got := lastPerID(out)
	for id, w := range ref.ids {
		if got[id].Success != w.success {
			t.Fatalf("id %s winner mismatch", id)
		}
	}
}

// TestResendAtEveryCut re-sends one shard from the beginning after cuts at many
// offsets (including mid-line) and checks counters match a clean run.
func TestResendAtEveryCut(t *testing.T) {
	rng := rand.New(rand.NewSource(12))
	shards := generateShards(rng, 3, 200, 40)
	ref := buildReference(shards)
	for ci := 0; ci < 30; ci++ {
		si := ci % len(shards)
		data := shards[si]
		cut := rng.Intn(len(data))
		agg, err := New(Options{AutoFinalize: true})
		if err != nil {
			t.Fatal(err)
		}
		agg.DeclareShards(rangeInts(len(shards)))
		for j := range shards {
			sh, err := agg.NewShard(j)
			if err != nil {
				t.Fatal(err)
			}
			if j == si {
				sh.Write(data[:cut])
				sh.Restart()
				sh.Write(data)
			} else {
				sh.Write(shards[j])
			}
			if err := sh.Close(); err != nil {
				t.Fatal(err)
			}
		}
		st, _ := agg.Stats()
		agg.Close()
		if st.Records != ref.records || st.Failures != ref.failures ||
			st.UsageTotal.Cmp(ref.usageTotal()) != 0 {
			t.Fatalf("cut %d shard %d: records=%d usage=%s want %d/%s",
				cut, si, st.Records, st.UsageTotal, ref.records, ref.usageTotal())
		}
	}
}

// TestDiagnostics covers every rejection path, with exact offsets.
func TestDiagnostics(t *testing.T) {
	good := recJSON("ok", 200, nil, nil, "x")
	long := bytes.Repeat([]byte("a"), MaxLineBytes+1)
	longOK := bytes.Repeat([]byte("a"), MaxLineBytes)
	_ = longOK
	data := []byte{}
	offsets := map[string]int64{}
	add := func(name string, line []byte) {
		offsets[name] = int64(len(data))
		data = append(data, line...)
		data = append(data, '\n')
	}
	add("good", good)
	add("badjson", []byte(`{"custom_id":"a",`))
	add("noid", []byte(`{"response":{"status_code":200}}`))
	add("notstr", []byte(`{"custom_id":42}`))
	add("long", long)

	var diags []Diag
	var mu sync.Mutex
	agg, err := New(Options{AutoFinalize: true, OnDiag: func(d Diag) {
		mu.Lock()
		diags = append(diags, d)
		mu.Unlock()
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer agg.Close()
	agg.DeclareShards([]int{0})
	sh, _ := agg.NewShard(0)
	if err := sh.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := sh.Close(); err != nil {
		t.Fatal(err)
	}
	st, _ := agg.Stats()
	if st.Records != 1 {
		t.Fatalf("records=%d want 1", st.Records)
	}
	want := []struct {
		name   string
		reason Reason
		line   int64
	}{
		{"badjson", ReasonInvalidJSON, 2},
		{"noid", ReasonMissingCustomID, 3},
		{"notstr", ReasonCustomIDNotStr, 4},
		{"long", ReasonLineTooLong, 5},
	}
	if len(diags) != len(want) {
		t.Fatalf("diags=%d want %d: %+v", len(diags), len(want), diags)
	}
	for i, w := range want {
		d := diags[i]
		if d.Reason != w.reason || d.Line != w.line || d.Offset != offsets[w.name] || d.Shard != 0 {
			t.Fatalf("diag %d = %+v, want reason=%s line=%d offset=%d", i, d, w.reason, w.line, offsets[w.name])
		}
	}
}

// TestExactUsageBoundary checks 2^63-1 usage values and sums that exceed int64.
func TestExactUsageBoundary(t *testing.T) {
	max := int64(math.MaxInt64)
	// Three ids, each at max: the total must be exactly 3*(2^63-1), beyond int64.
	var shard []byte
	for i := 0; i < 3; i++ {
		line := fmt.Sprintf(`{"custom_id":"p%d","response":{"status_code":200,"body":{"output":"","usage":{"total_tokens":%d}}},"error":null}`, i, max)
		shard = append(shard, line...)
		shard = append(shard, '\n')
	}
	_, _, st := collect(t, [][]byte{shard}, 3, true)
	want := "27670116110564327421" // 3 * (2^63 - 1)
	if st.UsageTotal.String() != want {
		t.Fatalf("usage total %s want %s", st.UsageTotal, want)
	}
	// Missing usage counts as zero.
	shard2 := []byte(`{"custom_id":"q","response":{"status_code":200,"body":{"output":""}},"error":null}` + "\n")
	_, _, st2 := collect(t, [][]byte{shard2}, 4, true)
	if st2.UsageTotal.Sign() != 0 {
		t.Fatalf("missing usage total %s want 0", st2.UsageTotal)
	}
}

// TestUsageFieldKinds checks total_tokens wins and missing members count zero.
func TestUsageFieldKinds(t *testing.T) {
	line := `{"custom_id":"u","response":{"status_code":200,"body":{"output":"","usage":{"prompt_tokens":5,"completion_tokens":6,"total_tokens":11}}},"error":null}`
	_, _, st := collect(t, [][]byte{[]byte(line + "\n")}, 5, true)
	if st.UsageTotal.String() != "11" {
		t.Fatalf("total_tokens should win, got %s", st.UsageTotal)
	}
	line2 := `{"custom_id":"v","response":{"status_code":200,"body":{"output":"","usage":{"prompt_tokens":5,"completion_tokens":6}}},"error":null}`
	_, _, st2 := collect(t, [][]byte{[]byte(line2 + "\n")}, 6, true)
	if st2.UsageTotal.String() != "11" {
		t.Fatalf("sum of members should be 11, got %s", st2.UsageTotal)
	}
}

// TestEscapedIDs checks JSON-escaped and literal spellings of the same string
// are one id.
func TestEscapedIDs(t *testing.T) {
	literal := `{"custom_id":"a中文b","response":{"status_code":200,"body":{"output":"x"},"usage":{"total_tokens":1}},"error":null}`
	escaped := `{"custom_id":"a中文b","response":{"status_code":500},"error":"e"}`
	data := []byte(literal + "\n" + escaped + "\n")
	_, _, st := collect(t, [][]byte{data}, 7, true)
	if st.IDs != 1 {
		t.Fatalf("ids=%d want 1", st.IDs)
	}
	if st.UsageTotal.String() != "1" {
		t.Fatalf("usage=%s want 1", st.UsageTotal)
	}
}

// TestEmptyID checks the empty-string custom_id is an ordinary id.
func TestEmptyID(t *testing.T) {
	line := `{"custom_id":"","response":{"status_code":200,"body":{"output":"e"},"usage":{"total_tokens":3}},"error":null}`
	_, _, st := collect(t, [][]byte{[]byte(line + "\n")}, 8, true)
	if st.IDs != 1 {
		t.Fatalf("ids=%d want 1", st.IDs)
	}
}

// TestFailureReporting checks failure-only ids report the latest-ranked failure
// and that a 200 with non-empty error is a failure.
func TestFailureReporting(t *testing.T) {
	early := `{"custom_id":"f","response":{"status_code":500,"body":{"output":"early"}},"error":"e1"}`
	late := `{"custom_id":"f","response":{"status_code":429,"body":{"output":"late"}},"error":"e2"}`
	// 200 but error non-empty is a failure
	sneaky := `{"custom_id":"g","response":{"status_code":200,"body":{"output":"g"}},"error":"oops"}`
	data := []byte(early + "\n" + late + "\n" + sneaky + "\n")
	res, _, st := collect(t, [][]byte{data}, 9, true)
	if st.Failures != 3 {
		t.Fatalf("failures=%d want 3", st.Failures)
	}
	final := map[string]Result{}
	for _, r := range res {
		final[r.CustomID] = r
	}
	if r := final["f"]; r.Success || r.StatusCode != 429 || string(r.Response) != `{"status_code":429,"body":{"output":"late"}}` {
		t.Fatalf("id f final wrong: %+v", r)
	}
	if len(res) != 2 {
		t.Fatalf("want 2 final deliveries, got %d", len(res))
	}
}

// TestChunkingInvariance feeds the same data at several chunk sizes and checks
// the final aggregate is identical.
func TestChunkingInvariance(t *testing.T) {
	shards := generateShards(rand.New(rand.NewSource(99)), 5, 300, 60)
	ref := buildReference(shards)
	var base map[string]Result
	for _, chunkSeed := range []int64{1, 2, 3, 4, 5} {
		last, st := runStreaming(t, shards, chunkSeed, false)
		if st.UsageTotal.Cmp(ref.usageTotal()) != 0 {
			t.Fatalf("chunkSeed %d: usage mismatch", chunkSeed)
		}
		if base == nil {
			base = last
			continue
		}
		if len(last) != len(base) {
			t.Fatalf("chunkSeed %d: id count differs", chunkSeed)
		}
		for id, r := range base {
			g := last[id]
			if g.Usage != r.Usage || g.StatusCode != r.StatusCode || g.Success != r.Success || !bytes.Equal(g.Response, r.Response) {
				t.Fatalf("chunkSeed %d id %s mismatch", chunkSeed, id)
			}
		}
	}
}

// TestConcurrentShardsDeterministic runs shards concurrently many times and
// checks the final state never varies.
func TestConcurrentShardsDeterministic(t *testing.T) {
	shards := generateShards(rand.New(rand.NewSource(31)), 8, 400, 100)
	ref := buildReference(shards)
	var baseline map[string]Result
	for iter := 0; iter < 6; iter++ {
		last, st := runStreaming(t, shards, int64(iter), true)
		if st.UsageTotal.Cmp(ref.usageTotal()) != 0 {
			t.Fatalf("iter %d usage %s want %s", iter, st.UsageTotal, ref.usageTotal())
		}
		if baseline == nil {
			baseline = last
			continue
		}
		for id, r := range baseline {
			g := last[id]
			if g.Usage != r.Usage || g.StatusCode != r.StatusCode || g.Success != r.Success || !bytes.Equal(g.Response, r.Response) {
				t.Fatalf("iter %d id %s mismatch", iter, id)
			}
		}
	}
}

var _ = strings.Join
