package batchsum

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
	"time"
)

// TestThroughput reports single-core throughput on a synthetic shard with
// realistic mix (90% duplicates, varied status, moderate reply sizes).
func TestThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("throughput")
	}
	data := synthShard(rand.New(rand.NewSource(1)), 0)
	const targetMBs = 180.0
	start := time.Now()
	agg, err := New(Options{AutoFinalize: true})
	if err != nil {
		t.Fatal(err)
	}
	agg.DeclareShards([]int{0})
	sh, _ := agg.NewShard(0)
	// feed in 1 MB chunks
	const chunk = 1 << 20
	for off := 0; off < len(data); off += chunk {
		end := off + chunk
		if end > len(data) {
			end = len(data)
		}
		if err := sh.Write(data[off:end]); err != nil {
			t.Fatal(err)
		}
	}
	if err := sh.Close(); err != nil {
		t.Fatal(err)
	}
	el := time.Since(start)
	mb := float64(len(data)) / (1 << 20)
	rate := mb / el.Seconds()
	t.Logf("single-core: %.1f MB in %v = %.1f MB/s (target %.0f)", mb, el, rate, targetMBs)
	if rate < targetMBs {
		t.Errorf("throughput %.1f MB/s below target %.0f MB/s", rate, targetMBs)
	}
	agg.Close()
	_ = bytes.Equal
}

// synthShard builds a synthetic shard of roughly the given size. There is no
// size parameter; it builds about 30 MB.
func synthShard(rng *rand.Rand, _ int) []byte {
	var buf bytes.Buffer
	// 100k ids, 90% duplicated lines
	for i := 0; i < 300000; i++ {
		id := rng.Intn(100000)
		status := 200
		switch rng.Intn(10) {
		case 0:
			status = 429
		case 1:
			status = 500
		}
		body := bytes.Repeat([]byte("x"), 8+rng.Intn(60))
		fmt.Fprintf(&buf, `{"custom_id":"c%d","response":{"status_code":%d,"body":{"text":%q,"usage":{"total_tokens":%d}}},"error":null}`+"\n",
			id, status, body, rng.Intn(1000))
	}
	return buf.Bytes()
}
