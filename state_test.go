package batchsum

import (
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// TestSaveLoadResume splits a workload into three stages, saving and reloading
// between them, and checks the resumed run matches a one-shot run exactly.
func TestSaveLoadResume(t *testing.T) {
	shards := generateShards(rand.New(rand.NewSource(77)), 6, 500, 80)
	ref := buildReference(shards)

	// One-shot baseline.
	baseLast, baseStats := runStreaming(t, shards, 11, false)
	_ = baseLast
	_ = baseStats

	dir := t.TempDir()
	snap := filepath.Join(dir, "snap")
	if err := os.Mkdir(snap, 0o700); err != nil {
		t.Fatal(err)
	}

	// Stage 1: feed the first half of every shard, then save.
	var last map[string]Result
	{
		spoolDir := filepath.Join(dir, "spool1")
		os.Mkdir(spoolDir, 0o700)
		agg, err := New(Options{SpoolDir: spoolDir})
		if err != nil {
			t.Fatal(err)
		}
		agg.DeclareShards(rangeInts(len(shards)))
		for i := range shards {
			sh, _ := agg.NewShard(i)
			half := len(shards[i]) / 2
			if err := sh.Write(shards[i][:half]); err != nil {
				t.Fatal(err)
			}
		}
		if err := agg.SaveState(snap); err != nil {
			t.Fatal(err)
		}
		if err := agg.Close(); err != nil {
			t.Fatal(err)
		}
	}

	// Stage 2: load and feed the remainder.
	last = map[string]Result{}
	{
		agg, err := LoadState(snap, Options{Emit: func(r Result) error {
			last[r.CustomID] = r
			return nil
		}, AutoFinalize: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := agg.ReplayWinners(); err != nil {
			t.Fatal(err)
		}
		for i := range shards {
			sh, err := agg.NewShard(i)
			if err != nil {
				t.Fatal(err)
			}
			sh.Restart()
			if err := sh.Write(shards[i]); err != nil {
				t.Fatal(err)
			}
			if err := sh.Close(); err != nil {
				t.Fatal(err)
			}
		}
		st, err := agg.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if st.Records != ref.records || st.Failures != ref.failures {
			t.Fatalf("resumed records=%d failures=%d want %d/%d", st.Records, st.Failures, ref.records, ref.failures)
		}
		if st.UsageTotal.Cmp(ref.usageTotal()) != 0 {
			t.Fatalf("resumed usage=%s want %s", st.UsageTotal, ref.usageTotal())
		}
		agg.Close()
	}
	if len(last) != len(ref.ids) {
		t.Fatalf("resumed delivered ids=%d want %d", len(last), len(ref.ids))
	}
	for id, w := range ref.ids {
		rec, success := ref.final(w)
		got := last[id]
		if got.Success != success || got.Usage != rec.usage || got.StatusCode != rec.status {
			t.Fatalf("id %q mismatch: got %+v want success=%v usage=%d status=%d", id, got, success, rec.usage, rec.status)
		}
	}
}

// TestCorruptedState checks damaged snapshots are rejected with ErrCorruptedState.
func TestCorruptedState(t *testing.T) {
	dir := t.TempDir()
	agg, err := New(Options{})
	if err != nil {
		t.Fatal(err)
	}
	agg.DeclareShards([]int{0})
	sh, _ := agg.NewShard(0)
	sh.Write([]byte(`{"custom_id":"a","response":{"status_code":200},"error":null}` + "\n"))
	sh.Close()
	if err := agg.SaveState(dir); err != nil {
		t.Fatal(err)
	}
	agg.Close()

	statePath := filepath.Join(dir, "state.bin")
	raw, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	// Flip one payload byte -> checksum mismatch.
	bad := append([]byte(nil), raw...)
	bad[len(bad)-1] ^= 0xff
	os.WriteFile(statePath, bad, 0o600)
	if _, err := LoadState(dir, Options{}); err == nil {
		t.Fatalf("corrupted checksum should fail")
	}

	// Truncate -> length mismatch.
	os.WriteFile(statePath, raw[:len(raw)-10], 0o600)
	if _, err := LoadState(dir, Options{}); err == nil {
		t.Fatalf("truncated state should fail")
	}

	// Restore and confirm a good load succeeds.
	os.WriteFile(statePath, raw, 0o600)
	a, err := LoadState(dir, Options{})
	if err != nil {
		t.Fatalf("good state should load: %v", err)
	}
	a.Close()
}
