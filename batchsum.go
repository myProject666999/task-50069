// Package batchsum implements a streaming aggregator for offline batch
// inference JSON Lines results.
//
// Shards arrive concurrently as arbitrary byte streams. Each line is folded
// into the aggregate the moment it completes. For every custom id the
// aggregator keeps the earliest success under the order (shard number, line
// number) and emits it immediately; a better-ranked success arriving later
// produces a correction in the same call that completes its line, and the
// usage total is adjusted. Ids that never succeeded resolve to their
// latest-ranked failure once every shard has finished.
//
// Reply text never stays in memory: the winning response is spooled to disk
// and only copied out when a result is delivered.
package batchsum

import (
	"errors"
	"math/big"
	"runtime"
	"sync"
)

// ErrShardComplete is returned when a shard is fed after Close.
var ErrShardComplete = errors.New("batchsum: shard already complete")

// ErrCorruptedState is returned when a saved snapshot fails to decode.
var ErrCorruptedState = errors.New("batchsum: corrupted state")

// MaxLineBytes is the largest accepted line payload, excluding the line
// terminator. A line of exactly 8 MiB is accepted; 8 MiB+1 is rejected.
const MaxLineBytes = 8 << 20

// Reason classifies a rejected line.
type Reason string

const (
	ReasonLineTooLong     Reason = "line_too_long"
	ReasonInvalidJSON     Reason = "invalid_json"
	ReasonMissingCustomID Reason = "missing_custom_id"
	ReasonCustomIDNotStr  Reason = "custom_id_not_string"
)

// Diag describes one rejected line. Line is 1-based within its shard; Offset
// is the zero-based byte offset of the line start in the shard stream.
type Diag struct {
	Shard  int    `json:"shard"`
	Line   int64  `json:"line"`
	Offset int64  `json:"offset"`
	Reason Reason `json:"reason"`
}

// Result is the final outcome for one custom id.
type Result struct {
	CustomID string `json:"custom_id"`
	// Response is the winning record's raw "response" JSON, byte for byte as
	// it appeared in the input; nil when the line had none or an explicit
	// null. It is a fresh copy owned by the caller.
	Response []byte `json:"response,omitempty"`
	// Usage is the winner's usage: total_tokens when present, else the sum of
	// the usage object's integer members; missing is zero.
	Usage int64 `json:"usage"`
	// StatusCode is the winner's status code (0 when absent).
	StatusCode int64 `json:"status_code"`
	// Success is true when the id has a record with status 200 and no error.
	Success bool `json:"success"`
	// Correction is true when this supersedes an earlier emission for the same
	// id. Consumers keep the most recently delivered result.
	Correction bool `json:"correction,omitempty"`
	// Final is true for failure resolutions delivered by Finalize.
	Final bool `json:"final,omitempty"`
}

// Stats is a consistent snapshot of aggregate counters.
type Stats struct {
	Records      int64           `json:"records"`
	Failures     int64           `json:"failures"`
	IDs          int64           `json:"ids"`
	StatusCounts map[int64]int64 `json:"status_counts"`
	UsageTotal   *big.Int        `json:"usage_total"`
}

// Options configures an Aggregator.
type Options struct {
	// Emit delivers each new winning success and each correction in the call
	// that folds the deciding line, and each unresolved failure from Finalize.
	// nil disables delivery.
	Emit func(Result) error
	// OnDiag receives one entry per rejected line. nil disables reporting.
	OnDiag func(Diag)
	// SpoolDir is where provisional payloads are spooled. Empty means a
	// temporary directory removed on Close.
	SpoolDir string
	// Stripes overrides the stripe count (rounded down to a power of two; the
	// default is 8×GOMAXPROCS clamped to [8,64]).
	Stripes int
	// AutoFinalize finalizes automatically once every declared (DeclareShards)
	// shard has closed. Without it, call Finalize explicitly after the last
	// shard. Defaults to true when no shard set is declared? No: callers that
	// stream shards one at a time must call Finalize; declare the shard set to
	// opt into automatic finalization.
	AutoFinalize bool
}

// Aggregator is a streaming aggregator safe for concurrent shard ingestion.
type Aggregator struct {
	stripes []*stripe
	emit    func(Result) error
	onDiag  func(Diag)
	seed    uint64
	spool   *spool

	mu           sync.Mutex
	shards       map[int]*shardState
	finalized    bool
	autoFinalize bool
	closed       bool
	close        func() error

	// finalizedMu serializes Finalize so failures are delivered once.
	finalMu sync.Mutex
}

// shardState tracks one shard's progress so a resend can skip processed bytes.
type shardState struct {
	processed int64 // absolute offset of the processed high-water mark
	lineNo    int64
	complete  bool
}

// New creates an empty Aggregator.
func New(opt Options) (*Aggregator, error) {
	return newAggregator(opt, 0, nil)
}

// newAggregator builds an aggregator. forcedStripes overrides opt.Stripes when
// non-zero (used by LoadState to match the snapshot); spoolOverride, when
// non-nil, replaces the freshly opened spool.
func newAggregator(opt Options, forcedStripes int, spoolOverride func(string) (*spool, func() error, error)) (*Aggregator, error) {
	emit := opt.Emit
	if emit == nil {
		emit = func(Result) error { return nil }
	}
	onDiag := opt.OnDiag
	if onDiag == nil {
		onDiag = func(Diag) {}
	}
	n := forcedStripes
	if n <= 0 {
		n = opt.Stripes
	}
	if n <= 0 {
		n = 8 * runtime.GOMAXPROCS(0)
		if n < 8 {
			n = 8
		}
		if n > 64 {
			n = 64
		}
	}
	p := 1
	for p*2 <= n {
		p *= 2
	}
	a := &Aggregator{
		emit:         emit,
		onDiag:       onDiag,
		seed:         uint64(defaultHashSeed),
		shards:       make(map[int]*shardState),
		autoFinalize: opt.AutoFinalize,
	}
	for i := 0; i < p; i++ {
		a.stripes = append(a.stripes, newStripe(a.seed))
	}
	open := openSpool
	if spoolOverride != nil {
		open = spoolOverride
	}
	sp, cleanup, err := open(opt.SpoolDir)
	if err != nil {
		return nil, err
	}
	a.spool = sp
	a.close = cleanup
	return a, nil
}

// Close releases the payload spool. It does not persist state.
func (a *Aggregator) Close() error {
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
	if a.close != nil {
		err := a.close()
		a.close = nil
		return err
	}
	return nil
}

func (a *Aggregator) hashID(id []byte) uint64 { return stableHash(a.seed, id) }

func (a *Aggregator) stripeFor(h uint64) *stripe {
	return a.stripes[(h>>40)&uint64(len(a.stripes)-1)]
}

func (a *Aggregator) state(index int) *shardState {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.shards[index]
	if s == nil {
		s = &shardState{}
		a.shards[index] = s
	}
	return s
}

// Stats returns a consistent snapshot of aggregate counters. Safe any time.
func (a *Aggregator) Stats() (Stats, error) {
	st := Stats{StatusCounts: make(map[int64]int64)}
	total := new(big.Int)
	for _, s := range a.stripes {
		s.mu.Lock()
		st.IDs += int64(s.n)
		st.Records += s.records
		st.Failures += s.failures
		for i := range s.counts {
			if s.counts[i] != 0 {
				st.StatusCounts[int64(i)] += s.counts[i]
			}
		}
		for k, v := range s.overflowCounts {
			st.StatusCounts[k] += v
		}
		total.Add(total, s.usageSum.bigValue())
		s.mu.Unlock()
	}
	st.UsageTotal = total
	return st, nil
}
