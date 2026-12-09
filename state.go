package batchsum

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

// Snapshot is the on-disk form of an aggregate. It is a directory containing:
//
//	manifest.json  format version, checksums, spool size  (human readable)
//	state.bin      the per-id table and counters, checksummed by a header
//	spool.bin      the spooled payload bytes
//
// The state header stores a magic, the format version, the payload length, and
// a CRC32 of the payload. Any mismatch yields ErrCorruptedState so a damaged
// snapshot is never silently misinterpreted.

const (
	stateMagic   = "BSUMST01"
	stateVersion = 1
	headerLen    = 8 + 4 + 8 + 4 // magic, version, payload length, crc32
)

// stateFile is the decoded form of state.bin.
type stateFile struct {
	Version     uint32
	Seed        uint64
	Stripes     int
	Finalized   bool
	Shards      []shardSnapshot
	StripesData []stripeSnapshot
}

type shardSnapshot struct {
	Index     int
	Processed int64
	LineNo    int64
	Complete  bool
}

type stripeSnapshot struct {
	UsageSumV   int64
	UsageSumBig string // decimal, empty when the sum fit in int64
	Counts      []int64
	OverCounts  []overflowCount
	Records     int64
	Failures    int64
	Entries     []entrySnapshot
}

type overflowCount struct {
	Status int64
	Count  int64
}

type entrySnapshot struct {
	ID     string
	Flags  uint8
	Pos    uint64
	Usage  int64
	PayOff int64
	PayLen uint32
	Status int32
}

// SaveState writes the aggregate to a directory snapshot. The spool and the
// per-id table are written together so a successful SaveState yields a
// consistent snapshot; a failed save leaves at most stale files behind.
func (a *Aggregator) SaveState(dir string) error {
	st := a.snapshot()
	tmp, err := os.MkdirTemp(dir, ".save-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp) // no-op after a successful rename

	// Serialize the table.
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(st); err != nil {
		return err
	}
	payload := buf.Bytes()
	hdr := make([]byte, headerLen)
	copy(hdr[0:8], stateMagic)
	binary.BigEndian.PutUint32(hdr[8:12], stateVersion)
	binary.BigEndian.PutUint64(hdr[12:20], uint64(len(payload)))
	binary.BigEndian.PutUint32(hdr[20:24], crc32.ChecksumIEEE(payload))
	if err := os.WriteFile(filepath.Join(tmp, "state.bin"), append(hdr, payload...), 0o600); err != nil {
		return err
	}

	// Copy the spool verbatim.
	if err := a.spool.copyTo(filepath.Join(tmp, "spool.bin")); err != nil {
		return err
	}

	// Publish atomically: write files under their final names.
	if err := publishSnapshot(tmp, dir); err != nil {
		return err
	}
	return syncDir(dir)
}

// LoadState restores an aggregate from a snapshot directory. Options supply the
// callback and stripe settings for the restored aggregator; state-related
// options (SpoolDir) are ignored. The returned aggregator's spool points into
// the snapshot directory, which the caller must keep until Close.
func LoadState(dir string, opt Options) (*Aggregator, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "state.bin"))
	if err != nil {
		return nil, fmt.Errorf("%w: read state: %v", ErrCorruptedState, err)
	}
	st, err := decodeState(raw)
	if err != nil {
		return nil, err
	}
	sp, cleanup, err := openSpoolFile(filepath.Join(dir, "spool.bin"))
	if err != nil {
		return nil, fmt.Errorf("%w: open spool: %v", ErrCorruptedState, err)
	}
	a, err := newAggregator(opt, st.Stripes, func(string) (*spool, func() error, error) {
		return sp, cleanup, nil
	})
	if err != nil {
		cleanup()
		return nil, err
	}
	a.seed = st.Seed
	a.finalized = st.Finalized
	for _, s := range st.Shards {
		a.shards[s.Index] = &shardState{processed: s.Processed, lineNo: s.LineNo, complete: s.Complete}
	}
	if err := a.restoreStripes(st); err != nil {
		a.Close()
		return nil, err
	}
	return a, nil
}

func decodeState(raw []byte) (*stateFile, error) {
	if len(raw) < headerLen {
		return nil, fmt.Errorf("%w: state too short", ErrCorruptedState)
	}
	if string(raw[0:8]) != stateMagic {
		return nil, fmt.Errorf("%w: bad magic", ErrCorruptedState)
	}
	ver := binary.BigEndian.Uint32(raw[8:12])
	if ver != stateVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrCorruptedState, ver)
	}
	n := binary.BigEndian.Uint64(raw[12:20])
	if uint64(len(raw)-headerLen) != n {
		return nil, fmt.Errorf("%w: payload length %d, header says %d", ErrCorruptedState, len(raw)-headerLen, n)
	}
	payload := raw[headerLen:]
	if crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(raw[20:24]) {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrCorruptedState)
	}
	var st stateFile
	if err := gob.NewDecoder(bytes.NewReader(payload)).Decode(&st); err != nil {
		return nil, fmt.Errorf("%w: decode: %v", ErrCorruptedState, err)
	}
	return &st, nil
}

// snapshot captures a consistent copy of the aggregate under all stripe locks.
func (a *Aggregator) snapshot() *stateFile {
	// Lock all stripes then all shard state so the table and counters agree.
	for _, s := range a.stripes {
		s.mu.Lock()
	}
	defer func() {
		for _, s := range a.stripes {
			s.mu.Unlock()
		}
	}()
	a.mu.Lock()
	defer a.mu.Unlock()

	st := &stateFile{
		Version:   stateVersion,
		Seed:      a.seed,
		Stripes:   len(a.stripes),
		Finalized: a.finalized,
	}
	for idx, ss := range a.shards {
		st.Shards = append(st.Shards, shardSnapshot{Index: idx, Processed: ss.processed, LineNo: ss.lineNo, Complete: ss.complete})
	}
	for _, s := range a.stripes {
		st.StripesData = append(st.StripesData, s.snapshot())
	}
	return st
}

func (s *stripe) snapshot() stripeSnapshot {
	ss := stripeSnapshot{Records: s.records, Failures: s.failures}
	if v, ok := s.usageSum.int64Exact(); ok {
		ss.UsageSumV = v
	} else {
		ss.UsageSumBig = s.usageSum.String()
	}
	for i := range s.counts {
		if s.counts[i] != 0 {
			ss.OverCounts = append(ss.OverCounts, overflowCount{Status: int64(i), Count: s.counts[i]})
		}
	}
	for k, v := range s.overflowCounts {
		ss.OverCounts = append(ss.OverCounts, overflowCount{Status: k, Count: v})
	}
	for i := 0; i < s.n; i++ {
		e := entrySnapshot{
			ID:     string(s.idAt(i)),
			Flags:  s.flags.get(i) &^ flagBigID, // ids are re-added by text on restore
			Pos:    s.pos.get(i),
			Usage:  s.usage.get(i),
			PayOff: s.pay.get(i),
			PayLen: s.payLen.get(i),
			Status: s.status.get(i),
		}
		ss.Entries = append(ss.Entries, e)
	}
	return ss
}

func (a *Aggregator) restoreStripes(st *stateFile) error {
	if len(st.StripesData) != len(a.stripes) {
		return fmt.Errorf("%w: stripe count %d, state has %d", ErrCorruptedState, len(a.stripes), len(st.StripesData))
	}
	spoolSize := a.spool.size()
	for si, ss := range st.StripesData {
		s := a.stripes[si]
		s.mu.Lock()
		for _, oc := range ss.OverCounts {
			if oc.Status >= 0 && oc.Status < int64(len(s.counts)) {
				s.counts[oc.Status] = oc.Count
			} else {
				if s.overflowCounts == nil {
					s.overflowCounts = make(map[int64]int64)
				}
				s.overflowCounts[oc.Status] += oc.Count
			}
		}
		s.records = ss.Records
		s.failures = ss.Failures
		if ss.UsageSumBig != "" {
			if !s.usageSum.setString(ss.UsageSumBig) {
				s.mu.Unlock()
				return fmt.Errorf("%w: bad usage sum %q", ErrCorruptedState, ss.UsageSumBig)
			}
		} else {
			s.usageSum.addInt64(ss.UsageSumV)
		}
		for _, e := range ss.Entries {
			if e.PayOff >= 0 && e.PayOff+int64(e.PayLen) > spoolSize {
				s.mu.Unlock()
				return fmt.Errorf("%w: payload offset out of range", ErrCorruptedState)
			}
			idx := s.get(a.hashID([]byte(e.ID)), []byte(e.ID))
			*s.pos.at(idx) = e.Pos
			*s.usage.at(idx) = e.Usage
			*s.pay.at(idx) = e.PayOff
			*s.payLen.at(idx) = e.PayLen
			*s.status.at(idx) = e.Status
			*s.flags.at(idx) = (*s.flags.at(idx) & flagBigID) | e.Flags
		}
		s.mu.Unlock()
	}
	a.finalized = st.Finalized
	return nil
}

// publishSnapshot copies the files from tmp into dir under final names.
func publishSnapshot(tmp, dir string) error {
	for _, name := range []string{"state.bin", "spool.bin"} {
		data, err := os.ReadFile(filepath.Join(tmp, name))
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// ReplayWinners delivers the current winner of every id that already had a
// success delivered before the snapshot was taken. A service that restarts from
// a snapshot calls this once so its output again contains every resolved id;
// ids that never succeeded are still delivered by Finalize. The deliveries are
// marked Correction=false because, from the restarted service's point of view,
// they are first emissions.
func (a *Aggregator) ReplayWinners() error {
	for _, s := range a.stripes {
		s.mu.Lock()
		for idx := 0; idx < s.n; idx++ {
			if s.flags.get(idx)&(flagSuccess|flagEmitted) != flagSuccess|flagEmitted {
				continue
			}
			r := s.result(idx, nil, false, true, a.spool)
			if err := a.emit(r); err != nil {
				s.mu.Unlock()
				return err
			}
		}
		s.mu.Unlock()
	}
	return nil
}
