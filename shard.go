package batchsum

import (
	"bytes"
	"fmt"
)

// Shard consumes one shard's byte stream in arbitrary chunks.
//
// A Shard is not safe for concurrent use; feed its chunks from one goroutine.
// Distinct shards may run concurrently.
//
// A shard can be interrupted and re-sent from the beginning: bytes at or before
// the high-water mark of already-processed input are skipped, so no line is
// counted twice no matter where the resend begins.
type Shard struct {
	agg   *Aggregator
	index int
	st    *shardState

	pos    int64 // absolute offset of the next unconsumed stream byte
	lineNo int64 // most recently completed line number

	buf []byte // partial line carried between chunks

	// oversize is set while the current partial line already exceeds the
	// limit; the remainder is skipped up to the next newline.
	oversize    bool
	oversizeOff int64
}

// NewShard starts a session for one shard. Indices are unique and in
// [0,65535]; a smaller index ranks earlier.
func (a *Aggregator) NewShard(index int) (*Shard, error) {
	if index < 0 || index > maxShardIndex {
		return nil, fmt.Errorf("batchsum: shard index %d out of range [0,%d]", index, maxShardIndex)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.finalized {
		return nil, fmt.Errorf("batchsum: aggregator already finalized")
	}
	s := a.shards[index]
	if s == nil {
		s = &shardState{}
		a.shards[index] = s
	}
	if s.complete {
		return nil, ErrShardComplete
	}
	// Resume line numbering from the snapshot so a continued stream keeps the
	// original positions.
	return &Shard{agg: a, index: index, st: s, lineNo: s.lineNo}, nil
}

// Write consumes chunk, folding every complete line. chunk is never retained.
func (s *Shard) Write(chunk []byte) error {
	if s.st.complete {
		return ErrShardComplete
	}
	if skip := s.st.processed - s.pos; skip > 0 {
		if skip >= int64(len(chunk)) {
			s.pos += int64(len(chunk))
			return nil
		}
		chunk = chunk[skip:]
		s.pos += skip
	}
	if s.oversize {
		idx := indexByte(chunk, '\n')
		if idx < 0 {
			s.pos += int64(len(chunk))
			return nil
		}
		s.pos += int64(idx + 1)
		chunk = chunk[idx+1:]
		s.oversize = false
		s.emitDiag(s.oversizeOff, ReasonLineTooLong)
	}
	return s.consume(chunk)
}

func (s *Shard) consume(chunk []byte) error {
	for len(chunk) > 0 {
		if len(s.buf) != 0 {
			// Continue a line split across chunks.
			start := s.pos - int64(len(s.buf))
			idx := bytes.IndexByte(chunk, '\n')
			if idx < 0 {
				s.buf = append(s.buf, chunk...)
				s.pos += int64(len(chunk))
				if len(s.buf) > MaxLineBytes+1 {
					s.oversize = true
					s.oversizeOff = start
					s.buf = s.buf[:0]
				}
				return nil
			}
			s.buf = append(s.buf, chunk[:idx]...)
			s.pos += int64(idx + 1)
			chunk = chunk[idx+1:]
			line := s.buf
			if len(line) > MaxLineBytes {
				s.buf = s.buf[:0]
				s.emitDiag(start, ReasonLineTooLong)
				continue
			}
			err := s.foldLine(line, start)
			s.buf = s.buf[:0]
			if err != nil {
				return err
			}
			continue
		}

		// No partial line: scan the whole remaining chunk once for newlines,
		// folding each line in place. This walks each byte of the chunk exactly
		// once rather than once per line.
		base := len(chunk)
		_ = base
		consumed := 0
		for consumed < len(chunk) {
			rest := chunk[consumed:]
			idx := bytes.IndexByte(rest, '\n')
			if idx < 0 {
				// Tail without a newline: buffer it for the next chunk.
				start := s.pos + int64(consumed)
				tail := rest
				if len(tail) > MaxLineBytes+1 {
					s.oversize = true
					s.oversizeOff = start
				} else {
					s.buf = append(s.buf[:0], tail...)
				}
				s.pos += int64(len(chunk))
				return nil
			}
			lineStart := s.pos + int64(consumed)
			line := rest[:idx]
			consumed += idx + 1
			if len(line) > MaxLineBytes {
				s.emitDiag(lineStart, ReasonLineTooLong)
				continue
			}
			if err := s.foldLine(line, lineStart); err != nil {
				s.pos += int64(consumed)
				return err
			}
		}
		s.pos += int64(len(chunk))
		return nil
	}
	return nil
}

func (s *Shard) emitDiag(offset int64, reason Reason) {
	s.lineNo++
	s.agg.onDiag(Diag{Shard: s.index, Line: s.lineNo, Offset: offset, Reason: reason})
}

// foldLine folds one complete line and advances the processed high-water mark
// only once the line is fully handled, so an interrupted or failed fold never
// loses a line on resume.
func (s *Shard) foldLine(line []byte, start int64) error {
	s.lineNo++
	var rec lineRec
	reason := parseLine(line, &rec)
	// ReasonInvalidJSON means the bytes are not valid JSON at all; the other
	// reasons mean the line is valid JSON but lacks a usable custom_id.
	if reason != "" {
		s.agg.onDiag(Diag{Shard: s.index, Line: s.lineNo, Offset: start, Reason: reason})
		if end := start + int64(len(line)) + 1; end > s.st.processed {
			s.st.processed = end
			s.st.lineNo = s.lineNo
		}
		return nil
	}
	if err := s.agg.fold(&rec, position{shard: int64(s.index), line: s.lineNo}); err != nil {
		return err
	}
	if end := start + int64(len(line)) + 1; end > s.st.processed {
		s.st.processed = end
		s.st.lineNo = s.lineNo
	}
	return nil
}

// Close marks the shard complete, folding any unterminated trailing line, and
// triggers finalization once every shard has closed.
func (s *Shard) Close() error {
	if s.st.complete {
		return nil
	}
	if s.oversize {
		s.emitDiag(s.oversizeOff, ReasonLineTooLong)
		s.oversize = false
	}
	if len(s.buf) > 0 {
		line := s.buf
		start := s.pos - int64(len(line))
		s.buf = s.buf[:0]
		if len(line) > MaxLineBytes {
			s.emitDiag(start, ReasonLineTooLong)
		} else if err := s.foldLine(line, start); err != nil {
			return err
		}
	}
	s.st.processed = s.pos
	s.st.lineNo = s.lineNo
	s.st.complete = true
	return s.agg.shardClosed()
}

// Restart prepares the session for a shard that is being re-sent from the
// beginning after an interruption. It resets the read position to the start of
// the stream; subsequent bytes skip everything already processed, so lines are
// never counted twice.
func (s *Shard) Restart() {
	s.pos = 0
	s.buf = s.buf[:0]
	s.oversize = false
	// Continue numbering from what was already processed: a replay skips the
	// processed prefix and must not reuse its line numbers.
	s.lineNo = s.st.lineNo
}

// Abort discards this session without marking the shard complete. Lines already
// folded in stay folded in; a resend resumes from the high-water mark.
func (s *Shard) Abort() {
	s.buf = s.buf[:0]
	s.oversize = false
}

func indexByte(b []byte, c byte) int { return bytes.IndexByte(b, c) }
