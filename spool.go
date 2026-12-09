package batchsum

import (
	"fmt"
	"io"
	"os"
	"sync"
)

// spool is an append-only disk log for payloads that may still be superseded.
// A winning response is spooled while its line is folded in and is read back
// only when the result is delivered; reply text never stays resident.
type spool struct {
	mu  sync.Mutex
	dir string
	own bool
	w   *os.File
	rc  *os.File
	end int64
}

func openSpool(dir string) (*spool, func() error, error) {
	own := false
	if dir == "" {
		d, err := os.MkdirTemp("", "batchsum-spool-*")
		if err != nil {
			return nil, nil, fmt.Errorf("batchsum: create spool dir: %w", err)
		}
		dir = d
		own = true
	}
	f, err := os.CreateTemp(dir, "spill-*.log")
	if err != nil {
		if own {
			os.RemoveAll(dir)
		}
		return nil, nil, fmt.Errorf("batchsum: create spool file: %w", err)
	}
	rc, err := os.Open(f.Name())
	if err != nil {
		f.Close()
		if own {
			os.RemoveAll(dir)
		}
		return nil, nil, fmt.Errorf("batchsum: reopen spool: %w", err)
	}
	return &spool{dir: dir, own: own, w: f, rc: rc}, func() error {
		var first error
		if err := f.Close(); err != nil {
			first = err
		}
		rc.Close()
		if own {
			if err := os.RemoveAll(dir); err != nil && first == nil {
				first = err
			}
		}
		return first
	}, nil
}

// put appends p and returns its offset. The spool lock is held only for the
// write.
func (s *spool) put(p []byte) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	off := s.end
	if _, err := s.w.Write(p); err != nil {
		return 0, err
	}
	s.end += int64(len(p))
	return off, nil
}

// get reads back a spooled payload.
func (s *spool) get(off int64, n int) ([]byte, error) {
	out := make([]byte, n)
	_, err := io.ReadFull(io.NewSectionReader(s.rc, off, int64(n)), out)
	return out, err
}

func (s *spool) flush() error { return nil }

func (s *spool) close() error {
	if s.w == nil {
		return nil
	}
	err := s.w.Close()
	s.w = nil
	return err
}
