package batchsum

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"sync"
)

// spool is an append-only disk log for payloads that may still be superseded.
// A winning response is spooled while its line is folded in and read back only
// when the result is delivered; reply text never stays resident.
type spool struct {
	mu  sync.Mutex
	dir string
	own bool
	f   *os.File // the backing file
	w   *bufio.Writer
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
	return finishOpenSpool(f, own)
}

// openSpoolFile opens an existing spool file for appending and reading so a
// resumed snapshot keeps its payloads. The file is not removed on Close.
func openSpoolFile(path string) (*spool, func() error, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return nil, nil, err
	}
	sp, cleanup, err := finishOpenSpool(f, false)
	if cleanup != nil {
		// finishOpenSpool returned a cleanup that closes f; extend it to also
		// forget the file? No: the caller owns the snapshot path lifecycle.
		_ = cleanup
	}
	return sp, cleanup, err
}

func finishOpenSpool(f *os.File, own bool) (*spool, func() error, error) {
	name := f.Name()
	rc, err := os.Open(name)
	if err != nil {
		f.Close()
		if own {
			os.RemoveAll(f.Name())
		}
		return nil, nil, fmt.Errorf("batchsum: reopen spool: %w", err)
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		rc.Close()
		if own {
			os.RemoveAll(name)
		}
		return nil, nil, fmt.Errorf("batchsum: stat spool: %w", err)
	}
	sp := &spool{dir: dirOf(name), own: own, f: f, rc: rc, end: st.Size(),
		w: bufio.NewWriterSize(f, 1<<20)}
	cleanup := func() error {
		var first error
		if err := f.Close(); err != nil {
			first = err
		}
		rc.Close()
		if own {
			if err := os.RemoveAll(sp.dir); err != nil && first == nil {
				first = err
			}
		}
		return first
	}
	return sp, cleanup, nil
}

func dirOf(path string) string {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '/' {
			return path[:i]
		}
	}
	return "."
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

// get reads back a spooled payload. Bytes still buffered by the writer are
// flushed first so a payload is readable the moment it was put.
func (s *spool) get(off int64, n int) ([]byte, error) {
	s.mu.Lock()
	if s.w != nil {
		if err := s.w.Flush(); err != nil {
			s.mu.Unlock()
			return nil, err
		}
	}
	s.mu.Unlock()
	out := make([]byte, n)
	_, err := io.ReadFull(io.NewSectionReader(s.rc, off, int64(n)), out)
	return out, err
}

// size is the number of bytes spooled (including any buffered bytes).
func (s *spool) size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.end
}

func (s *spool) flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.w == nil {
		return nil
	}
	return s.w.Flush()
}

// copyTo copies the current spool contents to path.
func (s *spool) copyTo(path string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.w != nil {
		if err := s.w.Flush(); err != nil {
			return err
		}
	}
	out, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, io.NewSectionReader(s.rc, 0, s.end)); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// sync writes any buffered data to disk.
func (s *spool) sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.w != nil {
		if err := s.w.Flush(); err != nil {
			return err
		}
	}
	return s.f.Sync()
}

func (s *spool) close() error {
	if s.f == nil {
		return nil
	}
	var first error
	if s.w != nil {
		if err := s.w.Flush(); err != nil {
			first = err
		}
	}
	if err := s.f.Close(); err != nil && first == nil {
		first = err
	}
	s.f = nil
	s.w = nil
	return first
}
