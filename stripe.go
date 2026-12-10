package batchsum

import (
	"sync"
)

const (
	flagBigID   uint8 = 1 << 0 // id stored in bigIDs
	flagSuccess uint8 = 1 << 1 // the entry's winner is a success
	flagEmitted uint8 = 1 << 2 // the current winner has been delivered
)

// Buckets partition the hash space so growth stays local: rehashing touches one
// small table, never a whole stripe.
const (
	bucketBits = 12
	bucketN    = 1 << bucketBits
)

type bucket struct {
	slots []uint32 // entry index+1; 0 = empty
}

// stripe holds per-id state for a slice of the id space. All mutation happens
// under the stripe lock, so ids in different stripes ingest concurrently.
//
// Per-id columns total 37 bytes (position 8, usage 8, payload offset 8, id
// offset 4, payload length 4, status 4, flags 1) plus the id text in the
// arena. Reply bodies are never in memory; they live on the spool.
type stripe struct {
	mu   sync.Mutex
	seed uint64

	bucks []bucket
	n     int

	// pos is the packed winner position: the best success, or, when there is
	// no success, the latest failure.
	pos    colU64
	usage  colI64 // winning success usage (0 for failure winners)
	pay    colI64 // spool offset of the winner's payload
	payLen colU32 // payload length
	off    colU32 // arena offset+1; 0 when flagBigID
	idLen  colU32 // id length in bytes
	status colI32 // winner's status code
	flags  colU8

	ar     arena
	bigIDs map[uint32][]byte

	usageSum usageVal

	records        int64
	failures       int64
	counts         [1024]int64
	overflowCounts map[int64]int64
}

func newStripe(seed uint64) *stripe {
	return &stripe{seed: seed, bucks: make([]bucket, bucketN)}
}

func (s *stripe) idAt(idx int) []byte {
	if s.flags.get(idx)&flagBigID != 0 {
		return s.bigIDs[uint32(idx)]
	}
	return s.ar.bytes(s.off.get(idx), int(s.idLen.get(idx)))
}

func (s *stripe) idEquals(idx int, id []byte) bool {
	if s.flags.get(idx)&flagBigID != 0 {
		return bytesEqual(s.bigIDs[uint32(idx)], id)
	}
	if int(s.idLen.get(idx)) != len(id) {
		return false
	}
	return s.ar.equal(s.off.get(idx), len(id), id)
}

func (s *stripe) lookup(h uint64, id []byte) int {
	b := &s.bucks[h>>(64-bucketBits)]
	if len(b.slots) == 0 {
		return -1
	}
	mask := uint64(len(b.slots) - 1)
	i := (h >> 16) & mask
	for {
		v := b.slots[i]
		if v == 0 {
			return -1
		}
		idx := int(v - 1)
		if s.idEquals(idx, id) {
			return idx
		}
		i = (i + 1) & mask
	}
}

func (s *stripe) insert(h uint64, id []byte) int {
	bi := int(h >> (64 - bucketBits))
	b := &s.bucks[bi]
	if len(b.slots) == 0 {
		b.slots = make([]uint32, 8)
	} else if len(b.slots)*3 <= (len(b.slots)+1)*4 {
		s.rehash(bi, len(b.slots)*2)
		b = &s.bucks[bi]
	}
	idx := s.n
	var off uint32
	flags := uint8(0)
	if noNul(id) {
		off = s.ar.add(id)
	}
	if off == 0 {
		if s.bigIDs == nil {
			s.bigIDs = make(map[uint32][]byte)
		}
		s.bigIDs[uint32(idx)] = append([]byte(nil), id...)
		flags |= flagBigID
	}
	s.pos.push(0)
	s.usage.push(0)
	s.pay.push(-1)
	s.payLen.push(0)
	s.off.push(off)
	s.idLen.push(uint32(len(id)))
	s.status.push(0)
	s.flags.push(flags)
	s.n++
	mask := uint64(len(b.slots) - 1)
	i := (h >> 16) & mask
	for b.slots[i] != 0 {
		i = (i + 1) & mask
	}
	b.slots[i] = uint32(idx + 1)
	return idx
}

func (s *stripe) rehash(bi, size int) {
	b := &s.bucks[bi]
	old := b.slots
	b.slots = make([]uint32, size)
	mask := uint64(size - 1)
	for _, v := range old {
		if v == 0 {
			continue
		}
		idx := int(v - 1)
		h := stableHash(s.seed, s.idAt(idx))
		i := (h >> 16) & mask
		for b.slots[i] != 0 {
			i = (i + 1) & mask
		}
		b.slots[i] = v
	}
}

// get returns the entry index for id, creating it when absent.
func (s *stripe) get(h uint64, id []byte) int {
	if idx := s.lookup(h, id); idx >= 0 {
		return idx
	}
	return s.insert(h, id)
}

// countStatus accounts one accepted record.
func (s *stripe) countStatus(hasStatus bool, status int64, success bool) {
	s.records++
	if hasStatus {
		if status >= 0 && status < int64(len(s.counts)) {
			s.counts[status]++
		} else {
			if s.overflowCounts == nil {
				s.overflowCounts = make(map[int64]int64)
			}
			s.overflowCounts[status]++
		}
	}
	if !success {
		s.failures++
	}
}
