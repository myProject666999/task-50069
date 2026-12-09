package batchsum

// Chunked column storage. Appending never reallocates or copies an existing
// column, so growing to 1000万 ids neither spikes memory nor adds GC pressure.
const (
	colChunkBits = 16
	colChunkSize = 1 << colChunkBits
	colChunkMask = colChunkSize - 1
)

type colU64 struct {
	chunks [][]uint64
	n      int
}

func (c *colU64) push(v uint64) {
	if c.n&colChunkMask == 0 {
		c.chunks = append(c.chunks, make([]uint64, colChunkSize))
	}
	c.chunks[c.n>>colChunkBits][c.n&colChunkMask] = v
	c.n++
}

func (c *colU64) at(i int) *uint64 { return &c.chunks[i>>colChunkBits][i&colChunkMask] }
func (c *colU64) get(i int) uint64 { return c.chunks[i>>colChunkBits][i&colChunkMask] }

type colI64 struct {
	chunks [][]int64
	n      int
}

func (c *colI64) push(v int64) {
	if c.n&colChunkMask == 0 {
		c.chunks = append(c.chunks, make([]int64, colChunkSize))
	}
	c.chunks[c.n>>colChunkBits][c.n&colChunkMask] = v
	c.n++
}

func (c *colI64) at(i int) *int64 { return &c.chunks[i>>colChunkBits][i&colChunkMask] }
func (c *colI64) get(i int) int64 { return c.chunks[i>>colChunkBits][i&colChunkMask] }

type colU32 struct {
	chunks [][]uint32
	n      int
}

func (c *colU32) push(v uint32) {
	if c.n&colChunkMask == 0 {
		c.chunks = append(c.chunks, make([]uint32, colChunkSize))
	}
	c.chunks[c.n>>colChunkBits][c.n&colChunkMask] = v
	c.n++
}

func (c *colU32) at(i int) *uint32 { return &c.chunks[i>>colChunkBits][i&colChunkMask] }
func (c *colU32) get(i int) uint32 { return c.chunks[i>>colChunkBits][i&colChunkMask] }

type colI32 struct {
	chunks [][]int32
	n      int
}

func (c *colI32) push(v int32) {
	if c.n&colChunkMask == 0 {
		c.chunks = append(c.chunks, make([]int32, colChunkSize))
	}
	c.chunks[c.n>>colChunkBits][c.n&colChunkMask] = v
	c.n++
}

func (c *colI32) at(i int) *int32 { return &c.chunks[i>>colChunkBits][i&colChunkMask] }
func (c *colI32) get(i int) int32 { return c.chunks[i>>colChunkBits][i&colChunkMask] }

type colU8 struct {
	chunks [][]uint8
	n      int
}

func (c *colU8) push(v uint8) {
	if c.n&colChunkMask == 0 {
		c.chunks = append(c.chunks, make([]uint8, colChunkSize))
	}
	c.chunks[c.n>>colChunkBits][c.n&colChunkMask] = v
	c.n++
}

func (c *colU8) at(i int) *uint8 { return &c.chunks[i>>colChunkBits][i&colChunkMask] }
func (c *colU8) get(i int) uint8 { return c.chunks[i>>colChunkBits][i&colChunkMask] }

// arena stores id bytes terminated by NUL so no separate length column is
// needed. Offsets are (block<<arenaShift | intra)+1; 0 means "stored in
// bigIDs" (ids containing NUL or too long for one block).
const (
	arenaShift = 20
	arenaSize  = 1 << arenaShift
	arenaMask  = arenaSize - 1
	arenaMax   = 1 << (32 - arenaShift)
)

type arena struct {
	blocks [][]byte
	fill   int
}

func (a *arena) add(id []byte) uint32 {
	if len(id)+1 > arenaSize {
		return 0
	}
	if len(a.blocks) == 0 || a.fill+len(id)+1 > arenaSize {
		if len(a.blocks) >= arenaMax {
			return 0
		}
		a.blocks = append(a.blocks, make([]byte, arenaSize))
		a.fill = 0
	}
	blkIdx := len(a.blocks) - 1
	off := uint32(blkIdx)<<arenaShift | uint32(a.fill)
	if off >= 0xfffffffe {
		return 0
	}
	blk := a.blocks[blkIdx]
	copy(blk[a.fill:], id)
	a.fill += len(id)
	blk[a.fill] = 0
	a.fill++
	return off + 1
}

func (a *arena) equal(off0 uint32, id []byte) bool {
	blk, start := a.span(off0)
	if blk == nil || start+len(id) >= len(blk) {
		return false
	}
	for i := 0; i < len(id); i++ {
		if blk[start+i] != id[i] {
			return false
		}
	}
	return blk[start+len(id)] == 0
}

func (a *arena) bytes(off0 uint32) []byte {
	blk, start := a.span(off0)
	if blk == nil {
		return nil
	}
	i := start
	for blk[i] != 0 {
		i++
	}
	return blk[start:i]
}

func (a *arena) span(off0 uint32) ([]byte, int) {
	if off0 == 0 {
		return nil, 0
	}
	off := off0 - 1
	bi := int(off >> arenaShift)
	if bi >= len(a.blocks) {
		return nil, 0
	}
	return a.blocks[bi], int(off & arenaMask)
}

func noNul(b []byte) bool {
	for _, c := range b {
		if c == 0 {
			return false
		}
	}
	return true
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
