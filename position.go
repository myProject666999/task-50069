package batchsum

// Position in the shard order: shard index high, line number low. Records sort
// by (shard, line) ascending; packed uint64 comparison gives that order.
const (
	maxShardIndex = (1 << 16) - 1
	lineBits      = 48
	lineMask      = uint64(1)<<lineBits - 1
)

type position struct{ shard, line int64 }

func (p position) packed() uint64 {
	return uint64(p.shard)<<lineBits | uint64(p.line)&lineMask
}

func unpackPosition(v uint64) position {
	return position{shard: int64(v >> lineBits), line: int64(v & lineMask)}
}

func positionLess(a, b uint64) bool { return a < b }
