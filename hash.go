package batchsum

import "runtime"

// stableHash is a deterministic 64-bit hash used for id routing and bucket
// placement. Determinism matters beyond speed: a saved snapshot must route an
// id to the same stripe when reloaded, so the hash seed is a plain uint64 that
// can be persisted.
func stableHash(seed uint64, b []byte) uint64 {
	h := seed
	for _, c := range b {
		h ^= uint64(c)
		h *= 0x100000001b3 // FNV-1a prime
	}
	// splitmix64 finalizer: decorrelate the low bits used for stripes.
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func gomaxprocs() int { return runtime.GOMAXPROCS(0) }

// defaultHashSeed is the fixed seed for fresh aggregates. Any constant works;
// it only needs to be the same before and after a save/load.
const defaultHashSeed uint64 = 0x9e3779b97f4a7c15
