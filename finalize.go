package batchsum

// shardClosed counts a completed shard and finalizes when all known shards are
// closed. Callers must have marked their shardState complete first.
func (a *Aggregator) shardClosed() error {
	a.mu.Lock()
	if a.finalized || !a.autoFinalize {
		a.mu.Unlock()
		return nil
	}
	all := len(a.shards) > 0
	for _, s := range a.shards {
		if !s.complete {
			all = false
			break
		}
	}
	if all {
		a.finalized = true
		a.mu.Unlock()
		return a.finalizeFailures()
	}
	a.mu.Unlock()
	return nil
}

// DeclareShards records the set of shard indices that will be fed. With
// AutoFinalize enabled, finalization happens once every declared shard closes.
func (a *Aggregator) DeclareShards(indices []int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, i := range indices {
		if a.shards[i] == nil {
			a.shards[i] = &shardState{}
		}
	}
}

// Finalize marks the end of input regardless of shard completion and delivers
// every unresolved failure. It is idempotent.
func (a *Aggregator) Finalize() error {
	a.mu.Lock()
	if a.finalized {
		a.mu.Unlock()
		return nil
	}
	a.finalized = true
	a.mu.Unlock()
	return a.finalizeFailures()
}

// finalizeFailures delivers, for every id that never succeeded, the stored
// latest failure. For ids with a success, the success was already delivered.
func (a *Aggregator) finalizeFailures() error {
	for _, s := range a.stripes {
		if err := s.finalize(a.spool, a.emit); err != nil {
			return err
		}
	}
	return nil
}

func (s *stripe) finalize(sp *spool, emit func(Result) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for idx := 0; idx < s.n; idx++ {
		if s.flags.get(idx)&flagSuccess != 0 {
			continue
		}
		if s.pos.get(idx) == 0 {
			// No record ever completed for this id (should not happen).
			continue
		}
		r := s.result(idx, nil, false, false, sp)
		r.Final = true
		if err := emit(r); err != nil {
			return err
		}
	}
	return nil
}
