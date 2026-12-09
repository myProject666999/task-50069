package batchsum

// fold applies one accepted record to the aggregate. The table update and the
// emission happen under the stripe lock, so per-id delivery order is serial: a
// consumer keeping the most recently delivered result per id always ends with
// the winner. Emit must not call back into the Aggregator.
//
// Aggregate counters (records, failures, status codes) are per record and are
// updated here too, under the same lock.
func (a *Aggregator) fold(rec *lineRec, pos position) error {
	h := a.hashID(rec.id)
	s := a.stripeFor(h)
	success := rec.success()
	p := pos.packed()

	s.mu.Lock()
	defer s.mu.Unlock()

	idx := s.get(h, rec.id)
	s.countStatus(rec.hasStatus, rec.status, success)

	if success {
		switch {
		case s.flags.get(idx)&flagSuccess == 0:
			// The first success is the winner: emit it now.
			if err := s.setWinner(idx, p, rec, rec.usage, flagSuccess|flagEmitted, a.spool); err != nil {
				return err
			}
			s.usageSum.addInt64(rec.usage)
			return a.emit(s.result(idx, rec.response, false, true, a.spool))
		case positionLess(p, s.pos.get(idx)):
			// A better-ranked success arrived later: correct the winner.
			s.usageSum.subInt64(s.usage.get(idx))
			if err := s.setWinner(idx, p, rec, rec.usage, flagSuccess|flagEmitted, a.spool); err != nil {
				return err
			}
			s.usageSum.addInt64(rec.usage)
			return a.emit(s.result(idx, rec.response, true, true, a.spool))
		default:
			// A worse-ranked duplicate: ignored.
			return nil
		}
	}

	// Failure: only ids that never succeed report one, and then the
	// latest-ranked (greatest position) failure is the answer. A success
	// already present makes failures irrelevant.
	if s.flags.get(idx)&flagSuccess != 0 {
		return nil
	}
	// Keep the greatest position: replace the stored failure only when the new
	// one ranks later (pos==0 means nothing is stored yet).
	if s.pos.get(idx) != 0 && !positionLess(s.pos.get(idx), p) {
		return nil
	}
	return s.setWinner(idx, p, rec, 0, 0, a.spool)
}

// setWinner spools the record's payload and records it as the current winner.
// flags replaces the entry's flags wholesale, preserving flagBigID.
func (s *stripe) setWinner(idx int, p uint64, rec *lineRec, usage int64, flags uint8, sp *spool) error {
	off := int64(-1)
	if len(rec.response) > 0 {
		var err error
		off, err = sp.put(rec.response)
		if err != nil {
			return err
		}
	}
	*s.pos.at(idx) = p
	*s.usage.at(idx) = usage
	*s.pay.at(idx) = off
	*s.payLen.at(idx) = uint32(len(rec.response))
	*s.status.at(idx) = int32(clampStatus(rec.status))
	*s.flags.at(idx) = (s.flags.get(idx) & flagBigID) | flags
	return nil
}

// result builds a delivery for idx. When payload is nil it is read back from
// the spool. The returned slice is always a fresh copy: payload may alias the
// shard's reusable line buffer.
func (s *stripe) result(idx int, payload []byte, correction, success bool, sp *spool) Result {
	if payload == nil && s.pay.get(idx) >= 0 {
		if b, err := sp.get(s.pay.get(idx), int(s.payLen.get(idx))); err == nil {
			payload = b
		}
	}
	var resp []byte
	if len(payload) > 0 {
		resp = append([]byte(nil), payload...)
	}
	return Result{
		CustomID:   string(s.idAt(idx)),
		Response:   resp,
		Usage:      s.usage.get(idx),
		StatusCode: int64(s.status.get(idx)),
		Success:    success,
		Correction: correction,
	}
}

func clampStatus(v int64) int64 {
	if v < -2147483648 {
		return -2147483648
	}
	if v > 2147483647 {
		return 2147483647
	}
	return v
}
