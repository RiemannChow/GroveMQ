package scheduler

import "time"

type Lease struct {
	Address string
	GPU     int
	Until   time.Time
}

// usage combines synchronous RPC reservations with the local coordinator's
// live leases. Caller holds mu. Expired entries never count against capacity.
func (s *Scheduler) usage(addr string) Stats {
	st := s.stats[addr]
	now := time.Now()
	for _, l := range s.leases {
		if l.Address == addr && l.Until.After(now) {
			st.Active++
			st.GPUInUse += l.GPU
			st.Jobs++
		}
	}
	return st
}
func (s *Scheduler) Usage(addr string) Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.usage(addr)
}

// CommitLease serializes admission with RPC reservation. A failed checkpoint
// leaves the old lease intact. limit is nil on recovery, renewal and release.
// persist must not call back into this scheduler.
func (s *Scheduler) CommitLease(id string, next Lease, limit *Offer, persist func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit != nil {
		st := s.usage(next.Address)
		if !s.reachable(*limit) || st.Active >= limit.Capacity || limit.GPU-st.GPUInUse < next.GPU {
			return ErrUnavailable
		}
	}
	if err := persist(); err != nil {
		return err
	}
	if timer := s.timers[id]; timer != nil {
		timer.Stop()
		delete(s.timers, id)
	}
	delete(s.leases, id)
	if next.Address != "" && next.Until.After(time.Now()) {
		if s.leases == nil {
			s.leases = make(map[string]Lease)
			s.timers = make(map[string]*time.Timer)
		}
		s.leases[id] = next
		s.timers[id] = time.AfterFunc(time.Until(next.Until), func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.leases[id] == next && !next.Until.After(time.Now()) {
				delete(s.leases, id)
				delete(s.timers, id)
				s.dispatch()
			}
		})
	}
	s.dispatch()
	return nil
}
func (s *Scheduler) snapshot() map[string]Stats {
	out := make(map[string]Stats)
	for id := range s.stats {
		out[id] = s.usage(id)
	}
	for _, l := range s.leases {
		out[l.Address] = s.usage(l.Address)
	}
	return out
}
