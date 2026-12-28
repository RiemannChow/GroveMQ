package persistent

import "time"

// Connection-local feedback. All accesses hold the session lock.
type feedback struct {
	window, fast int
	mean         time.Duration
	reduced      time.Time
}

func (sm *SessionManager) windowLocked(ps *PersistentSession) int {
	limit := sm.ceilingLocked(ps)
	if sm.config.Adaptive && ps.flow.window > 0 {
		return min(limit, ps.flow.window)
	}
	return limit
}

func (sm *SessionManager) slowLocked(ps *PersistentSession, now time.Time) {
	if !sm.config.Adaptive {
		return
	}
	f := &ps.flow
	f.fast = 0
	// Multiple ACKs or retransmissions from one burst count as one event.
	if now.Sub(f.reduced) < time.Second {
		return
	}
	f.reduced = now
	f.window = max(1, sm.windowLocked(ps)/2)
}

func (sm *SessionManager) ackLocked(ps *PersistentSession, sent, now time.Time) {
	sample := now.Sub(sent)
	if sent.IsZero() || sample < 0 {
		return
	}
	f := &ps.flow
	if f.mean == 0 {
		f.mean = sample
	} else {
		f.mean += (sample - f.mean) / 8
	}
	if f.mean >= time.Second {
		sm.slowLocked(ps, now)
		return
	}
	if f.mean > 250*time.Millisecond || now.Sub(f.reduced) < time.Second {
		f.fast = 0
		return
	}
	f.fast++
	if w := sm.windowLocked(ps); f.fast >= w {
		f.window = min(w+1, sm.ceilingLocked(ps))
		f.fast = 0
	}
}

type Flow struct {
	Adaptive bool  `json:"adaptive"`
	Ceiling  int   `json:"ceiling"`
	Window   int   `json:"window"`
	Inflight int   `json:"inflight"`
	Queued   int   `json:"queued"`
	AckMS    int64 `json:"ackMs"`
}

func (sm *SessionManager) FlowFor(client string) (Flow, bool) {
	ps := sm.GetSession(client)
	if ps == nil {
		return Flow{}, false
	}
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return Flow{sm.config.Adaptive, sm.ceilingLocked(ps), sm.windowLocked(ps), len(ps.InflightQoS1) + len(ps.InflightQoS2), len(ps.MessageQueue), ps.flow.mean.Milliseconds()}, ps.Connected
}
