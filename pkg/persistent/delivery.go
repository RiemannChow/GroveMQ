package persistent

import (
	"errors"
	"time"
)

func (sm *SessionManager) trace(id, stage, client, detail string) {
	if id != "" && sm.config.Trace != nil {
		sm.config.Trace(id, stage, client, detail)
	}
}

var ErrBacklogFull = errors.New("outbound message queue full")

func (sm *SessionManager) ceilingLocked(ps *PersistentSession) int {
	limit := sm.config.MaxInflightMessages
	if ps.receiveMaximum != 0 {
		limit = min(limit, ps.receiveMaximum)
	}
	return int(limit)
}

// HasPendingReplay reports whether old packets still await retransmission.
func (ps *PersistentSession) HasPendingReplay() bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return len(ps.pendingReplay) != 0
}

// Schedule appends a reliable publication behind any pending messages and
// fills the available window. A nil publication only pumps the existing queue.
// The callback must be a non-blocking mailbox send and must not re-enter ps.
// Serialize selection, identifier allocation and enqueue so concurrent
// publishers cannot overtake a queued message as a slot opens.
func (sm *SessionManager) Schedule(ps *PersistentSession, incoming *QueuedMessage, send func(InflightMessage) bool) error {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if !ps.Connected || sm.GetSession(ps.ClientID) != ps {
		return errors.New("outbound session is no longer connected")
	}
	if incoming != nil {
		if err := sm.enqueueLocked(ps, incoming, false); err != nil {
			return err
		}
	}
	for len(ps.MessageQueue) > 0 {
		head := ps.MessageQueue[0]
		if head.ExpiryTime == nil || time.Now().Before(*head.ExpiryTime) {
			m := head.outbound()
			if m.QoS > 0 {
				if len(ps.pendingReplay) != 0 || len(ps.InflightQoS1)+len(ps.InflightQoS2) >= sm.windowLocked(ps) {
					return nil
				}
				id, err := ps.nextIDLocked()
				if err != nil {
					return err
				}
				m.PacketID = id
			}
			change := sessionChange{Op: "pop"}
			if m.QoS > 0 {
				change = sessionChange{Op: "move", ID: m.PacketID}
			}
			if err := sm.appendChange(ps, change); err != nil {
				return err
			}
			if !send(m) {
				if m.QoS > 0 {
					sm.slowLocked(ps, time.Now())
				}
				// A full mailbox did not consume the head. Roll back the
				// proposed move by checkpointing the unchanged queue.
				if sm.journal != nil && !ps.CleanSession {
					return sm.saveSessionLocked(ps)
				}
				return nil
			}
			if m.QoS > 0 {
				ps.trackLocked(&m)
				sm.trace(m.TraceID, "awaiting_ack", ps.ClientID, "")
			}
		} else if err := sm.appendChange(ps, sessionChange{Op: "pop"}); err != nil {
			return err
		}
		ps.popHead()
	}
	ps.MessageQueue = nil
	return nil
}
