package persistent

import (
	"errors"
	"time"
)

var ErrBacklogFull = errors.New("outbound message queue full")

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
		if uint64(len(ps.MessageQueue)) >= sm.config.MaxOfflineMessages {
			return ErrBacklogFull
		}
		incoming.Timestamp = time.Now()
		if d := sm.config.MessageExpiryInterval; d > 0 {
			expiry := incoming.Timestamp.Add(d)
			incoming.ExpiryTime = &expiry
		}
		ps.MessageQueue = append(ps.MessageQueue, incoming)
		ps.dirty = true
	}
	for len(ps.MessageQueue) > 0 {
		head := ps.MessageQueue[0]
		if head.ExpiryTime == nil || time.Now().Before(*head.ExpiryTime) {
			m := InflightMessage{
				Topic: head.Topic, Payload: head.Payload, QoS: head.QoS, Retain: head.Retain,
				UserProperties: head.UserProperties, ResponseTopic: head.ResponseTopic,
				CorrelationData: head.CorrelationData, ContentType: head.ContentType,
			}
			if m.QoS > 0 {
				if len(ps.InflightQoS1)+len(ps.InflightQoS2) >= int(sm.config.MaxInflightMessages) {
					return nil
				}
				id, err := ps.nextIDLocked()
				if err != nil {
					return err
				}
				m.PacketID = id
			}
			if !send(m) {
				return nil
			}
			if m.QoS > 0 {
				ps.trackLocked(&m)
			}
		}
		ps.MessageQueue[0] = nil
		ps.MessageQueue = ps.MessageQueue[1:]
		ps.dirty = true
	}
	ps.MessageQueue = nil
	return nil
}
