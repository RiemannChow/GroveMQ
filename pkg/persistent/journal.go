package persistent

import (
	"encoding/json"
	"errors"
	"fmt"
)

// The v1 journal records operations, not repeated copies of the entire queue.
// A move refers to the head already saved by an enqueue or checkpoint.
type sessionChange struct {
	Op            string           `json:"op"`
	ID            uint16           `json:"id,omitempty"`
	QoS           byte             `json:"qos,omitempty"`
	Queued        *QueuedMessage   `json:"queued,omitempty"`
	Inflight      *InflightMessage `json:"inflight,omitempty"`
	ReplaceOldest bool             `json:"replace_oldest,omitempty"`
}

// Caller owns the session lock. The write must succeed before delivery or ACK.
func (sm *SessionManager) appendChange(ps *PersistentSession, c sessionChange) error {
	if sm.journal == nil || ps.CleanSession {
		return nil
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return err
	}
	if err = sm.journal.AppendSessionLog("session:"+ps.ClientID, raw); err != nil {
		return fmt.Errorf("write %s to session journal: %w", c.Op, err)
	}
	return nil
}

func (sm *SessionManager) replay(ps *PersistentSession) error {
	if sm.journal == nil {
		return nil
	}
	return sm.journal.ReplaySessionLog("session:"+ps.ClientID, func(data []byte) error {
		var c sessionChange
		if err := json.Unmarshal(data, &c); err != nil {
			return err
		}
		ps.dirty = true
		switch c.Op {
		case "enqueue":
			if c.Queued == nil {
				return errors.New("missing queued publication")
			}
			if c.ReplaceOldest {
				if len(ps.MessageQueue) == 0 {
					return errors.New("empty overflow queue")
				}
				ps.popHead()
			}
			ps.MessageQueue = append(ps.MessageQueue, c.Queued)
		case "move", "pop":
			if len(ps.MessageQueue) == 0 {
				return errors.New("missing queue head")
			}
			if c.Op == "move" {
				m := ps.MessageQueue[0].outbound()
				if m.QoS == 0 || c.ID == 0 || ps.InflightQoS1[c.ID] != nil || ps.InflightQoS2[c.ID] != nil {
					return errors.New("invalid inflight transition")
				}
				m.PacketID = c.ID
				ps.PacketIDCounter = c.ID
				ps.trackLocked(&m)
			}
			ps.popHead()
		case "track":
			if c.Inflight == nil || c.Inflight.PacketID == 0 {
				return errors.New("invalid outbound message")
			}
			ps.PacketIDCounter = c.Inflight.PacketID
			ps.trackLocked(c.Inflight)
		case "ack":
			switch c.QoS {
			case 1:
				delete(ps.InflightQoS1, c.ID)
			case 2:
				delete(ps.InflightQoS2, c.ID)
			default:
				return errors.New("invalid acknowledgement")
			}
		case "pubrel":
			m := ps.InflightQoS2[c.ID]
			if m == nil {
				return errors.New("missing QoS 2 transaction")
			}
			m.PubrelSent = true
			m.RetryCount = 0
		default:
			return fmt.Errorf("unknown session operation %q", c.Op)
		}
		return nil
	})
}

func (ps *PersistentSession) popHead() {
	ps.MessageQueue[0] = nil
	ps.MessageQueue = ps.MessageQueue[1:]
	ps.dirty = true
}

func (q *QueuedMessage) outbound() InflightMessage {
	return InflightMessage{
		TraceID: q.TraceID, Topic: q.Topic, Payload: q.Payload, QoS: q.QoS, Retain: q.Retain,
		UserProperties: q.UserProperties, ResponseTopic: q.ResponseTopic,
		CorrelationData: q.CorrelationData, ContentType: q.ContentType,
	}
}

// RecoveryError reports startup failure before any listener may accept work.
func (sm *SessionManager) RecoveryError() error { return sm.recoveryErr }
