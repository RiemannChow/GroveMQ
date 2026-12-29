// Copyright 2023 The grovemq Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package persistent provides persistent session management for MQTT clients
// with support for offline message queuing, will messages, and QoS acknowledgments.
package persistent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/turtacn/grovemq/pkg/metrics"
	"github.com/turtacn/grovemq/pkg/storage"
)

// PersistentSession represents a durable MQTT client session that survives
// disconnections when CleanSession=false
type PersistentSession struct {
	// OwnerNode distinguishes local sessions from replicated checkpoints.
	OwnerNode string `json:"owner_node,omitempty"`
	// Basic session information
	ClientID       string        `json:"client_id"`
	CleanSession   bool          `json:"clean_session"`
	Connected      bool          `json:"connected"`
	CreatedAt      time.Time     `json:"created_at"`
	LastActivity   time.Time     `json:"last_activity"`
	ExpiryInterval time.Duration `json:"expiry_interval"`

	// Subscriptions: topic -> QoS
	Subscriptions map[string]byte `json:"subscriptions"`

	// Packet ID management
	PacketIDCounter uint16 `json:"packet_id_counter"`

	// Inflight messages waiting for acknowledgment
	InflightQoS1 map[uint16]*InflightMessage `json:"inflight_qos1"`
	InflightQoS2 map[uint16]*InflightMessage `json:"inflight_qos2"`

	// The inbound and outbound QoS 2 packet ID spaces are independent.
	InboundQoS2 map[uint16]bool `json:"inbound_qos2,omitempty"`

	// Offline message queue
	MessageQueue []*QueuedMessage `json:"message_queue"`

	// Will message configuration
	WillMessage *WillMessage `json:"will_message,omitempty"`

	// Synchronization
	mu       sync.RWMutex `json:"-"`
	replayMu sync.Mutex
	// These belong to the current network connection, never to a checkpoint.
	redeliveryMu   sync.Mutex
	receiveMaximum uint16
	flow           feedback
	pendingReplay  map[uint16]bool

	// dirty indicates the session has unsaved changes (offline queue, inflight,
	// etc.) that the periodic flush routine should persist. It is not serialized.
	dirty bool `json:"-"`
}

// InflightMessage represents a message waiting for acknowledgment
type InflightMessage struct {
	TraceID         string            `json:"trace_id,omitempty"`
	PacketID        uint16            `json:"packet_id"`
	Topic           string            `json:"topic"`
	Payload         []byte            `json:"payload"`
	QoS             byte              `json:"qos"`
	Retain          bool              `json:"retain"`
	Timestamp       time.Time         `json:"timestamp"`
	RetryCount      int               `json:"retry_count"`
	Headers         map[string]string `json:"headers,omitempty"`
	UserProperties  map[string][]byte `json:"user_properties,omitempty"`
	ResponseTopic   string            `json:"response_topic,omitempty"`
	CorrelationData []byte            `json:"correlation_data,omitempty"`
	ContentType     string            `json:"content_type,omitempty"`
	// PubrelSent is set once the broker has sent PUBREL for a QoS 2 message
	// (after the client's PUBREC). It lets the retry path resend PUBREL rather
	// than the full PUBLISH on subsequent retries.
	PubrelSent bool `json:"pubrel_sent"`
}

// QueuedMessage represents an offline message waiting to be delivered
type QueuedMessage struct {
	TraceID         string            `json:"trace_id,omitempty"`
	UserProperties  map[string][]byte `json:"user_properties,omitempty"`
	ResponseTopic   string            `json:"response_topic,omitempty"`
	CorrelationData []byte            `json:"correlation_data,omitempty"`
	ContentType     string            `json:"content_type,omitempty"`
	Topic           string            `json:"topic"`
	Payload         []byte            `json:"payload"`
	QoS             byte              `json:"qos"`
	Retain          bool              `json:"retain"`
	Timestamp       time.Time         `json:"timestamp"`
	ExpiryTime      *time.Time        `json:"expiry_time,omitempty"`
	Headers         map[string]string `json:"headers,omitempty"`
}

// WillMessage represents the last will and testament message
type WillMessage struct {
	Topic         string        `json:"topic"`
	Payload       []byte        `json:"payload"`
	QoS           byte          `json:"qos"`
	Retain        bool          `json:"retain"`
	DelayInterval time.Duration `json:"delay_interval"`
}

// Config defines configuration for persistent session management
type Config struct {
	Adaptive bool                                   `json:"adaptive"`
	Trace    func(id, stage, client, detail string) `json:"-"`
	// Local node for routing recovered subscriptions. Empty for standalone brokers.
	NodeID string `json:"-"`
	// Maximum number of messages to queue for offline clients
	MaxOfflineMessages uint64 `json:"max_offline_messages"`

	// Maximum time to keep messages in offline queue
	MessageExpiryInterval time.Duration `json:"message_expiry_interval"`

	// Default session expiry interval when not specified by client
	DefaultSessionExpiry time.Duration `json:"default_session_expiry"`

	// Interval for retrying unacknowledged QoS 1/2 messages
	RetryInterval time.Duration `json:"retry_interval"`

	// Maximum number of retry attempts for QoS 1/2 messages
	MaxRetryAttempts int `json:"max_retry_attempts"`

	// Cleanup interval for expired sessions and messages
	CleanupInterval time.Duration `json:"cleanup_interval"`

	// Maximum number of inflight messages per session
	MaxInflightMessages uint16 `json:"max_inflight_messages"`
}

// DefaultConfig returns a default configuration for persistent sessions
func DefaultConfig() *Config {
	return &Config{
		MaxOfflineMessages:    10000,
		MessageExpiryInterval: 24 * time.Hour,
		DefaultSessionExpiry:  24 * time.Hour,
		RetryInterval:         30 * time.Second,
		MaxRetryAttempts:      3,
		CleanupInterval:       5 * time.Minute,
		MaxInflightMessages:   100,
	}
}

// SessionManager manages persistent sessions for MQTT clients
type SessionManager struct {
	journal     storage.SessionJournal
	recoveryErr error
	store       storage.Store
	config      *Config

	// Connected sessions and offline sessions eligible for queueing.
	activeSessions sync.Map // map[string]*PersistentSession

	// Will message management
	willManager *WillMessageManager

	// Run route cleanup only after releasing the manager and session locks.
	onExpired func(map[string]struct{})

	// Cleanup and retry management
	cleanupTicker *time.Ticker
	retryTicker   *time.Ticker
	flushTicker   *time.Ticker
	stopCleanup   chan struct{}
	stopRetry     chan struct{}
	stopFlush     chan struct{}
	closed        bool

	// retryCallback is invoked to redeliver an unacknowledged QoS 1/2 message to
	// its subscriber. It is injected by the broker (which owns the session
	// mailboxes) and may be nil if no broker is wired up.
	retryCallback func(string, InflightMessage) error
	retryMu       sync.RWMutex

	mu sync.RWMutex
}

// SetRetryCallback configures the function used to redeliver inflight messages.
// It must be set before the retry routine begins delivering (the broker sets it
// immediately after NewSessionManager).
func (sm *SessionManager) SetRetryCallback(cb func(clientID, topic string, payload []byte, qos byte, retain bool, packetID uint16) error) {
	if cb == nil {
		sm.SetInflightRetryCallback(nil)
		return
	}
	sm.SetInflightRetryCallback(func(id string, msg InflightMessage) error {
		return cb(id, msg.Topic, msg.Payload, msg.QoS, msg.Retain, msg.PacketID)
	})
}

// SetInflightRetryCallback provides the handshake phase and MQTT properties
// along with the original identifier for outbound retransmissions.
func (sm *SessionManager) SetInflightRetryCallback(cb func(string, InflightMessage) error) {
	sm.retryMu.Lock()
	defer sm.retryMu.Unlock()
	sm.retryCallback = cb
}

// NewSessionManager creates a new persistent session manager
func NewSessionManager(store storage.Store, config *Config) *SessionManager {
	if config == nil {
		config = DefaultConfig()
	}

	sm := &SessionManager{
		store:       store,
		config:      config,
		stopCleanup: make(chan struct{}),
		stopRetry:   make(chan struct{}),
		stopFlush:   make(chan struct{}),
	}

	// Initialize will message manager with a placeholder publisher
	// The actual publisher will be set by the broker
	sm.willManager = NewWillMessageManager(nil)

	sm.journal, _ = store.(storage.SessionJournal)
	if wrapper, ok := store.(interface{ SessionJournal() storage.SessionJournal }); ok {
		sm.journal = wrapper.SessionJournal()
	}
	if err := sm.restoreOfflineSessions(); err != nil {
		sm.recoveryErr = err
		return sm
	}

	// Start background routines
	sm.startCleanupRoutine()
	sm.startRetryRoutine()
	sm.startFlushRoutine()

	return sm
}

// SetWillMessagePublisher sets the publisher for will messages
func (sm *SessionManager) SetWillMessagePublisher(publisher WillMessagePublisher) {
	sm.willManager.publisher = publisher
}

// Rebuild the offline subscription index before the first publish. A live
// connection from the previous process cannot still be connected locally.
func (sm *SessionManager) restoreOfflineSessions() error {
	store, ok := sm.store.(interface {
		ForEach(func(string, []byte) error) error
	})
	if !ok {
		return nil
	}
	now := time.Now()
	var sessions []*PersistentSession
	err := store.ForEach(func(key string, raw []byte) error {
		if !strings.HasPrefix(key, "session:") {
			return nil
		}
		var ps PersistentSession
		if err := json.Unmarshal(raw, &ps); err != nil || key != "session:"+ps.ClientID {
			return fmt.Errorf("invalid stored session %q", key)
		}
		if sm.config.NodeID != "" && ps.OwnerNode != "" && ps.OwnerNode != sm.config.NodeID {
			// A replica can still be claimed by an explicit client reconnect.
			return nil
		}
		if !ps.CleanSession && !ps.expired(now) {
			sessions = append(sessions, &ps)
		}
		return nil
	})
	if err != nil {
		return err
	}
	// End the enumeration's bbolt read transaction before opening a new one.
	for _, ps := range sessions {
		if err := sm.replay(ps); err != nil {
			return fmt.Errorf("replay session %q: %w", ps.ClientID, err)
		}
		if ps.Connected {
			ps.Connected = false
			ps.LastActivity = now
			ps.WillMessage = nil
			ps.dirty = true
		}
	}
	for _, ps := range sessions {
		sm.activeSessions.Store(ps.ClientID, ps)
	}
	return nil
}

func (ps *PersistentSession) expired(now time.Time) bool {
	return !ps.Connected && now.Sub(ps.LastActivity) >= ps.ExpiryInterval
}

// CreateOrResumeSession preserves the MQTT 3 clean-session API.
func (sm *SessionManager) CreateOrResumeSession(clientID string, cleanSession bool, expiry time.Duration) (*PersistentSession, error) {
	if cleanSession {
		expiry = 0
	} else if expiry == 0 {
		expiry = sm.config.DefaultSessionExpiry
	}
	ps, _, err := sm.OpenSession(clientID, cleanSession, expiry)
	return ps, err
}

// OpenSession returns Session Present from the operation selecting the session.
// Clean Start discards old state. Expiry controls the next disconnect.
func (sm *SessionManager) OpenSession(clientID string, cleanStart bool, expiry time.Duration) (*PersistentSession, bool, error) {
	return sm.OpenSessionWithLimit(clientID, cleanStart, expiry, 0)
}

// OpenSessionWithLimit applies the peer's Receive Maximum to this connection
// only. Zero means that no lower limit was negotiated.
func (sm *SessionManager) OpenSessionWithLimit(clientID string, cleanStart bool, expiry time.Duration, receiveMaximum uint16) (*PersistentSession, bool, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()
	if sm.recoveryErr != nil {
		return nil, false, sm.recoveryErr
	}
	now := time.Now()
	ps := sm.GetSession(clientID)
	if ps == nil && !cleanStart {
		var err error
		ps, err = sm.loadSession(clientID)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return nil, false, err
		}
	}
	if ps != nil {
		ps.mu.Lock()
		// Keep the old state locked through replacement so a concurrent
		// flush cannot overwrite the new session with the old snapshot.
		defer ps.mu.Unlock()
		if !cleanStart && !ps.CleanSession && !ps.expired(now) {
			if sm.journal != nil {
				// Resumption starts a new expiry interval. Persist it even if
				// the next operation only appends a delta.
				if expiry == 0 {
					if err := sm.deleteSession(clientID); err != nil {
						return nil, false, err
					}
				} else {
					oldOwner := ps.OwnerNode
					ps.OwnerNode = sm.config.NodeID
					oldTime, oldExpiry, oldConnected := ps.LastActivity, ps.ExpiryInterval, ps.Connected
					ps.LastActivity, ps.ExpiryInterval, ps.Connected = now, expiry, true
					if err := sm.saveSessionLocked(ps); err != nil {
						ps.OwnerNode = oldOwner
						ps.LastActivity, ps.ExpiryInterval, ps.Connected = oldTime, oldExpiry, oldConnected
						return nil, false, err
					}
				}
			}
			ps.Connected = true
			ps.OwnerNode = sm.config.NodeID
			ps.receiveMaximum = receiveMaximum
			ps.flow = feedback{}
			ps.pendingReplay = make(map[uint16]bool, len(ps.InflightQoS1)+len(ps.InflightQoS2))
			ps.LastActivity = now
			// Leave time for the new mailbox to attach and replay outstanding
			// packets before the periodic retry worker considers them.
			for _, entries := range []map[uint16]*InflightMessage{ps.InflightQoS1, ps.InflightQoS2} {
				for _, m := range entries {
					ps.pendingReplay[m.PacketID] = true
					m.Timestamp = now
					m.RetryCount = 0
				}
			}
			ps.ExpiryInterval = expiry
			ps.CleanSession = expiry == 0
			if ps.Subscriptions == nil {
				ps.Subscriptions = make(map[string]byte)
			}
			sm.activeSessions.Store(clientID, ps)
			return ps, true, nil
		}
	}
	if ps != nil && expiry == 0 {
		if err := sm.deleteSession(clientID); err != nil && !errors.Is(err, storage.ErrNotFound) {
			return nil, false, err
		}
	}
	ps = &PersistentSession{
		OwnerNode: sm.config.NodeID,
		ClientID:  clientID, CleanSession: expiry == 0, Connected: true, receiveMaximum: receiveMaximum,
		CreatedAt: now, LastActivity: now, ExpiryInterval: expiry,
	}
	// Clean clients often stay idle. Allocate maps under the session lock on
	// first subscribe or QoS delivery. Preserve the durable snapshot format.
	if !ps.CleanSession {
		ps.Subscriptions = make(map[string]byte)
		ps.InflightQoS1 = make(map[uint16]*InflightMessage)
		ps.InflightQoS2 = make(map[uint16]*InflightMessage)
		if err := sm.saveSession(ps); err != nil {
			return nil, false, err
		}
	}
	sm.activeSessions.Store(clientID, ps)
	return ps, false, nil
}

// SubscriptionsSnapshot returns a stable copy for connection restore and admin reads.
func (ps *PersistentSession) SubscriptionsSnapshot() map[string]byte {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	if ps.Subscriptions == nil {
		return map[string]byte{}
	}
	return maps.Clone(ps.Subscriptions)
}

func (ps *PersistentSession) SubscriptionCount() int {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return len(ps.Subscriptions)
}

func (ps *PersistentSession) HasQueuedMessages() bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return len(ps.MessageQueue) > 0
}

// HasInboundQoS2 is checked before invoking publish hooks. A client has
// one packet reader, including during connection takeover.
func (ps *PersistentSession) HasInboundQoS2(id uint16) bool {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	return ps.InboundQoS2[id]
}

// SetInboundQoS2 persists the receiver handshake before PUBREC or PUBCOMP.
func (sm *SessionManager) SetInboundQoS2(ps *PersistentSession, id uint16, pending bool) error {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	if ps.InboundQoS2[id] == pending {
		return nil
	}
	if pending {
		if ps.InboundQoS2 == nil {
			ps.InboundQoS2 = make(map[uint16]bool)
		}
		ps.InboundQoS2[id] = true
	} else {
		delete(ps.InboundQoS2, id)
	}
	if !ps.CleanSession {
		return sm.saveSessionLocked(ps)
	}
	return nil
}

// DisconnectSession marks a session as disconnected and handles will message
func (sm *SessionManager) DisconnectSession(clientID string, graceful bool) error {
	value, exists := sm.activeSessions.Load(clientID)
	if !exists {
		return fmt.Errorf("session not found for client %s", clientID)
	}
	session := value.(*PersistentSession)

	session.mu.Lock()
	session.Connected = false
	session.LastActivity = time.Now()
	will := session.WillMessage
	session.WillMessage = nil
	var err error
	if session.CleanSession {
		sm.activeSessions.CompareAndDelete(clientID, session)
		err = sm.deleteSession(clientID)
	} else {
		err = sm.saveSessionLocked(session)
	}
	session.mu.Unlock()

	// A will can route back into this session or scan offline subscriptions.
	if graceful {
		sm.willManager.CancelWillMessage(clientID)
	} else if will != nil {
		err = errors.Join(err, sm.willManager.PublishWillMessage(context.Background(), will, clientID))
	}
	return err
}

// GetSession returns the active session for clientID, or nil if there is none.
func (sm *SessionManager) GetSession(clientID string) *PersistentSession {
	if v, ok := sm.activeSessions.Load(clientID); ok {
		return v.(*PersistentSession)
	}
	return nil
}

// HasDurableFilter includes a disconnecting session whose mailbox has
// already been removed but whose persistent state is still being saved.
func (sm *SessionManager) HasDurableFilter(filter string) bool {
	now := time.Now()
	found := false
	sm.activeSessions.Range(func(_, v any) bool {
		ps := v.(*PersistentSession)
		ps.mu.RLock()
		_, subscribed := ps.Subscriptions[filter]
		found = subscribed && !ps.CleanSession && !ps.expired(now) && sm.GetSession(ps.ClientID) == ps
		ps.mu.RUnlock()
		return !found
	})
	return found
}

// SetExpiryCallback reports filters that may have lost their last session.
func (sm *SessionManager) SetExpiryCallback(fn func(map[string]struct{})) {
	sm.mu.Lock()
	sm.onExpired = fn
	sm.mu.Unlock()
}

// ForEachSession invokes a read-only callback under each session read lock.
// The callback must not re-enter session methods.
func (sm *SessionManager) ForEachSession(fn func(*PersistentSession)) {
	sm.activeSessions.Range(func(_, v interface{}) bool {
		if ps, ok := v.(*PersistentSession); ok {
			ps.mu.RLock()
			fn(ps)
			ps.mu.RUnlock()
		}
		return true
	})
}

// AddSubscription adds a subscription to the session
func (sm *SessionManager) AddSubscription(clientID, topic string, qos byte) error {
	value, exists := sm.activeSessions.Load(clientID)
	if !exists {
		return fmt.Errorf("session not found for client %s", clientID)
	}
	session := value.(*PersistentSession)

	session.mu.Lock()
	defer session.mu.Unlock()

	if session.Subscriptions == nil {
		session.Subscriptions = make(map[string]byte)
	}
	session.Subscriptions[topic] = qos
	session.LastActivity = time.Now()

	// Save to storage if persistent session (session.mu is held by this function).
	if !session.CleanSession {
		if err := sm.saveSessionLocked(session); err != nil {
			log.Printf("[ERROR] Failed to save subscription for %s: %v", clientID, err)
		}
	}

	log.Printf("[INFO] Added subscription for client %s: topic=%s, qos=%d", clientID, topic, qos)
	return nil
}

// RemoveSubscription removes a subscription from the session
func (sm *SessionManager) RemoveSubscription(clientID, topic string) error {
	value, exists := sm.activeSessions.Load(clientID)
	if !exists {
		return fmt.Errorf("session not found for client %s", clientID)
	}
	session := value.(*PersistentSession)

	session.mu.Lock()
	defer session.mu.Unlock()

	delete(session.Subscriptions, topic)
	session.LastActivity = time.Now()

	// Save to storage if persistent session (session.mu is held by this function).
	if !session.CleanSession {
		if err := sm.saveSessionLocked(session); err != nil {
			log.Printf("[ERROR] Failed to save unsubscription for %s: %v", clientID, err)
		}
	}

	log.Printf("[INFO] Removed subscription for client %s: topic=%s", clientID, topic)
	return nil
}

// SetWillMessage sets the will message for a session
func (sm *SessionManager) SetWillMessage(clientID, topic string, payload []byte, qos byte, retain bool, delayInterval time.Duration) error {
	value, exists := sm.activeSessions.Load(clientID)
	if !exists {
		return fmt.Errorf("session not found for client %s", clientID)
	}
	session := value.(*PersistentSession)

	session.mu.Lock()
	defer session.mu.Unlock()

	session.WillMessage = &WillMessage{
		Topic:         topic,
		Payload:       payload,
		QoS:           qos,
		Retain:        retain,
		DelayInterval: delayInterval,
	}

	log.Printf("[INFO] Set will message for client %s: topic=%s", clientID, topic)
	return nil
}

// QueueMessage queues a message for offline delivery
func (sm *SessionManager) QueueMessage(clientID, topic string, payload []byte, qos byte, retain bool) error {
	value, exists := sm.activeSessions.Load(clientID)
	if !exists {
		return fmt.Errorf("session not found for client %s", clientID)
	}
	session := value.(*PersistentSession)

	session.mu.Lock()
	defer session.mu.Unlock()

	// Don't queue messages for connected clients
	if session.Connected {
		return nil
	}

	// Don't queue messages for clean sessions
	if session.CleanSession {
		return nil
	}

	return sm.enqueueLocked(session, &QueuedMessage{Topic: topic, Payload: payload, QoS: qos, Retain: retain}, true)
}

func (sm *SessionManager) enqueueLocked(ps *PersistentSession, msg *QueuedMessage, offline bool) error {
	full := uint64(len(ps.MessageQueue)) >= sm.config.MaxOfflineMessages
	if full && (!offline || len(ps.MessageQueue) == 0) {
		return ErrBacklogFull
	}
	msg.Timestamp = time.Now()
	if d := sm.config.MessageExpiryInterval; d > 0 {
		expiry := msg.Timestamp.Add(d)
		msg.ExpiryTime = &expiry
	}
	if err := sm.appendChange(ps, sessionChange{Op: "enqueue", Queued: msg, ReplaceOldest: full}); err != nil {
		return err
	}
	if full {
		sm.trace(ps.MessageQueue[0].TraceID, "dropped", ps.ClientID, "offline queue overflow")
		ps.popHead()
	}
	if sm.journal != nil && !ps.CleanSession {
		sm.trace(msg.TraceID, "wal_written", ps.ClientID, "")
	}
	if offline {
		sm.trace(msg.TraceID, "offline_queued", ps.ClientID, "")
	} else {
		sm.trace(msg.TraceID, "queued", ps.ClientID, "")
	}
	ps.MessageQueue = append(ps.MessageQueue, msg)
	ps.dirty = true
	return nil
}

// NextPacketID generates the next packet ID for QoS 1/2 messages
func (sm *SessionManager) NextPacketID(clientID string) (uint16, error) {
	value, exists := sm.activeSessions.Load(clientID)
	if !exists {
		return 0, fmt.Errorf("session not found for client %s", clientID)
	}
	session := value.(*PersistentSession)

	session.mu.Lock()
	defer session.mu.Unlock()

	return session.nextIDLocked()
}

func (session *PersistentSession) nextIDLocked() (uint16, error) {
	// Skip packet identifiers still in use in either outbound QoS flow.
	for range 65535 {
		session.PacketIDCounter++
		if session.PacketIDCounter == 0 {
			session.PacketIDCounter = 1
		}
		id := session.PacketIDCounter
		if session.InflightQoS1[id] == nil && session.InflightQoS2[id] == nil {
			return id, nil
		}
	}
	return 0, fmt.Errorf("no available packet identifier for %s", session.ClientID)
}

// StoreOutboundInflight records a QoS 1/2 message that has been handed to a
// subscriber's session for delivery, so it can be retransmitted until the
// client acknowledges it. It enforces MaxInflightMessages per session; if the
// limit is reached it returns an error and the caller should treat the message
// as dropped (not delivered).
func (sm *SessionManager) StoreOutboundInflight(clientID string, msg *InflightMessage) error {
	value, exists := sm.activeSessions.Load(clientID)
	if !exists {
		return fmt.Errorf("session not found for client %s", clientID)
	}
	session := value.(*PersistentSession)

	session.mu.Lock()
	defer session.mu.Unlock()

	if limit := sm.windowLocked(session); len(session.pendingReplay) > 0 || len(session.InflightQoS1)+len(session.InflightQoS2) >= limit {
		return fmt.Errorf("max inflight messages (%d) exceeded for client %s", limit, clientID)
	}

	if err := sm.appendChange(session, sessionChange{Op: "track", Inflight: msg}); err != nil {
		return err
	}
	session.trackLocked(msg)
	return nil
}

func (session *PersistentSession) trackLocked(msg *InflightMessage) {
	msg.Timestamp = time.Now()
	if msg.QoS == 2 {
		if session.InflightQoS2 == nil {
			session.InflightQoS2 = make(map[uint16]*InflightMessage)
		}
		session.InflightQoS2[msg.PacketID] = msg
	} else {
		if session.InflightQoS1 == nil {
			session.InflightQoS1 = make(map[uint16]*InflightMessage)
		}
		session.InflightQoS1[msg.PacketID] = msg
	}
	session.dirty = true
}

// RemoveInflight removes a QoS 1/2 inflight message once the client has
// acknowledged it (PUBACK for QoS 1, PUBCOMP for QoS 2). PUBREC is handled
// separately via MarkInflightPubrelSent. It is safe to call for unknown packet
// IDs (duplicate/out-of-order acks are tolerated).
func (sm *SessionManager) RemoveInflight(clientID string, packetID uint16, qos byte) error {
	value, exists := sm.activeSessions.Load(clientID)
	if !exists {
		return nil
	}
	session := value.(*PersistentSession)

	session.mu.Lock()
	defer session.mu.Unlock()

	if qos != 1 && qos != 2 {
		return errors.New("invalid inflight qos")
	}
	if (qos == 1 && session.InflightQoS1[packetID] == nil) || (qos == 2 && session.InflightQoS2[packetID] == nil) {
		return nil
	}
	if err := sm.appendChange(session, sessionChange{Op: "ack", ID: packetID, QoS: qos}); err != nil {
		return err
	}
	if sm.config.Adaptive && !session.pendingReplay[packetID] {
		m := session.InflightQoS1[packetID]
		if qos == 2 {
			m = session.InflightQoS2[packetID]
		}
		if m.RetryCount == 0 {
			sm.ackLocked(session, m.Timestamp, time.Now())
		}
	}
	delete(session.pendingReplay, packetID)
	if qos == 2 {
		sm.trace(session.InflightQoS2[packetID].TraceID, "qos2_finished", clientID, "")
		delete(session.InflightQoS2, packetID)
	} else {
		sm.trace(session.InflightQoS1[packetID].TraceID, "puback", clientID, "")
		delete(session.InflightQoS1, packetID)
	}
	session.dirty = true
	return nil
}

// CountInflight returns the number of outstanding QoS 1/2 messages awaiting
// acknowledgement for a client. It is used primarily for testing/observability.
func (sm *SessionManager) CountInflight(clientID string) int {
	value, exists := sm.activeSessions.Load(clientID)
	if !exists {
		return 0
	}
	session := value.(*PersistentSession)
	session.mu.RLock()
	defer session.mu.RUnlock()
	return len(session.InflightQoS1) + len(session.InflightQoS2)
}

// MarkInflightPubrelSent records that the broker has sent PUBREL for a QoS 2
// inflight message (in response to the client's PUBREC). Subsequent retries
// resend PUBREL instead of the full PUBLISH.
func (sm *SessionManager) MarkInflightPubrelSent(clientID string, packetID uint16) error {
	value, exists := sm.activeSessions.Load(clientID)
	if !exists {
		return nil
	}
	session := value.(*PersistentSession)

	session.mu.Lock()
	defer session.mu.Unlock()

	if msg, ok := session.InflightQoS2[packetID]; ok {
		if !msg.PubrelSent {
			if err := sm.appendChange(session, sessionChange{Op: "pubrel", ID: packetID}); err != nil {
				return err
			}
			msg.RetryCount = 0
		}
		sm.trace(msg.TraceID, "pubrec", clientID, "")
		msg.PubrelSent = true
		msg.Timestamp = time.Now()
		session.dirty = true
	}
	return nil
}

// Close shuts down the session manager
func (sm *SessionManager) Close() error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Check if already closed
	if sm.closed {
		return nil
	}
	sm.closed = true

	if sm.cleanupTicker != nil {
		sm.cleanupTicker.Stop()
		close(sm.stopCleanup)
	}
	if sm.retryTicker != nil {
		sm.retryTicker.Stop()
		close(sm.stopRetry)
	}
	if sm.flushTicker != nil {
		sm.flushTicker.Stop()
		close(sm.stopFlush)
	}

	// Close will message manager
	if sm.willManager != nil {
		sm.willManager.Close()
	}

	// Save all active sessions
	sm.activeSessions.Range(func(_, value any) bool {
		session := value.(*PersistentSession)
		if !session.CleanSession {
			if err := sm.saveSession(session); err != nil {
				log.Printf("[ERROR] Failed to save session %s during shutdown: %v", session.ClientID, err)
			}
		}
		return true
	})

	return nil
}

// Private helper methods

// saveSession persists a session. It takes the session's read lock itself so
// that it is safe to call from code paths that do not already hold the lock
// (e.g. Close or CreateOrResumeSession). Callers that already hold session.mu
// must use saveSessionLocked instead, since sync.RWMutex is not reentrant.
func (sm *SessionManager) saveSession(session *PersistentSession) error {
	session.mu.RLock()
	defer session.mu.RUnlock()
	return sm.saveSessionLocked(session)
}

// saveSessionLocked persists a session whose lock is already held by the
// caller. Marshaling a session touches its maps and slices, so it must never
// run concurrently with a writer; holding the lock here is what keeps startup
// and shutdown saves from racing with subscription and queue updates.
func (sm *SessionManager) saveSessionLocked(session *PersistentSession) error {
	key := fmt.Sprintf("session:%s", session.ClientID)
	data, err := json.Marshal(session)
	if err != nil {
		return fmt.Errorf("failed to marshal session: %w", err)
	}
	return sm.store.Set(key, data)
}

func (sm *SessionManager) loadSession(clientID string) (*PersistentSession, error) {
	key := fmt.Sprintf("session:%s", clientID)
	data, err := sm.store.Get(key)
	if err != nil {
		return nil, err
	}

	var session PersistentSession
	raw, ok := data.([]byte)
	if !ok {
		return nil, fmt.Errorf("invalid session value for %s", clientID)
	}
	if err := json.Unmarshal(raw, &session); err != nil {
		return nil, fmt.Errorf("failed to unmarshal session: %w", err)
	}

	if err := sm.replay(&session); err != nil {
		return nil, err
	}
	return &session, nil
}

func (sm *SessionManager) deleteSession(clientID string) error {
	key := fmt.Sprintf("session:%s", clientID)
	return sm.store.Delete(key)
}

func (sm *SessionManager) startCleanupRoutine() {
	sm.cleanupTicker = time.NewTicker(sm.config.CleanupInterval)

	go func() {
		for {
			select {
			case <-sm.cleanupTicker.C:
				sm.cleanupExpiredSessions()
			case <-sm.stopCleanup:
				return
			}
		}
	}()

	log.Printf("[INFO] Started session cleanup routine with interval: %v", sm.config.CleanupInterval)
}

func (sm *SessionManager) startRetryRoutine() {
	sm.retryTicker = time.NewTicker(sm.config.RetryInterval)

	go func() {
		for {
			select {
			case <-sm.retryTicker.C:
				sm.retryInflightMessages()
			case <-sm.stopRetry:
				return
			}
		}
	}()

	log.Printf("[INFO] Started message retry routine with interval: %v", sm.config.RetryInterval)
}

// Checkpoint committed journal entries once per interval. Each durable
// queue or handshake transition has already been logged synchronously.
const flushInterval = 1 * time.Second

// startFlushRoutine periodically persists sessions that have been marked dirty
// (by QueueMessage and the inflight bookkeeping) instead of re-marshaling the
// entire session on every change. This is what eliminates the O(n^2) offline
// queue persistence cost under heavy offline load.
func (sm *SessionManager) startFlushRoutine() {
	sm.flushTicker = time.NewTicker(flushInterval)

	go func() {
		for {
			select {
			case <-sm.flushTicker.C:
				sm.flushDirtySessions()
			case <-sm.stopFlush:
				return
			}
		}
	}()

	log.Printf("[INFO] Started session flush routine with interval: %v", flushInterval)
}

// Serialize writes with disconnect and handshake updates so an older snapshot
// cannot overwrite a later PUBREL or resurrect a discarded session.
func (sm *SessionManager) flushDirtySessions() {
	sm.activeSessions.Range(func(key, value any) bool {
		session := value.(*PersistentSession)
		// During a replay the head may already be in inflight but not
		// yet removed from the queue. Avoid persisting both copies.
		if !session.replayMu.TryLock() {
			return true
		}
		defer session.replayMu.Unlock()
		session.mu.Lock()
		defer session.mu.Unlock()
		if !session.dirty || session.CleanSession || sm.GetSession(key.(string)) != session {
			return true
		}
		if err := sm.saveSessionLocked(session); err != nil {
			log.Printf("Failed to flush session %s: %v", session.ClientID, err)
		} else {
			session.dirty = false
		}
		return true
	})
}

func (sm *SessionManager) cleanupExpiredSessions() {
	now := time.Now()

	// Take a snapshot of current sessions to avoid holding the write lock for long.
	snapshot := make([]*PersistentSession, 0)
	sm.activeSessions.Range(func(_, value any) bool {
		session := value.(*PersistentSession)
		snapshot = append(snapshot, session)
		return true
	})

	var expiredClients []string

	for _, session := range snapshot {
		session.mu.Lock()
		if sm.GetSession(session.ClientID) != session {
			session.mu.Unlock()
			continue
		}

		// Remove expired offline sessions after we finish scanning to minimize time holding the write lock.
		if !session.Connected && now.Sub(session.LastActivity) > session.ExpiryInterval {
			expiredClients = append(expiredClients, session.ClientID)
			session.mu.Unlock()
			continue
		}

		// Clean up expired messages in queue
		var validMessages []*QueuedMessage
		for _, msg := range session.MessageQueue {
			if msg.ExpiryTime == nil || now.Before(*msg.ExpiryTime) {
				validMessages = append(validMessages, msg)
			}
		}

		if len(validMessages) != len(session.MessageQueue) {
			session.MessageQueue = validMessages
			if !session.CleanSession {
				if err := sm.saveSessionLocked(session); err != nil {
					log.Printf("[ERROR] Failed to save session while cleaning up messages for %s: %v", session.ClientID, err)
				}
			}
			log.Printf("[INFO] Cleaned up expired messages for client %s", session.ClientID)
		}

		session.mu.Unlock()
	}

	if len(expiredClients) == 0 {
		return
	}

	// Remove expired sessions while holding the write lock to ensure map consistency.
	filters := make(map[string]struct{})
	sm.mu.Lock()
	for _, clientID := range expiredClients {
		value, exists := sm.activeSessions.Load(clientID)
		if !exists {
			continue
		}
		session := value.(*PersistentSession)

		session.mu.Lock()
		if !session.Connected && now.Sub(session.LastActivity) > session.ExpiryInterval {
			for filter := range session.Subscriptions {
				filters[filter] = struct{}{}
			}
			sm.activeSessions.Delete(clientID)
			sm.deleteSession(clientID)
			log.Printf("[INFO] Cleaned up expired session for client %s", clientID)
		}
		session.mu.Unlock()
	}
	onExpired := sm.onExpired
	sm.mu.Unlock()
	if onExpired != nil && len(filters) > 0 {
		onExpired(filters)
	}
}

func (sm *SessionManager) retryInflightMessages() {
	var total int
	sm.activeSessions.Range(func(_, value any) bool {
		total += sm.retrySession(value.(*PersistentSession), false)
		return true
	})
	metrics.InflightCount.Set(float64(total))
}

// ResumeInflight retransmits outstanding packets before draining the offline queue.
func (sm *SessionManager) ResumeInflight(ps *PersistentSession) {
	sm.retrySession(ps, true)
}

func (sm *SessionManager) retrySession(ps *PersistentSession, resume bool) int {
	// ACKs, writable notifications and the periodic worker may overlap.
	ps.redeliveryMu.Lock()
	defer ps.redeliveryMu.Unlock()
	sm.retryMu.RLock()
	cb := sm.retryCallback
	sm.retryMu.RUnlock()

	now := time.Now()
	ps.mu.RLock()
	total := len(ps.InflightQoS1) + len(ps.InflightQoS2)
	if total == 0 || cb == nil || !ps.Connected {
		ps.mu.RUnlock()
		return total
	}
	// Take value snapshots so the PUBREC handler can advance the handshake
	// without racing a callback. Payloads and properties are immutable.
	// A resumed session can have more old packets than this connection
	// permits. Count only the packets already replayed against its window.
	available := sm.windowLocked(ps) - (total - len(ps.pendingReplay))
	var due []InflightMessage
	last := ps.PacketIDCounter
	for _, entries := range []map[uint16]*InflightMessage{ps.InflightQoS1, ps.InflightQoS2} {
		for _, m := range entries {
			if ps.pendingReplay[m.PacketID] != resume {
				continue
			}
			if resume || (m.RetryCount < sm.config.MaxRetryAttempts && now.Sub(m.Timestamp) >= sm.config.RetryInterval) {
				due = append(due, *m)
			}
		}
	}
	ps.mu.RUnlock()

	// Packet identifiers are allocated sequentially, including wraparound.
	sort.Slice(due, func(i, j int) bool { return last-due[i].PacketID > last-due[j].PacketID })
	for _, msg := range due {
		if resume && available <= 0 && !msg.PubrelSent {
			continue
		}
		ps.mu.RLock()
		current := ps.InflightQoS1[msg.PacketID]
		if msg.QoS == 2 {
			current = ps.InflightQoS2[msg.PacketID]
		}
		valid := ps.Connected && current != nil && current.Timestamp == msg.Timestamp && current.PubrelSent == msg.PubrelSent
		ps.mu.RUnlock()
		if !valid || sm.GetSession(ps.ClientID) != ps {
			continue
		}
		if err := cb(ps.ClientID, msg); err != nil {
			log.Printf("Redelivery deferred for %s packet %d: %v", ps.ClientID, msg.PacketID, err)
			if resume {
				break // Retry this packet first when the mailbox becomes writable.
			}
			continue
		}
		sm.trace(msg.TraceID, "redelivered", ps.ClientID, "")
		ps.mu.Lock()
		if resume {
			available--
			delete(ps.pendingReplay, msg.PacketID)
		}
		// A concurrent PUBREC may already have advanced this transaction.
		if current.Timestamp == msg.Timestamp && current.PubrelSent == msg.PubrelSent {
			if !resume {
				sm.slowLocked(ps, now)
				current.RetryCount++
			}
			current.Timestamp = now
			ps.dirty = true
		}
		ps.mu.Unlock()
	}
	return total
}
