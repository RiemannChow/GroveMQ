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

// Package persistent provides offline message management for MQTT clients
package persistent

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// OfflineMessageManager manages offline messages for disconnected MQTT clients
type OfflineMessageManager struct {
	sessionManager *SessionManager

	// Message delivery tracking
	deliveryCallbacks map[string]MessageDeliveryCallback

	mu sync.RWMutex
}

// MessageDeliveryCallback is called when delivering messages to a reconnected client
type MessageDeliveryCallback func(clientID, topic string, payload []byte, qos byte, retain bool) error

// NewOfflineMessageManager creates a new offline message manager
func NewOfflineMessageManager(sessionManager *SessionManager) *OfflineMessageManager {
	return &OfflineMessageManager{
		sessionManager:    sessionManager,
		deliveryCallbacks: make(map[string]MessageDeliveryCallback),
	}
}

// SetDeliveryCallback sets the callback function for message delivery
func (omm *OfflineMessageManager) SetDeliveryCallback(clientID string, callback MessageDeliveryCallback) {
	omm.mu.Lock()
	defer omm.mu.Unlock()

	omm.deliveryCallbacks[clientID] = callback
}

// RemoveDeliveryCallback removes the callback function for a client
func (omm *OfflineMessageManager) RemoveDeliveryCallback(clientID string) {
	omm.mu.Lock()
	defer omm.mu.Unlock()

	delete(omm.deliveryCallbacks, clientID)
}

// DeliverOfflineMessages delivers all queued messages to a reconnected client
func (omm *OfflineMessageManager) DeliverOfflineMessages(clientID string) error {
	omm.mu.RLock()
	callback, exists := omm.deliveryCallbacks[clientID]
	omm.mu.RUnlock()

	if !exists {
		return fmt.Errorf("no delivery callback registered for client %s", clientID)
	}

	// Get session
	value, exists := omm.sessionManager.activeSessions.Load(clientID)
	if !exists {
		return fmt.Errorf("session not found for client %s", clientID)
	}

	session := value.(*PersistentSession)
	// Serialize drains without holding the session state lock across callbacks.
	// The broker callback allocates packet IDs and records outbound state.
	session.replayMu.Lock()
	defer session.replayMu.Unlock()
	session.mu.Lock()
	defer session.mu.Unlock()
	for len(session.MessageQueue) > 0 {
		if !session.Connected {
			return fmt.Errorf("client %s is not connected", clientID)
		}
		msg := session.MessageQueue[0]
		if msg.ExpiryTime == nil || time.Now().Before(*msg.ExpiryTime) {
			err := func() error {
				session.mu.Unlock()
				defer session.mu.Lock()
				return callback(clientID, msg.Topic, msg.Payload, msg.QoS, msg.Retain)
			}()
			if err != nil {
				return err
			}
		}
		// Expiry cleanup may have removed this message during delivery.
		if len(session.MessageQueue) > 0 && session.MessageQueue[0] == msg {
			if err := omm.sessionManager.appendChange(session, sessionChange{Op: "pop"}); err != nil {
				return err
			}
			session.popHead()
		}
	}
	session.MessageQueue = nil
	if !session.CleanSession {
		return omm.sessionManager.saveSessionLocked(session)
	}
	return nil
}

// QueueMessageForOfflineClients queues a message for all matching offline clients
func (omm *OfflineMessageManager) QueueMessageForOfflineClients(topic string, payload []byte, qos byte, retain bool, matcher TopicMatcher) error {
	return omm.QueuePublicationForOfflineClients(QueuedMessage{Topic: topic, Payload: payload, QoS: qos, Retain: retain}, matcher)
}

// QueuePublicationForOfflineClients snapshots the grant and appends the whole
// MQTT publication while holding the same lock as session resumption.
func (omm *OfflineMessageManager) QueuePublicationForOfflineClients(pub QueuedMessage, matcher TopicMatcher) error {
	return omm.QueueUnaccepted(pub, matcher, nil)
}

// QueueUnaccepted shares a forward's accepted set with the online path. The
// caller owns the set and serializes attempts for the same publication.
func (omm *OfflineMessageManager) QueueUnaccepted(pub QueuedMessage, matcher TopicMatcher, accepted map[string]bool) error {
	var queueErr error
	sm := omm.sessionManager
	sm.activeSessions.Range(func(_, value any) bool {
		ps := value.(*PersistentSession)
		ps.mu.Lock()
		defer ps.mu.Unlock()
		if accepted[ps.ClientID] || ps.Connected || ps.CleanSession || ps.expired(time.Now()) || sm.GetSession(ps.ClientID) != ps {
			return true
		}
		matched := false
		var grant byte
		for filter, qos := range ps.Subscriptions {
			if !strings.HasPrefix(filter, "$share/") && matcher.Matches(pub.Topic, filter) {
				matched = true
				grant = max(grant, qos)
			}
		}
		if matched {
			copy := pub
			copy.QoS = min(pub.QoS, grant)
			if err := sm.enqueueLocked(ps, &copy, true); err != nil {
				queueErr = errors.Join(queueErr, fmt.Errorf("queue for %s: %w", ps.ClientID, err))
			} else if accepted != nil {
				accepted[ps.ClientID] = true
			}
		}
		return true
	})
	return queueErr
}

// GetOfflineMessageStats returns statistics about offline messages
func (omm *OfflineMessageManager) GetOfflineMessageStats() map[string]OfflineStats {
	stats := make(map[string]OfflineStats)

	omm.sessionManager.activeSessions.Range(func(key, value any) bool {
		clientID := key.(string)
		session := value.(*PersistentSession)
		session.mu.RLock()

		if !session.Connected && !session.CleanSession {
			var totalBytes uint64
			var expiredCount int

			now := time.Now()
			for _, msg := range session.MessageQueue {
				totalBytes += uint64(len(msg.Payload))
				if msg.ExpiryTime != nil && now.After(*msg.ExpiryTime) {
					expiredCount++
				}
			}

			stats[clientID] = OfflineStats{
				MessageCount:  len(session.MessageQueue),
				TotalBytes:    totalBytes,
				ExpiredCount:  expiredCount,
				OldestMessage: getOldestMessageTime(session.MessageQueue),
				LastActivity:  session.LastActivity,
			}
		}

		session.mu.RUnlock()
		return true
	})

	return stats
}

// OfflineStats contains statistics about offline messages for a client
type OfflineStats struct {
	MessageCount  int        `json:"message_count"`
	TotalBytes    uint64     `json:"total_bytes"`
	ExpiredCount  int        `json:"expired_count"`
	OldestMessage *time.Time `json:"oldest_message,omitempty"`
	LastActivity  time.Time  `json:"last_activity"`
}

// TopicMatcher interface for topic matching logic
type TopicMatcher interface {
	Matches(publishTopic, subscriptionTopic string) bool
}

// BasicTopicMatcher provides basic MQTT topic matching
type BasicTopicMatcher struct{}

// Matches implements basic MQTT topic wildcard matching
func (btm *BasicTopicMatcher) Matches(publishTopic, subscriptionTopic string) bool {
	// Use the same topic matching logic as in retainer
	return topicMatches(publishTopic, subscriptionTopic)
}

// Helper function to find oldest message timestamp
func getOldestMessageTime(messages []*QueuedMessage) *time.Time {
	if len(messages) == 0 {
		return nil
	}

	oldest := messages[0].Timestamp
	for _, msg := range messages[1:] {
		if msg.Timestamp.Before(oldest) {
			oldest = msg.Timestamp
		}
	}

	return &oldest
}

// topicMatches checks if a topic matches a filter using MQTT wildcard rules
// This is the same implementation as in the retainer package
func topicMatches(topic, filter string) bool {
	// Implementation details omitted for brevity
	// This would use the same logic as in pkg/storage/messages/memory_backend.go
	return basicTopicMatch(topic, filter)
}

// basicTopicMatch implements MQTT topic-filter matching supporting the '#'
// (multi-level) and '+' (single-level) wildcards. It is used when deciding
// whether a message published to topic should be queued for an offline client
// whose subscription is filter.
func basicTopicMatch(topic, filter string) bool {
	if topic == filter {
		return true
	}

	if filter == "#" {
		return true
	}

	tLevels := strings.Split(topic, "/")
	fLevels := strings.Split(filter, "/")

	// A '#' must be the last level and matches the rest of the topic.
	if len(fLevels) > 0 && fLevels[len(fLevels)-1] == "#" {
		// Match everything up to (but not including) the '#' level.
		for i := 0; i < len(fLevels)-1; i++ {
			if i >= len(tLevels) {
				return false
			}
			if fLevels[i] != "+" && fLevels[i] != tLevels[i] {
				return false
			}
		}
		return true
	}

	if len(tLevels) != len(fLevels) {
		return false
	}

	for i := 0; i < len(fLevels); i++ {
		if fLevels[i] == "+" {
			continue
		}
		if fLevels[i] != tLevels[i] {
			return false
		}
	}
	return true
}
