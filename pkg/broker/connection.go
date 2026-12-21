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

package broker

import (
	"context"
	"log"
	"net"
	"sync"
	"time"

	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/persistent"
	"github.com/turtacn/grovemq/pkg/session"
	"github.com/turtacn/grovemq/pkg/topic"
)

// clientConn owns a single write deadline shared by control packets and
// session delivery. In particular WebSocket permits just one writer at a time.
type clientConn struct {
	net.Conn
	writeMu sync.Mutex
	timeout time.Duration
	done    chan struct{}
}

func (c *clientConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.timeout > 0 {
		if err := c.Conn.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
			return 0, err
		}
		defer c.Conn.SetWriteDeadline(time.Time{})
	}
	return c.Conn.Write(p)
}

func (b *Broker) claimClient(ctx context.Context, id string, conn *clientConn) bool {
	for {
		previous, loaded := b.owners.LoadOrStore(id, conn)
		if !loaded {
			return true
		}
		old := previous.(*clientConn)
		_ = old.Close()
		select {
		case <-old.done:
		case <-ctx.Done():
			return false
		}
	}
}

func (b *Broker) releaseClient(id string, conn *clientConn) {
	b.owners.CompareAndDelete(id, conn)
	close(conn.done)
}

func (b *Broker) finishConnection(ctx context.Context, id string, mailbox *actor.Mailbox, graceful bool) {
	if mailbox != nil {
		b.offlineMessageMgr.RemoveDeliveryCallback(id)
		b.routesMu.Lock()
		for _, filter := range b.topics.RemoveAllSubscriptions(mailbox) {
			b.withdrawIfEmpty(filter)
		}
		b.routesMu.Unlock()
		b.sessions.Delete(id)
		b.mu.Lock()
		delete(b.topicAliasManagers, id)
		b.mu.Unlock()
	}
	if err := b.persistentSessionMgr.DisconnectSession(id, graceful); err != nil {
		log.Printf("Disconnecting %s: %v", id, err)
	}
	if mailbox != nil {
		reason := "connection closed"
		if graceful {
			reason = "client sent DISCONNECT"
		}
		b.fireClientDisconnected(ctx, id, reason)
		b.removeConnection(id)
	}
}

func (b *Broker) schedule(ps *persistent.PersistentSession, mb *actor.Mailbox, incoming *persistent.QueuedMessage) error {
	return b.persistentSessionMgr.Schedule(ps, incoming, func(m persistent.InflightMessage) bool {
		return mb.SendNoWait(session.Publish{
			PacketID: m.PacketID, Topic: m.Topic, Payload: m.Payload, QoS: m.QoS, Retain: m.Retain,
			UserProperties: m.UserProperties, ResponseTopic: m.ResponseTopic,
			CorrelationData: m.CorrelationData, ContentType: m.ContentType,
		})
	})
}

func (b *Broker) drainPending(ps *persistent.PersistentSession, mb *actor.Mailbox) {
	if ps.HasPendingReplay() {
		b.persistentSessionMgr.ResumeInflight(ps)
	}
	if ps.HasQueuedMessages() {
		if err := b.schedule(ps, mb, nil); err != nil {
			log.Printf("Pending delivery for %s: %v", ps.ClientID, err)
		}
	}
}

// Keep the first/last membership transition ordered with the node route.
// Re-subscribing an existing mailbox does not add another member.
func (b *Broker) subscribe(filter, id string, mb *actor.Mailbox, qos byte) {
	b.routesMu.Lock()
	defer b.routesMu.Unlock()
	first := b.cluster != nil && !b.topics.HasFilter(filter)
	b.topics.Subscribe(filter, id, mb, qos)
	if first {
		b.cluster.RegisterRoute(filter, b.nodeID)
	}
}

func (b *Broker) unsubscribe(filter string, mb *actor.Mailbox) {
	b.routesMu.Lock()
	defer b.routesMu.Unlock()
	b.topics.Unsubscribe(filter, mb)
	b.withdrawIfEmpty(filter)
}

// Restore only ordinary subscriptions. A shared member must be connected
// to participate in the group's selection.
func (b *Broker) restoreOfflineRoutes() {
	b.routesMu.Lock()
	defer b.routesMu.Unlock()
	b.persistentSessionMgr.SetExpiryCallback(b.recheckRoutes)
	filters := make(map[string]struct{})
	b.persistentSessionMgr.ForEachSession(func(ps *persistent.PersistentSession) {
		if !ps.Connected && !ps.CleanSession {
			for filter := range ps.Subscriptions {
				if !topic.IsSharedFilter(filter) {
					filters[filter] = struct{}{}
				}
			}
		}
	})
	for filter := range filters {
		b.cluster.RegisterRoute(filter, b.nodeID)
	}
}

func (b *Broker) recheckRoutes(filters map[string]struct{}) {
	b.routesMu.Lock()
	defer b.routesMu.Unlock()
	for filter := range filters {
		b.withdrawIfEmpty(filter)
	}
}

// Caller holds routesMu.
func (b *Broker) withdrawIfEmpty(filter string) {
	if b.cluster != nil && !b.topics.HasFilter(filter) &&
		(topic.IsSharedFilter(filter) || !b.persistentSessionMgr.HasDurableFilter(filter)) {
		b.cluster.UnregisterRoute(filter, b.nodeID)
	}
}
