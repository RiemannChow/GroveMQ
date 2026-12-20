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
	"encoding/binary"
	"testing"
	"time"

	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/cluster"
	"github.com/turtacn/grovemq/pkg/persistent"
	"github.com/turtacn/grovemq/pkg/retainer"
	"github.com/turtacn/grovemq/pkg/storage/messages"
)

func TestSingleSharedLocalDelivery(t *testing.T) {
	t.Setenv("GROVEMQ_DATA_DIR", "")
	m := cluster.NewManager("n", "", nil)
	b := New("n", m)
	t.Cleanup(func() { b.Close() })
	b.SetBalanceConfig("single", "round_robin")
	m.LoadTable().Update(m.LocalLoad())
	filter := "$share/g/x"
	s, _ := pipeClient(t, b, false)
	connectFrame(t, s, 's', 2, 30)
	pkt := append([]byte{0x82, byte(len(filter) + 5), 0, 1, 0, byte(len(filter))}, []byte(filter)...)
	sendFrame(t, s, append(pkt, 0))
	ack := wantFrame(t, s, 0x90)
	if ack[4] != 0 {
		t.Fatal("subscribe failed")
	}
	t.Logf("registered routes: %v", m.GetRemoteRoutes())
	p, _ := pipeClient(t, b, false)
	connectFrame(t, p, 'p', 2, 30)
	sendFrame(t, p, []byte{0x30, 4, 0, 1, 'x', 'J'})
	first := wantFrame(t, s, 0x30)
	if second, err := readFrame(s, 300*time.Millisecond); err == nil {
		t.Errorf("one publish got two deliveries: %q and %q", first, second)
	}
}

func TestNodeRouteUntilLastUnsubscribe(t *testing.T) {
	t.Setenv("GROVEMQ_DATA_DIR", "")
	m := cluster.NewManager("n", "", nil)
	b := New("n", m)
	t.Cleanup(func() { b.Close() })
	a, _ := pipeClient(t, b, false)
	connectFrame(t, a, 'a', 2, 30)
	subscribeX(t, a)
	c, done := pipeClient(t, b, false)
	connectFrame(t, c, 'b', 2, 30)
	subscribeX(t, c)
	t.Logf("before: local=%d, node routes=%v", len(b.topics.GetSubscribers("x")), m.MatchRemoteSubscribers("x"))
	sendFrame(t, a, []byte{0xa2, 5, 0, 2, 0, 1, 'x'})
	wantFrame(t, a, 0xb0)
	t.Logf("after: local=%d, node routes=%v", len(b.topics.GetSubscribers("x")), m.MatchRemoteSubscribers("x"))
	if len(m.MatchRemoteSubscribers("x")) != 1 {
		t.Error("lost node route")
	}
	sendFrame(t, c, []byte{0xe0, 0})
	<-done
	if len(m.MatchRemoteSubscribers("x")) != 0 {
		t.Error("stale route after last subscriber left")
	}
}

func TestRetainedReplayTracksPacketIDs(t *testing.T) {
	b := newPipeBroker(t)
	for _, topic := range []string{"x", "y"} {
		if err := b.retainer.StoreRetained(context.Background(), topic, []byte("state"), 1, "publisher"); err != nil {
			t.Fatal(err)
		}
	}
	c, _ := pipeClient(t, b, false)
	connectFrame(t, c, 's', 2, 30)
	sendFrame(t, c, []byte{0x82, 6, 0, 1, 0, 1, '#', 1})
	ack := wantFrame(t, c, 0x90)
	if ack[4] != 1 {
		t.Fatal("subscribe failed")
	}
	a := wantFrame(t, c, 0x33)
	d := wantFrame(t, c, 0x33)
	id1, id2 := binary.BigEndian.Uint16(a[5:]), binary.BigEndian.Uint16(d[5:])
	t.Logf("retained id=%d,%d inflight=%d", id1, id2, b.persistentSessionMgr.CountInflight("s"))
	if id1 == 0 || id2 == 0 || id1 == id2 || b.persistentSessionMgr.CountInflight("s") != 2 {
		t.Error("subscribe replay reused id before ack")
	}
}

func TestOfflineSubscriptionIndexAcrossRestart(t *testing.T) {
	t.Setenv("GROVEMQ_DATA_DIR", t.TempDir())
	b := New("restart", nil)
	sm := b.persistentSessionMgr
	if _, err := sm.CreateOrResumeSession("r", false, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := sm.AddSubscription("r", "x", 1); err != nil {
		t.Fatal(err)
	}
	if err := sm.DisconnectSession("r", true); err != nil {
		t.Fatal(err)
	}
	if err := b.offlineMessageMgr.QueueMessageForOfflineClients("x", []byte("before"), 1, false, &persistent.BasicTopicMatcher{}); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	after := New("restart", nil)
	defer after.Close()
	if err := after.offlineMessageMgr.QueueMessageForOfflineClients("x", []byte("after"), 1, false, &persistent.BasicTopicMatcher{}); err != nil {
		t.Fatal(err)
	}
	s, err := after.persistentSessionMgr.CreateOrResumeSession("r", false, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("subscriptions=%v queue length=%d", s.Subscriptions, len(s.MessageQueue))
	for _, v := range s.MessageQueue {
		t.Logf("queued %q", v.Payload)
	}
	if len(s.MessageQueue) != 2 || string(s.MessageQueue[0].Payload) != "before" || string(s.MessageQueue[1].Payload) != "after" {
		t.Error("expected both messages")
	}
}

func TestOfflineReplayWithInflightCallback(t *testing.T) {
	t.Setenv("GROVEMQ_DATA_DIR", "")
	b := New("offline", nil)
	sm := b.persistentSessionMgr
	if _, err := sm.CreateOrResumeSession("r", false, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := sm.AddSubscription("r", "x", 1); err != nil {
		t.Fatal(err)
	}
	if err := sm.DisconnectSession("r", true); err != nil {
		t.Fatal(err)
	}
	if err := b.offlineMessageMgr.QueueMessageForOfflineClients("x", []byte("one"), 1, false, &persistent.BasicTopicMatcher{}); err != nil {
		t.Fatal(err)
	}
	s, err := sm.CreateOrResumeSession("r", false, time.Hour)
	if err != nil || len(s.MessageQueue) != 1 {
		t.Fatal("setup failed")
	}
	mb := actor.NewMailbox(10)
	b.sessions.Set("r", mb)
	b.offlineMessageMgr.SetDeliveryCallback("r", b.deliverOfflineMessage)
	done := make(chan error, 1)
	go func() { done <- b.offlineMessageMgr.DeliverOfflineMessages("r") }()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
		defer b.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("offline replay blocked")
	}
	if len(mb.Chan()) != 1 || s.HasQueuedMessages() || sm.CountInflight("r") != 1 {
		t.Error("offline delivery must transfer the message to inflight exactly once")
	}
}

func TestFailedRetainDoesNotAcknowledgeSuccess(t *testing.T) {
	b := newPipeBroker(t)
	backend, err := messages.NewMemoryBackend(messages.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	cfg := retainer.DefaultConfig()
	cfg.MaxPayloadSize = 1
	b.retainer.Close()
	b.retainer = retainer.New(backend, cfg)
	pub, done := pipeClient(t, b, false)
	connectFrame(t, pub, 'p', 2, 30)
	sendFrame(t, pub, []byte{0x33, 7, 0, 1, 'x', 0, 7, 'a', 'b'})
	if reply, err := readFrame(pub, time.Second); err == nil {
		t.Fatalf("unexpected acknowledgement after storage error: %x", reply)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("MQTT 3.1.1 publisher did not disconnect on failed write")
	}
}

func TestOfflineReplayResumesWhenInflightSlotOpens(t *testing.T) {
	b := newPipeBroker(t)
	sm := b.persistentSessionMgr
	ps, err := sm.CreateOrResumeSession("s", false, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := sm.DisconnectSession("s", true); err != nil {
		t.Fatal(err)
	}
	limit := int(persistent.DefaultConfig().MaxInflightMessages)
	b.MailboxSize = limit + 1
	for i := 0; i <= limit; i++ {
		if err := sm.QueueMessage("s", "x", []byte{byte(i)}, 1, false); err != nil {
			t.Fatal(err)
		}
	}
	c, _ := pipeClient(t, b, false)
	if connectFrame(t, c, 's', 0, 30) != 1 {
		t.Fatal("missing stored session")
	}
	var firstID []byte
	for i := 0; i < limit; i++ {
		msg := wantFrame(t, c, 0x32)
		if msg[len(msg)-1] != byte(i) {
			t.Fatalf("out of order at %d: %x", i, msg)
		}
		if i == 0 {
			firstID = msg[5:7]
		}
	}
	if !ps.HasQueuedMessages() || sm.CountInflight("s") != limit {
		t.Fatal("the final message should wait in the offline queue")
	}
	sendFrame(t, c, []byte{0x40, 2, firstID[0], firstID[1]})
	last := wantFrame(t, c, 0x32)
	sendFrame(t, c, []byte{0xc0, 0})
	wantFrame(t, c, 0xd0)
	if last[len(last)-1] != byte(limit) || ps.HasQueuedMessages() || sm.CountInflight("s") != limit {
		t.Fatal("expected one acknowledgement to release exactly one queued message")
	}
}
