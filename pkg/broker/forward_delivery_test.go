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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/cluster"
	"github.com/turtacn/grovemq/pkg/persistent"
	pb "github.com/turtacn/grovemq/pkg/proto/cluster"
)

func newForwardReceiver(t *testing.T) (*Broker, *cluster.Server) {
	t.Helper()
	t.Setenv("GROVEMQ_DATA_DIR", "")
	m := cluster.NewManager("dst", "", nil)
	b := New("dst", m)
	t.Cleanup(func() { b.Close() })
	return b, cluster.NewServer("dst", m)
}

func TestForwardOnlineAndOffline(t *testing.T) {
	b, srv := newForwardReceiver(t)
	sm := b.persistentSessionMgr
	ps, err := sm.CreateOrResumeSession("offline", false, time.Hour)
	require.NoError(t, err)
	require.NoError(t, sm.AddSubscription("offline", "x", 1))
	require.NoError(t, sm.DisconnectSession("offline", true))
	// A second client on the same node keeps the live route to x.
	_, err = sm.CreateOrResumeSession("online", false, time.Hour)
	require.NoError(t, err)
	mb := actor.NewMailbox(10)
	b.subscribe("x", "online", mb, 1)
	ack, err := srv.ForwardPublish(context.Background(), &pb.PublishForward{Topic: "x", Qos: 1, Payload: []byte("remote"), MessageId: "p-1", FromNode: "src"})
	require.NoError(t, err)
	require.True(t, ack.Success)
	require.Equal(t, 1, len(mb.Chan()))
	require.True(t, ps.HasQueuedMessages())
}

func TestForwardRetrySkipsAcceptedClients(t *testing.T) {
	b, srv := newForwardReceiver(t)
	sm := b.persistentSessionMgr
	slow, err := sm.CreateOrResumeSession("slow", true, 0)
	require.NoError(t, err)
	// Fill the actual in-flight window and FIFO without acknowledging.
	cfg := persistent.DefaultConfig()
	blocked := actor.NewMailbox(int(cfg.MaxInflightMessages) + 1)
	b.subscribe("x", "slow", blocked, 1)
	for i := uint64(0); i < cfg.MaxOfflineMessages+uint64(cfg.MaxInflightMessages); i++ {
		require.NoError(t, b.schedule(slow, blocked, &persistent.QueuedMessage{Topic: "x", QoS: 1}))
	}
	require.Equal(t, int(cfg.MaxInflightMessages), sm.CountInflight("slow"))
	require.True(t, slow.HasQueuedMessages())
	_, err = sm.CreateOrResumeSession("fast", true, 0)
	require.NoError(t, err)
	fast := actor.NewMailbox(10)
	b.subscribe("x", "fast", fast, 1)
	// A shared group and an offline grant are part of the same attempt.
	var members []*actor.Mailbox
	for _, id := range []string{"one", "two"} {
		_, err = sm.CreateOrResumeSession(id, true, 0)
		require.NoError(t, err)
		member := actor.NewMailbox(10)
		members = append(members, member)
		b.subscribe("$share/group/x", id, member, 1)
	}
	offline, err := sm.CreateOrResumeSession("off", false, time.Hour)
	require.NoError(t, err)
	require.NoError(t, sm.AddSubscription("off", "x", 1))
	require.NoError(t, sm.DisconnectSession("off", true))
	req := &pb.PublishForward{Topic: "x", Payload: []byte("sample"), Qos: 1, MessageId: "same", FromNode: "src"}
	_, err = srv.ForwardPublish(context.Background(), req)
	require.ErrorIs(t, err, persistent.ErrBacklogFull)
	require.Len(t, fast.Chan(), 1)
	require.NoError(t, sm.RemoveInflight("fast", 1, 1))
	// Free one slot and retry the same forward.
	<-blocked.Chan()
	require.NoError(t, sm.RemoveInflight("slow", 1, 1))
	b.drainPending(slow, blocked)
	ack, err := srv.ForwardPublish(context.Background(), req)
	require.NoError(t, err)
	require.True(t, ack.Success)
	require.Len(t, fast.Chan(), 1)
	require.Zero(t, sm.CountInflight("fast"))
	require.Equal(t, 1, len(members[0].Chan())+len(members[1].Chan()))
	require.True(t, offline.HasQueuedMessages())
	var count int
	var last []byte
	sm.ForEachSession(func(ps *persistent.PersistentSession) {
		if ps.ClientID == "off" {
			count = len(ps.MessageQueue)
		}
		if ps.ClientID == "slow" && len(ps.MessageQueue) > 0 {
			last = ps.MessageQueue[len(ps.MessageQueue)-1].Payload
		}
	})
	require.Equal(t, 1, count)
	require.Equal(t, req.Payload, last)
}

func TestOfflineRouteSurvivesRestartUntilCleanStart(t *testing.T) {
	t.Setenv("GROVEMQ_DATA_DIR", t.TempDir())
	m := cluster.NewManager("dst", "", nil)
	b := New("dst", m)
	c, done := pipeClient(t, b, false)
	connectFrame(t, c, 's', 0, 30)
	sendFrame(t, c, []byte{0x82, 6, 0, 1, 0, 1, 'x', 1})
	wantFrame(t, c, 0x90)
	sendFrame(t, c, []byte{0xe0, 0})
	<-done
	require.Equal(t, []string{"dst"}, m.MatchRemoteSubscribers("x"))
	require.NoError(t, b.Close())

	m = cluster.NewManager("dst", "", nil)
	b = New("dst", m)
	t.Cleanup(func() { b.Close() })
	require.Equal(t, []string{"dst"}, m.MatchRemoteSubscribers("x"))
	server := cluster.NewServer("dst", m)
	req := &pb.PublishForward{
		MessageId: "offline", FromNode: "src", Topic: "x", Payload: []byte("A"), Qos: 2,
		ResponseTopic: "reply", CorrelationData: []byte{0, 1}, ContentType: "text/plain",
		UserProperties: map[string][]byte{"k": []byte("v")},
	}
	ack, err := server.ForwardPublish(context.Background(), req)
	require.NoError(t, err)
	require.True(t, ack.Success)
	var queue []*persistent.QueuedMessage
	b.persistentSessionMgr.ForEachSession(func(ps *persistent.PersistentSession) { queue = append(queue, ps.MessageQueue...) })
	require.Len(t, queue, 1)
	require.Equal(t, byte(1), queue[0].QoS)
	require.Equal(t, req.ResponseTopic, queue[0].ResponseTopic)
	require.Equal(t, req.CorrelationData, queue[0].CorrelationData)
	require.Equal(t, req.ContentType, queue[0].ContentType)
	require.Equal(t, req.UserProperties, queue[0].UserProperties)
	c, done = pipeClient(t, b, false)
	require.Equal(t, byte(1), connectFrame(t, c, 's', 0, 30))
	msg := wantFrame(t, c, 0x32)
	require.Equal(t, byte('A'), msg[len(msg)-1])
	sendFrame(t, c, []byte{0x40, 2, msg[5], msg[6]})
	sendFrame(t, c, []byte{0xe0, 0})
	<-done
	c, _ = pipeClient(t, b, false)
	require.Zero(t, connectFrame(t, c, 's', 2, 30))
	require.Empty(t, m.MatchRemoteSubscribers("x"))
}
