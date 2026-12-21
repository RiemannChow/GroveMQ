package cluster

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "github.com/turtacn/grovemq/pkg/proto/cluster"
)

func TestForwardRetriesLostACKAndPreservesOrder(t *testing.T) {
	var attempts atomic.Int32
	var mu sync.Mutex
	var deliveries []string
	dst := NewManager("dest", "", func(_ string, b []byte, _ byte) {
		mu.Lock()
		deliveries = append(deliveries, string(b))
		mu.Unlock()
	})
	srv := NewServer("dest", dst)
	src, _ := setupTestManager(t, &mockClusterServer{ForwardPublishFunc: func(ctx context.Context, req *pb.PublishForward) (*pb.ForwardAck, error) {
		switch attempts.Add(1) {
		case 1:
			return &pb.ForwardAck{Success: false, MessageId: req.MessageId}, nil
		case 2:
			return &pb.ForwardAck{Success: true, MessageId: "wrong"}, nil
		case 3:
			if _, err := srv.ForwardPublish(ctx, req); err != nil {
				return nil, err
			}
			return nil, errors.New("ACK lost")
		default:
			return srv.ForwardPublish(ctx, req)
		}
	}})
	src.AddPeer(context.Background(), "dest", "bufnet")
	src.AddRemoteRoute("work", "dest")
	for _, v := range []string{"first", "second"} {
		_, err := src.RouteChecked(Publication{Topic: "work", Payload: []byte(v), QoS: 1})
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return src.PendingForwards() == 0 }, 6*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(5), attempts.Load())
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"first", "second"}, deliveries)
}

func TestForwardOutboxRestartBeforePeerJoins(t *testing.T) {
	dir := t.TempDir()
	before := NewManager("node-1", "", nil)
	require.NoError(t, before.OpenForwardStore(dir))
	before.AddRemoteRoute("work", "z")
	_, err := before.RouteChecked(Publication{Topic: "work", Payload: []byte("a"), QoS: 2, ResponseTopic: "response"})
	require.NoError(t, err)
	require.Equal(t, 1, before.PendingForwards())
	require.NoError(t, before.CloseForwarding())

	got := make(chan *pb.PublishForward, 2)
	after, _ := setupTestManager(t, &mockClusterServer{ForwardPublishFunc: func(_ context.Context, req *pb.PublishForward) (*pb.ForwardAck, error) {
		got <- req
		return &pb.ForwardAck{Success: true, MessageId: req.MessageId}, nil
	}})
	require.NoError(t, after.OpenForwardStore(dir))
	after.AddPeer(context.Background(), "z", "bufnet")
	req := collectForwards(t, got, 1)[0]
	require.NotEmpty(t, req.MessageId)
	require.Equal(t, "response", req.ResponseTopic)
	require.Equal(t, []byte("a"), req.Payload)
	require.Eventually(t, func() bool { return after.PendingForwards() == 0 }, time.Second, time.Millisecond)
	require.NoError(t, after.CloseForwarding())
	empty := NewManager("node-1", "", nil)
	require.NoError(t, empty.OpenForwardStore(dir))
	defer empty.CloseForwarding()
	require.Zero(t, empty.PendingForwards())
}

func TestDestinationPersistsOnlySuccessfulReceipts(t *testing.T) {
	dir := t.TempDir()
	var calls atomic.Int32
	req := &pb.PublishForward{MessageId: "id", Topic: "jobs", Qos: 1}
	for i := 0; i < 2; i++ {
		m := NewManager("dst", "", nil)
		require.NoError(t, m.OpenForwardStore(dir))
		m.AcceptPublication = func(_ Publication, _ map[string]bool) error {
			if calls.Add(1) == 1 {
				return errors.New("backlog full")
			}
			return nil
		}
		server := NewServer("dst", m)
		if i == 0 {
			_, err := server.ForwardPublish(context.Background(), req)
			require.Error(t, err)
		}
		var wg sync.WaitGroup
		for range 10 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ack, err := server.ForwardPublish(context.Background(), req)
				if err != nil || !ack.GetSuccess() || ack.MessageId != req.MessageId {
					t.Errorf("ACK %v err %v", ack, err)
				}
			}()
		}
		wg.Wait()
		require.NoError(t, m.CloseForwarding())
	}
	require.Equal(t, int32(2), calls.Load())
}

func TestRelayWaitsForDestinationAck(t *testing.T) {
	relay, _ := setupTestManager(t, &mockClusterServer{ForwardPublishFunc: func(ctx context.Context, req *pb.PublishForward) (*pb.ForwardAck, error) {
		if req.MessageId != "stable" || req.FromNode != "orig" {
			return nil, errors.New("changed identity")
		}
		return &pb.ForwardAck{Success: true, MessageId: req.MessageId}, nil
	}})
	server := NewServer("relay", relay)
	req := &pb.PublishForward{MessageId: "stable", Topic: "x", Qos: 1, ToNode: "dst", FromNode: "orig"}
	_, err := server.ForwardPublish(context.Background(), req)
	require.Error(t, err)
	relay.AddPeer(context.Background(), "dst", "bufnet")
	ack, err := server.ForwardPublish(context.Background(), req)
	require.NoError(t, err)
	require.True(t, ack.Success)
	require.Equal(t, req.MessageId, ack.MessageId)
}

func TestFullOutboxRejectsReliablePublish(t *testing.T) {
	m := NewManager("src", "", nil)
	defer m.CloseForwarding()
	m.AddRemoteRoute("jobs", "dst")
	m.outbox.count = maxForwards
	_, err := m.RouteChecked(Publication{Topic: "jobs", QoS: 1})
	require.Error(t, err)
}

func TestPartialReceiptSurvivesReceiverRestart(t *testing.T) {
	dir := t.TempDir()
	req := &pb.PublishForward{MessageId: "partial", Topic: "work", Qos: 1}
	for attempt := range 3 {
		m := NewManager("dst", "", nil)
		require.NoError(t, m.OpenForwardStore(dir))
		m.AcceptPublication = func(pub Publication, _ map[string]bool) error {
			p := pub.Progress
			switch attempt {
			case 0:
				p.Accepted["a"] = true
				p.Shared["group/work"] = "a"
				p.Processed = true
				return errors.New("b full")
			case 1:
				require.True(t, p.Accepted["a"])
				require.False(t, p.Accepted["b"])
				require.Equal(t, "a", p.Shared["group/work"])
				require.True(t, p.Processed)
			default:
				t.Fatal("completed forward ran again")
			}
			return nil
		}
		ack, err := NewServer("dst", m).ForwardPublish(context.Background(), req)
		if attempt == 0 {
			require.ErrorContains(t, err, "b full")
		} else {
			require.NoError(t, err)
			require.True(t, ack.Success)
			require.Empty(t, m.outbox.partial)
		}
		require.NoError(t, m.CloseForwarding())
	}
}
