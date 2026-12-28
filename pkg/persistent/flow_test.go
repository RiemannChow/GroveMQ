package persistent

import (
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/storage"
	"testing"
	"time"
)

func TestFeedbackIsolationAndRecovery(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Adaptive = true
	sm := NewSessionManager(storage.NewMemStore(), cfg)
	defer sm.Close()
	ps, _, err := sm.OpenSessionWithLimit("slow", true, 0, 8)
	require.NoError(t, err)
	_, _, err = sm.OpenSessionWithLimit("other", true, 0, 8)
	require.NoError(t, err)
	send := func(InflightMessage) bool { return true }
	require.NoError(t, sm.Schedule(ps, &QueuedMessage{QoS: 1, Topic: "a"}, send))
	ps.mu.Lock()
	ps.InflightQoS1[1].Timestamp = time.Now().Add(-2 * time.Second)
	ps.mu.Unlock()
	require.NoError(t, sm.RemoveInflight("slow", 1, 1))
	f, _ := sm.FlowFor("slow")
	require.Equal(t, 4, f.Window)
	other, _ := sm.FlowFor("other")
	require.Equal(t, 8, other.Window)
	for i := 0; i < 5; i++ {
		require.NoError(t, sm.Schedule(ps, &QueuedMessage{QoS: 2, Topic: "b"}, send))
	}
	f, _ = sm.FlowFor("slow")
	require.Equal(t, 4, f.Inflight)
	require.Equal(t, 1, f.Queued)
	ps.mu.Lock()
	now := ps.flow.reduced
	sm.slowLocked(ps, now)
	require.Equal(t, 4, sm.windowLocked(ps))
	for i := 1; i <= 5; i++ {
		sm.slowLocked(ps, now.Add(time.Duration(i)*time.Second))
	}
	require.Equal(t, 1, sm.windowLocked(ps))
	now = now.Add(8 * time.Second)
	for i := 0; i < 100; i++ {
		now = now.Add(100 * time.Millisecond)
		sm.ackLocked(ps, now.Add(-time.Millisecond), now)
	}
	require.Equal(t, 8, sm.windowLocked(ps))
	ps.mu.Unlock()
}

func TestFullMailboxKeepsMessage(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		cfg := DefaultConfig()
		cfg.Adaptive = enabled
		sm := NewSessionManager(storage.NewMemStore(), cfg)
		defer sm.Close()
		ps, _, err := sm.OpenSessionWithLimit("full", true, 0, 6)
		require.NoError(t, err)
		require.NoError(t, sm.Schedule(ps, &QueuedMessage{QoS: 1, Topic: "a"}, func(InflightMessage) bool { return false }))
		f, _ := sm.FlowFor("full")
		require.Equal(t, 1, f.Queued)
		require.Zero(t, f.Inflight)
		want := 6
		if enabled {
			want = 3
		}
		require.Equal(t, want, f.Window)
	}
}
