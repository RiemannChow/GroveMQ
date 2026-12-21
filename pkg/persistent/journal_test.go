package persistent

import (
	"errors"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/storage"
	"github.com/turtacn/grovemq/pkg/storage/bolt"
)

func TestSessionWALSurvivesProcessExit(t *testing.T) {
	if dir := os.Getenv("GROVEMQ_WAL_TEST_CHILD"); dir != "" {
		db, err := bolt.NewBoltStore(dir)
		require.NoError(t, err)
		cfg := DefaultConfig()
		cfg.MaxInflightMessages = 1
		sm := NewSessionManager(db, cfg)
		require.NoError(t, sm.RecoveryError())
		// Force recovery to rely on the log alone, even on slow CI machines.
		sm.flushTicker.Stop()
		_, err = sm.CreateOrResumeSession("offline", false, time.Hour)
		require.NoError(t, err)
		require.NoError(t, sm.AddSubscription("offline", "work", 1))
		require.NoError(t, sm.DisconnectSession("offline", true))
		omm := NewOfflineMessageManager(sm)
		require.NoError(t, omm.QueuePublicationForOfflineClients(QueuedMessage{Topic: "work", Payload: []byte("queued"), QoS: 2, ResponseTopic: "response", CorrelationData: []byte{1, 0, 2}}, &BasicTopicMatcher{}))
		ps, err := sm.CreateOrResumeSession("online", false, time.Hour)
		require.NoError(t, err)
		require.NoError(t, sm.SetInboundQoS2(ps, 7, true))
		send := func(InflightMessage) bool { return true }
		require.NoError(t, sm.Schedule(ps, &QueuedMessage{Topic: "completed", QoS: 1}, send))
		require.NoError(t, sm.RemoveInflight("online", 1, 1))
		require.NoError(t, sm.Schedule(ps, &QueuedMessage{Topic: "release", QoS: 2}, send))
		require.NoError(t, sm.MarkInflightPubrelSent("online", 2))
		require.NoError(t, sm.Schedule(ps, &QueuedMessage{Topic: "waiting", QoS: 1}, send))
		os.Exit(42) // no Close, deferred cleanup or periodic checkpoint
	}

	dir := t.TempDir()
	child := exec.Command(os.Args[0], "-test.run=^TestSessionWALSurvivesProcessExit$")
	child.Env = append(os.Environ(), "GROVEMQ_WAL_TEST_CHILD="+dir)
	out, err := child.CombinedOutput()
	var status *exec.ExitError
	require.ErrorAs(t, err, &status, "%s", out)
	require.Equal(t, 42, status.ExitCode(), "%s", out)
	db, err := bolt.NewBoltStore(dir)
	require.NoError(t, err)
	defer db.Close()
	key := "session:online"
	logCount := func() int {
		n := 0
		require.NoError(t, db.ReplaySessionLog(key, func([]byte) error { n++; return nil }))
		return n
	}
	require.Positive(t, logCount())
	require.Error(t, db.ApplySessionReplica(key, nil, true))
	for range 2 {
		sm := NewSessionManager(db, nil)
		require.NoError(t, sm.RecoveryError())
		ps := sm.GetSession("online")
		require.NotNil(t, ps)
		require.True(t, ps.HasInboundQoS2(7))
		require.Equal(t, 1, sm.CountInflight("online"))
		ps.mu.RLock()
		waiting := append([]*QueuedMessage(nil), ps.MessageQueue...)
		release := ps.InflightQoS2[2]
		ps.mu.RUnlock()
		require.NotNil(t, release)
		require.True(t, release.PubrelSent)
		require.Equal(t, "release", release.Topic)
		require.Len(t, waiting, 1)
		require.Equal(t, "waiting", waiting[0].Topic)
		off := sm.GetSession("offline")
		require.NotNil(t, off)
		off.mu.RLock()
		queue := append([]*QueuedMessage(nil), off.MessageQueue...)
		off.mu.RUnlock()
		require.Len(t, queue, 1)
		require.Equal(t, byte(1), queue[0].QoS)
		require.Equal(t, "response", queue[0].ResponseTopic)
		require.Equal(t, []byte{1, 0, 2}, queue[0].CorrelationData)
		require.NoError(t, sm.Close())
		require.Zero(t, logCount(), "checkpoint must retire the original log")
	}
}

type unavailableJournal struct{ *storage.MemStore }

func (unavailableJournal) AppendSessionLog(string, []byte) error             { return errors.New("disk full") }
func (unavailableJournal) ReplaySessionLog(string, func([]byte) error) error { return nil }

func TestWALFailureStopsDeliveryAndOfflineAcceptance(t *testing.T) {
	sm := NewSessionManager(unavailableJournal{storage.NewMemStore()}, nil)
	defer sm.Close()
	ps, err := sm.CreateOrResumeSession("s", false, time.Hour)
	require.NoError(t, err)
	err = sm.Schedule(ps, &QueuedMessage{Topic: "topic", QoS: 1}, func(InflightMessage) bool { t.Fatal("dispatched before journal commit"); return true })
	require.ErrorContains(t, err, "disk full")
	require.False(t, ps.HasQueuedMessages())
	require.NoError(t, sm.AddSubscription("s", "topic", 1))
	require.NoError(t, sm.DisconnectSession("s", true))
	err = NewOfflineMessageManager(sm).QueueMessageForOfflineClients("topic", nil, 1, false, &BasicTopicMatcher{})
	require.ErrorContains(t, err, "disk full")
	require.False(t, ps.HasQueuedMessages())
}

func TestInvalidWALStopsRecoveryWithoutTruncation(t *testing.T) {
	db, err := bolt.NewBoltStore(t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	sm := NewSessionManager(db, nil)
	_, err = sm.CreateOrResumeSession("s", false, time.Hour)
	require.NoError(t, err)
	require.NoError(t, sm.Close())
	require.NoError(t, db.AppendSessionLog("session:s", []byte("{")))
	for range 2 {
		sm = NewSessionManager(db, nil)
		require.Error(t, sm.RecoveryError())
		_, err = sm.CreateOrResumeSession("s", true, 0)
		require.Error(t, err)
		require.NoError(t, sm.Close())
	}
}

func TestWALMailboxBackpressureAndCleanReset(t *testing.T) {
	db, err := bolt.NewBoltStore(t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	sm := NewSessionManager(db, nil)
	defer sm.Close()
	ps, err := sm.CreateOrResumeSession("s", false, time.Hour)
	require.NoError(t, err)
	require.NoError(t, sm.Schedule(ps, &QueuedMessage{Topic: "blocked", QoS: 2}, func(InflightMessage) bool { return false }))
	snapshot, err := sm.loadSession("s")
	require.NoError(t, err)
	require.Len(t, snapshot.MessageQueue, 1)
	require.Empty(t, snapshot.InflightQoS2)
	require.NoError(t, sm.Schedule(ps, nil, func(InflightMessage) bool { return true }))
	snapshot, err = sm.loadSession("s")
	require.NoError(t, err)
	require.Empty(t, snapshot.MessageQueue)
	require.Len(t, snapshot.InflightQoS2, 1)
	_, present, err := sm.OpenSession("s", true, time.Hour)
	require.NoError(t, err)
	require.False(t, present)
	snapshot, err = sm.loadSession("s")
	require.NoError(t, err)
	require.Empty(t, snapshot.MessageQueue)
	require.Empty(t, snapshot.InflightQoS2)
}

func TestRecoveredSubscriptionsOwnedByOneNode(t *testing.T) {
	db, err := bolt.NewBoltStore(t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	cfg := DefaultConfig()
	cfg.NodeID = "owner"
	sm := NewSessionManager(db, cfg)
	_, err = sm.CreateOrResumeSession("s", false, time.Hour)
	require.NoError(t, err)
	require.NoError(t, sm.AddSubscription("s", "x", 1))
	require.NoError(t, sm.DisconnectSession("s", true))
	require.NoError(t, sm.Close())
	other := DefaultConfig()
	other.NodeID = "peer"
	sm = NewSessionManager(db, other)
	defer sm.Close()
	require.False(t, sm.HasDurableFilter("x"))
	_, present, err := sm.OpenSession("s", false, time.Hour)
	require.NoError(t, err)
	require.True(t, present)
	require.True(t, sm.HasDurableFilter("x"))
}

func TestExpiryRechecksRoutesAfterUnlock(t *testing.T) {
	sm := NewSessionManager(storage.NewMemStore(), nil)
	defer sm.Close()
	ps, err := sm.CreateOrResumeSession("s", false, time.Hour)
	require.NoError(t, err)
	require.NoError(t, sm.AddSubscription("s", "x", 1))
	require.NoError(t, sm.DisconnectSession("s", true))
	require.True(t, sm.HasDurableFilter("x"))
	var got map[string]struct{}
	sm.SetExpiryCallback(func(filters map[string]struct{}) {
		got = filters
		require.False(t, sm.HasDurableFilter("x"))
	})
	ps.mu.Lock()
	ps.LastActivity = time.Now().Add(-2 * time.Hour)
	ps.mu.Unlock()
	sm.cleanupExpiredSessions()
	require.Contains(t, got, "x")
}
