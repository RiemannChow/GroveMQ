package persistent

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/storage"
)

func TestIdleSessionAllocatesOnFirstUse(t *testing.T) {
	sm := NewSessionManager(storage.NewMemStore(), DefaultConfig())
	defer sm.Close()
	ps, _, err := sm.OpenSession("idle", true, 0)
	require.NoError(t, err)
	require.Nil(t, ps.Subscriptions)
	require.Nil(t, ps.InflightQoS1)
	require.Nil(t, ps.InflightQoS2)
	snapshot := ps.SubscriptionsSnapshot()
	snapshot["isolated"] = 1
	require.Zero(t, ps.SubscriptionCount())
	require.NoError(t, sm.AddSubscription("idle", "items", 1))
	require.Equal(t, byte(1), ps.SubscriptionsSnapshot()["items"])
	for _, qos := range []byte{1, 2} {
		require.NoError(t, sm.Schedule(ps, &QueuedMessage{Topic: "items", QoS: qos}, func(InflightMessage) bool { return true }))
	}
	require.Equal(t, 2, sm.CountInflight("idle"))
	require.NoError(t, sm.RemoveInflight("idle", 1, 1))
	require.NoError(t, sm.RemoveInflight("idle", 2, 2))
	require.Zero(t, sm.CountInflight("idle"))
}
