package jobs

import (
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/storage"
	"testing"
	"time"
)

func TestScheduleRecoveryOrderAndCancel(t *testing.T) {
	db := storage.NewMemStore()
	now := time.Now()
	c, err := New(db, "n", agents{}, time.Minute)
	require.NoError(t, err)
	c.now = func() time.Time { return now }
	for priority, id := range []string{"a", "b", "c"} {
		s := spec(id)
		s.Queue = PublishQueue
		s.DelayMS = 1000
		s.Demand.Priority = priority
		_, err := c.Submit(s)
		require.NoError(t, err)
	}
	_, err = c.CancelScheduled("c")
	require.NoError(t, err)
	c, err = New(db, "n", agents{}, time.Minute)
	require.NoError(t, err)
	c.now = func() time.Time { return now }
	_, ok, err := c.ClaimQueue(PublishQueue, "timer")
	require.NoError(t, err)
	require.False(t, ok)
	now = now.Add(time.Second)
	for _, id := range []string{"b", "a"} {
		j, ok, err := c.ClaimQueue(PublishQueue, "timer")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, id, j.ID)
	}
}
