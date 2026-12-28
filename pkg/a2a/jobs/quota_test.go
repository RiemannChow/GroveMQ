package jobs

import (
	"context"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/registry"
	"github.com/turtacn/grovemq/pkg/a2a/scheduler"
	"github.com/turtacn/grovemq/pkg/storage"
	"testing"
	"time"
)

type gpuAgents struct{}

func (gpuAgents) Get(id string) (*registry.Entry, bool) {
	e, _ := agents{}.Get("a")
	e.Card.Extra = map[string]json.RawMessage{"x-grovemq": json.RawMessage(`{"capacity":2,"gpu":1}`)}
	return e, true
}
func (d gpuAgents) List() []registry.Entry { e, _ := d.Get("a"); return []registry.Entry{*e} }
func TestLeaseSharesGatewayQuota(t *testing.T) {
	store := storage.NewMemStore()
	open := func() (*Coordinator, *scheduler.Scheduler) {
		s := scheduler.New(gpuAgents{})
		c, err := New(store, "n", gpuAgents{}, time.Minute)
		require.NoError(t, err)
		c.UseScheduler(s)
		return c, s
	}
	c, s := open()
	a := spec("job")
	a.Demand.GPU = 1
	_, err := c.Submit(a)
	require.NoError(t, err)
	slot, err := s.Acquire(context.Background(), a.Demand)
	require.NoError(t, err)
	_, ok, err := c.Claim("a")
	require.NoError(t, err)
	require.False(t, ok)
	slot.Finish(true)
	j, ok, err := c.Claim("a")
	require.NoError(t, err)
	require.True(t, ok)
	c, s = open()
	require.Equal(t, 1, s.Usage("a").GPUInUse)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	_, err = s.Acquire(ctx, a.Demand)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = c.Update(j.ID, "release", Update{Worker: "a", Epoch: j.Epoch})
	require.NoError(t, err)
	require.Zero(t, s.Usage("a").GPUInUse)
}
