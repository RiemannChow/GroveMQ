package scheduler

import (
	"context"
	"encoding/json"
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/registry"
	"github.com/turtacn/grovemq/pkg/a2a/schema"
	"testing"
	"time"
)

type directory []registry.Entry

func (d directory) List() []registry.Entry { return d }
func agent(name string, cost int) registry.Entry {
	raw, _ := json.Marshal(Offer{Capacity: 2, Cost: cost, GPU: 1})
	return registry.Entry{Address: "o/u/" + name, OrgID: "o", UnitID: "u", Status: registry.StatusOnline, Card: &schema.AgentCard{Skills: []schema.AgentSkill{{ID: "s"}}, Extra: map[string]json.RawMessage{"x-grovemq": raw}}}
}

func TestSelectBySkillResourcesLoadAndHistory(t *testing.T) {
	a, b, c := agent("a", 10), agent("b", 20), agent("c", 1)
	c.Status = registry.StatusOffline
	s := New(directory{a, b, c})
	ctx := context.Background()
	d := Demand{Org: "o", Unit: "u", Skill: "s", GPU: 1}
	first, err := s.Acquire(ctx, d)
	require.NoError(t, err)
	require.Equal(t, a.Address, first.Address)
	second, err := s.Acquire(ctx, d)
	require.NoError(t, err)
	require.Equal(t, b.Address, second.Address)
	first.Finish(false)
	first.Finish(false)
	second.Finish(true)
	next, err := s.Acquire(ctx, d)
	require.NoError(t, err)
	require.Equal(t, b.Address, next.Address)
	next.Finish(true)
	d.MaxCost = 12
	next, err = s.Acquire(ctx, d)
	require.NoError(t, err)
	require.Equal(t, a.Address, next.Address)
	next.Finish(true)
	require.Equal(t, int64(2), s.stats[a.Address].Calls)
	d.Unit = "other"
	_, err = s.Acquire(ctx, d)
	require.ErrorIs(t, err, ErrUnavailable)
	d.Unit = "u"
	d.Skill = "missing"
	_, err = s.Acquire(ctx, d)
	require.ErrorIs(t, err, ErrUnavailable)
}
func TestPriorityCancellationAndRelease(t *testing.T) {
	s := New(directory{agent("a", 1)})
	d := Demand{Org: "o", Unit: "u", Skill: "s", GPU: 1}
	hold, err := s.Acquire(context.Background(), d)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	result := make(chan int, 2)
	for i, priority := range []int{1, 9} {
		go func() {
			q := d
			q.Priority = priority
			r, err := s.Acquire(ctx, q)
			if err != nil {
				result <- -1
				return
			}
			result <- priority
			r.Finish(true)
		}()
		require.Eventually(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return len(s.queue) == i+1 }, time.Second, time.Millisecond)
	}
	short, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	_, err = s.Acquire(short, d)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	hold.Finish(true)
	require.Equal(t, 9, <-result)
	require.Equal(t, 1, <-result)
	require.Eventually(t, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.queue) == 0 && s.stats["o/u/a"].Active == 0
	}, time.Second, time.Millisecond)
}
