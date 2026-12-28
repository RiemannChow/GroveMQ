package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPlacementOfflineRecoveryAndLimits(t *testing.T) {
	a, b := agent("a", 1), agent("b", 1)
	a.Card.Extra["x-grovemq"] = []byte(`{"site":"cloud","peer":"west","latencyMs":70}`)
	b.Card.Extra["x-grovemq"] = []byte(`{"site":"edge","latencyMs":8}`)
	s := New(directory{a, b})
	d := Demand{Org: "o", Unit: "u", Skill: "s", Placement: "prefer-cloud"}
	check := func(want string) {
		t.Helper()
		r, err := s.Acquire(context.Background(), d)
		if want == "" {
			require.ErrorIs(t, err, ErrUnavailable)
			return
		}
		require.NoError(t, err)
		require.Equal(t, want, r.Address)
		r.Finish(true)
	}
	check(b.Address)
	s.updateLinks(map[string]Link{"west": {}})
	check(a.Address)
	s.updateLinks(map[string]Link{"west": {PendingBytes: 32 << 20}})
	check(b.Address)
	s.updateLinks(map[string]Link{"west": {Retrying: true}})
	check(b.Address)
	d.Placement = "cloud"
	check("")
	s.updateLinks(map[string]Link{"west": {}})
	check(a.Address)
	d.MaxLatencyMS = 40
	check("")
	d.Placement = "edge"
	check(b.Address)
	d.Placement = "invalid"
	check("")
}

func TestJobPlacementGraceAndCommitRecheck(t *testing.T) {
	s := New(directory{})
	d := Demand{Placement: "prefer-edge"}
	o := Offer{Site: "cloud", Peer: "west", Capacity: 2}
	s.updateLinks(map[string]Link{"west": {}})
	require.False(t, s.CanClaim(o, d, time.Second))
	require.True(t, s.CanClaim(o, d, 2*time.Second))
	s.updateLinks(nil)
	called := false
	err := s.CommitLease("job", Lease{Address: "a"}, &o, func() error { called = true; return nil })
	require.ErrorIs(t, err, ErrUnavailable)
	require.False(t, called)
}
