package broker

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const tempRule = `[{"name":"heat","prefix":"line/","field":"temp","seconds":30,"samples":2,"high":80,"reset":60}]`

func TestStreamHysteresisAndCapacity(t *testing.T) {
	e, err := newWindows(tempRule, false)
	require.NoError(t, err)
	r := e.rules[0]
	now := time.Now()
	require.Nil(t, r.observe("a", 70, now))
	require.Nil(t, r.observe("b", 85, now))
	rise := r.observe("a", 100, now)
	require.NotNil(t, rise)
	require.True(t, rise.Alert)
	require.Equal(t, 85., rise.Avg)
	require.Equal(t, 70., rise.Min)
	require.Equal(t, 100., rise.Max)
	require.Nil(t, r.observe("a", 95, now))
	require.Nil(t, r.observe("a", 0, now))
	clearEvent := r.observe("a", 0, now)
	require.NotNil(t, clearEvent)
	require.False(t, clearEvent.Alert)
	for i := 0; i < 511; i++ {
		r.observe(fmt.Sprint(i), 50, now)
	}
	require.Equal(t, uint64(1), r.dropped)
	require.Nil(t, r.observe("line/new", 99, now.Add(30*time.Second)))
	require.Len(t, r.bySource, 1)
	for i := 0; i < 140; i++ {
		r.observe("line/new", 50, now.Add(31*time.Second))
	}
	require.Len(t, r.bySource["line/new"].values, 128)
}

func TestStreamRoutingAndGuardedDesired(t *testing.T) {
	t.Setenv("GROVEMQ_SHADOWS", "1")
	t.Setenv("GROVEMQ_WINDOWS", `[{"name":"adaptive","device":"d","field":"temp","seconds":30,"samples":2,"high":80,"reset":60,"desired":{"sampling":"diagnostic"}}]`)
	b := newPipeBroker(t)
	report := func(device string) {
		require.NoError(t, b.reportShadow(device, shadowPrefix+device+"/reported", []byte(`{"state":{"temp":91}}`), false))
	}
	report("d")
	report("other")
	view, err := b.shadows.Get("d")
	require.NoError(t, err)
	require.Empty(t, view.Desired)
	report("d")
	report("d")
	view, err = b.shadows.Get("d")
	require.NoError(t, err)
	require.Equal(t, "diagnostic", view.Desired["sampling"])
	// Duplicate measurements count as samples, but identical shadow patches are idempotent.
	require.Equal(t, uint64(2), view.Version)
	require.Equal(t, uint64(1), b.windows.rules[0].transitions)
	require.Zero(t, b.windows.failures.Load())
	other, err := b.shadows.Get("other")
	require.NoError(t, err)
	require.Empty(t, other.Desired)
}

func TestStreamInputScope(t *testing.T) {
	t.Setenv("GROVEMQ_WINDOWS", tempRule)
	b := newPipeBroker(t)
	for _, payload := range []string{`{"temp":null}`, `{"temp":"99"}`, `{"temp":88}`, `{"temp":82}`} {
		require.NoError(t, b.acceptPublish("line", "line/A", []byte(payload), 1, false, nil, "", nil, "application/json"))
	}
	rule := b.windows.rules[0]
	require.Len(t, rule.bySource, 1)
	require.Len(t, rule.bySource["line/A"].values, 2)
	require.Equal(t, uint64(1), rule.transitions)
	require.Zero(t, b.windows.failures.Load())
	for _, raw := range []string{`[]`, `[{"name":"bad"}]`, `[{"name":"x","prefix":"$grove/","field":"t","seconds":1,"samples":1,"high":1,"reset":0}]`, `[{"name":"x","prefix":"a","field":"t","seconds":1,"samples":1,"high":1,"reset":0,"desired":{"key":"value"}}]`} {
		_, err := newWindows(raw, true)
		require.Error(t, err)
	}
}
