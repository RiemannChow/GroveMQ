package broker

import (
	"context"
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/session"
	"testing"
	"time"
)

func TestSchedulePublishesOnce(t *testing.T) {
	b := newPipeBroker(t)
	c, err := jobs.New(b.GetStateStore(), "site", nil, time.Minute)
	require.NoError(t, err)
	b.tasks = c
	mb := actor.NewMailbox(2)
	b.subscribe("events", "s", mb, 0)
	_, err = b.schedulePublication(scheduled{ID: "scheduled", Topic: "events", Payload: []byte(`{"a":1}`)})
	require.NoError(t, err)
	for range 2 {
		require.NoError(t, b.pumpScheduled(context.Background()))
	}
	require.Len(t, mb.Chan(), 1)
	require.JSONEq(t, `{"a":1}`, string((<-mb.Chan()).(session.Publish).Payload))
}
