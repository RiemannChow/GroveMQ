package broker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/session"
)

func TestTaskSourceReservesTopicsAndRebindsAfterElection(t *testing.T) {
	b := newPipeBroker(t)
	var current atomic.Pointer[jobs.Coordinator]
	stop := b.StartHATasks(context.Background(), func() (*jobs.Coordinator, error) {
		if c := current.Load(); c != nil {
			return c, nil
		}
		return nil, errors.New("standby")
	})
	defer stop()
	mux := http.NewServeMux()
	b.RegisterSchedules(mux)
	call := func(method, route, body string) int {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(method, "/api/v5/schedules"+route, strings.NewReader(body)))
		return w.Code
	}
	_, err := b.persistentSessionMgr.CreateOrResumeSession("worker", true, 0)
	require.NoError(t, err)
	mb := actor.NewMailbox(4)
	require.NoError(t, b.sessions.Set("worker", mb))
	require.NoError(t, b.persistentSessionMgr.AddSubscription("worker", queuePrefix+"in/reply/worker", 0))
	publish := func() string {
		require.NoError(t, b.processPublish("worker", queuePrefix+"in/publish", []byte(`{"id":"j","data":{}}`), 1, false, nil, "", nil, ""))
		require.Len(t, mb.Chan(), 1)
		return string((<-mb.Chan()).(session.Publish).Payload)
	}
	require.Contains(t, publish(), "retry on the active broker")
	body := `{"id":"timer","topic":"a","payload":{},"delayMs":60000}`
	require.Equal(t, 503, call("POST", "", body))
	c, err := jobs.New(b.GetStateStore(), "ha", nil, time.Minute)
	require.NoError(t, err)
	current.Store(c)
	require.Contains(t, publish(), "queued")
	require.Equal(t, 200, call("POST", "", body))
	current.Store(nil)
	require.Equal(t, 503, call("GET", "/timer", ""))
	require.Equal(t, 503, call("DELETE", "/timer", ""))
	c, err = jobs.New(b.GetStateStore(), "ha", nil, time.Minute)
	require.NoError(t, err)
	current.Store(c)
	require.Equal(t, 200, call("DELETE", "/timer", ""))
	require.Contains(t, publish(), "queued")
}
