package broker

import (
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/cluster"
	"github.com/turtacn/grovemq/pkg/session"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestTraceReplayAndACK(t *testing.T) {
	t.Setenv("GROVEMQ_TRACE", "replay")
	b := newPipeBroker(t)
	sm := b.persistentSessionMgr
	_, err := sm.CreateOrResumeSession("live", true, 0)
	require.NoError(t, err)
	mb := actor.NewMailbox(4)
	b.subscribe("events", "live", mb, 1)
	_, err = sm.CreateOrResumeSession("off", false, time.Hour)
	require.NoError(t, err)
	require.NoError(t, sm.AddSubscription("off", "events", 1))
	require.NoError(t, sm.DisconnectSession("off", true))
	require.NoError(t, b.processPublish("pub", "events", []byte("body-data"), 1, false, nil, "reply", nil, "text/plain"))
	sent := (<-mb.Chan()).(session.Publish)
	require.NoError(t, sm.RemoveInflight("live", sent.PacketID, 1))
	mux := http.NewServeMux()
	b.RegisterTraceRoutes(mux)
	call := func(method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(method, "/api/v5/traces"+path, nil))
		return w
	}
	id := b.traces.list("events")[0].ID
	tr := call("GET", "/"+id)
	require.Equal(t, 200, tr.Code)
	for _, s := range []string{"received", "matched", "queued", "awaiting_ack", "offline_queued", "puback"} {
		require.Contains(t, tr.Body.String(), s)
	}
	require.NotContains(t, tr.Body.String(), "body-data")
	require.NotContains(t, tr.Body.String(), "Ym9keS1kYXRh")
	require.Equal(t, 409, call("POST", "/"+id+"/replay?client=off").Code)
	require.Equal(t, 202, call("POST", "/"+id+"/replay?client=live").Code)
	replay := (<-mb.Chan()).(session.Publish)
	require.Equal(t, sent.Payload, replay.Payload)
	require.Equal(t, "reply", replay.ResponseTopic)
	require.NotEqual(t, sent.PacketID, replay.PacketID)
	require.Len(t, b.traces.list("events"), 2)
}
func TestTraceBoundsAndDuplicate(t *testing.T) {
	t.Setenv("GROVEMQ_TRACE", "metadata")
	h := newDeliveryHistory("dst")
	h.capacity = 1
	p := cluster.Publication{TraceID: "wire", Topic: "x", Payload: []byte("abc")}
	h.begin(p, "src")
	h.begin(p, "src")
	tr, ok := h.find("wire")
	require.True(t, ok)
	require.Nil(t, tr.publication)
	require.Equal(t, "forward_retry", tr.Events[1].Stage)
	for range 200 {
		h.record("wire", "retry", "s", "")
	}
	tr, _ = h.find("wire")
	require.Len(t, tr.Events, 128)
	require.Equal(t, 74, tr.Omitted)
	h.begin(cluster.Publication{Topic: "y"}, "src")
	_, ok = h.find("wire")
	require.False(t, ok)
}
