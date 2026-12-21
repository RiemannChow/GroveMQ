package broker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/edge"
	"github.com/turtacn/grovemq/pkg/session"
)

func TestEdgeTwoBrokersContinueLocalWorkAndCatchUp(t *testing.T) {
	t.Setenv("GROVEMQ_DATA_DIR", t.TempDir())
	local := New("local", nil)
	defer local.Close()
	cloud := New("cloud", nil)
	defer cloud.Close()
	lMux, cMux := http.NewServeMux(), http.NewServeMux()
	var offline atomic.Bool
	offline.Store(true)
	cloudSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() {
			w.WriteHeader(503)
			return
		}
		cMux.ServeHTTP(w, r)
	}))
	defer cloudSrv.Close()
	siteSrv := httptest.NewServer(lMux)
	defer siteSrv.Close()
	configure := func(b *Broker, mux *http.ServeMux, config edge.Config) *edge.Sync {
		body, err := json.Marshal([]edge.Config{config})
		require.NoError(t, err)
		links, err := b.ConfigureEdge(string(body))
		require.NoError(t, err)
		links.RegisterRoutes(mux)
		return links
	}
	a := configure(local, lMux, edge.Config{Peer: "cloud", URL: cloudSrv.URL, Send: "up/", Receive: "down/"})
	defer a.Close()
	b := configure(cloud, cMux, edge.Config{Peer: "local", URL: siteSrv.URL, Send: "down/", Receive: "up/"})
	defer b.Close()
	subscriber := func(b *Broker, filter, id string) *actor.Mailbox {
		mb := actor.NewMailbox(10)
		_, err := b.persistentSessionMgr.CreateOrResumeSession(id, true, 0)
		require.NoError(t, err)
		b.subscribe(filter, id, mb, 1)
		return mb
	}
	siteRead := subscriber(local, "up/#", "local-reader")
	siteCmd := subscriber(local, "down/#", "actuator")
	cloudRead := subscriber(cloud, "up/#", "cloud-reader")
	a.Start(context.Background())
	b.Start(context.Background())
	require.NoError(t, local.processPublish("meter", "up/1", []byte("temp"), 1, false, nil, "reply", nil, "text/plain"))
	require.Len(t, siteRead.Chan(), 1)
	require.Eventually(t, func() bool { st, _ := a.Status(); return st["cloud"].Retrying }, 3*time.Second, 10*time.Millisecond)
	require.Empty(t, cloudRead.Chan())
	offline.Store(false)
	require.NoError(t, cloud.processPublish("ops", "down/pump", []byte("on"), 1, false, nil, "", nil, ""))
	require.Eventually(t, func() bool {
		x, _ := a.Status()
		y, _ := b.Status()
		return x["cloud"].Acknowledged == 1 && y["local"].Acknowledged == 1
	}, 7*time.Second, 10*time.Millisecond)
	require.Len(t, cloudRead.Chan(), 1)
	require.Len(t, siteCmd.Chan(), 1)
	require.Equal(t, "reply", (<-cloudRead.Chan()).(session.Publish).ResponseTopic)
	require.Equal(t, "on", string((<-siteCmd.Chan()).(session.Publish).Payload))
}
