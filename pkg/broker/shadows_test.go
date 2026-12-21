package broker

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShadowOfflineMergeAndMQTTReport(t *testing.T) {
	t.Setenv("GROVEMQ_SHADOWS", "1")
	b := newPipeBroker(t)
	mux := http.NewServeMux()
	b.RegisterShadowRoutes(mux)
	patch := func(data string) int {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("PATCH", "/api/v5/shadows/d/desired", strings.NewReader(data)))
		return w.Code
	}
	require.Equal(t, 200, patch(`{"version":0,"state":{"power":false}}`))
	require.Equal(t, 409, patch(`{"version":0,"state":{"power":true}}`))
	require.Equal(t, 200, patch(`{"version":1,"state":{"power":true}}`))
	c, done := pipeClient(t, b, false)
	connectFrame(t, c, 'd', 0, 30)
	filter := shadowPrefix + "d/delta"
	sub := append([]byte{0x82, byte(len(filter) + 5), 0, 1, 0, byte(len(filter))}, []byte(filter)...)
	sendFrame(t, c, append(sub, 0))
	wantFrame(t, c, 0x90)
	delta := wantFrame(t, c, 0x30)
	require.JSONEq(t, `{"version":2,"delta":{"power":true},"converged":false}`, string(delta[4+len(filter):]))
	name := shadowPrefix + "d/reported"
	payload := []byte(`{"version":2,"state":{"power":true}}`)
	packet := append([]byte{0x30, byte(len(name) + len(payload) + 2), 0, byte(len(name))}, []byte(name)...)
	sendFrame(t, c, append(packet, payload...))
	ack := wantFrame(t, c, 0x30)
	require.JSONEq(t, `{"version":3,"delta":{},"converged":true}`, string(ack[4+len(filter):]))
	sendFrame(t, c, []byte{0xe0, 0})
	<-done
	require.Equal(t, 200, patch(`{"version":3,"state":{"power":false}}`))
	c, _ = pipeClient(t, b, false)
	require.Equal(t, byte(1), connectFrame(t, c, 'd', 0, 30))
	delta = wantFrame(t, c, 0x30)
	require.JSONEq(t, `{"version":4,"delta":{"power":false},"converged":false}`, string(delta[4+len(filter):]))
}
