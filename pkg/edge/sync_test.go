package edge

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOfflineFIFOResumeAfterLostResponseAndRestart(t *testing.T) {
	ctx := context.Background()
	local, remote := t.TempDir(), t.TempDir()
	var lost atomic.Bool
	var delivered []string
	var receiver *Sync
	mux := http.NewServeMux()
	// Lose the first real ACK after the receiver has recorded it.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !lost.Swap(true) {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, r)
			if rec.Code != 200 {
				t.Errorf("accept: %d", rec.Code)
			}
			w.WriteHeader(502)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer server.Close()
	src := []Config{{Peer: "cloud", URL: server.URL, Send: "telemetry/", Receive: "commands/"}}
	dst := []Config{{Peer: "site", URL: server.URL, Send: "commands/", Receive: "telemetry/"}}
	noop := func(string, Publication) error { return nil }
	openReceiver := func() {
		var err error
		receiver, err = Open(remote, "cloud", dst, func(peer string, p Publication) error {
			if peer != "site" || p.ContentType != "application/json" || !p.Retain || p.QoS != 1 || string(p.CorrelationData) != "id" {
				t.Error("lost properties")
			}
			delivered = append(delivered, string(p.Payload))
			return nil
		})
		require.NoError(t, err)
		mux = http.NewServeMux()
		receiver.RegisterRoutes(mux)
	}
	sender, err := Open(local, "site", src, noop)
	require.NoError(t, err)
	for _, body := range []string{"first", "second"} {
		require.NoError(t, sender.Enqueue(Publication{Topic: "telemetry/t", Payload: []byte(body), QoS: 1, Retain: true, ContentType: "application/json", CorrelationData: []byte("id")}))
	}
	require.NoError(t, sender.Close())
	sender, err = Open(local, "site", src, noop)
	require.NoError(t, err)
	defer sender.Close()
	openReceiver()
	step := func() (bool, error) { return sender.step(ctx, sender.links["cloud"]) }
	_, err = step()
	require.Error(t, err)
	require.NoError(t, receiver.Close())
	openReceiver()
	defer receiver.Close()
	for range 2 {
		sent, err := step()
		require.NoError(t, err)
		require.True(t, sent)
	}
	sent, err := step()
	require.NoError(t, err)
	require.False(t, sent)
	require.Equal(t, []string{"first", "second"}, delivered)
	stats, err := sender.Status()
	require.NoError(t, err)
	require.Equal(t, Watermarks{Enqueued: 2, Acknowledged: 2}, stats["cloud"])
}
func TestGapsConflictAndFailedDelivery(t *testing.T) {
	cfg := Config{Peer: "cloud", URL: "http://localhost", Send: "up/", Receive: "down/"}
	var calls int
	s, err := Open(t.TempDir(), "site", []Config{cfg}, func(string, Publication) error {
		calls++
		if calls == 1 {
			return errors.New("busy")
		}
		return nil
	})
	require.NoError(t, err)
	defer s.Close()
	p := envelope{From: "cloud", To: "site", Sequence: 2, Stream: "s", Publication: Publication{Topic: "down/run", QoS: 1}}
	require.ErrorIs(t, s.accept(p), ErrConflict)
	p.Sequence = 1
	require.ErrorContains(t, s.accept(p), "busy")
	require.NoError(t, s.accept(p))
	require.NoError(t, s.accept(p))
	p.Stream = "wrong"
	require.ErrorIs(t, s.accept(p), ErrConflict)
	require.Equal(t, 2, calls)
	require.ErrorIs(t, s.Enqueue(p.Publication), ErrConflict)
	cfg.Send = "down/nested/"
	require.Error(t, validate("site", []Config{cfg}))
}
func TestSizeLimitDoesNotAdvanceCursor(t *testing.T) {
	cfg := Config{Peer: "cloud", URL: "http://localhost", Send: "up/", Receive: "down/"}
	s, err := Open(t.TempDir(), "site", []Config{cfg}, func(string, Publication) error { return nil })
	require.NoError(t, err)
	defer s.Close()
	require.ErrorIs(t, s.Enqueue(Publication{Topic: "up/photo", Payload: make([]byte, maxRecord)}), ErrFull)
	require.NoError(t, s.Enqueue(Publication{Topic: "up/photo", Payload: []byte("ok")}))
	stats, err := s.Status()
	require.NoError(t, err)
	require.Equal(t, uint64(1), stats["cloud"].Enqueued)
}
