package memory

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/storage"
)

func TestContextCASAndWatch(t *testing.T) {
	db := storage.NewMemStore()
	s := New(db, "n")
	mux := http.NewServeMux()
	s.RegisterRoutes(mux)
	put := func(body string) int {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("PUT", "/api/v5/a2a/context/shared/line/plan", strings.NewReader(body)))
		return w.Code
	}
	require.Equal(t, 200, put(`{"expected":0,"value":{"step":1}}`))
	require.Equal(t, 409, put(`{"expected":0,"value":{"step":2}}`))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan Snapshot, 1)
	go func() { v, _ := s.get(ctx, "shared/line/plan", 0, 1); done <- v }()
	require.Equal(t, 200, put(`{"expected":1,"value":{"step":2}}`))
	require.Equal(t, uint64(2), (<-done).Version)
	old, err := New(db, "n").get(ctx, "shared/line/plan", 1, 0)
	require.NoError(t, err)
	require.JSONEq(t, `{"step":1}`, string(old.Value))
}
func TestContextExpirationDoesNotResetVersion(t *testing.T) {
	s := New(storage.NewMemStore(), "n")
	var zero uint64
	w := Write{Expected: &zero, Value: []byte("true"), TTL: 1}
	v, err := s.put("task/step/k", w)
	require.NoError(t, err)
	s.now = func() time.Time { return *v.Expires }
	_, err = s.get(context.Background(), "task/step/k", 0, 0)
	require.ErrorIs(t, err, storage.ErrNotFound)
	next, err := s.put("task/step/k", w)
	require.NoError(t, err)
	require.Equal(t, uint64(2), next.Version)
}
