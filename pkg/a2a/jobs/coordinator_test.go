package jobs

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/registry"
	"github.com/turtacn/grovemq/pkg/a2a/scheduler"
	"github.com/turtacn/grovemq/pkg/a2a/schema"
	"github.com/turtacn/grovemq/pkg/storage"
	"github.com/turtacn/grovemq/pkg/storage/bolt"
)

type agents struct{}

func (agents) Get(id string) (*registry.Entry, bool) {
	if id != "a" && id != "b" {
		return nil, false
	}
	return &registry.Entry{Address: id, OrgID: "org", UnitID: "unit", Status: registry.StatusOnline, Card: &schema.AgentCard{Skills: []schema.AgentSkill{{ID: "read"}}}}, true
}
func spec(id string) Spec {
	return Spec{ID: id, Demand: scheduler.Demand{Org: "org", Unit: "unit", Skill: "read"}, Input: json.RawMessage(`{"start":1}`)}
}
func TestRecoverFenceAndComplete(t *testing.T) {
	dir := t.TempDir()
	now := time.Unix(10000, 0)
	open := func() (*Coordinator, *bolt.BoltStore) {
		db, err := bolt.NewBoltStore(dir)
		require.NoError(t, err)
		c, err := New(db, "n", agents{}, 30*time.Second)
		require.NoError(t, err)
		c.now = func() time.Time { return now }
		return c, db
	}
	c, db := open()
	_, err := c.Submit(spec("one"))
	require.NoError(t, err)
	j, ok, err := c.Claim("a")
	require.NoError(t, err)
	require.True(t, ok)
	update := Update{Worker: "a", Epoch: j.Epoch, Revision: 1, Data: json.RawMessage(`{"offset":65}`)}
	_, err = c.Update(j.ID, "checkpoint", update)
	require.NoError(t, err)
	_, err = c.Update(j.ID, "checkpoint", update)
	require.NoError(t, err)
	now = now.Add(20 * time.Second)
	_, err = c.Update(j.ID, "heartbeat", update)
	require.NoError(t, err)
	require.NoError(t, db.Close())
	c, db = open()
	defer db.Close()
	now = now.Add(15 * time.Second)
	_, ok, err = c.Claim("b")
	require.NoError(t, err)
	require.False(t, ok)
	now = now.Add(15 * time.Second)
	_, err = c.Update(j.ID, "complete", update)
	require.ErrorIs(t, err, ErrConflict)
	next, ok, err := c.Claim("b")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, j.Epoch+1, next.Epoch)
	require.JSONEq(t, string(update.Data), string(next.Checkpoint))
	_, err = c.Update(j.ID, "heartbeat", update)
	require.ErrorIs(t, err, ErrConflict)
	update.Worker = "b"
	update.Epoch = next.Epoch
	update.Data = json.RawMessage("42")
	for range 2 {
		result, err := c.Update(j.ID, "complete", update)
		require.NoError(t, err)
		require.Equal(t, "completed", result.State)
	}
	update.Data = json.RawMessage("43")
	_, err = c.Update(j.ID, "complete", update)
	require.ErrorIs(t, err, ErrConflict)
	_, ok, err = c.Claim("a")
	require.NoError(t, err)
	require.False(t, ok)
}

type failingStore struct {
	*storage.MemStore
	fail bool
}

func (f *failingStore) Set(k string, v any) error {
	if f.fail {
		return errors.New("full")
	}
	return f.MemStore.Set(k, v)
}
func TestClaimRaceAndStorageFailure(t *testing.T) {
	db := &failingStore{MemStore: storage.NewMemStore()}
	c, err := New(db, "n", agents{}, time.Minute)
	require.NoError(t, err)
	_, err = c.Submit(spec("one"))
	require.NoError(t, err)
	db.fail = true
	_, ok, err := c.Claim("a")
	require.Error(t, err)
	require.False(t, ok)
	j, err := c.Get("one")
	require.NoError(t, err)
	require.Zero(t, j.Epoch)
	db.fail = false
	var wg sync.WaitGroup
	claims := make(chan Job, 10)
	for i := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			j, ok, err := c.Claim([]string{"a", "b"}[i%2])
			if err != nil {
				t.Error(err)
			}
			if ok {
				claims <- j
			}
		}()
	}
	wg.Wait()
	require.Len(t, claims, 1)
}
func TestWorkerHTTP(t *testing.T) {
	c, err := New(storage.NewMemStore(), "n", agents{}, time.Minute)
	require.NoError(t, err)
	mux := http.NewServeMux()
	c.RegisterRoutes(mux)
	post := func(path, body string) int {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/api/v5/a2a/jobs"+path, strings.NewReader(body)))
		return w.Code
	}
	raw, _ := json.Marshal(spec("id"))
	require.Equal(t, 200, post("", string(raw)))
	require.Equal(t, 200, post("/claim", `{"worker":"a"}`))
	require.Equal(t, 204, post("/claim", `{"worker":"b"}`))
	require.Equal(t, 409, post("/id/heartbeat", `{"worker":"b","epoch":1}`))
	require.Equal(t, 200, post("/id/release", `{"worker":"a","epoch":1}`))
	require.Equal(t, 200, post("/claim", `{"worker":"b"}`))
}
