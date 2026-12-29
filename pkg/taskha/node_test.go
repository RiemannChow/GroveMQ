package taskha

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/a2a/registry"
	"github.com/turtacn/grovemq/pkg/a2a/scheduler"
	"github.com/turtacn/grovemq/pkg/a2a/schema"
	"github.com/turtacn/grovemq/pkg/rules"
	v3 "go.etcd.io/etcd/client/v3"
)

type workers struct{}

func (workers) Get(id string) (*registry.Entry, bool) {
	return &registry.Entry{Address: id, OrgID: "plant", UnitID: "a", Status: registry.StatusOnline, Card: &schema.AgentCard{Skills: []schema.AgentSkill{{ID: "diag"}}}}, true
}
func (w workers) List() []registry.Entry { a, _ := w.Get("worker"); return []registry.Entry{*a} }

func startNode(t *testing.T, c *v3.Client, id string) (*Node, *http.ServeMux) {
	t.Helper()
	n, err := Start(t.Context(), c, Options{Node: id, Namespace: "plant", TTL: 5, Directory: workers{}, Scheduler: scheduler.New(workers{}), Context: true})
	require.NoError(t, err)
	t.Cleanup(n.Close)
	mux := http.NewServeMux()
	n.RegisterRoutes(mux)
	return n, mux
}

func request(mux *http.ServeMux, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(method, "/api/v5/"+path, strings.NewReader(body)))
	return w
}

func TestInvalidConfigurationAndStandby(t *testing.T) {
	_, err := Start(t.Context(), &v3.Client{}, Options{TTL: 1})
	require.Error(t, err)
	n := &Node{cfg: Options{Directory: workers{}, Context: true}}
	mux := http.NewServeMux()
	n.RegisterRoutes(mux)
	for _, route := range []string{"workflows", "workflows/one", "a2a/context/shared/a/b", "a2a/jobs", "a2a/jobs/claim", "a2a/dead-letters"} {
		w := request(mux, "GET", route, "")
		require.Equal(t, 503, w.Code)
		require.Equal(t, "1", w.Header().Get("Retry-After"))
	}
	_, err = n.Execute(context.Background(), &rules.RuleContext{}, nil)
	require.ErrorIs(t, err, ErrStandby)
}

func TestEtcdCrashTakeover(t *testing.T) {
	if dest := os.Getenv("GROVEMQ_TEST_HA_CHILD"); dest != "" {
		c, err := Dial(os.Getenv("GROVEMQ_TEST_ENDPOINTS"), "", "", "")
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		n, mux := startNode(t, c, "original")
		require.Eventually(t, func() bool { return n.active.Load() != nil }, 15*time.Second, 50*time.Millisecond)
		require.Equal(t, 200, request(mux, "POST", "workflows", `{"id":"inspect","org":"plant","unit":"a","input":{},"steps":[{"id":"check","skill":"diag","approval":true}]}`).Code)
		require.Equal(t, 200, request(mux, "PUT", "a2a/context/shared/case/note", `{"expected":0,"value":{"offset":18}}`).Code)
		tasks, err := n.Tasks()
		require.NoError(t, err)
		_, err = tasks.Submit(jobs.Spec{ID: "one", Demand: scheduler.Demand{Org: "plant", Unit: "a", Skill: "diag"}, Input: []byte("{}")})
		require.NoError(t, err)
		j, ok, err := tasks.Claim("worker")
		require.NoError(t, err)
		require.True(t, ok)
		_, err = tasks.Update("one", "checkpoint", jobs.Update{Worker: "worker", Epoch: j.Epoch, Revision: 1, Data: []byte(`{"offset":18}`)})
		require.NoError(t, err)
		_, err = tasks.Submit(jobs.Spec{ID: "queued", Queue: "tasks", Input: []byte("{}")})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(dest, []byte("ready"), 0600))
		// No cleanup or voluntary lease release before the parent kills us.
		time.Sleep(60 * time.Second)
		t.Fatal("child was not terminated")
	}
	client, _ := localCluster(t, 3)
	marker := filepath.Join(t.TempDir(), "ready")
	child := exec.Command(os.Args[0], "-test.run=^TestEtcdCrashTakeover$")
	child.Env = append(os.Environ(), "GROVEMQ_TEST_HA_CHILD="+marker, "GROVEMQ_TEST_ENDPOINTS="+strings.Join(client.Endpoints(), ","))
	child.Stdout = os.Stdout
	child.Stderr = os.Stderr
	require.NoError(t, child.Start())
	t.Cleanup(func() { _ = child.Process.Kill(); _ = child.Wait() })
	require.Eventually(t, func() bool { _, err := os.Stat(marker); return err == nil }, 20*time.Second, 100*time.Millisecond)
	n, mux := startNode(t, client, "backup")
	w := request(mux, "GET", "task-ha", "")
	require.Contains(t, w.Body.String(), `"owner":"original"`)
	require.Equal(t, 503, request(mux, "GET", "task-ha/ready", "").Code)
	require.Equal(t, 503, request(mux, "GET", "workflows", "").Code)
	start := time.Now()
	require.NoError(t, child.Process.Kill())
	require.Error(t, child.Wait())
	require.Eventually(t, func() bool { return request(mux, "GET", "task-ha/ready", "").Code == 200 }, 20*time.Second, 100*time.Millisecond)
	t.Logf("hard termination to readiness: %s (5s TTL)", time.Since(start))
	tasks, err := n.Tasks()
	require.NoError(t, err)
	job, err := tasks.Get("one")
	require.NoError(t, err)
	require.JSONEq(t, `{"offset":18}`, string(job.Checkpoint))
	require.Equal(t, uint64(1), job.Epoch)
	require.Equal(t, 1, n.cfg.Scheduler.Usage("worker").Jobs)
	_, ok, err := tasks.Claim("worker")
	require.NoError(t, err)
	require.False(t, ok)
	_, err = tasks.Update("one", "complete", jobs.Update{Worker: "worker", Epoch: 1, Data: []byte("true")})
	require.NoError(t, err)
	_, ok, err = tasks.ClaimQueue("tasks", "mqtt")
	require.NoError(t, err)
	require.True(t, ok)
	require.Contains(t, request(mux, "GET", "a2a/context/shared/case/note", "").Body.String(), `"offset":18`)
	require.Contains(t, request(mux, "GET", "workflows/inspect", "").Body.String(), `"check":"approval"`)
	require.Equal(t, 200, request(mux, "POST", "workflows/inspect/approve/check", "{}").Code)
	require.Contains(t, request(mux, "GET", "workflows/inspect", "").Body.String(), `"check":"queued"`)
	n.Close()
	_, err = tasks.Submit(jobs.Spec{ID: "stale", Queue: "tasks", Input: []byte("{}")})
	require.ErrorIs(t, err, ErrStandby)
}
