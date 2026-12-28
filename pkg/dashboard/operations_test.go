package dashboard

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/a2a/registry"
	"github.com/turtacn/grovemq/pkg/a2a/workflow"
	"github.com/turtacn/grovemq/pkg/admin"
	"github.com/turtacn/grovemq/pkg/storage"
)

type idleDirectory struct{}

func (idleDirectory) Get(string) (*registry.Entry, bool) { return nil, false }

func operationsServer(t *testing.T) *Server {
	t.Helper()
	db := storage.NewMemStore()
	c, err := jobs.New(db, "test", idleDirectory{}, time.Minute)
	require.NoError(t, err)
	engine, err := workflow.New(db, "test", c)
	require.NoError(t, err)
	api := admin.NewAPIServer(nil, &mockBrokerInterface{})
	api.Mount(engine.RegisterRoutes)
	api.Mount(c.RegisterRoutes)
	s, err := NewServer(DefaultConfig(), api, nil, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	return s
}

func TestOperationsDashboardAndApproval(t *testing.T) {
	s := operationsServer(t)
	call := func(method, path, body string, auth bool, code int) string {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if auth {
			req.SetBasicAuth(s.config.Username, s.config.Password)
		}
		w := httptest.NewRecorder()
		s.mux.ServeHTTP(w, req)
		require.Equal(t, code, w.Code, w.Body.String())
		return w.Body.String()
	}
	call("GET", "/operations", "", false, 302)
	call("GET", "/api/v5/workflows", "", false, 401)
	call("POST", "/operations", "", true, 405)
	page := call("GET", "/operations", "", true, 200)
	for _, asset := range []string{"/static/css/operations.css", "/static/js/operations.js"} {
		require.Contains(t, page, asset)
		require.NotEmpty(t, call("GET", asset, "", true, 200))
	}
	const base = "/api/v5/workflows"
	run := call("POST", base, `{"id":"demo","org":"o","unit":"u","input":{},"steps":[{"id":"inspect","skill":"diag","approval":true,"placement":"prefer-edge"}]}`, true, 200)
	require.Contains(t, run, `"inspect":"approval"`)
	require.JSONEq(t, `["demo"]`, call("GET", base, "", true, 200))
	call("POST", base+"/demo/approve/inspect", "{}", true, 200)
	require.Contains(t, call("GET", base+"/demo", "", true, 200), `"inspect":"queued"`)
}
