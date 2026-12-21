package gateway

import (
	"context"
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/registry"
	"github.com/turtacn/grovemq/pkg/a2a/scheduler"
	"github.com/turtacn/grovemq/pkg/a2a/schema"
	"github.com/turtacn/grovemq/pkg/a2a/task"
	"testing"
)

type liveDirectory struct{}

func (liveDirectory) List() []registry.Entry {
	return []registry.Entry{{Address: "org/u/w", OrgID: "org", UnitID: "u", Status: registry.StatusOnline, Card: &schema.AgentCard{Skills: []schema.AgentSkill{{ID: "vision"}}}}}
}
func TestGatewayScheduledAgent(t *testing.T) {
	b := NewMemoryBridge()
	b.Register("org/u/w", func(_ context.Context, address string, req *task.Request, props map[string][]byte) (any, *task.SemanticError) {
		require.Equal(t, "org/u/w", address)
		require.Equal(t, []byte("operator"), props[PropertyPrincipal])
		return task.NewTask("task", "ctx"), nil
	})
	h := NewHandlerWithAuth(b, nil, &AuthConfig{Tokens: map[string]string{"test": "operator"}})
	h.SetScheduler(scheduler.New(liveDirectory{}))
	body := `{"jsonrpc":"2.0","id":"1","method":"message/send","params":{"message":{"messageId":"msg"}}}`
	headers := map[string]string{"Authorization": "Bearer test"}
	path := PathPrefix + "org/u/auto?skill=vision"
	require.Equal(t, 401, postRPC(t, h, path, body, nil).Code)
	out := postRPC(t, h, path, body, headers)
	require.Equal(t, 200, out.Code, out.Body.String())
	require.Equal(t, "org/u/w", out.Header().Get("GroveMQ-Agent"))
	require.Equal(t, 503, postRPC(t, h, path+"&gpu=1", body, headers).Code)
	require.Equal(t, 400, postRPC(t, h, path+"&priority=10", body, headers).Code)
}
