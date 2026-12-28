package broker

import (
	"encoding/json"
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/session"
	"testing"
	"time"
)

func TestMQTTTaskQueueOwnershipAndDLQ(t *testing.T) {
	b := newPipeBroker(t)
	c, err := jobs.New(b.GetStateStore(), "node", nil, time.Minute)
	require.NoError(t, err)
	b.tasks = c
	clients := map[string]*actor.Mailbox{}
	for _, id := range []string{"a", "b"} {
		_, err := b.persistentSessionMgr.CreateOrResumeSession(id, true, 0)
		require.NoError(t, err)
		mb := actor.NewMailbox(8)
		clients[id] = mb
		require.NoError(t, b.sessions.Set(id, mb))
		require.NoError(t, b.persistentSessionMgr.AddSubscription(id, queuePrefix+"q/reply/"+id, 0))
	}
	call := func(id, op, raw string) string {
		require.NoError(t, b.processPublish(id, queuePrefix+"q/"+op, []byte(raw), 1, false, nil, "", nil, ""))
		require.Len(t, clients[id].Chan(), 1)
		return string((<-clients[id].Chan()).(session.Publish).Payload)
	}
	msg := `{"id":"t1","data":{"n":3},"maxAttempts":1}`
	require.Contains(t, call("a", "publish", msg), "queued")
	require.Contains(t, call("a", "publish", msg), "queued")
	require.Contains(t, call("b", "claim", "{}"), "running")
	require.JSONEq(t, `{"job":null,"action":"claim"}`, call("a", "claim", "{}"))
	require.Contains(t, call("a", "ack", `{"id":"t1","epoch":1}`), "error")
	require.Contains(t, call("b", "nack", `{"id":"t1","epoch":1,"reason":"failed"}`), "dead")
	_, err = c.Redrive("t1", 1)
	require.NoError(t, err)
	require.Contains(t, call("a", "claim", "{}"), "running")
	for range 2 {
		result := call("a", "ack", `{"id":"t1","epoch":2}`)
		require.True(t, json.Valid([]byte(result)))
		require.Contains(t, result, "completed")
	}
}
