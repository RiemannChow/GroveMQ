package workflow

import (
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/a2a/registry"
	"github.com/turtacn/grovemq/pkg/a2a/schema"
	"github.com/turtacn/grovemq/pkg/storage"
	"testing"
	"time"
)

type directory struct{}

func (directory) Get(id string) (*registry.Entry, bool) {
	return &registry.Entry{Address: id, OrgID: "o", UnitID: "u", Status: registry.StatusOnline, Card: &schema.AgentCard{Skills: []schema.AgentSkill{{ID: "s"}}}}, true
}
func TestParallelJoinApprovalAndRecovery(t *testing.T) {
	db := storage.NewMemStore()
	c, err := jobs.New(db, "n", directory{}, time.Minute)
	require.NoError(t, err)
	e, err := New(db, "n", c)
	require.NoError(t, err)
	d := Definition{ID: "day", Org: "o", Unit: "u", Input: []byte("{}"), Steps: []Step{{ID: "a", Skill: "s"}, {ID: "b", Skill: "s"}, {ID: "join", Skill: "s", Approval: true, Needs: []string{"a", "b"}, When: "payload.ok = 1"}}}
	r, err := e.Submit(d)
	require.NoError(t, err)
	require.Equal(t, "waiting", r.Nodes["join"])
	for _, worker := range []string{"a", "b"} {
		j, ok, err := c.Claim(worker)
		require.NoError(t, err)
		require.True(t, ok)
		_, err = c.Update(j.ID, "complete", jobs.Update{Worker: worker, Epoch: j.Epoch, Data: []byte(`{"ok":1}`)})
		require.NoError(t, err)
	}
	e, err = New(db, "n", c)
	require.NoError(t, err)
	r, err = e.Get("day")
	require.NoError(t, err)
	require.Equal(t, "approval", r.Nodes["join"])
	_, err = e.Approve("day", "join")
	require.NoError(t, err)
	j, ok, err := c.Claim("a")
	require.NoError(t, err)
	require.True(t, ok)
	require.Contains(t, string(j.Input), `"results":{"a":{"ok":1},"b":{"ok":1}}`)
	_, err = c.Update(j.ID, "complete", jobs.Update{Worker: "a", Epoch: j.Epoch, Data: []byte("true")})
	require.NoError(t, err)
	r, err = e.Get("day")
	require.NoError(t, err)
	require.Equal(t, "completed", r.State)
	d.Steps[0].Needs = []string{"join"}
	require.Error(t, Validate(d))
}
func TestCompensationOnPermanentFailure(t *testing.T) {
	db := storage.NewMemStore()
	c, _ := jobs.New(db, "n", directory{}, time.Minute)
	e, _ := New(db, "n", c)
	d := Definition{ID: "fail", Org: "o", Unit: "u", Input: []byte("{}"), Steps: []Step{{ID: "a", Skill: "s"}, {ID: "undo", Skill: "s", OnFailure: true, Needs: []string{"a"}}}}
	_, err := e.Submit(d)
	require.NoError(t, err)
	j, _, err := c.Claim("x")
	require.NoError(t, err)
	_, err = c.Update(j.ID, "nack", jobs.Update{Worker: "x", Epoch: j.Epoch, Permanent: true})
	require.NoError(t, err)
	r, err := e.Get("fail")
	require.NoError(t, err)
	require.Equal(t, "queued", r.Nodes["undo"])
}
