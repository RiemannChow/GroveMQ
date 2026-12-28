package workflow

import (
	"context"
	"github.com/stretchr/testify/require"
	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/rules"
	"github.com/turtacn/grovemq/pkg/storage"
	"testing"
	"time"
)

func TestRuleRoutesOnlyMatchingEventsOnce(t *testing.T) {
	db := storage.NewMemStore()
	c, _ := jobs.New(db, "n", directory{}, time.Minute)
	e, _ := New(db, "n", c)
	re := rules.NewRuleEngine(nil)
	defer re.Close()
	re.RegisterAction(Action, e)
	params := map[string]any{"org": "o", "unit": "u", "name": "inspect", "steps": []Step{{ID: "inspect", Skill: "s"}}}
	err := re.CreateRule(rules.Rule{ID: "hot", Status: rules.RuleStatusEnabled, SQL: "topic LIKE 'plant/%' AND payload.temp > 40", Actions: []rules.Action{{Type: Action, Parameters: params}}})
	require.NoError(t, err)
	for _, body := range []string{`{"eventId":"a","temp":10}`, `{"eventId":"b","temp":45}`, `{"eventId":"b","temp":45}`} {
		require.NoError(t, re.ProcessMessage(context.Background(), &rules.RuleContext{Topic: "plant/t", Payload: []byte(body)}))
	}
	require.Len(t, e.IDs(false), 1)
	j, ok, err := c.Claim("a")
	require.NoError(t, err)
	require.True(t, ok)
	require.Contains(t, string(j.Input), `"eventId":"b"`)
	_, err = e.Execute(context.Background(), &rules.RuleContext{Topic: "plant/t", Payload: []byte(`{"temp":51}`)}, params)
	require.Error(t, err)
}
