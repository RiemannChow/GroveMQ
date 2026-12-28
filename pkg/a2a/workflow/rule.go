package workflow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"github.com/turtacn/grovemq/pkg/rules"
)

const Action rules.ActionType = "workflow"

type trigger struct {
	Name     string `json:"name"`
	Org      string `json:"org"`
	Unit     string `json:"unit"`
	Steps    []Step `json:"steps"`
	EventKey string `json:"eventKey"`
}

func parse(params map[string]any) (trigger, error) {
	var t trigger
	data, err := json.Marshal(params)
	if err != nil {
		return t, err
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err = d.Decode(&t); err != nil {
		return t, err
	}
	if t.EventKey == "" {
		t.EventKey = "eventId"
	}
	return t, Validate(Definition{ID: t.Name, Org: t.Org, Unit: t.Unit, Steps: t.Steps, Input: json.RawMessage("null")})
}

func (e *Engine) Validate(params map[string]any) error { _, err := parse(params); return err }
func (e *Engine) GetSchema() map[string]any {
	return map[string]any{"type": "object", "required": []string{"name", "org", "unit", "steps"}, "properties": map[string]any{
		"name": map[string]string{"type": "string"}, "org": map[string]string{"type": "string"}, "unit": map[string]string{"type": "string"}, "eventKey": map[string]string{"type": "string", "default": "eventId"}, "steps": map[string]string{"type": "array"}}}
}

// Execute keys each run by logical event, not the MQTT packet identifier,
// which is only unique while a transaction is outstanding.
func (e *Engine) Execute(ctx context.Context, msg *rules.RuleContext, params map[string]any) (*rules.ActionResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t, err := parse(params)
	if err != nil {
		return nil, err
	}
	var input map[string]json.RawMessage
	var id string
	if json.Unmarshal(msg.Payload, &input) != nil || json.Unmarshal(input[t.EventKey], &id) != nil || id == "" {
		return nil, fmt.Errorf("workflow requires nonempty string field %q", t.EventKey)
	}
	key, _ := json.Marshal([]string{t.Org, t.Unit, t.Name, msg.Topic, id})
	hash := sha256.Sum256(key)
	run, err := e.Submit(Definition{ID: fmt.Sprintf("evt_%x", hash[:16]), Org: t.Org, Unit: t.Unit, Steps: t.Steps, Input: msg.Payload})
	if err != nil {
		return nil, err
	}
	return &rules.ActionResult{Success: true, Output: run.ID, Timestamp: time.Now().UTC()}, nil
}
