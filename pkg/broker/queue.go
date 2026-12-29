package broker

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strings"
	"time"

	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/a2a/scheduler"
	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/session"
	"github.com/turtacn/grovemq/pkg/topic"
)

const queuePrefix = "$grove/queue/"

var queueName = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")

type queueCommand struct {
	ID          string          `json:"id"`
	Epoch       uint64          `json:"epoch"`
	Data        json.RawMessage `json:"data"`
	Priority    int             `json:"priority"`
	MaxAttempts int             `json:"maxAttempts"`
	DelayMS     int64           `json:"delayMs"`
	RetryMS     int64           `json:"retryMs"`
	RunAt       time.Time       `json:"runAt"`
	Reason      string          `json:"reason"`
	Permanent   bool            `json:"permanent"`
}

func (b *Broker) executeQueue(queue, action, worker string, p queueCommand) (*jobs.Job, error) {
	tasks, err := b.currentTasks()
	if err != nil {
		return nil, err
	}
	switch action {
	case "publish":
		j, err := tasks.Submit(jobs.Spec{ID: p.ID, Queue: queue, Demand: scheduler.Demand{Priority: p.Priority}, Input: p.Data, MaxAttempts: p.MaxAttempts, DelayMS: p.DelayMS, RunAt: p.RunAt, RetryMS: p.RetryMS})
		return &j, err
	case "claim":
		j, ok, err := tasks.ClaimQueue(queue, worker)
		if !ok {
			return nil, err
		}
		return &j, nil
	case "ack", "nack", "heartbeat", "release":
		previous, err := tasks.Get(p.ID)
		if err != nil {
			return nil, err
		}
		if previous.Queue != queue {
			return nil, jobs.ErrNotFound
		}
		if action == "ack" {
			action = "complete"
			if p.Data == nil {
				p.Data = json.RawMessage("null")
			}
		}
		j, err := tasks.Update(p.ID, action, jobs.Update{Worker: worker, Epoch: p.Epoch, Data: p.Data, Reason: p.Reason, Permanent: p.Permanent})
		return &j, err
	default:
		return nil, jobs.ErrInvalid
	}
}

// Commands are consumed locally. Never fan out worker leases or use a client-
// supplied reply topic. Protocol ACKs are independent of the business result.
func (b *Broker) queueCommand(client, name string, raw []byte, retain bool) error {
	parts := strings.Split(strings.TrimPrefix(name, queuePrefix), "/")
	if len(parts) != 2 || !queueName.MatchString(parts[0]) || retain || len(raw) > 1<<20 || strings.ContainsAny(client, "+#") {
		return jobs.ErrInvalid
	}
	queue, action := parts[0], parts[1]
	reply := queuePrefix + queue + "/reply/" + client
	ps := b.persistentSessionMgr.GetSession(client)
	if ps == nil {
		return jobs.ErrInvalid
	}
	qos, ok := ps.SubscriptionsSnapshot()[reply]
	value, err := b.sessions.Get(client)
	mb, live := value.(*actor.Mailbox)
	if !ok || err != nil || !live {
		return errors.New("subscribe to the exact queue reply topic before issuing commands")
	}
	var cmd queueCommand
	var result *jobs.Job
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&cmd) != nil || dec.Decode(new(any)) != io.EOF {
		err = jobs.ErrInvalid
	} else {
		result, err = b.executeQueue(queue, action, client, cmd)
	}
	response := struct {
		Action string    `json:"action"`
		Job    *jobs.Job `json:"job"`
		Error  string    `json:"error,omitempty"`
	}{Action: action, Job: result}
	if err != nil {
		if !errors.Is(err, errTaskStandby) && !errors.Is(err, jobs.ErrInvalid) && !errors.Is(err, jobs.ErrConflict) && !errors.Is(err, jobs.ErrNotFound) {
			return err
		}
		response.Job = nil
		response.Error = err.Error()
	}
	payload, err := json.Marshal(response)
	if err != nil {
		return err
	}
	return b.deliverToSubscriber(&topic.Subscription{ClientID: client, Mailbox: mb, QoS: qos}, session.Publish{Topic: reply, Payload: payload, QoS: min(qos, byte(1)), ContentType: "application/json"})
}
