package broker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/a2a/scheduler"
)

var errTaskStandby = errors.New("task coordinator unavailable, retry on the active broker")

// Resolve once per operation so a lease acquired in one term is never
// acknowledged against a different in-memory coordinator.
func (b *Broker) currentTasks() (*jobs.Coordinator, error) {
	if b.taskSource != nil {
		c, err := b.taskSource()
		if err != nil || c == nil {
			return nil, errTaskStandby
		}
		return c, nil
	}
	if b.tasks == nil {
		return nil, errTaskStandby
	}
	return b.tasks, nil
}

type scheduled struct {
	ID       string          `json:"id"`
	Topic    string          `json:"topic"`
	Payload  json.RawMessage `json:"payload"`
	QoS      byte            `json:"qos"`
	RunAt    time.Time       `json:"runAt"`
	DelayMS  int64           `json:"delayMs"`
	Priority int             `json:"priority"`
}

func (b *Broker) schedulePublication(p scheduled) (jobs.Job, error) {
	if p.Topic == "" || len(p.Topic) > 65535 || strings.HasPrefix(p.Topic, "$") || strings.ContainsAny(p.Topic, "+#\x00") || p.QoS > 2 || !json.Valid(p.Payload) {
		return jobs.Job{}, jobs.ErrInvalid
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return jobs.Job{}, err
	}
	tasks, err := b.currentTasks()
	if err != nil {
		return jobs.Job{}, err
	}
	return tasks.Submit(jobs.Spec{ID: p.ID, Queue: jobs.PublishQueue, Input: raw, Demand: scheduler.Demand{Priority: p.Priority}, RunAt: p.RunAt, DelayMS: p.DelayMS, RetryMS: 1000})
}

func (b *Broker) pumpScheduled(ctx context.Context) error {
	tasks, err := b.currentTasks()
	if err != nil {
		return err
	}
	for i := 0; i < 64 && ctx.Err() == nil; i++ {
		j, ok, err := tasks.ClaimQueue(jobs.PublishQueue, "$timer")
		if err != nil || !ok {
			return err
		}
		var p scheduled
		action := "complete"
		u := jobs.Update{Epoch: j.Epoch, Worker: j.Worker, Data: json.RawMessage("true")}
		err = json.Unmarshal(j.Input, &p)
		if err == nil {
			err = b.processPublish(j.Worker, p.Topic, p.Payload, p.QoS, false, nil, "", nil, "application/json")
		}
		if err != nil {
			action = "nack"
			u.Reason = err.Error()
		}
		if _, err = tasks.Update(j.ID, action, u); err != nil {
			return err
		}
	}
	return nil
}

func (b *Broker) RegisterSchedules(mux *http.ServeMux) {
	const base = "/api/v5/schedules"
	reply := func(w http.ResponseWriter, j jobs.Job, err error) {
		switch {
		case errors.Is(err, errTaskStandby):
			w.Header().Set("Retry-After", "1")
			http.Error(w, err.Error(), 503)
		case errors.Is(err, jobs.ErrNotFound):
			http.Error(w, "unknown schedule", 404)
		case errors.Is(err, jobs.ErrInvalid):
			http.Error(w, "invalid schedule", 400)
		case errors.Is(err, jobs.ErrConflict):
			http.Error(w, "schedule conflict", 409)
		case err != nil:
			http.Error(w, "cannot save schedule", 503)
		default:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(j)
		}
	}
	mux.HandleFunc("POST "+base, func(w http.ResponseWriter, r *http.Request) {
		var p scheduled
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		d.DisallowUnknownFields()
		if d.Decode(&p) != nil || d.Decode(new(any)) != io.EOF {
			http.Error(w, "invalid schedule", 400)
			return
		}
		j, err := b.schedulePublication(p)
		reply(w, j, err)
	})
	mux.HandleFunc("GET "+base+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		tasks, err := b.currentTasks()
		if err != nil {
			reply(w, jobs.Job{}, err)
			return
		}
		j, err := tasks.Get(r.PathValue("id"))
		if err == nil && j.Queue != jobs.PublishQueue {
			err = jobs.ErrNotFound
		}
		reply(w, j, err)
	})
	mux.HandleFunc("DELETE "+base+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		tasks, err := b.currentTasks()
		if err != nil {
			reply(w, jobs.Job{}, err)
			return
		}
		j, err := tasks.CancelScheduled(r.PathValue("id"))
		reply(w, j, err)
	})
}

// StartTasks installs a single node-local coordinator. Stop joins the timer
// before the broker closes its state store.
func (b *Broker) StartTasks(parent context.Context, c *jobs.Coordinator) func() {
	b.tasks = c
	return b.startTimer(parent)
}

// StartHATasks is installed before accepting connections. A nil or
// unavailable coordinator keeps queue topics reserved while on standby.
func (b *Broker) StartHATasks(parent context.Context, source func() (*jobs.Coordinator, error)) func() {
	b.taskSource = source
	return b.startTimer(parent)
}

func (b *Broker) startTimer(parent context.Context) func() {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if err := b.pumpScheduled(ctx); err != nil && !errors.Is(err, errTaskStandby) {
					log.Printf("scheduled publish: %v", err)
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}
