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
	return b.tasks.Submit(jobs.Spec{ID: p.ID, Queue: jobs.PublishQueue, Input: raw, Demand: scheduler.Demand{Priority: p.Priority}, RunAt: p.RunAt, DelayMS: p.DelayMS, RetryMS: 1000})
}

func (b *Broker) pumpScheduled(ctx context.Context) error {
	for i := 0; i < 64 && ctx.Err() == nil; i++ {
		j, ok, err := b.tasks.ClaimQueue(jobs.PublishQueue, "$timer")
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
		if _, err = b.tasks.Update(j.ID, action, u); err != nil {
			return err
		}
	}
	return nil
}

func (b *Broker) RegisterSchedules(mux *http.ServeMux) {
	const base = "/api/v5/schedules"
	reply := func(w http.ResponseWriter, j jobs.Job, err error) {
		switch {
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
		j, err := b.tasks.Get(r.PathValue("id"))
		if err == nil && j.Queue != jobs.PublishQueue {
			err = jobs.ErrNotFound
		}
		reply(w, j, err)
	})
	mux.HandleFunc("DELETE "+base+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		j, err := b.tasks.CancelScheduled(r.PathValue("id"))
		reply(w, j, err)
	})
}

// StartTasks installs a single node-local coordinator. Stop joins the timer
// before the broker closes its state store.
func (b *Broker) StartTasks(parent context.Context, c *jobs.Coordinator) func() {
	b.tasks = c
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
				if err := b.pumpScheduled(ctx); err != nil {
					log.Printf("scheduled publish: %v", err)
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}
