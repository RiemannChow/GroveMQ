// Package workflow coordinates durable DAGs over leased A2A jobs.
package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/a2a/scheduler"
	"github.com/turtacn/grovemq/pkg/rules"
	"github.com/turtacn/grovemq/pkg/storage"
)

type Step struct {
	Placement    string   `json:"placement,omitempty"`
	MaxLatencyMS int      `json:"maxLatencyMs,omitempty"`
	ID           string   `json:"id"`
	Skill        string   `json:"skill"`
	Needs        []string `json:"needs,omitempty"`
	When         string   `json:"when,omitempty"`
	Approval     bool     `json:"approval,omitempty"`
	OnFailure    bool     `json:"onFailure,omitempty"`
}
type Definition struct {
	ID    string          `json:"id"`
	Org   string          `json:"org"`
	Unit  string          `json:"unit"`
	Input json.RawMessage `json:"input"`
	Steps []Step          `json:"steps"`
}
type Run struct {
	Definition
	State    string            `json:"state"`
	Nodes    map[string]string `json:"nodes"`
	Approved map[string]bool   `json:"approved"`
}
type Engine struct {
	mu     sync.Mutex
	store  storage.Store
	tasks  *jobs.Coordinator
	prefix string
	runs   map[string]Run
}

var identifier = regexp.MustCompile("^[a-zA-Z0-9_-]{1,40}$")

func (s Step) demand(d Definition) scheduler.Demand {
	return scheduler.Demand{Org: d.Org, Unit: d.Unit, Skill: s.Skill, Placement: s.Placement, MaxLatencyMS: s.MaxLatencyMS}
}

func Validate(d Definition) error {
	if !identifier.MatchString(d.ID) || d.Org == "" || d.Unit == "" || len(d.Steps) == 0 || len(d.Steps) > 64 || !json.Valid(d.Input) {
		return jobs.ErrInvalid
	}
	nodes := map[string]Step{}
	for _, s := range d.Steps {
		if !identifier.MatchString(s.ID) || !s.demand(d).Valid() || nodes[s.ID].ID != "" || s.OnFailure && len(s.Needs) == 0 {
			return jobs.ErrInvalid
		}
		if _, err := rules.NewSimpleSQLParser().Parse(s.When); err != nil {
			return jobs.ErrInvalid
		}
		nodes[s.ID] = s
	}
	seen := map[string]int{}
	var visit func(string) bool
	visit = func(id string) bool {
		if nodes[id].ID == "" || seen[id] == 1 {
			return false
		}
		if seen[id] == 2 {
			return true
		}
		seen[id] = 1
		for _, dep := range nodes[id].Needs {
			if !visit(dep) {
				return false
			}
		}
		seen[id] = 2
		return true
	}
	for id := range nodes {
		if !visit(id) {
			return jobs.ErrInvalid
		}
	}
	return nil
}

func New(store storage.Store, node string, tasks *jobs.Coordinator) (*Engine, error) {
	scanner, ok := store.(interface {
		ForEach(func(string, []byte) error) error
	})
	if !ok || tasks == nil {
		return nil, jobs.ErrInvalid
	}
	e := &Engine{store: store, tasks: tasks, prefix: fmt.Sprintf("flow:%d:%s:", len(node), node), runs: map[string]Run{}}
	err := scanner.ForEach(func(key string, raw []byte) error {
		if !strings.HasPrefix(key, e.prefix) {
			return nil
		}
		var r Run
		if json.Unmarshal(raw, &r) != nil || e.prefix+r.ID != key || Validate(r.Definition) != nil || r.Nodes == nil || r.Approved == nil {
			return errors.New("invalid workflow checkpoint")
		}
		e.runs[r.ID] = r
		return nil
	})
	return e, err
}

func clone(r Run) Run {
	raw, _ := json.Marshal(r)
	var out Run
	_ = json.Unmarshal(raw, &out)
	return out
}
func (e *Engine) save(r Run) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if err = e.store.Set(e.prefix+r.ID, raw); err != nil {
		return err
	}
	e.runs[r.ID] = clone(r)
	return nil
}
func (e *Engine) Submit(d Definition) (Run, error) {
	if err := Validate(d); err != nil {
		return Run{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if existing, ok := e.runs[d.ID]; ok {
		a, _ := json.Marshal(d)
		b, _ := json.Marshal(existing.Definition)
		if string(a) != string(b) {
			return Run{}, jobs.ErrConflict
		}
		return clone(existing), nil
	}
	r := Run{Definition: d, State: "running", Nodes: map[string]string{}, Approved: map[string]bool{}}
	for _, s := range d.Steps {
		r.Nodes[s.ID] = "waiting"
	}
	if err := e.save(r); err != nil {
		return Run{}, err
	}
	return e.advance(r)
}

func jobID(run, step string) string { return fmt.Sprintf("wf_%d_%s_%s", len(run), run, step) }
func (e *Engine) advance(r Run) (Run, error) {
	if r.State != "running" {
		return r, nil
	}
	changed := false
	for _, s := range r.Steps {
		before := r.Nodes[s.ID]
		if before == "completed" || before == "dead" || before == "skipped" {
			continue
		}
		ready, failed, blocked := true, false, false
		values := map[string]json.RawMessage{}
		for _, id := range s.Needs {
			switch r.Nodes[id] {
			case "completed":
				dep, err := e.tasks.Get(jobID(r.ID, id))
				if err != nil {
					return Run{}, err
				}
				values[id] = dep.Result
			case "dead":
				failed = true
			case "skipped":
				blocked = true
			default:
				ready = false
			}
		}
		if !ready {
			continue
		}
		skip := s.OnFailure != failed || (blocked && !s.OnFailure)
		if s.When != "" && !skip {
			cond, err := rules.NewSimpleSQLParser().Parse(s.When)
			if err != nil {
				return Run{}, err
			}
			payload := r.Input
			if len(s.Needs) > 0 && !failed {
				payload = values[s.Needs[0]]
			}
			ok, err := cond.Evaluate(&rules.RuleContext{Payload: payload})
			if err != nil {
				return Run{}, err
			}
			skip = !ok
		}
		switch {
		case skip:
			r.Nodes[s.ID] = "skipped"
		case s.Approval && !r.Approved[s.ID]:
			r.Nodes[s.ID] = "approval"
		default:
			input, err := json.Marshal(map[string]any{"input": r.Input, "results": values, "run": r.ID, "step": s.ID})
			if err != nil {
				return Run{}, err
			}
			// A deterministic ID closes the crash window between job and run writes.
			job, err := e.tasks.Submit(jobs.Spec{ID: jobID(r.ID, s.ID), Demand: s.demand(r.Definition), Input: input, RetryMS: 1000})
			if err != nil {
				return Run{}, err
			}
			r.Nodes[s.ID] = job.State
		}
		changed = changed || r.Nodes[s.ID] != before
	}
	done, failed := true, false
	for _, status := range r.Nodes {
		switch status {
		case "dead":
			failed = true
		case "completed", "skipped":
		default:
			done = false
		}
	}
	if done {
		r.State = "completed"
		if failed {
			r.State = "failed"
		}
		changed = true
	}
	if changed {
		if err := e.save(r); err != nil {
			return Run{}, err
		}
	}
	return r, nil
}

func (e *Engine) Get(id string) (Run, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	r, ok := e.runs[id]
	if !ok {
		return Run{}, jobs.ErrNotFound
	}
	return e.advance(clone(r))
}
func (e *Engine) Approve(id, step string) (Run, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	r, ok := e.runs[id]
	if !ok {
		return Run{}, jobs.ErrNotFound
	}
	if r.Nodes[step] != "approval" {
		return Run{}, jobs.ErrConflict
	}
	r = clone(r)
	r.Approved[step] = true
	if err := e.save(r); err != nil {
		return Run{}, err
	}
	return e.advance(r)
}
func (e *Engine) IDs(active bool) []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	ids := []string{}
	for id, r := range e.runs {
		if !active || r.State == "running" {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}
func (e *Engine) Start(parent context.Context) func() {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				for _, id := range e.IDs(true) {
					if _, err := e.Get(id); err != nil {
						log.Printf("workflow %s: %v", id, err)
					}
				}
			}
		}
	}()
	return func() { cancel(); <-done }
}
