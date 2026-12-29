// Package jobs coordinates cooperative workers. The configured broker is the
// single writer for its job namespace. Workers own their checkpoint format.
package jobs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/turtacn/grovemq/pkg/a2a/registry"
	"github.com/turtacn/grovemq/pkg/a2a/scheduler"
	"github.com/turtacn/grovemq/pkg/storage"
)

type Spec struct {
	Queue       string           `json:"queue,omitempty"`
	RunAt       time.Time        `json:"runAt,omitempty"`
	DelayMS     int64            `json:"delayMs,omitempty"`
	RetryMS     int64            `json:"retryMs,omitempty"`
	MaxAttempts int              `json:"maxAttempts,omitempty"`
	ID          string           `json:"id"`
	Demand      scheduler.Demand `json:"demand"`
	Input       json.RawMessage  `json:"input"`
}

type Job struct {
	Available time.Time `json:"available"`
	Failures  int       `json:"failures,omitempty"`
	Redrives  int       `json:"redrives,omitempty"`
	Reason    string    `json:"reason,omitempty"`
	FailedAt  time.Time `json:"failedAt,omitempty"`
	Spec
	Created    time.Time       `json:"created"`
	State      string          `json:"state"`
	Worker     string          `json:"worker,omitempty"`
	Epoch      uint64          `json:"epoch"`
	Deadline   *time.Time      `json:"deadline,omitempty"`
	Revision   uint64          `json:"revision"`
	Checkpoint json.RawMessage `json:"checkpoint,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
}

type Update struct {
	Reason    string          `json:"reason,omitempty"`
	Permanent bool            `json:"permanent,omitempty"`
	Worker    string          `json:"worker"`
	Epoch     uint64          `json:"epoch"`
	Revision  uint64          `json:"revision"`
	Data      json.RawMessage `json:"data,omitempty"`
}
type Directory interface {
	Get(string) (*registry.Entry, bool)
}
type Coordinator struct {
	dispatch *scheduler.Scheduler
	mu       sync.Mutex
	dir      Directory
	store    storage.Store
	prefix   string
	jobs     map[string]Job
	now      func() time.Time
	lease    time.Duration
}

var (
	ErrInvalid  = errors.New("invalid job or update")
	ErrConflict = errors.New("stale lease, revision or conflicting submission")
	ErrNotFound = errors.New("job not found")
	validID     = regexp.MustCompile("^[a-zA-Z0-9_-]{1,96}$")
)

func New(store storage.Store, node string, dir Directory, lease time.Duration) (*Coordinator, error) {
	if lease <= 0 {
		return nil, ErrInvalid
	}
	scanner, ok := store.(interface {
		ForEach(func(string, []byte) error) error
	})
	if !ok {
		return nil, errors.New("job storage must support recovery")
	}
	c := &Coordinator{store: store, prefix: fmt.Sprintf("job:%d:%s:", len(node), node), dir: dir, jobs: map[string]Job{}, now: time.Now, lease: lease}
	err := scanner.ForEach(func(key string, raw []byte) error {
		if !strings.HasPrefix(key, c.prefix) {
			return nil
		}
		var j Job
		if json.Unmarshal(raw, &j) != nil || key != c.prefix+j.ID || !validID.MatchString(j.ID) || !j.Spec.valid() || (j.State == "running" && j.Deadline == nil) || (j.State != "queued" && j.State != "running" && j.State != "completed" && j.State != "dead" && j.State != "canceled") {
			return fmt.Errorf("invalid job record %q", key)
		}
		c.jobs[j.ID] = j
		return nil
	})
	if err != nil {
		return nil, err
	}
	return c, nil
}

func (j Job) clone() Job {
	j.Input = bytes.Clone(j.Input)
	j.Result = bytes.Clone(j.Result)
	j.Checkpoint = bytes.Clone(j.Checkpoint)
	if j.Deadline != nil {
		d := *j.Deadline
		j.Deadline = &d
	}
	return j
}

func (j Job) allocation() scheduler.Lease {
	if j.State != "running" || j.Deadline == nil {
		return scheduler.Lease{}
	}
	return scheduler.Lease{Address: j.Worker, GPU: j.Demand.GPU, Until: *j.Deadline}
}

// UseScheduler restores live job reservations before serving gateway requests.
func (c *Coordinator) UseScheduler(s *scheduler.Scheduler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dispatch = s
	for id, j := range c.jobs {
		if j.Queue == "" && j.active(c.now()) {
			_ = s.CommitLease(c.prefix+id, j.allocation(), nil, func() error { return nil })
		}
	}
}

// DetachScheduler retires only this coordinator's local reservations.
// The lease records in storage stay intact for the incoming owner.
func (c *Coordinator) DetachScheduler() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dispatch == nil {
		return
	}
	for id, j := range c.jobs {
		if j.Queue == "" && j.State == "running" {
			_ = c.dispatch.CommitLease(c.prefix+id, scheduler.Lease{}, nil, func() error { return nil })
		}
	}
	c.dispatch = nil
}

// A failed write must never publish a new lease or a successful completion.
func (c *Coordinator) save(j Job) (Job, error) {
	raw, err := json.Marshal(j)
	if err != nil {
		return Job{}, err
	}
	write := func() error { return c.store.Set(c.prefix+j.ID, raw) }
	if j.Queue == "" && c.dispatch != nil && (j.State == "running" || c.jobs[j.ID].State == "running") {
		var limit *scheduler.Offer
		if j.State == "running" && j.Epoch != c.jobs[j.ID].Epoch {
			agent, ok := c.dir.Get(j.Worker)
			if !ok || agent == nil {
				return Job{}, scheduler.ErrUnavailable
			}
			o, ok := scheduler.Match(*agent, j.Demand)
			if !ok {
				return Job{}, scheduler.ErrUnavailable
			}
			limit = &o
		}
		err = c.dispatch.CommitLease(c.prefix+j.ID, j.allocation(), limit, write)
	} else {
		err = write()
	}
	if err != nil {
		return Job{}, err
	}
	c.jobs[j.ID] = j.clone()
	return j.clone(), nil
}

func (c *Coordinator) Submit(spec Spec) (Job, error) {
	if !spec.valid() || (spec.Queue == "" && c.dir == nil) {
		return Job{}, ErrInvalid
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.jobs[spec.ID]; ok {
		if old.Queue == spec.Queue && old.RunAt.Equal(spec.RunAt) && old.DelayMS == spec.DelayMS && old.RetryMS == spec.RetryMS && old.MaxAttempts == spec.MaxAttempts && old.Demand == spec.Demand && same(old.Input, spec.Input) {
			return old.clone(), nil
		}
		return Job{}, ErrConflict
	}
	now := c.now().UTC()
	due := spec.RunAt
	if due.IsZero() {
		due = now.Add(time.Duration(spec.DelayMS) * time.Millisecond)
	}
	return c.save(Job{Spec: spec, Created: now, Available: due, State: "queued"})
}

func same(a, b []byte) bool {
	var x, y bytes.Buffer
	return json.Compact(&x, a) == nil && json.Compact(&y, b) == nil && bytes.Equal(x.Bytes(), y.Bytes())
}

func (j Job) active(now time.Time) bool {
	return j.State == "running" && j.Deadline != nil && now.Before(*j.Deadline)
}

func (c *Coordinator) Get(id string) (Job, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	j, ok := c.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	if j.State == "running" && !j.active(c.now()) {
		j.State = "expired"
	}
	return j.clone(), nil
}

// Claim atomically reassigns expired jobs on the next compatible worker poll.
// Reuse the checkpoint, but always fence the previous owner with a new epoch.
func (c *Coordinator) Claim(worker string) (Job, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dir == nil {
		return Job{}, false, ErrInvalid
	}
	agent, ok := c.dir.Get(worker)
	if !ok || agent == nil || agent.Status != registry.StatusOnline {
		return Job{}, false, ErrInvalid
	}
	now := c.now().UTC()
	if err := c.expire(now); err != nil {
		return Job{}, false, err
	}
	active, gpu := 0, 0
	for _, j := range c.jobs {
		if j.Queue == "" && j.Worker == worker && j.active(now) {
			active++
			gpu += j.Demand.GPU
		}
	}
	if c.dispatch != nil {
		st := c.dispatch.Usage(worker)
		active, gpu = st.Active, st.GPUInUse
	}
	var best Job
	for _, j := range c.jobs {
		if j.Queue != "" || j.State != "queued" || j.Available.After(now) {
			continue
		}
		offer, eligible := scheduler.Match(*agent, j.Demand)
		if !eligible || active >= offer.Capacity || offer.GPU-gpu < j.Demand.GPU {
			continue
		}
		if c.dispatch != nil && !c.dispatch.CanClaim(offer, j.Demand, now.Sub(j.Available)) {
			continue
		}
		if earlier(j, best) {
			best = j
		}
	}
	return c.take(best, worker, now)
}
func (c *Coordinator) take(best Job, worker string, now time.Time) (Job, bool, error) {
	if best.ID == "" {
		return Job{}, false, nil
	}
	deadline := now.Add(c.lease)
	best.Worker = worker
	best.State = "running"
	best.Epoch++
	best.Deadline = &deadline
	saved, err := c.save(best)
	if errors.Is(err, scheduler.ErrUnavailable) {
		return Job{}, false, nil
	}
	return saved, err == nil, err
}

func (c *Coordinator) Update(id, action string, u Update) (Job, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	j, ok := c.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	if u.Worker == "" || u.Worker != j.Worker || u.Epoch != j.Epoch {
		return Job{}, ErrConflict
	}
	if action == "complete" && j.State == "completed" && same(j.Result, u.Data) {
		return j.clone(), nil
	}
	now := c.now().UTC()
	if !j.active(now) {
		return Job{}, ErrConflict
	}
	deadline := now.Add(c.lease)
	switch action {
	case "nack":
		if len(u.Reason) > 1024 {
			return Job{}, ErrInvalid
		}
		return c.fail(j, u.Reason, u.Permanent)
	case "heartbeat":
		j.Deadline = &deadline
	case "checkpoint":
		if !json.Valid(u.Data) {
			return Job{}, ErrInvalid
		}
		if u.Revision == j.Revision && same(u.Data, j.Checkpoint) {
			return j.clone(), nil
		}
		if u.Revision != j.Revision+1 {
			return Job{}, ErrConflict
		}
		j.Revision = u.Revision
		j.Checkpoint = u.Data
		j.Deadline = &deadline
	case "complete":
		if !json.Valid(u.Data) {
			return Job{}, ErrInvalid
		}
		j.State = "completed"
		j.Result = u.Data
		j.Deadline = nil
	case "release":
		j.State = "queued"
		j.Worker = ""
		j.Deadline = nil
	default:
		return Job{}, ErrInvalid
	}
	return c.save(j)
}
