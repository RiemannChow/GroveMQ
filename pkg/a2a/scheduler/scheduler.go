// Package scheduler dispatches explicit skill requests to online A2A agents.
package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/turtacn/grovemq/pkg/a2a/registry"
)

type Directory interface{ List() []registry.Entry }

type Demand struct {
	Placement    string `json:"placement,omitempty"`
	MaxLatencyMS int    `json:"maxLatencyMs,omitempty"`
	Org          string `json:"org"`
	Unit         string `json:"unit"`
	Skill        string `json:"skill"`
	GPU          int    `json:"gpu,omitempty"`
	MaxCost      int    `json:"maxCost,omitempty"`
	Priority     int    `json:"priority,omitempty"`
}

func (d Demand) Valid() bool {
	return validPlacement(d.Placement) && d.MaxLatencyMS >= 0 && d.Org != "" && d.Unit != "" && strings.TrimSpace(d.Skill) != "" && d.GPU >= 0 && d.MaxCost >= 0 && d.Priority >= 0 && d.Priority <= 9
}

type Offer struct {
	Site      string `json:"site,omitempty"`
	Peer      string `json:"peer,omitempty"`
	LatencyMS int    `json:"latencyMs,omitempty"`
	Capacity  int    `json:"capacity"`
	GPU       int    `json:"gpu"`
	Cost      int    `json:"cost"`
}

type Stats struct {
	Jobs     int     `json:"jobs"`
	Active   int     `json:"active"`
	GPUInUse int     `json:"gpuInUse"`
	Calls    int64   `json:"calls"`
	Failures int64   `json:"failures"`
	MeanMS   float64 `json:"meanMs"`
}

type Scheduler struct {
	links  map[string]Link
	leases map[string]Lease
	timers map[string]*time.Timer
	dir    Directory
	mu     sync.Mutex
	stats  map[string]Stats
	queue  []*waiter
}
type waiter struct {
	d           Demand
	ready       chan struct{}
	reservation *Reservation
	err         error
}
type Reservation struct {
	Address string
	owner   *Scheduler
	started time.Time
	gpu     int
	once    sync.Once
}

var ErrUnavailable = errors.New("no available agent for skill and resource constraints")

func New(dir Directory) *Scheduler { return &Scheduler{dir: dir, stats: make(map[string]Stats)} }

// Match checks registry liveness, scope, skill and advertised resources.
func Match(e registry.Entry, d Demand) (Offer, bool) {
	o := Offer{Capacity: 1}
	if e.OrgID != d.Org || e.UnitID != d.Unit || e.Status != registry.StatusOnline || e.Card == nil {
		return o, false
	}
	if raw, ok := e.Card.Extra["x-grovemq"]; ok {
		if json.Unmarshal(raw, &o) != nil {
			return o, false
		}
	}
	if !matchesSite(o, d) || o.Capacity < 1 || o.GPU < d.GPU || o.Cost < 0 || (d.MaxCost > 0 && o.Cost > d.MaxCost) {
		return o, false
	}
	for _, skill := range e.Card.Skills {
		if skill.ID == d.Skill {
			return o, true
		}
	}
	return o, false
}

// Lower is better. Smooth error rates for agents with little history.
// Cost is in integer deployment-defined units per request.
func score(st Stats, o Offer) float64 {
	return 100*float64(st.Active)/float64(o.Capacity) + 40*float64(st.Failures)/float64(st.Calls+4) + min(st.MeanMS/1000, 10) + min(float64(o.Cost)/100, 10)
}

func (s *Scheduler) reserve(entries []registry.Entry, d Demand) (*Reservation, bool) {
	best := ""
	var low float64
	eligible := false
	for _, e := range entries {
		o, ok := Match(e, d)
		if !ok || !s.reachable(o) {
			continue
		}
		eligible = true
		st := s.usage(e.Address)
		if st.Active >= o.Capacity || o.GPU-st.GPUInUse < d.GPU {
			continue
		}
		v := score(st, o) + s.distance(o, d)
		if best == "" || v < low || (v == low && e.Address < best) {
			best, low = e.Address, v
		}
	}
	if best == "" {
		return nil, eligible
	}
	st := s.stats[best]
	st.Active++
	st.GPUInUse += d.GPU
	s.stats[best] = st
	return &Reservation{Address: best, owner: s, started: time.Now(), gpu: d.GPU}, true
}

// dispatch considers higher priorities first, preserving FIFO among equals.
// A busy skill cannot prevent dispatch of unrelated work.
func (s *Scheduler) dispatch() {
	if len(s.queue) == 0 {
		return
	}
	live := s.dir.List()
	remaining := s.queue[:0]
	for _, w := range s.queue {
		r, eligible := s.reserve(live, w.d)
		if r == nil && eligible {
			remaining = append(remaining, w)
			continue
		}
		w.reservation = r
		if r == nil {
			w.err = ErrUnavailable
		}
		close(w.ready)
	}
	clear(s.queue[len(remaining):])
	s.queue = remaining
}

func (s *Scheduler) Acquire(ctx context.Context, d Demand) (*Reservation, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !d.Valid() {
		return nil, ErrUnavailable
	}
	w := &waiter{d: d, ready: make(chan struct{})}
	s.mu.Lock()
	if len(s.queue) >= 256 {
		s.mu.Unlock()
		return nil, ErrUnavailable
	}
	s.queue = append(s.queue, w)
	sort.SliceStable(s.queue, func(i, j int) bool { return s.queue[i].d.Priority > s.queue[j].d.Priority })
	s.dispatch()
	s.mu.Unlock()
	select {
	case <-w.ready:
		return w.reservation, w.err
	case <-ctx.Done():
		s.mu.Lock()
		for i, q := range s.queue {
			if q == w {
				s.queue = append(s.queue[:i], s.queue[i+1:]...)
				break
			}
		}
		r := w.reservation
		s.mu.Unlock()
		if r != nil {
			r.release(false, false)
		}
		return nil, ctx.Err()
	}
}

// Finish releases capacity exactly once and records the observed RPC result.
func (r *Reservation) Finish(success bool) { r.release(success, true) }
func (r *Reservation) release(success, measure bool) {
	r.once.Do(func() {
		elapsed := float64(time.Since(r.started)) / float64(time.Millisecond)
		s := r.owner
		s.mu.Lock()
		defer s.mu.Unlock()
		st := s.stats[r.Address]
		st.Active--
		st.GPUInUse -= r.gpu
		if measure {
			st.Calls++
			if !success {
				st.Failures++
			}
			st.MeanMS += (elapsed - st.MeanMS) / float64(st.Calls)
		}
		s.stats[r.Address] = st
		s.dispatch()
	})
}

func (s *Scheduler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v5/a2a/scheduler", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		data, _ := json.Marshal(map[string]any{"agents": s.snapshot(), "waiting": len(s.queue)})
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(data)
	})
}
