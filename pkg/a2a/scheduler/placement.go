package scheduler

import (
	"context"
	"strings"
	"time"
)

type Link struct {
	Retrying     bool
	PendingBytes uint64
}

func validPlacement(p string) bool {
	switch p {
	case "", "auto", "edge", "cloud", "prefer-edge", "prefer-cloud":
		return true
	}
	return false
}

func matchesSite(o Offer, d Demand) bool {
	if !validPlacement(d.Placement) || (o.Site != "" && o.Site != "edge" && o.Site != "cloud") || o.LatencyMS < 0 {
		return false
	}
	if d.MaxLatencyMS > 0 && (o.LatencyMS <= 0 || o.LatencyMS > d.MaxLatencyMS) {
		return false
	}
	return (d.Placement != "edge" && d.Placement != "cloud") || d.Placement == o.Site
}

// Called under mu. Missing health only excludes explicitly linked offers.
func (s *Scheduler) reachable(o Offer) bool {
	if o.Peer == "" {
		return true
	}
	link, known := s.links[o.Peer]
	return known && !link.Retrying
}

func fallback(o Offer, d Demand) bool {
	return strings.HasPrefix(d.Placement, "prefer-") && d.Placement != "prefer-"+o.Site
}

func (s *Scheduler) distance(o Offer, d Demand) float64 {
	penalty := min(20, float64(o.LatencyMS)/25)
	if o.Peer != "" {
		penalty += min(30, float64(s.links[o.Peer].PendingBytes)/(1<<20))
	}
	if fallback(o, d) {
		penalty += 25
	}
	return penalty
}

// Pull workers need a bounded preference period. A non-polling preferred
// worker must not starve an otherwise executable job.
func (s *Scheduler) CanClaim(o Offer, d Demand, age time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return matchesSite(o, d) && s.reachable(o) && (!fallback(o, d) || age >= 2*time.Second)
}

func (s *Scheduler) updateLinks(links map[string]Link) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.links = links
	s.dispatch()
}

// WatchLinks samples immutable snapshots outside the scheduler lock.
// The returned stop function waits for any in-progress store read.
func (s *Scheduler) WatchLinks(parent context.Context, sample func() map[string]Link) func() {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	s.updateLinks(sample())
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.updateLinks(sample())
			}
		}
	}()
	return func() { cancel(); <-done }
}
