package jobs

import (
	"encoding/json"
)

const PublishQueue = "$scheduled"

func (s Spec) valid() bool {
	if !validID.MatchString(s.ID) || s.MaxAttempts < 0 || s.MaxAttempts > 1000 || s.DelayMS < 0 || s.DelayMS > 31536000000 || s.RetryMS < 0 || s.RetryMS > 3600000 || (s.DelayMS != 0 && !s.RunAt.IsZero()) || !json.Valid(s.Input) {
		return false
	}
	if s.Queue == "" {
		return s.Demand.Valid()
	}
	return (s.Queue == PublishQueue || validID.MatchString(s.Queue)) && s.Demand.Priority >= 0 && s.Demand.Priority <= 9
}
func earlier(a, b Job) bool {
	if b.ID == "" || a.Demand.Priority != b.Demand.Priority {
		return b.ID == "" || a.Demand.Priority > b.Demand.Priority
	}
	if !a.Created.Equal(b.Created) {
		return a.Created.Before(b.Created)
	}
	return a.ID < b.ID
}

// ClaimQueue reuses the same lease and failure budget without requiring
// a registered Agent Card for MQTT workers or the timed publisher.
func (c *Coordinator) ClaimQueue(queue, worker string) (Job, bool, error) {
	if queue == "" || worker == "" {
		return Job{}, false, ErrInvalid
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now().UTC()
	if err := c.expire(now); err != nil {
		return Job{}, false, err
	}
	var best Job
	for _, j := range c.jobs {
		if j.Queue == queue && j.State == "queued" && !j.Available.After(now) && earlier(j, best) {
			best = j
		}
	}
	return c.take(best, worker, now)
}
func (c *Coordinator) CancelScheduled(id string) (Job, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	j, ok := c.jobs[id]
	if !ok || j.Queue != PublishQueue {
		return Job{}, ErrNotFound
	}
	if j.State != "queued" {
		return Job{}, ErrConflict
	}
	j.State = "canceled"
	return c.save(j)
}
