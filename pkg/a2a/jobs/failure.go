package jobs

import (
	"sort"
	"time"
)

// Failed attempts and the original input share a single durable record.
// Redrive starts a new attempt budget, never a new ownership epoch.
func (c *Coordinator) fail(j Job, reason string, permanent bool) (Job, error) {
	j.Failures++
	if j.RetryMS > 0 {
		delay := min(time.Hour, time.Duration(j.RetryMS)*time.Millisecond*time.Duration(1<<min(j.Failures-1, 10)))
		j.Available = c.now().UTC().Add(delay)
	}
	j.Reason = reason
	j.Deadline = nil
	j.State = "queued"
	limit := j.MaxAttempts
	if limit == 0 {
		limit = 5
	}
	if permanent || j.Failures >= limit {
		j.State = "dead"
		j.FailedAt = c.now().UTC()
	}
	return c.save(j)
}

func (c *Coordinator) expire(now time.Time) error {
	for _, j := range c.jobs {
		if j.State == "running" && !j.active(now) {
			if _, err := c.fail(j, "lease expired", false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Coordinator) DeadLetters() (out []Job, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err = c.expire(c.now()); err != nil {
		return nil, err
	}
	out = []Job{}
	for _, j := range c.jobs {
		if j.State == "dead" {
			out = append(out, j.clone())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].FailedAt.After(out[j].FailedAt) })
	return out, nil
}
func (c *Coordinator) Redrive(id string, epoch uint64) (Job, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	j, ok := c.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}
	if j.State != "dead" || j.Epoch != epoch {
		return Job{}, ErrConflict
	}
	j.State = "queued"
	j.Failures = 0
	j.Redrives++
	j.Available = c.now().UTC()
	j.Worker = ""
	return c.save(j)
}
