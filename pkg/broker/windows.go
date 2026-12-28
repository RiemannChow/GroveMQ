package broker

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/turtacn/grovemq/pkg/shadow"
)

type windowSpec struct {
	Name    string       `json:"name"`
	Prefix  string       `json:"prefix"`
	Device  string       `json:"device"`
	Field   string       `json:"field"`
	Seconds int          `json:"seconds"`
	Samples int          `json:"samples"`
	High    *float64     `json:"high"`
	Reset   *float64     `json:"reset"`
	Desired shadow.State `json:"desired"`
}

type sample struct {
	at    time.Time
	value float64
}
type series struct {
	values []sample
	active bool
}
type windowRule struct {
	windowSpec
	mu                   sync.Mutex
	bySource             map[string]*series
	dropped, transitions uint64
}

type windowEngine struct {
	rules    []*windowRule
	failures atomic.Uint64
}

type transition struct {
	ID     string  `json:"eventId"`
	Source string  `json:"source"`
	Field  string  `json:"field"`
	Count  int     `json:"count"`
	Avg    float64 `json:"avg"`
	Min    float64 `json:"min"`
	Max    float64 `json:"max"`
	Alert  bool    `json:"alert"`
	Action string  `json:"action,omitempty"`
}

func newWindows(raw string, shadows bool) (*windowEngine, error) {
	var specs []windowSpec
	d := json.NewDecoder(strings.NewReader(raw))
	d.DisallowUnknownFields()
	d.UseNumber()
	if d.Decode(&specs) != nil || d.Decode(new(any)) != io.EOF || len(specs) == 0 || len(specs) > 16 {
		return nil, errors.New("expected 1 to 16 window definitions")
	}
	seen := map[string]bool{}
	valid := regexp.MustCompile("^[a-zA-Z0-9_.:-]{1,128}$")
	e := &windowEngine{}
	for _, s := range specs {
		ordinary := s.Prefix != "" && !strings.HasPrefix(s.Prefix, "$") && !strings.ContainsAny(s.Prefix, "#+") && s.Device == "" && s.Desired == nil
		reported := shadows && valid.MatchString(s.Device) && s.Prefix == ""
		if !valid.MatchString(s.Name) || seen[s.Name] || (!ordinary && !reported) || s.Field == "" || s.Seconds < 1 || s.Seconds > 3600 || s.Samples < 1 || s.Samples > 128 || s.High == nil || s.Reset == nil || *s.Reset >= *s.High || s.Desired != nil && len(s.Desired) == 0 {
			return nil, fmt.Errorf("invalid window %q", s.Name)
		}
		seen[s.Name] = true
		e.rules = append(e.rules, &windowRule{windowSpec: s, bySource: map[string]*series{}})
	}
	return e, nil
}

// Bound each rule independently. Expire idle sources before rejecting a
// new one. The caller runs all external effects after releasing this lock.
func (w *windowRule) observe(source string, x float64, now time.Time) *transition {
	w.mu.Lock()
	defer w.mu.Unlock()
	cutoff := now.Add(-time.Duration(w.Seconds) * time.Second)
	s := w.bySource[source]
	if s == nil {
		if len(w.bySource) >= 512 {
			for id, buf := range w.bySource {
				if !buf.values[len(buf.values)-1].at.After(cutoff) {
					delete(w.bySource, id)
				}
			}
			if len(w.bySource) >= 512 {
				w.dropped++
				return nil
			}
		}
		s = &series{}
		w.bySource[source] = s
	}
	if n := len(s.values); n > 0 && now.Before(s.values[n-1].at) {
		now = s.values[n-1].at
		cutoff = now.Add(-time.Duration(w.Seconds) * time.Second)
	}
	for len(s.values) > 0 && (!s.values[0].at.After(cutoff) || len(s.values) >= 128) {
		s.values = s.values[1:]
	}
	if len(s.values) == 0 {
		s.active = false
	}
	s.values = append(s.values, sample{now, x})
	if len(s.values) < w.Samples {
		return nil
	}
	evt := &transition{Source: source, Field: w.Field, Count: len(s.values), Min: x, Max: x}
	for _, v := range s.values {
		evt.Avg += v.value / float64(evt.Count)
		evt.Min = min(evt.Min, v.value)
		evt.Max = max(evt.Max, v.value)
	}
	if math.IsInf(evt.Avg, 0) || math.IsNaN(evt.Avg) {
		w.dropped++
		return nil
	}
	if (!s.active && evt.Avg >= *w.High) || (s.active && evt.Avg <= *w.Reset) {
		s.active = !s.active
		evt.Alert = s.active
		w.transitions++
		return evt
	}
	return nil
}

func (b *Broker) observeTelemetry(name string, payload []byte, version *uint64) {
	e := b.windows
	if e == nil || len(payload) > shadow.MaxSize || len(name) > 512 || version == nil && strings.HasPrefix(name, "$") {
		return
	}
	var data map[string]json.RawMessage
	for _, w := range e.rules {
		if version == nil && (w.Prefix == "" || !strings.HasPrefix(name, w.Prefix)) || version != nil && w.Device != name {
			continue
		}
		if data == nil && json.Unmarshal(payload, &data) != nil {
			return
		}
		raw := data[w.Field]
		var x float64
		if len(raw) == 0 || raw[0] == 'n' || json.Unmarshal(raw, &x) != nil {
			continue
		}
		evt := w.observe(name, x, time.Now())
		if evt == nil {
			continue
		}
		var id [16]byte
		_, _ = rand.Read(id[:])
		evt.ID = fmt.Sprintf("%x", id)
		if evt.Alert && w.Desired != nil && version != nil {
			_, err := b.shadows.Apply(name, shadow.Patch{Version: version, State: w.Desired}, false)
			evt.Action = "applied"
			if err != nil {
				evt.Action = "rejected"
				e.failures.Add(1)
			}
		}
		encoded, err := json.Marshal(evt)
		if err == nil {
			err = b.acceptPublish("windows", "$grove/stream/"+w.Name, encoded, 1, false, nil, "", nil, "application/json")
		}
		if err != nil {
			e.failures.Add(1)
			log.Printf("stream %s event failed: %v", w.Name, err)
		}
	}
}

func (b *Broker) RegisterWindowRoutes(mux *http.ServeMux) {
	if b.windows == nil {
		return
	}
	mux.HandleFunc("GET /api/v5/streams", func(w http.ResponseWriter, r *http.Request) {
		summary := map[string]any{}
		for _, rule := range b.windows.rules {
			rule.mu.Lock()
			summary[rule.Name] = map[string]any{"sources": len(rule.bySource), "transitions": rule.transitions, "dropped": rule.dropped}
			rule.mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"windows": summary, "failures": b.windows.failures.Load()})
	})
}
