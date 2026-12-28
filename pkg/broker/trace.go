package broker

import (
	"crypto/rand"
	_ "embed"
	"encoding/json"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/turtacn/grovemq/pkg/cluster"
	"github.com/turtacn/grovemq/pkg/session"
	"github.com/turtacn/grovemq/pkg/topic"
)

// History is node-local. Correlate reliable forwards by their existing wire ID.
// Do not hold session locks while returning history or replaying a publication.
type deliveryHistory struct {
	mu       sync.Mutex
	node     string
	capacity int
	capture  bool
	order    []string
	records  map[string]*deliveryTrace
}

type traceEvent struct {
	Time   time.Time `json:"time"`
	Stage  string    `json:"stage"`
	Target string    `json:"target,omitempty"`
	Detail string    `json:"detail,omitempty"`
}

type deliveryTrace struct {
	ID          string       `json:"id"`
	Node        string       `json:"node"`
	Topic       string       `json:"topic"`
	QoS         byte         `json:"qos"`
	Bytes       int          `json:"bytes"`
	Started     time.Time    `json:"started"`
	Replayable  bool         `json:"replayable"`
	Omitted     int          `json:"omitted,omitempty"`
	Events      []traceEvent `json:"events,omitempty"`
	publication *cluster.Publication
}

func newDeliveryHistory(node string) *deliveryHistory {
	mode := os.Getenv("GROVEMQ_TRACE")
	if mode != "metadata" && mode != "replay" {
		return nil
	}
	return &deliveryHistory{node: node, capacity: 512, capture: mode == "replay", records: make(map[string]*deliveryTrace)}
}

func (h *deliveryHistory) begin(p cluster.Publication, source string) string {
	if h == nil {
		return ""
	}
	id := p.TraceID
	if id == "" {
		id = rand.Text()
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if old := h.records[id]; old != nil {
		old.add("forward_retry", source, "")
		return id
	}
	if len(h.order) == h.capacity {
		delete(h.records, h.order[0])
		h.order = h.order[1:]
	}
	rec := &deliveryTrace{ID: id, Node: h.node, Topic: p.Topic, QoS: p.QoS, Bytes: len(p.Payload), Started: time.Now().UTC()}
	if h.capture && len(p.Payload) <= 64<<10 {
		p.Progress = nil
		// Copy MQTT properties as well as the body, and cap their combined size.
		if raw, err := json.Marshal(p); err == nil && len(raw) <= 96<<10 {
			var saved cluster.Publication
			if json.Unmarshal(raw, &saved) == nil {
				rec.publication = &saved
				rec.Replayable = true
			}
		}
	}
	stage := "received"
	if p.TraceID != "" {
		stage = "forward_received"
	}
	rec.add(stage, source, "")
	h.records[id] = rec
	h.order = append(h.order, id)
	return id
}

func (t *deliveryTrace) add(stage, target, detail string) {
	if len(t.Events) == 128 {
		// Preserve the origin and the most recent transitions.
		t.Events = slices.Delete(t.Events, 1, 2)
		t.Omitted++
	}
	if len(detail) > 256 {
		detail = detail[:256]
	}
	if len(target) > 256 {
		target = target[:256]
	}
	t.Events = append(t.Events, traceEvent{time.Now().UTC(), stage, target, detail})
}

func (h *deliveryHistory) record(id, stage, target, detail string) {
	if h == nil || id == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if tr := h.records[id]; tr != nil {
		tr.add(stage, target, detail)
	}
}

func (h *deliveryHistory) find(id string) (deliveryTrace, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t := h.records[id]
	if t == nil {
		return deliveryTrace{}, false
	}
	snapshot := *t
	snapshot.Events = slices.Clone(t.Events)
	return snapshot, true
}

func (h *deliveryHistory) list(filter string) []deliveryTrace {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]deliveryTrace, 0)
	for i := len(h.order) - 1; i >= 0; i-- {
		t := *h.records[h.order[i]]
		if filter != "" && filter != t.Topic {
			continue
		}
		t.Events = nil
		out = append(out, t)
	}
	return out
}

//go:embed trace.html
var tracePage []byte

// RegisterTraceRoutes mounts diagnostics behind the existing admin middleware.
func (b *Broker) RegisterTraceRoutes(mux *http.ServeMux) {
	h := b.traces
	if h == nil {
		return
	}
	mux.HandleFunc("GET /api/v5/traces/view", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(tracePage)
	})
	mux.HandleFunc("GET /api/v5/traces", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(h.list(r.URL.Query().Get("topic")))
	})
	mux.HandleFunc("GET /api/v5/traces/{id}", func(w http.ResponseWriter, r *http.Request) {
		t, ok := h.find(r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(t)
	})
	mux.HandleFunc("POST /api/v5/traces/{id}/replay", func(w http.ResponseWriter, r *http.Request) {
		t, ok := h.find(r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		b.replayTo(w, r, t)
	})
}
func (b *Broker) replayTo(w http.ResponseWriter, r *http.Request, t deliveryTrace) {
	h := b.traces
	id := r.URL.Query().Get("client")
	if id == "" || !t.Replayable {
		http.Error(w, "specify client and a replayable publication", 409)
		return
	}
	// Require a currently matching ordinary subscription. Never re-run the
	// rule engine, mutate retained state, or move a shared group cursor.
	var target *topic.Subscription
	for _, s := range b.topics.GetSubscribersForGroups(t.Topic, nil) {
		if s.ClientID == id && (target == nil || s.QoS > target.QoS) {
			target = s
		}
	}
	if target == nil {
		http.Error(w, "client has no live ordinary subscription", 409)
		return
	}
	p := *t.publication
	p.TraceID = ""
	next := h.begin(p, "")
	h.record(next, "replay", id, t.ID)
	err := b.deliverToSubscriber(target, session.Publish{TraceID: next, Topic: p.Topic, Payload: p.Payload, QoS: min(p.QoS, target.QoS), ContentType: p.ContentType, UserProperties: p.UserProperties, ResponseTopic: p.ResponseTopic, CorrelationData: p.CorrelationData})
	if err != nil {
		http.Error(w, err.Error(), 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"id": next})
}
