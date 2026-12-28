package broker

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/session"
	"github.com/turtacn/grovemq/pkg/shadow"
	"github.com/turtacn/grovemq/pkg/storage"
	"github.com/turtacn/grovemq/pkg/topic"
)

const shadowPrefix = "$grove/shadow/"

func (b *Broker) RegisterShadowRoutes(mux *http.ServeMux) {
	if b.shadows == nil {
		return
	}
	const path = "/api/v5/shadows/{device}"
	mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("device")
		v, err := b.shadows.Get(id)
		_, online := b.sessions.Get(id)
		v.Online = online == nil
		writeShadow(w, v, err)
	})
	mux.HandleFunc("GET "+path+"/history", func(w http.ResponseWriter, r *http.Request) {
		data, err := b.shadows.History(r.PathValue("device"))
		writeShadow(w, data, err)
	})
	mux.HandleFunc("PATCH "+path+"/desired", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("device")
		raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, shadow.MaxSize))
		if err != nil {
			http.Error(w, "request too large", 413)
			return
		}
		p, err := shadow.Decode(raw)
		if err != nil {
			writeShadow(w, nil, err)
			return
		}
		v, err := b.shadows.Apply(id, p, false)
		_, online := b.sessions.Get(id)
		v.Online = online == nil
		if err == nil && v.Online {
			b.sendShadow(id, "")
		}
		writeShadow(w, v, err)
	})
}

func writeShadow(w http.ResponseWriter, data any, err error) {
	switch {
	case errors.Is(err, shadow.ErrInvalid):
		http.Error(w, err.Error(), 400)
		return
	case errors.Is(err, storage.ErrNotFound):
		http.Error(w, "unknown device", 404)
		return
	case err != nil && !errors.Is(err, shadow.ErrConflict):
		http.Error(w, "shadow storage unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(409)
	}
	_ = json.NewEncoder(w).Encode(data)
}

// MQTT reports are bound to the publishing device. A rejected patch returns a
// versioned application response. A backend failure prevents a transport ACK.
func (b *Broker) reportShadow(id, name string, payload []byte, retain bool) error {
	if name != shadowPrefix+id+"/reported" || strings.Contains(id, "/") || retain {
		return shadow.ErrInvalid
	}
	p, err := shadow.Decode(payload)
	if err == nil {
		var state shadow.View
		state, err = b.shadows.Apply(id, p, true)
		if err == nil && b.windows != nil {
			raw, _ := json.Marshal(p.State)
			b.observeTelemetry(id, raw, &state.Version)
		}
	}
	if errors.Is(err, shadow.ErrConflict) || errors.Is(err, shadow.ErrInvalid) {
		b.sendShadow(id, err.Error())
		return nil
	}
	if err != nil {
		return err
	}
	b.sendShadow(id, "")
	return nil
}

// Read the latest state on every wakeup. Never enqueue stale offline commands.
func (b *Broker) sendShadow(id, reason string) {
	if b.shadows == nil {
		return
	}
	ps := b.persistentSessionMgr.GetSession(id)
	if ps == nil {
		return
	}
	filter := shadowPrefix + id + "/delta"
	qos, ok := ps.SubscriptionsSnapshot()[filter]
	if !ok {
		return
	}
	raw, err := b.sessions.Get(id)
	if err != nil {
		return
	}
	mb, ok := raw.(*actor.Mailbox)
	if !ok {
		return
	}
	v, err := b.shadows.Get(id)
	if err != nil && reason == "" {
		return
	}
	data, err := json.Marshal(struct {
		Version   uint64       `json:"version"`
		Delta     shadow.State `json:"delta"`
		Converged bool         `json:"converged"`
		Error     string       `json:"error,omitempty"`
	}{v.Version, v.Delta, v.Converged, reason})
	if err != nil {
		return
	}
	target := &topic.Subscription{ClientID: id, Mailbox: mb, QoS: qos}
	_ = b.deliverToSubscriber(target, session.Publish{Topic: filter, Payload: data, ContentType: "application/json", QoS: min(byte(1), qos)})
}
