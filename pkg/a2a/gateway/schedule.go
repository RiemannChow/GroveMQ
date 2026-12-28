package gateway

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/turtacn/grovemq/pkg/a2a/scheduler"
	"github.com/turtacn/grovemq/pkg/a2a/task"
)

// SetScheduler enables explicit skill-based message/send on an auto address.
func (h *Handler) SetScheduler(s *scheduler.Scheduler) { h.scheduler = s }

func (h *Handler) schedule(w http.ResponseWriter, r *http.Request, address string, req *task.Request) (*scheduler.Reservation, bool) {
	parts := strings.Split(address, "/")
	if len(parts) != 3 || parts[2] != "auto" || !r.URL.Query().Has("skill") {
		return nil, true
	}
	d := scheduler.Demand{Org: parts[0], Unit: parts[1], Skill: r.URL.Query().Get("skill"), Placement: r.URL.Query().Get("placement")}
	for k, dst := range map[string]*int{"maxLatencyMs": &d.MaxLatencyMS, "gpu": &d.GPU, "maxCost": &d.MaxCost, "priority": &d.Priority} {
		if raw := r.URL.Query().Get(k); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil {
				n = -1
			}
			*dst = n
		}
	}
	if !d.Valid() || req.Method != task.MethodMessageSend {
		writeRPC(w, 400, task.NewSemanticErrorResponse(req.ID, task.NewError(task.ErrorInvalidParams, "auto requires message/send, a skill and valid resource limits")))
		return nil, false
	}
	if h.scheduler != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if slot, err := h.scheduler.Acquire(ctx, d); err == nil {
			w.Header().Set("GroveMQ-Agent", slot.Address)
			return slot, true
		}
	}
	writeRPC(w, 503, task.NewSemanticErrorResponse(req.ID, task.NewError(task.ErrorAgentNotAvailable, "no eligible agent available")))
	return nil, false
}
