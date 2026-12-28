package broker

import (
	"encoding/json"
	"net/http"
)

func (b *Broker) RegisterFlowRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v5/flow/{client}", func(w http.ResponseWriter, r *http.Request) {
		f, ok := b.persistentSessionMgr.FlowFor(r.PathValue("client"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(f)
	})
}
