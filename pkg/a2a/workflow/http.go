package workflow

import (
	"encoding/json"
	"errors"
	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"net/http"
)

func (e *Engine) RegisterRoutes(mux *http.ServeMux) {
	const base = "/api/v5/workflows"
	reply := func(w http.ResponseWriter, r Run, err error) {
		if err != nil {
			status := 503
			switch {
			case errors.Is(err, jobs.ErrInvalid):
				status = 400
			case errors.Is(err, jobs.ErrNotFound):
				status = 404
			case errors.Is(err, jobs.ErrConflict):
				status = 409
			}
			http.Error(w, err.Error(), status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(r)
	}
	mux.HandleFunc("GET "+base, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(e.IDs(false))
	})
	mux.HandleFunc("POST "+base, func(w http.ResponseWriter, r *http.Request) {
		var d Definition
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
		dec.DisallowUnknownFields()
		if dec.Decode(&d) != nil {
			http.Error(w, "invalid definition", 400)
			return
		}
		run, err := e.Submit(d)
		reply(w, run, err)
	})
	mux.HandleFunc("GET "+base+"/{id}", func(w http.ResponseWriter, r *http.Request) { run, err := e.Get(r.PathValue("id")); reply(w, run, err) })
	mux.HandleFunc("POST "+base+"/{id}/approve/{step}", func(w http.ResponseWriter, r *http.Request) {
		run, err := e.Approve(r.PathValue("id"), r.PathValue("step"))
		reply(w, run, err)
	})
}
