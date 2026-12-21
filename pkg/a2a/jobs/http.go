package jobs

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(v) != nil || dec.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid request", 400)
		return false
	}
	return true
}
func reply(w http.ResponseWriter, j Job, err error) {
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalid):
			http.Error(w, err.Error(), 400)
		case errors.Is(err, ErrNotFound):
			http.Error(w, err.Error(), 404)
		case errors.Is(err, ErrConflict):
			http.Error(w, err.Error(), 409)
		default:
			http.Error(w, "job storage unavailable", 503)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(j)
}
func (c *Coordinator) RegisterRoutes(mux *http.ServeMux) {
	const base = "/api/v5/a2a/jobs"
	mux.HandleFunc("POST "+base, func(w http.ResponseWriter, r *http.Request) {
		var spec Spec
		if !decode(w, r, &spec) {
			return
		}
		j, err := c.Submit(spec)
		reply(w, j, err)
	})
	mux.HandleFunc("GET "+base+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		j, err := c.Get(r.PathValue("id"))
		reply(w, j, err)
	})
	mux.HandleFunc("POST "+base+"/claim", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Worker string `json:"worker"`
		}
		if !decode(w, r, &body) {
			return
		}
		j, ok, err := c.Claim(body.Worker)
		if !ok && err == nil {
			w.WriteHeader(204)
			return
		}
		reply(w, j, err)
	})
	mux.HandleFunc("POST "+base+"/{id}/{action}", func(w http.ResponseWriter, r *http.Request) {
		var u Update
		if !decode(w, r, &u) {
			return
		}
		j, err := c.Update(r.PathValue("id"), r.PathValue("action"), u)
		reply(w, j, err)
	})
}
