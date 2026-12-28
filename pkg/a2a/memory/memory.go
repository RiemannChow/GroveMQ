// Package memory provides versioned JSON context for cooperating workers.
package memory

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/turtacn/grovemq/pkg/storage"
)

type Snapshot struct {
	Version uint64          `json:"version"`
	Value   json.RawMessage `json:"value"`
	Expires *time.Time      `json:"expires,omitempty"`
}
type Write struct {
	Expected *uint64         `json:"expected"`
	Value    json.RawMessage `json:"value"`
	TTL      int64           `json:"ttlSeconds"`
}
type Store struct {
	mu      sync.Mutex
	db      storage.Store
	now     func() time.Time
	prefix  string
	changed chan struct{}
}

func New(db storage.Store, node string) *Store {
	return &Store{db: db, now: time.Now, prefix: "memory:" + strconv.Itoa(len(node)) + ":" + node + ":", changed: make(chan struct{})}
}

var valid = regexp.MustCompile("^(shared|task|session|device)/[a-zA-Z0-9_.-]{1,96}/[a-zA-Z0-9_.-]{1,96}$")
var conflict = errors.New("context version conflict")
var invalid = errors.New("invalid context or version")

func (s *Store) load(key string) ([]Snapshot, error) {
	if !valid.MatchString(key) {
		return nil, invalid
	}
	raw, err := s.db.Get(s.prefix + key)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var rows []Snapshot
	buf, ok := raw.([]byte)
	if !ok || json.Unmarshal(buf, &rows) != nil || len(rows) == 0 {
		return nil, errors.New("invalid context record")
	}
	now := s.now()
	// Keep a version tombstone so expiry never lets an old CAS succeed.
	for i, item := range rows {
		if item.Expires != nil && !item.Expires.After(now) {
			rows[i].Value = nil
		}
	}
	return rows, nil
}

func (s *Store) put(key string, p Write) (Snapshot, error) {
	if p.Expected == nil || p.TTL < 0 || p.TTL > 31536000 || !json.Valid(p.Value) || len(p.Value) > 64<<10 {
		return Snapshot{}, invalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.load(key)
	if err != nil {
		return Snapshot{}, err
	}
	var current Snapshot
	if len(rows) > 0 {
		current = rows[len(rows)-1]
	}
	if len(current.Value) == 0 {
		if *p.Expected != 0 {
			return Snapshot{}, conflict
		}
		rows = nil
	} else if *p.Expected != current.Version {
		return Snapshot{}, conflict
	}
	next := Snapshot{Version: current.Version + 1, Value: p.Value}
	if p.TTL > 0 {
		until := s.now().UTC().Add(time.Duration(p.TTL) * time.Second)
		next.Expires = &until
	}
	rows = append(rows, next)
	if len(rows) > 8 {
		rows = rows[len(rows)-8:]
	}
	data, err := json.Marshal(rows)
	if err != nil {
		return Snapshot{}, err
	}
	if err = s.db.Set(s.prefix+key, data); err != nil {
		return Snapshot{}, err
	}
	close(s.changed)
	s.changed = make(chan struct{})
	return next, nil
}
func (s *Store) get(ctx context.Context, key string, version, after uint64) (Snapshot, error) {
	for {
		s.mu.Lock()
		rows, err := s.load(key)
		ch := s.changed
		s.mu.Unlock()
		if err != nil {
			return Snapshot{}, err
		}
		if len(rows) > 0 && len(rows[len(rows)-1].Value) > 0 {
			for i := len(rows) - 1; i >= 0; i-- {
				r := rows[i]
				if len(r.Value) > 0 && (version == 0 || r.Version == version) && r.Version > after {
					return r, nil
				}
			}
		}
		if after == 0 {
			return Snapshot{}, storage.ErrNotFound
		}
		select {
		case <-ctx.Done():
			return Snapshot{}, ctx.Err()
		case <-ch:
		}
	}
}

func (s *Store) RegisterRoutes(mux *http.ServeMux) {
	const base = "/api/v5/a2a/context/{scope}/{owner}/{key}"
	handle := func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("scope") + "/" + r.PathValue("owner") + "/" + r.PathValue("key")
		var snap Snapshot
		var err error
		if r.Method == "PUT" {
			var req Write
			d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 72<<10))
			d.DisallowUnknownFields()
			if d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF {
				http.Error(w, "invalid context", 400)
				return
			}
			snap, err = s.put(key, req)
		} else {
			var after, version uint64
			for k, v := range map[string]*uint64{"after": &after, "version": &version} {
				if a := r.URL.Query().Get(k); a != "" {
					*v, err = strconv.ParseUint(a, 10, 64)
					if err != nil {
						http.Error(w, "invalid cursor", 400)
						return
					}
				}
			}
			if version > 0 && after > 0 {
				http.Error(w, "ambiguous cursor", 400)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
			defer cancel()
			snap, err = s.get(ctx, key, version, after)
		}
		switch err {
		case nil:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(snap)
		case invalid:
			http.Error(w, err.Error(), 400)
		case conflict:
			http.Error(w, err.Error(), 409)
		case storage.ErrNotFound:
			http.NotFound(w, r)
		case context.Canceled, context.DeadlineExceeded:
			w.WriteHeader(204)
		default:
			http.Error(w, "context storage unavailable", 503)
		}
	}
	mux.HandleFunc("GET "+base, handle)
	mux.HandleFunc("PUT "+base, handle)
}
