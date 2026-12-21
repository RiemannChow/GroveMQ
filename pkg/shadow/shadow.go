// Package shadow stores versioned desired and reported device state.
package shadow

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"regexp"
	"sync"
	"time"

	"github.com/turtacn/grovemq/pkg/storage"
)

type State map[string]any
type Snapshot struct {
	Version  uint64    `json:"version"`
	Updated  time.Time `json:"updated"`
	Desired  State     `json:"desired"`
	Reported State     `json:"reported"`
}
type View struct {
	Snapshot
	DeviceID  string `json:"deviceId"`
	Online    bool   `json:"online"`
	Delta     State  `json:"delta"`
	Converged bool   `json:"converged"`
}
type Patch struct {
	Version *uint64 `json:"version"`
	State   State   `json:"state"`
}

type Store struct {
	mu      sync.Mutex
	backend storage.Store
}

var (
	ErrConflict = errors.New("shadow version conflict")
	ErrInvalid  = errors.New("invalid device, version or state")
	valid       = regexp.MustCompile("^[a-zA-Z0-9_.:-]{1,128}$")
)

const MaxSize = 64 << 10

func New(db storage.Store) *Store { return &Store{backend: db} }
func Decode(raw []byte) (Patch, error) {
	var p Patch
	if len(raw) > MaxSize {
		return p, ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	d.DisallowUnknownFields()
	if d.Decode(&p) != nil || p.State == nil || d.Decode(new(any)) != io.EOF {
		return Patch{}, ErrInvalid
	}
	return p, nil
}
func merge(dst, changes map[string]any) State {
	next := make(State, len(dst))
	for k, v := range dst {
		next[k] = v
	}
	for k, v := range changes {
		if v == nil {
			delete(next, k)
			continue
		}
		if obj, ok := v.(map[string]any); ok {
			current, _ := dst[k].(map[string]any)
			next[k] = map[string]any(merge(current, obj))
		} else {
			next[k] = v
		}
	}
	return next
}

// Difference only contains desired keys that have not converged. Additional
// telemetry is not a command to remove reported values.
func Difference(desired, reported map[string]any) State {
	delta := State{}
	for k, v := range desired {
		got := reported[k]
		if want, ok := v.(map[string]any); ok {
			if have, ok := got.(map[string]any); ok {
				changes := Difference(want, have)
				if len(changes) > 0 {
					delta[k] = changes
				}
				continue
			}
		}
		if !reflect.DeepEqual(v, got) {
			delta[k] = v
		}
	}
	return delta
}
func view(id string, s Snapshot) View {
	delta := Difference(s.Desired, s.Reported)
	return View{Snapshot: s, DeviceID: id, Delta: delta, Converged: len(delta) == 0}
}
func (s *Store) load(id string) ([]Snapshot, error) {
	if !valid.MatchString(id) || id == "." || id == ".." {
		return nil, ErrInvalid
	}
	raw, err := s.backend.Get("shadow:" + id)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	data, ok := raw.([]byte)
	if !ok {
		return nil, errors.New("invalid shadow record")
	}
	var history []Snapshot
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if dec.Decode(&history) != nil || len(history) == 0 {
		return nil, errors.New("invalid shadow history")
	}
	return history, nil
}
func (s *Store) History(id string) ([]Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.load(id)
}
func (s *Store) Get(id string) (View, error) {
	history, err := s.History(id)
	if err != nil {
		return View{}, err
	}
	if len(history) == 0 {
		return View{}, storage.ErrNotFound
	}
	return view(id, history[len(history)-1]), nil
}
func (s *Store) Apply(id string, p Patch, reported bool) (View, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	history, err := s.load(id)
	if err != nil {
		return View{}, err
	}
	if p.State == nil || (!reported && p.Version == nil) {
		return View{}, ErrInvalid
	}
	current := Snapshot{Desired: State{}, Reported: State{}}
	if len(history) > 0 {
		current = history[len(history)-1]
	}
	if p.Version != nil && *p.Version != current.Version {
		return view(id, current), ErrConflict
	}
	next := current
	if reported {
		next.Reported = merge(current.Reported, p.State)
	} else {
		next.Desired = merge(current.Desired, p.State)
	}
	if len(history) > 0 && reflect.DeepEqual(next, current) {
		return view(id, current), nil
	}
	next.Version++
	next.Updated = time.Now().UTC()
	if data, err := json.Marshal(next); err != nil || len(data) > MaxSize {
		return View{}, ErrInvalid
	}
	history = append(history, next)
	if len(history) > 16 {
		history = history[len(history)-16:]
	}
	data, err := json.Marshal(history)
	if err != nil {
		return View{}, err
	}
	if err = s.backend.Set("shadow:"+id, data); err != nil {
		return View{}, err
	}
	return view(id, next), nil
}
