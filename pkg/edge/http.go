package edge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	bolt "go.etcd.io/bbolt"
)

const path = "/api/v5/edge"

type receipt struct {
	Peer     string `json:"peer"`
	Stream   string `json:"stream"`
	Sequence uint64 `json:"sequence"`
}

// step never retires a record until its exact peer, stream and sequence
// have been acknowledged. A lost HTTP response leaves the original head.
func (s *Sync) step(ctx context.Context, l *link) (bool, error) {
	var raw []byte
	var seq uint64
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(l.Peer))
		q := b.Bucket(queue)
		seq = read(b, acknowledged) + 1
		if seq > q.Sequence() {
			return nil
		}
		raw = bytes.Clone(q.Get(number(seq)))
		if len(raw) == 0 {
			return errors.New("missing edge record")
		}
		return nil
	})
	if err != nil || raw == nil {
		return false, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(l.URL, "/")+path+"/receive", bytes.NewReader(raw))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	if l.Username != "" {
		req.SetBasicAuth(l.Username, os.Getenv(l.PasswordEnv))
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return false, fmt.Errorf("edge receiver returned %d", resp.StatusCode)
	}
	var ack receipt
	if json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&ack) != nil || ack.Peer != l.Peer || ack.Sequence != seq || ack.Stream != l.stream {
		return false, ErrConflict
	}
	err = s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(l.Peer))
		if read(b, acknowledged)+1 != seq {
			return ErrConflict
		}
		if err := b.Bucket(queue).Delete(number(seq)); err != nil {
			return err
		}
		if err := b.Put(acknowledged, number(seq)); err != nil {
			return err
		}
		return b.Put(pendingBytes, number(read(b, pendingBytes)-uint64(len(raw))))
	})
	return err == nil, err
}

// Serialize one sender without locking other sites. Delivery happens outside
// bbolt so callbacks may use their own durable stores or publish local events.
func (s *Sync) accept(msg envelope) error {
	l := s.links[msg.From]
	if l == nil || msg.To != s.node || msg.Sequence == 0 || msg.Stream == "" || len(msg.Stream) > 128 || !strings.HasPrefix(msg.Topic, l.Receive) || strings.ContainsAny(msg.Topic, "+#\x00") || len(msg.Topic) > 65535 || msg.QoS > 2 {
		return ErrConflict
	}
	l.receiveMu.Lock()
	defer l.receiveMu.Unlock()
	var last uint64
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(l.Peer))
		if prev := b.Get([]byte("source")); prev != nil && string(prev) != msg.Stream {
			return ErrConflict
		}
		last = read(b, received)
		return nil
	})
	if err != nil {
		return err
	}
	if msg.Sequence <= last {
		return nil
	}
	if msg.Sequence != last+1 {
		return ErrConflict
	}
	if err = s.deliver(msg.From, msg.Publication); err != nil {
		return err
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(l.Peer))
		if err := b.Put([]byte("source"), []byte(msg.Stream)); err != nil {
			return err
		}
		return b.Put(received, number(msg.Sequence))
	})
}

func (s *Sync) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
		status, err := s.Status()
		if err != nil {
			http.Error(w, "cannot read edge status", 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(status)
	})
	mux.HandleFunc("POST "+path+"/receive", func(w http.ResponseWriter, r *http.Request) {
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRecord))
		var msg envelope
		if dec.Decode(&msg) != nil || dec.Decode(new(any)) != io.EOF {
			http.Error(w, "invalid edge message", 400)
			return
		}
		if err := s.accept(msg); err != nil {
			if errors.Is(err, ErrConflict) {
				http.Error(w, "unexpected edge source, prefix or sequence", 409)
			} else {
				http.Error(w, "edge delivery deferred", 503)
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(receipt{Peer: s.node, Stream: msg.Stream, Sequence: msg.Sequence})
	})
}
