// Package edge provides independent, ordered store-and-forward links between
// brokers. Each direction owns a disjoint topic prefix and a durable cursor.
package edge

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

const (
	maxPending = 10000
	maxBytes   = 256 << 20
	maxRecord  = 4 << 20
)

type Config struct {
	Peer        string `json:"peer"`
	URL         string `json:"url"`
	Send        string `json:"send"`
	Receive     string `json:"receive"`
	Username    string `json:"username,omitempty"`
	PasswordEnv string `json:"passwordEnv,omitempty"`
}
type Publication struct {
	Topic           string            `json:"topic"`
	Payload         []byte            `json:"payload"`
	QoS             byte              `json:"qos"`
	Retain          bool              `json:"retain,omitempty"`
	Properties      map[string][]byte `json:"properties,omitempty"`
	ResponseTopic   string            `json:"responseTopic,omitempty"`
	CorrelationData []byte            `json:"correlationData,omitempty"`
	ContentType     string            `json:"contentType,omitempty"`
}
type envelope struct {
	Stream   string `json:"stream"`
	From     string `json:"from"`
	To       string `json:"to"`
	Sequence uint64 `json:"sequence"`
	Publication
}
type Watermarks struct {
	Enqueued     uint64 `json:"enqueued"`
	Acknowledged uint64 `json:"acknowledged"`
	Received     uint64 `json:"received"`
	PendingBytes uint64 `json:"pendingBytes"`
	Retrying     bool   `json:"retrying"`
}
type link struct {
	Config
	stream    string
	receiveMu sync.Mutex
	wake      chan struct{}
}
type Sync struct {
	node     string
	db       *bolt.DB
	links    map[string]*link
	client   *http.Client
	deliver  func(string, Publication) error
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	retryMu  sync.Mutex
	retrying map[string]bool
}

var (
	queue        = []byte("queue")
	acknowledged = []byte("acked")
	received     = []byte("received")
	pendingBytes = []byte("bytes")
	ErrFull      = errors.New("edge outbox full")
	ErrConflict  = errors.New("unexpected sender, topic or sequence")
)

func number(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }
func read(b *bolt.Bucket, key []byte) uint64 {
	raw := b.Get(key)
	if len(raw) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(raw)
}

func overlaps(a, b string) bool { return strings.HasPrefix(a, b) || strings.HasPrefix(b, a) }

func validate(node string, configs []Config) error {
	if node == "" || len(configs) == 0 {
		return errors.New("node and edge links required")
	}
	for i, c := range configs {
		u, err := url.Parse(c.URL)
		if c.Peer == "" || c.Peer == node || err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
			return fmt.Errorf("invalid edge link %d", i)
		}
		if c.Username != "" && (c.PasswordEnv == "" || os.Getenv(c.PasswordEnv) == "") {
			return fmt.Errorf("missing edge credential for %s", c.Peer)
		}
		for _, prefix := range []string{c.Send, c.Receive} {
			if !strings.HasSuffix(prefix, "/") || strings.HasPrefix(prefix, "$") || strings.ContainsAny(prefix, "+#\x00") {
				return errors.New("edge prefixes must be literal topic directories")
			}
		}
		for j, other := range configs {
			if overlaps(c.Send, other.Receive) || i != j && (c.Peer == other.Peer || overlaps(c.Receive, other.Receive)) {
				return errors.New("edge link conflict: each inbound prefix must have one writer")
			}
		}
	}
	return nil
}

// Open restores per-peer queues before starting any background work.
func Open(dir, node string, configs []Config, deliver func(string, Publication) error) (*Sync, error) {
	if dir == "" || deliver == nil {
		return nil, errors.New("edge sync needs a data directory and delivery function")
	}
	if err := validate(node, configs); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	db, err := bolt.Open(filepath.Join(dir, "edge.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	s := &Sync{db: db, node: node, links: map[string]*link{}, deliver: deliver, retrying: map[string]bool{},
		client: &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, c := range configs {
			b, err := tx.CreateBucketIfNotExists([]byte(c.Peer))
			if err != nil {
				return err
			}
			q, err := b.CreateBucketIfNotExists(queue)
			if err != nil {
				return err
			}
			// Never reinterpret an outstanding queue as a different route.
			if q.Sequence() != read(b, acknowledged) && string(b.Get([]byte("prefix"))) != c.Send {
				return fmt.Errorf("drain existing queue to %s before changing prefix", c.Peer)
			}
			if err = b.Put([]byte("prefix"), []byte(c.Send)); err != nil {
				return err
			}
			stream := string(b.Get([]byte("stream")))
			if stream == "" {
				stream = rand.Text()
				if err = b.Put([]byte("stream"), []byte(stream)); err != nil {
					return err
				}
			}
			s.links[c.Peer] = &link{Config: c, stream: stream, wake: make(chan struct{}, 1)}
		}
		return nil
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

// Enqueue makes one atomic local commit across all matching peers. No network
// calls occur in the publishing goroutine or inside a storage transaction.
func (s *Sync) Enqueue(p Publication) error {
	var targets []*link
	for _, l := range s.links {
		if strings.HasPrefix(p.Topic, l.Receive) {
			return ErrConflict
		}
		if strings.HasPrefix(p.Topic, l.Send) {
			targets = append(targets, l)
		}
	}
	if len(targets) == 0 {
		return nil
	}
	err := s.db.Update(func(tx *bolt.Tx) error {
		for _, l := range targets {
			b := tx.Bucket([]byte(l.Peer))
			q := b.Bucket(queue)
			if q.Sequence()-read(b, acknowledged) >= maxPending {
				return ErrFull
			}
			seq, err := q.NextSequence()
			if err != nil {
				return err
			}
			raw, err := json.Marshal(envelope{Stream: l.stream, From: s.node, To: l.Peer, Sequence: seq, Publication: p})
			if err != nil {
				return err
			}
			n := read(b, pendingBytes) + uint64(len(raw))
			if n > maxBytes || len(raw) > maxRecord {
				return ErrFull
			}
			if err = q.Put(number(seq), raw); err != nil {
				return err
			}
			if err = b.Put(pendingBytes, number(n)); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		for _, l := range targets {
			select {
			case l.wake <- struct{}{}:
			default:
			}
		}
	}
	return err
}

func (s *Sync) Status() (map[string]Watermarks, error) {
	out := make(map[string]Watermarks)
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	err := s.db.View(func(tx *bolt.Tx) error {
		for peer := range s.links {
			b := tx.Bucket([]byte(peer))
			out[peer] = Watermarks{Enqueued: b.Bucket(queue).Sequence(), Acknowledged: read(b, acknowledged), Received: read(b, received), PendingBytes: read(b, pendingBytes), Retrying: s.retrying[peer]}
		}
		return nil
	})
	return out, err
}

func (s *Sync) Start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel
	for _, l := range s.links {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			delay := time.Second
			for ctx.Err() == nil {
				sent, err := s.step(ctx, l)
				s.retryMu.Lock()
				s.retrying[l.Peer] = err != nil
				s.retryMu.Unlock()
				if err != nil {
					select {
					case <-ctx.Done():
						return
					case <-time.After(delay):
					}
					delay = min(30*time.Second, 2*delay)
					continue
				}
				delay = time.Second
				if !sent {
					select {
					case <-ctx.Done():
						return
					case <-l.wake:
					}
				}
			}
		}()
	}
}
func (s *Sync) Close() error {
	if s.cancel != nil {
		s.cancel()
		s.wg.Wait()
	}
	s.client.CloseIdleConnections()
	return s.db.Close()
}
