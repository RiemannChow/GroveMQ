package cluster

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	pb "github.com/turtacn/grovemq/pkg/proto/cluster"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/proto"
)

const (
	maxForwards     = 10000
	maxForwardBytes = 256 << 20
	receiptWindow   = 10000
)

var (
	pendingBucket  = []byte("pending")
	receiptsBucket = []byte("received")
	partialBucket  = []byte("partial")
)

// ForwardProgress belongs to a single inbound message ID. Its callback is
// serialized by accept, including while the previous attempt is checkpointed.
// Keep IDs rather than mailbox pointers so retries can cross reconnections.
type ForwardProgress struct {
	Accepted  map[string]bool   // client ID -> already admitted to a queue
	Shared    map[string]string // shared filter -> selected client ID
	Processed bool              // rule and integration callbacks already ran
}

type forwardRecord struct {
	seq uint64
	raw []byte
}

// A single worker owns each destination FIFO. Disconnected destinations do
// not hold up other peers. Only the originating node keeps a durable outbox.
type outbox struct {
	mu           sync.Mutex
	db           *bolt.DB
	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
	queues       map[string][]forwardRecord
	count, bytes int
	slots        chan struct{}

	// Serialize duplicate receipts without holding the queue lock while
	// executing the broker's local delivery callback.
	receiptMu sync.Mutex
	receiving sync.WaitGroup
	seen      map[string]bool
	order     []string
	active    map[string]chan struct{}
	partial   map[string]*ForwardProgress
}

func newOutbox() *outbox {
	ctx, cancel := context.WithCancel(context.Background())
	return &outbox{
		ctx: ctx, cancel: cancel, queues: make(map[string][]forwardRecord),
		partial: make(map[string]*ForwardProgress),
		slots:   make(chan struct{}, 32), seen: make(map[string]bool), active: make(map[string]chan struct{}),
	}
}

func forwardKey(seq uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, seq)
}

// OpenForwardStore is called once, before starting listeners or discovery.
// Keep node-local retry state out of the replicated session store.
func (m *Manager) OpenForwardStore(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	o := m.outbox
	db, err := bolt.Open(filepath.Join(dir, "cluster-forward.db"), 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		q, err := tx.CreateBucketIfNotExists(pendingBucket)
		if err != nil {
			return err
		}
		partial, err := tx.CreateBucketIfNotExists(partialBucket)
		if err != nil {
			return err
		}
		if err = partial.ForEach(func(k, v []byte) error {
			var p ForwardProgress
			if json.Unmarshal(v, &p) != nil || p.Accepted == nil || p.Shared == nil {
				return errors.New("invalid partial forward receipt")
			}
			o.partial[string(k)] = &p
			return nil
		}); err != nil {
			return err
		}
		r, err := tx.CreateBucketIfNotExists(receiptsBucket)
		if err != nil {
			return err
		}
		if err = r.ForEach(func(_, v []byte) error {
			o.seen[string(v)] = true
			o.order = append(o.order, string(v))
			return nil
		}); err != nil {
			return err
		}
		return q.ForEach(func(k, v []byte) error {
			var req pb.PublishForward
			if len(k) != 8 || proto.Unmarshal(v, &req) != nil || req.ToNode == "" || req.MessageId == "" {
				return errors.New("invalid cluster outbox record")
			}
			o.queues[req.ToNode] = append(o.queues[req.ToNode], forwardRecord{binary.BigEndian.Uint64(k), append([]byte(nil), v...)})
			o.count++
			o.bytes += len(v)
			return nil
		})
	})
	if err != nil {
		db.Close()
		return err
	}
	o.db = db
	o.mu.Lock()
	for dest := range o.queues {
		m.startForwarderLocked(dest)
	}
	o.mu.Unlock()
	return nil
}

// CloseForwarding stops retries before releasing the durable store.
func (m *Manager) CloseForwarding() error {
	o := m.outbox
	o.mu.Lock()
	o.cancel()
	o.mu.Unlock()
	o.wg.Wait()
	// All future accept calls observe cancellation before registering.
	o.receiptMu.Lock()
	o.receiptMu.Unlock()
	o.receiving.Wait()
	if o.db != nil {
		return o.db.Close()
	}
	return nil
}

func (m *Manager) enqueueForward(req *pb.PublishForward) error {
	o := m.outbox
	if req.MessageId == "" {
		req.MessageId = rand.Text()
	}
	raw, err := proto.Marshal(req)
	if err != nil {
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.ctx.Err(); err != nil {
		return err
	}
	if o.count >= maxForwards || o.bytes+len(raw) > maxForwardBytes {
		return errors.New("cluster outbox full")
	}
	record := forwardRecord{raw: raw}
	if o.db != nil {
		err = o.db.Update(func(tx *bolt.Tx) error {
			q := tx.Bucket(pendingBucket)
			key, err := q.NextSequence()
			if err != nil {
				return err
			}
			record.seq = key
			return q.Put(forwardKey(key), raw)
		})
		if err != nil {
			return err
		}
	}
	dest := req.ToNode
	if m.OnForward != nil {
		m.OnForward(req.MessageId, "forward_queued", dest, "")
	}
	o.queues[dest] = append(o.queues[dest], record)
	o.count++
	o.bytes += len(raw)
	if len(o.queues[dest]) == 1 {
		m.startForwarderLocked(dest)
	}
	return nil
}

// PendingForwards counts local messages still awaiting a destination ACK.
func (m *Manager) PendingForwards() int {
	m.outbox.mu.Lock()
	defer m.outbox.mu.Unlock()
	return m.outbox.count
}

func (m *Manager) startForwarderLocked(dest string) {
	o := m.outbox
	o.wg.Add(1)
	go func() {
		defer o.wg.Done()
		backoff := 100 * time.Millisecond
		for o.ctx.Err() == nil {
			o.mu.Lock()
			record := o.queues[dest][0]
			o.mu.Unlock()
			select {
			case o.slots <- struct{}{}:
			case <-o.ctx.Done():
				return
			}
			err := m.sendRecord(record)
			<-o.slots
			if err != nil {
				log.Printf("Deferring forward to %s: %v", dest, err)
				select {
				case <-o.ctx.Done():
					return
				case <-time.After(backoff):
				}
				backoff = min(2*backoff, 5*time.Second)
				continue
			}
			backoff = 100 * time.Millisecond
			o.mu.Lock()
			q := o.queues[dest]
			o.count--
			o.bytes -= len(record.raw)
			q[0] = forwardRecord{}
			if len(q) == 1 {
				delete(o.queues, dest)
				o.mu.Unlock()
				return
			}
			o.queues[dest] = q[1:]
			o.mu.Unlock()
		}
	}()
}

func (m *Manager) sendRecord(record forwardRecord) (result error) {
	o := m.outbox
	req := new(pb.PublishForward)
	if err := proto.Unmarshal(record.raw, req); err != nil {
		return err
	}
	if m.OnForward != nil {
		dest := req.ToNode
		defer func() {
			if result != nil {
				m.OnForward(req.MessageId, "forward_deferred", dest, result.Error())
			} else {
				m.OnForward(req.MessageId, "forward_ack", dest, "")
			}
		}()
	}
	peer, direct := m.forwardPeer(req.ToNode, "")
	if peer == nil {
		return errors.New("no reachable peer")
	}
	if direct {
		req.ToNode = ""
	}
	ctx, cancel := context.WithTimeout(o.ctx, 3*time.Second)
	defer cancel()
	ack, err := peer.ForwardPublish(ctx, req)
	if err != nil {
		return err
	}
	if !ack.GetSuccess() || ack.GetMessageId() != req.MessageId {
		return fmt.Errorf("missing or mismatched forward ACK for %s", req.MessageId)
	}
	if o.db != nil {
		return o.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket(pendingBucket).Delete(forwardKey(record.seq))
		})
	}
	return nil
}

// accept deduplicates retries and concurrent duplicate RPCs. A failed
// callback is never cached as a success.
func (o *outbox) accept(ctx context.Context, id string, deliver func(*ForwardProgress) error) error {
	if id == "" {
		return deliver(nil)
	}
	o.receiptMu.Lock()
	for {
		if err := o.ctx.Err(); err != nil {
			o.receiptMu.Unlock()
			return err
		}
		if o.seen[id] {
			o.receiptMu.Unlock()
			return nil
		}
		done := o.active[id]
		if done == nil {
			break
		}
		o.receiptMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
		}
		o.receiptMu.Lock()
	}
	progress := o.partial[id]
	if progress == nil {
		if len(o.partial) >= maxForwards {
			o.receiptMu.Unlock()
			return errors.New("too many incomplete forwards")
		}
		progress = &ForwardProgress{Accepted: make(map[string]bool), Shared: make(map[string]string)}
		o.partial[id] = progress
	}
	done := make(chan struct{})
	o.active[id] = done
	o.receiving.Add(1)
	defer o.receiving.Done()
	o.receiptMu.Unlock()
	err := deliver(progress)
	o.receiptMu.Lock()
	defer o.receiptMu.Unlock()
	delete(o.active, id)
	close(done)
	if err != nil {
		// No success receipt until *all* local destinations accepted. Save
		// partial success before returning the error to the sending node.
		if o.db != nil {
			raw, encodeErr := json.Marshal(progress)
			if encodeErr != nil {
				return errors.Join(err, encodeErr)
			}
			err = errors.Join(err, o.db.Update(func(tx *bolt.Tx) error {
				return tx.Bucket(partialBucket).Put([]byte(id), raw)
			}))
		}
		return err
	}
	if o.db != nil {
		err = o.db.Update(func(tx *bolt.Tx) error {
			if err := tx.Bucket(partialBucket).Delete([]byte(id)); err != nil {
				return err
			}
			r := tx.Bucket(receiptsBucket)
			key, err := r.NextSequence()
			if err != nil {
				return err
			}
			if err = r.Put(forwardKey(key), []byte(id)); err != nil {
				return err
			}
			if key > receiptWindow {
				return r.Delete(forwardKey(key - receiptWindow))
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	delete(o.partial, id)
	o.seen[id] = true
	o.order = append(o.order, id)
	if len(o.order) > receiptWindow {
		delete(o.seen, o.order[0])
		o.order = o.order[1:]
	}
	return nil
}
