// Package taskha fences task state with a single, leased writer per etcd namespace.
// Broker sessions and subscriber delivery never use this store.
package taskha

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/turtacn/grovemq/pkg/storage"
	v3 "go.etcd.io/etcd/client/v3"
)

var (
	ErrStandby = errors.New("task coordinator is not active")
	validName  = regexp.MustCompile("^[A-Za-z0-9_.-]{1,100}$")
)

const timeout = 2 * time.Second

type Cluster struct {
	client         *v3.Client
	owner, records string
}

func New(c *v3.Client, namespace string) (*Cluster, error) {
	if c == nil || !validName.MatchString(namespace) || namespace == "." || namespace == ".." {
		return nil, errors.New("invalid task HA namespace or client")
	}
	root := "/grovemq/v1/tasks/" + namespace + "/"
	return &Cluster{client: c, owner: root + "owner", records: root + "data/"}, nil
}

type Owner struct {
	Node string `json:"node"`
	Term int64  `json:"term"`
}

// Owner is a linearizable read. An empty owner means a new election is possible.
func (c *Cluster) Owner(ctx context.Context) (Owner, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	r, err := c.client.Get(ctx, c.owner)
	if err != nil || len(r.Kvs) == 0 {
		return Owner{}, err
	}
	kv := r.Kvs[0]
	return Owner{string(kv.Value), kv.ModRevision}, nil
}

// A Term belongs to exactly one coordinator instance. Never reuse its
// in-memory state after losing the lease, even if the same node wins again.
type Term struct {
	cluster  *Cluster
	lease    v3.LeaseID
	revision int64
	ctx      context.Context
	cancel   context.CancelFunc
	writes   sync.Mutex
	last     int64
}

var _ storage.Store = (*Term)(nil)

func (c *Cluster) TryAcquire(parent context.Context, node string, ttl int64) (*Term, error) {
	if strings.TrimSpace(node) == "" || ttl < 5 {
		return nil, errors.New("task HA needs a node ID and at least five seconds TTL")
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	owner, err := c.Owner(ctx)
	if err != nil {
		return nil, err
	}
	if owner.Node != "" {
		return nil, ErrStandby
	}
	grant, err := c.client.Grant(ctx, ttl)
	if err != nil {
		return nil, err
	}
	r, err := c.client.Txn(ctx).If(v3.Compare(v3.Version(c.owner), "=", 0)).
		Then(v3.OpPut(c.owner, node, v3.WithLease(grant.ID))).Commit()
	if err != nil || !r.Succeeded {
		_, _ = c.client.Revoke(ctx, grant.ID)
		if err != nil {
			return nil, err
		}
		return nil, ErrStandby
	}
	life, stop := context.WithCancel(parent)
	return &Term{cluster: c, lease: grant.ID, revision: r.Header.Revision, ctx: life, cancel: stop, last: r.Header.Revision}, nil
}

func (t *Term) Revision() int64       { return t.revision }
func (t *Term) Done() <-chan struct{} { return t.ctx.Done() }

func (t *Term) Release() {
	t.cancel()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_, _ = t.cluster.client.Revoke(ctx, t.lease)
}

func (t *Term) Renew() error {
	ctx, cancel := context.WithTimeout(t.ctx, timeout)
	defer cancel()
	res, err := t.cluster.client.KeepAliveOnce(ctx, t.lease)
	if err != nil || res.TTL <= 0 {
		t.cancel()
		if err != nil {
			return err
		}
		return ErrStandby
	}
	return t.Check()
}

// Check gates requests that may be served entirely from the coordinator cache.
func (t *Term) Check() error {
	if t.ctx.Err() != nil {
		return ErrStandby
	}
	o, err := t.cluster.Owner(t.ctx)
	if err != nil || o.Term != t.revision {
		t.cancel()
		if err != nil {
			return err
		}
		return ErrStandby
	}
	return nil
}

func (t *Term) txn(op v3.Op, extra ...v3.Cmp) (*v3.TxnResponse, error) {
	if t.ctx.Err() != nil {
		return nil, ErrStandby
	}
	ctx, cancel := context.WithTimeout(t.ctx, timeout)
	defer cancel()
	c := t.cluster
	checks := append(extra, v3.Compare(v3.ModRevision(c.owner), "=", t.revision), v3.Compare(v3.LeaseValue(c.owner), "=", int64(t.lease)))
	r, err := c.client.Txn(ctx).If(checks...).Then(op).Commit()
	// The server might have committed a timed-out transaction. Discard all
	// caches and recover from the next term before accepting another request.
	if err != nil || !r.Succeeded {
		t.cancel()
		if err != nil {
			return nil, fmt.Errorf("task transaction: %w", err)
		}
		return nil, ErrStandby
	}
	return r, nil
}

func (t *Term) Get(key string) (any, error) {
	r, err := t.txn(v3.OpGet(t.cluster.records + key))
	if err != nil {
		return nil, err
	}
	rows := r.Responses[0].GetResponseRange().Kvs
	if len(rows) == 0 {
		return nil, storage.ErrNotFound
	}
	return rows[0].Value, nil
}
func (t *Term) mutate(key string, op v3.Op) error {
	t.writes.Lock()
	defer t.writes.Unlock()
	// A delayed duplicate must not overwrite a more recent checkpoint.
	r, err := t.txn(op, v3.Compare(v3.ModRevision(key), "<", t.last+1))
	if err == nil {
		t.last = r.Header.Revision
	}
	return err
}
func (t *Term) Set(key string, value any) error {
	data, ok := value.([]byte)
	if !ok {
		return errors.New("task HA accepts serialized records only")
	}
	key = t.cluster.records + key
	return t.mutate(key, v3.OpPut(key, string(data)))
}
func (t *Term) Delete(key string) error {
	key = t.cluster.records + key
	return t.mutate(key, v3.OpDelete(key))
}

// ForEach reads one pinned snapshot, even when recovery spans many pages.
// An intervening compaction aborts recovery rather than mixing revisions.
func (t *Term) ForEach(fn func(string, []byte) error) error {
	prefix := t.cluster.records
	from, end := prefix, v3.GetPrefixRangeEnd(prefix)
	var rev int64
	for {
		r, err := t.txn(v3.OpGet(from, v3.WithRange(end), v3.WithRev(rev), v3.WithLimit(8)))
		if err != nil {
			return err
		}
		if rev == 0 {
			rev = r.Header.Revision
		}
		page := r.Responses[0].GetResponseRange()
		for _, kv := range page.Kvs {
			if err = fn(strings.TrimPrefix(string(kv.Key), prefix), kv.Value); err != nil {
				return err
			}
		}
		if !page.More {
			return t.Check()
		}
		if len(page.Kvs) == 0 {
			return errors.New("empty task recovery page")
		}
		from = string(page.Kvs[len(page.Kvs)-1].Key) + "\x00"
	}
}
