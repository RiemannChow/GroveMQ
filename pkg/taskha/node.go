package taskha

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/a2a/memory"
	"github.com/turtacn/grovemq/pkg/a2a/scheduler"
	"github.com/turtacn/grovemq/pkg/a2a/workflow"
	"github.com/turtacn/grovemq/pkg/rules"
	"github.com/turtacn/grovemq/pkg/storage"
	v3 "go.etcd.io/etcd/client/v3"
)

type Options struct {
	Node      string
	Namespace string
	TTL       int64
	Directory jobs.Directory // nil enables queue and schedules only
	Scheduler *scheduler.Scheduler
	Context   bool
}

type generation struct {
	term  *Term
	jobs  *jobs.Coordinator
	flows *workflow.Engine
	mux   *http.ServeMux
}

// Node keeps stable HTTP, MQTT and rule entry points across leadership changes.
// A published generation is immutable and is never reactivated.
type Node struct {
	cfg    Options
	group  *Cluster
	active atomic.Pointer[generation]
	stop   context.CancelFunc
	done   chan struct{}
}

func Start(parent context.Context, client *v3.Client, cfg Options) (*Node, error) {
	if strings.TrimSpace(cfg.Node) == "" || cfg.TTL < 5 || cfg.TTL > 300 || (cfg.Directory != nil && cfg.Scheduler == nil) {
		return nil, errors.New("invalid task HA node, scheduler or TTL (5..300 seconds)")
	}
	group, err := New(client, cfg.Namespace)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	n := &Node{cfg: cfg, group: group, stop: cancel, done: make(chan struct{})}
	go n.run(ctx)
	return n, nil
}

func (n *Node) Close() { n.stop(); <-n.done }

func (n *Node) run(ctx context.Context) {
	defer close(n.done)
	for ctx.Err() == nil {
		term, err := n.group.TryAcquire(ctx, n.cfg.Node, n.cfg.TTL)
		if err == nil {
			err = n.serve(term)
			term.Release()
		}
		if err != nil && !errors.Is(err, ErrStandby) && ctx.Err() == nil {
			log.Printf("task HA %s unavailable: %v", n.cfg.Namespace, err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// Renewal starts before recovery. A large snapshot must not cost a healthy
// node its lease, and a failed recovery must never publish partial caches.
func (n *Node) serve(term *Term) error {
	joined := make(chan struct{})
	go func() {
		defer close(joined)
		tick := time.NewTicker(time.Duration(n.cfg.TTL) * time.Second / 3)
		defer tick.Stop()
		for {
			select {
			case <-term.Done():
				return
			case <-tick.C:
				if err := term.Renew(); err != nil {
					return
				}
			}
		}
	}()
	defer func() { term.cancel(); <-joined }()
	cfg := n.cfg
	// Prevent a queue-only standby from silently taking over an Agent site.
	profile := fmt.Sprintf("v1:jobs=%t:context=%t", cfg.Directory != nil, cfg.Context)
	stored, err := term.Get("profile")
	if errors.Is(err, storage.ErrNotFound) {
		err = term.Set("profile", []byte(profile))
	} else if err == nil && string(stored.([]byte)) != profile {
		return errors.New("incompatible task HA feature profile")
	}
	if err != nil {
		return err
	}
	coordinator, err := jobs.New(term, cfg.Namespace, cfg.Directory, 30*time.Second)
	if err != nil {
		return err
	}
	g := &generation{term: term, jobs: coordinator, mux: http.NewServeMux()}
	coordinator.RegisterRoutes(g.mux)
	if cfg.Context {
		memory.New(term, cfg.Namespace).RegisterRoutes(g.mux)
	}
	if cfg.Directory != nil {
		g.flows, err = workflow.New(term, cfg.Namespace, coordinator)
		if err != nil {
			return err
		}
		g.flows.RegisterRoutes(g.mux)
		coordinator.UseScheduler(cfg.Scheduler)
		defer coordinator.DetachScheduler()
	}
	if err = term.Check(); err != nil {
		return err
	}
	if g.flows != nil {
		stop := g.flows.Start(term.ctx)
		defer stop()
	}
	n.active.Store(g)
	log.Printf("task HA active namespace=%s node=%s term=%d", cfg.Namespace, cfg.Node, term.Revision())
	<-term.Done()
	n.active.Store(nil)
	log.Printf("task HA retired namespace=%s node=%s term=%d", cfg.Namespace, cfg.Node, term.Revision())
	return nil
}

func (n *Node) current() (*generation, error) {
	g := n.active.Load()
	if g == nil || g.term.Check() != nil {
		return nil, ErrStandby
	}
	return g, nil
}

func (n *Node) Tasks() (*jobs.Coordinator, error) {
	g, err := n.current()
	if err != nil {
		return nil, err
	}
	return g.jobs, nil
}

func (n *Node) RegisterRoutes(mux *http.ServeMux) {
	const root = "/api/v5/"
	mux.HandleFunc("GET "+root+"task-ha", n.status)
	mux.HandleFunc("GET "+root+"task-ha/ready", n.status)
	paths := []string{"a2a/jobs", "a2a/dead-letters"}
	if n.cfg.Context {
		paths = append(paths, "a2a/context")
	}
	if n.cfg.Directory != nil {
		paths = append(paths, "workflows")
	}
	for _, path := range paths {
		mux.HandleFunc(root+path, n.route)
		mux.HandleFunc(root+path+"/", n.route)
	}
}
func (n *Node) status(w http.ResponseWriter, r *http.Request) {
	owner, err := n.group.Owner(r.Context())
	g := n.active.Load()
	ready := err == nil && g != nil && g.term.ctx.Err() == nil && owner.Term == g.term.Revision()
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	if err != nil || !ready && strings.HasSuffix(r.URL.Path, "/ready") {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"node": n.cfg.Node, "namespace": n.cfg.Namespace, "owner": owner.Node, "term": owner.Term, "ready": ready, "quorumReachable": err == nil})
}
func (n *Node) route(w http.ResponseWriter, r *http.Request) {
	g, err := n.current()
	if err != nil {
		w.Header().Set("Retry-After", "1")
		http.Error(w, ErrStandby.Error(), http.StatusServiceUnavailable)
		return
	}
	// Cancel long-poll requests when the old term is retired.
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(g.term.ctx, cancel)
	defer stop()
	g.mux.ServeHTTP(w, r.WithContext(ctx))
}

func (n *Node) Validate(params map[string]any) error { return (&workflow.Engine{}).Validate(params) }
func (n *Node) GetSchema() map[string]any            { return (&workflow.Engine{}).GetSchema() }
func (n *Node) Execute(ctx context.Context, msg *rules.RuleContext, params map[string]any) (*rules.ActionResult, error) {
	g, err := n.current()
	if err != nil || g.flows == nil {
		return nil, ErrStandby
	}
	return g.flows.Execute(ctx, msg, params)
}
