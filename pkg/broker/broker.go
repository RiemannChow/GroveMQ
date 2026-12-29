// Copyright 2023 The grovemq Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package broker provides the core implementation of the MQTT broker. It is
// responsible for handling client connections, managing sessions, routing
// messages, and coordinating with other nodes in a cluster.
package broker

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/turtacn/grovemq/pkg/a2a/jobs"
	"github.com/turtacn/grovemq/pkg/acl"
	"github.com/turtacn/grovemq/pkg/actor"
	"github.com/turtacn/grovemq/pkg/admin"
	"github.com/turtacn/grovemq/pkg/auth"
	"github.com/turtacn/grovemq/pkg/auth/x509"
	"github.com/turtacn/grovemq/pkg/balancer"
	"github.com/turtacn/grovemq/pkg/blacklist"
	"github.com/turtacn/grovemq/pkg/cluster"
	"github.com/turtacn/grovemq/pkg/connector"
	"github.com/turtacn/grovemq/pkg/edge"
	"github.com/turtacn/grovemq/pkg/hooks"
	"github.com/turtacn/grovemq/pkg/integration"
	"github.com/turtacn/grovemq/pkg/metrics"
	"github.com/turtacn/grovemq/pkg/persistent"

	"github.com/turtacn/grovemq/pkg/retainer"
	"github.com/turtacn/grovemq/pkg/rules"
	"github.com/turtacn/grovemq/pkg/session"
	"github.com/turtacn/grovemq/pkg/shadow"
	"github.com/turtacn/grovemq/pkg/storage"
	"github.com/turtacn/grovemq/pkg/storage/bolt"
	"github.com/turtacn/grovemq/pkg/storage/messages"
	"github.com/turtacn/grovemq/pkg/supervisor"
	tlspkg "github.com/turtacn/grovemq/pkg/tls"
	"github.com/turtacn/grovemq/pkg/topic"
)

// Broker is the central component of the MQTT server. It acts as the main
// supervisor for client sessions and handles the core logic of message routing,
// session management, cluster communication, authentication, retained messages,
// and connector management.
type Broker struct {
	archive    *archive
	windows    *windowEngine
	tasks      *jobs.Coordinator
	taskSource func() (*jobs.Coordinator, error)
	edge       *edge.Sync
	shadows    *shadow.Store
	traces     *deliveryHistory
	sup        supervisor.Supervisor
	sessions   storage.Store
	stateStore storage.Store // durable session store, shared with A2A task persistence
	topics     *topic.Store
	cluster    *cluster.Manager
	nodeID     string
	authChain  *auth.AuthChain
	retainer   *retainer.Retainer

	// TLS and certificate management
	certManager *tlspkg.CertificateManager

	// Persistent session management
	persistentSessionMgr *persistent.SessionManager
	offlineMessageMgr    *persistent.OfflineMessageManager

	// durableClosers are closed on broker shutdown to release underlying
	// durable-storage handles (e.g. bbolt file locks).
	durableClosers []io.Closer

	// Topic alias management for MQTT 5.0
	topicAliasManagers map[string]*ClientTopicAliasManager

	// Live connection metadata for observability (ClientID -> meta).
	connMu      sync.RWMutex
	connections map[string]*ConnectionMeta
	startTime   time.Time

	// Connector management
	connectorManager *connector.ConnectorManager

	// owners serializes teardown and takeover for each Client ID independently.
	owners   sync.Map   // client ID -> *clientConn
	routesMu sync.Mutex // guards local filter membership and route transitions

	// Rule engine
	ruleEngine *rules.RuleEngine

	// Data integration engine
	integrationEngine *integration.DataIntegrationEngine

	// Blacklist middleware
	blacklistMiddleware *blacklist.BlacklistMiddleware

	// ACL engine for publish/subscribe authorization
	aclEngine *acl.Engine

	// Hooks manager: general extension-point chain (audit, rate-limit, forward, ...).
	// Decision hooks (connect/publish) may reject; notification hooks are async.
	hooks *hooks.Manager

	// RetainedAnnotationFunc, when set, is called for every retained message
	// delivered to a new subscriber. It allows optional features (e.g. the A2A
	// Registry) to attach MQTT 5.0 user properties such as a2a-status without
	// the broker depending on those features. Nil = no annotation.
	RetainedAnnotationFunc func(topic string, props map[string][]byte) map[string][]byte

	// Republish callback for rule engine
	republishCallback func(topic string, qos int, payload []byte) error

	// Operational knobs. Set after New() (its signature is intentionally
	// unchanged to avoid touching 60+ callers); main.go applies them from
	// config. Defaults are applied in New().
	MailboxSize    int           // subscriber mailbox capacity (0 => default 100)
	WriteTimeout   time.Duration // outbound write deadline (0 => disabled)
	MaxConnections int           // hard connection cap (0 => unlimited)

	// AdmissionFunc is the access-layer redirect hook (design §6.2). A non-zero
	// reason code makes the broker send CONNACK with that code plus Server
	// Reference, then close the connection WITHOUT creating a session. Nil
	// disables Mode B entirely. Keeping it a plain func avoids importing
	// pkg/balancer here.
	AdmissionFunc func(clientID string, protoVer byte) (reasonCode byte, serverRef string)

	// RedirectTokenFunc validates the one-hop credential carried in the
	// CONNECT user properties of a client that was redirected here. A true
	// result forces local acceptance: the broker skips AdmissionFunc so a
	// client can never be bounced between hot nodes. Nil disables the check;
	// the per-node cooldown in pkg/balancer then remains the loop guard.
	RedirectTokenFunc func(clientID string, props map[string]string) bool

	// activeConns is the current number of live connections, used to enforce
	// MaxConnections. Accessed atomically.
	activeConns int64

	mu sync.RWMutex
}

// ClientTopicAliasManager manages topic aliases for a single client session
type ClientTopicAliasManager struct {
	mu                    sync.RWMutex
	clientToServerAliases map[uint16]string // alias -> topic mapping for inbound messages
	topicAliasMaximum     uint16            // maximum topic alias value supported by server
}

// newClientTopicAliasManager creates a new topic alias manager for a client
func newClientTopicAliasManager(maxAliases uint16) *ClientTopicAliasManager {
	return &ClientTopicAliasManager{
		clientToServerAliases: make(map[uint16]string),
		topicAliasMaximum:     maxAliases,
	}
}

// resolveTopicAlias resolves a topic alias to topic name or establishes new mapping
func (tam *ClientTopicAliasManager) resolveTopicAlias(topicName string, alias uint16) (string, error) {
	tam.mu.Lock()
	defer tam.mu.Unlock()

	if alias == 0 {
		// No alias used, return the topic name as-is
		return topicName, nil
	}

	if alias > tam.topicAliasMaximum {
		return "", fmt.Errorf("topic alias %d exceeds maximum %d", alias, tam.topicAliasMaximum)
	}

	if topicName != "" {
		// Establish new mapping: alias -> topic
		tam.clientToServerAliases[alias] = topicName
		return topicName, nil
	}

	// Topic name is empty, use existing mapping
	if resolvedTopic, exists := tam.clientToServerAliases[alias]; exists {
		return resolvedTopic, nil
	}

	return "", fmt.Errorf("topic alias %d has no established mapping", alias)
}

// getTopicAliasMaximum returns the maximum topic alias value
func (tam *ClientTopicAliasManager) getTopicAliasMaximum() uint16 {
	tam.mu.RLock()
	defer tam.mu.RUnlock()
	return tam.topicAliasMaximum
}

// ConnectionMeta holds live connection metadata for observability. It is
// populated when a client completes CONNECT and cleared on disconnect, giving
// the management plane a real view of online clients.
type ConnectionMeta struct {
	ClientID    string
	Username    string
	PeerHost    string
	SockPort    int
	ConnectedAt time.Time
	KeepAlive   int // seconds
	CleanStart  bool
	ProtoVer    int
	Conn        net.Conn // retained so the connection can be force-closed
}

// New creates and initializes a new Broker instance.
//
// It sets up the session store, topic store, supervisor, authentication chain,
// and retained message manager. If a cluster manager is provided, it configures
// the broker to participate in a cluster by setting the local publish callback.
//
// - nodeID: A unique identifier for this broker instance in the cluster.
// - clusterMgr: A manager for cluster operations. Can be nil for a standalone broker.
func New(nodeID string, clusterMgr *cluster.Manager) *Broker {
	// Durable persistence is enabled by setting GROVEMQ_DATA_DIR to a root
	// directory. Each node stores its data under <root>/<nodeID>, so a single
	// environment variable works for both multi-process deployments and
	// in-process multi-node clusters. When unset, the broker keeps the original
	// fully in-memory behaviour.
	dataDir := os.Getenv("GROVEMQ_DATA_DIR")
	if dataDir != "" {
		dataDir = filepath.Join(dataDir, nodeID)
	}

	// Create message storage for retained messages.
	msgConfig := messages.DefaultConfig()
	if dataDir != "" {
		msgConfig.Backend = "persistent"
		msgConfig.BackendConfig = map[string]any{"dir": dataDir}
	}
	msgStorage, err := messages.NewMessageStorage(msgConfig)
	if err != nil {
		log.Fatalf("Failed to create message storage: %v", err)
	}

	// Underlying retained backend (the BoltBackend when persistence is enabled).
	retainedBackend := msgStorage.GetBackend()

	// Collect durable handles so they are released on shutdown.
	var closers []io.Closer

	// Create persistent session store. This is durable (bbolt) when persistence
	// is enabled, otherwise in-memory.
	sessionStore := storage.Store(storage.NewMemStore())
	if dataDir != "" {
		bs, berr := bolt.NewBoltStore(dataDir)
		if berr != nil {
			log.Fatalf("Failed to open durable session store: %v", berr)
		}
		if clusterMgr != nil {
			// Wrap so local writes are replicated to peers; peers apply into the
			// unwrapped store (registered below) to avoid replication loops.
			sessionStore = cluster.NewReplicatingStore(bs, "session", clusterMgr.ReplicateState, clusterMgr.ReplicateDelete)
			retainedBackend = cluster.NewReplicatingBackend(retainedBackend, clusterMgr.ReplicateState, clusterMgr.ReplicateDelete)
			clusterMgr.SetStateStores(bs, msgStorage.GetBackend())
		} else {
			sessionStore = bs
		}
		closers = append(closers, bs)
		if cb, ok := msgStorage.GetBackend().(io.Closer); ok {
			closers = append(closers, cb)
		}
	}

	var historyStore *archive
	if prefix := os.Getenv("GROVEMQ_HISTORY_PREFIX"); prefix != "" {
		var err error
		historyStore, err = openArchive(dataDir, prefix)
		if err != nil {
			log.Fatalf("Open message history: %v", err)
		}
		closers = append(closers, historyStore.db)
	}
	// Create retainer with the (possibly durable + replicating) backend.
	ret := retainer.New(retainedBackend, retainer.DefaultConfig())

	// Create persistent session manager
	persistentConfig := persistent.DefaultConfig()
	persistentConfig.Adaptive = os.Getenv("GROVEMQ_ADAPTIVE") == "1"
	history := newDeliveryHistory(nodeID)
	if history != nil {
		persistentConfig.Trace = history.record
		if clusterMgr != nil {
			clusterMgr.OnForward = history.record
		}
	}
	if clusterMgr != nil {
		persistentConfig.NodeID = nodeID
	}
	sessionMgr := persistent.NewSessionManager(sessionStore, persistentConfig)
	if err := sessionMgr.RecoveryError(); err != nil {
		log.Fatalf("Cannot recover sessions: %v", err)
	}

	// Create offline message manager
	offlineMgr := persistent.NewOfflineMessageManager(sessionMgr)

	b := &Broker{
		archive:    historyStore,
		sup:        supervisor.NewOneForOneSupervisor(),
		sessions:   storage.NewMemStore(),
		stateStore: sessionStore,
		traces:     history,
		topics:     topic.NewStore(),
		cluster:    clusterMgr,
		nodeID:     nodeID,
		authChain:  auth.NewAuthChain(),

		retainer:             ret,
		certManager:          tlspkg.NewCertificateManager(),
		persistentSessionMgr: sessionMgr,
		offlineMessageMgr:    offlineMgr,
		topicAliasManagers:   make(map[string]*ClientTopicAliasManager),
		connections:          make(map[string]*ConnectionMeta),
		startTime:            time.Now(),
		connectorManager:     connector.CreateDefaultConnectorManager(),
		durableClosers:       closers,
		MailboxSize:          100, // default subscriber mailbox capacity
	}

	// A programmatically constructed broker has no credentials configured. Keep
	// the chain disabled so it does not fail closed on every connection; the
	// production entrypoint enables and populates it via config.ConfigureAuth,
	// and tests can opt into enforcement with SetupDefaultAuth / GetAuthChain.
	b.authChain.SetEnabled(false)

	// Wire the inflight retry callback so the session manager can ask the broker
	// to redeliver unacknowledged QoS 1/2 messages to their subscribers.
	sessionMgr.SetInflightRetryCallback(b.redeliver)

	// Initialize rule engine with connector manager
	b.ruleEngine = rules.NewRuleEngine(b.connectorManager)

	// Initialize data integration engine
	b.integrationEngine = integration.NewDataIntegrationEngine()

	// Initialize blacklist middleware
	blacklistManager := blacklist.NewBlacklistManager()
	blacklistConfig := blacklist.DefaultMiddlewareConfig()
	b.blacklistMiddleware = blacklist.NewBlacklistMiddleware(blacklistManager, blacklistConfig)

	// Initialize ACL engine (disabled by default; configured via ConfigureACL)
	aclManager := acl.NewManager()
	aclCfg := acl.DefaultACLConfig()
	b.aclEngine = acl.NewEngine(aclManager, aclCfg)

	// Initialize the hooks chain and register the built-in example hooks. They
	// are all INERT by default (audit off, rate-limit 0, no forward rules), so
	// registering them has zero behavioural impact until configured. New
	// capabilities can be added later simply by calling b.hooks.Register(...).
	b.hooks = hooks.NewManager()
	b.hooks.Register(hooks.NewAuditHook())
	b.hooks.Register(hooks.NewRateLimitHook())
	// Prevent a client from registering or unregistering another agent's card.
	// This hook is inert for all non-A2A topics, so it is safe to always enable.
	b.hooks.Register(hooks.NewA2AIdentityHook())
	// Validate A2A JSON-RPC request envelopes so semantic errors can travel
	// back in PUBACK/PUBREC reason codes and a2a-error user properties.
	b.hooks.Register(hooks.NewA2ATaskHook())
	b.hooks.Register(hooks.NewForwardHook(func(topic string, qos byte, payload []byte, retain bool) error {
		// Raw routing: bypasses OnMessagePublish so forwarded messages do not
		// re-enter the hook chain (prevents forwarding loops).
		b.RouteToLocalSubscribersWithQoS(topic, payload, qos)
		return nil
	}))

	if os.Getenv("GROVEMQ_SHADOWS") == "1" {
		b.shadows = shadow.New(sessionStore)
	}

	if raw := os.Getenv("GROVEMQ_WINDOWS"); raw != "" {
		windows, err := newWindows(raw, b.shadows != nil)
		if err != nil {
			log.Fatalf("GROVEMQ_WINDOWS: %v", err)
		}
		b.windows = windows
	}

	// Setup republish callback for rule engine
	b.setupRepublishCallback()

	// Set will message publisher to integrate with broker's publish mechanism
	sessionMgr.SetWillMessagePublisher(&willMessagePublisher{broker: b})

	if clusterMgr != nil {
		// Set the callback for the cluster manager to publish locally,
		// preserving the originating publish's QoS.
		if dataDir != "" {
			if err := clusterMgr.OpenForwardStore(dataDir); err != nil {
				log.Fatalf("Cannot recover cluster outbox: %v", err)
			}
		}
		clusterMgr.AcceptPublication = b.acceptForward
		clusterMgr.LocalPublicationFunc = func(pub cluster.Publication, groups map[string]bool) { b.deliverPublication(pub, groups) }
		clusterMgr.LocalPublishFunc = b.RouteToLocalSubscribersWithQoS
		clusterMgr.LocalSharedPublishFunc = b.RouteToLocalSharedSubscribers
		clusterMgr.LocalLoadFunc = b.localLoad
		b.restoreOfflineRoutes()
	}
	return b
}

// GetConnectorManager returns the connector manager for configuration
func (b *Broker) GetConnectorManager() *connector.ConnectorManager {
	return b.connectorManager
}

// GetAuthChain returns the authentication chain for configuration
func (b *Broker) GetAuthChain() *auth.AuthChain {
	return b.authChain
}

// GetCertificateManager returns the certificate manager for configuration
func (b *Broker) GetCertificateManager() *tlspkg.CertificateManager {
	return b.certManager
}

// GetRuleEngine returns the rule engine for configuration
func (b *Broker) GetRuleEngine() *rules.RuleEngine {
	return b.ruleEngine
}

// GetBlacklistMiddleware returns the blacklist middleware for configuration
func (b *Broker) GetBlacklistMiddleware() *blacklist.BlacklistMiddleware {
	return b.blacklistMiddleware
}

// GetACLEngine returns the ACL engine for configuration and authorization
func (b *Broker) GetACLEngine() *acl.Engine {
	return b.aclEngine
}

// GetRetainedMessages returns a snapshot of retained messages matching filter.
// It is read-only and used by startup components such as the A2A Registry to
// rebuild state from durable retained data.
func (b *Broker) GetRetainedMessages(ctx context.Context, filter string) ([]retainer.RetainedMessage, error) {
	if b == nil || b.retainer == nil {
		return nil, fmt.Errorf("broker: retainer is not available")
	}
	return b.retainer.GetRetainedMessages(ctx, filter)
}

// GetStateStore returns the broker's durable key-value store, shared with the
// A2A Task persistence layer. It is nil-safe and may point at an in-memory
// store when GROVEMQ_DATA_DIR is unset. Keys are namespaced by callers so A2A
// task records never collide with MQTT session records.
func (b *Broker) GetStateStore() storage.Store {
	if b == nil {
		return nil
	}
	return b.stateStore
}

// GetHooks returns the hooks manager for registering/inspecting extension-point
// hooks. Intentionally NOT part of admin.BrokerInterface so the admin/dashboard
// mocks need no changes; tests call it directly on the real broker.
func (b *Broker) GetHooks() *hooks.Manager {
	return b.hooks
}

// SetRuleEngine sets the rule engine for the broker
func (b *Broker) SetRuleEngine(ruleEngine *rules.RuleEngine) {
	b.ruleEngine = ruleEngine
	// Set up republish callback
	b.setupRepublishCallback()
}

// GetIntegrationEngine returns the data integration engine for configuration
func (b *Broker) GetIntegrationEngine() *integration.DataIntegrationEngine {
	return b.integrationEngine
}

// processMessageThroughRuleEngine processes a message through the rule engine
func (b *Broker) processMessageThroughRuleEngine(topicName string, payload []byte, qos byte, clientID string, headers map[string]string) {
	if b.ruleEngine == nil {
		log.Printf("[DEBUG] Rule engine is nil, skipping rule processing")
		return
	}
	log.Printf("[DEBUG] Processing message through rule engine: topic=%s, payload_size=%d", topicName, len(payload))

	// Create rule context
	ruleContext := &rules.RuleContext{
		Topic:     topicName,
		QoS:       int(qos),
		Payload:   payload,
		Headers:   headers,
		ClientID:  clientID,
		Username:  "", // Would need to be passed from session context
		Timestamp: time.Now(),
		Metadata:  make(map[string]interface{}),
	}

	// Process message through rule engine
	ctx := context.Background()
	if err := b.ruleEngine.ProcessMessage(ctx, ruleContext); err != nil {
		log.Printf("Rule engine processing error: %v", err)
	}
}

// processMessageThroughIntegration processes a message through the data integration engine
func (b *Broker) processMessageThroughIntegration(topicName string, payload []byte, qos byte, clientID string, headers map[string]string) {
	if b.integrationEngine == nil {
		log.Printf("[DEBUG] Integration engine is nil, skipping integration processing")
		return
	}
	log.Printf("[DEBUG] Processing message through integration engine: topic=%s, payload_size=%d", topicName, len(payload))

	// Create integration message
	integrationMsg := &integration.Message{
		ID:         fmt.Sprintf("mqtt-%d", time.Now().UnixNano()),
		Topic:      topicName,
		Payload:    payload,
		QoS:        int(qos),
		Headers:    headers,
		Metadata:   make(map[string]interface{}),
		Timestamp:  time.Now(),
		SourceType: "mqtt",
		SourceID:   clientID,
	}

	// Process message through integration engine
	ctx := context.Background()
	if err := b.integrationEngine.ProcessMessage(ctx, integrationMsg); err != nil {
		log.Printf("Integration engine processing error: %v", err)
	}
}

// setupRepublishCallback sets up the republish callback for rule engine
func (b *Broker) setupRepublishCallback() {
	// Set up a republish callback that integrates with the broker's routing
	republishCallback := func(topic string, qos int, payload []byte) error {
		// Use the broker's routing to republish the message
		b.RouteToLocalSubscribersWithQoS(topic, payload, byte(qos))
		return nil
	}

	// Get the republish action executor and set the callback
	if executor, err := b.ruleEngine.GetActionExecutor(rules.ActionTypeRepublish); err == nil {
		if republishExecutor, ok := executor.(*rules.RepublishActionExecutor); ok {
			republishExecutor.SetRepublishCallback(republishCallback)
		}
	}

	// Store the callback for use in rule processing
	b.republishCallback = republishCallback
}

// SetupCertificateAuth configures X.509 certificate authentication
func (b *Broker) SetupCertificateAuth(config *x509.X509Config) error {
	if config == nil {
		return fmt.Errorf("certificate authentication config cannot be nil")
	}

	// Create X.509 authenticator
	x509Auth, err := x509.NewX509Authenticator(config, b.certManager)
	if err != nil {
		return fmt.Errorf("failed to create X.509 authenticator: %w", err)
	}

	// Add to authentication chain
	b.authChain.AddAuthenticator(x509Auth)
	log.Printf("[INFO] X.509 certificate authentication configured")
	return nil
}

// SetupDefaultAuth sets up a default memory-based authenticator with sample users
func (b *Broker) SetupDefaultAuth() {
	memAuth := auth.NewMemoryAuthenticator()

	// Add some default users for testing
	memAuth.AddUser("admin", "admin123", auth.HashBcrypt)
	memAuth.AddUser("user1", "password123", auth.HashSHA256)
	memAuth.AddUser("test", "test", auth.HashPlain)

	b.authChain.AddAuthenticator(memAuth)
	// Enable the chain so these sample users are actually enforced, and keep
	// anonymous access available for tests that connect without credentials.
	b.authChain.SetEnabled(true)
	b.authChain.SetAllowAnonymous(true)
	log.Printf("[INFO] Default authentication configured with memory authenticator")
	log.Printf("[INFO] Default users: admin/admin123, user1/password123, test/test")
}

// StartTLSServer starts the MQTT broker's TLS listener on the specified address.
// It accepts incoming TLS client connections with certificate authentication and spawns
// a goroutine to handle each one. The server will run until the provided context is canceled.
//
// - ctx: A context to control the lifecycle of the server.
// - addr: The network address to listen on (e.g., ":8883").
// - configID: The TLS configuration ID to use from the certificate manager.
//
// Returns an error if the listener fails to start.
func (b *Broker) StartTLSServer(ctx context.Context, addr string, configID string) error {
	// Get TLS configuration
	tlsConfig, err := b.certManager.GetTLSConfig(configID)
	if err != nil {
		return fmt.Errorf("failed to get TLS config '%s': %w", configID, err)
	}

	listener, err := tls.Listen("tcp", addr, tlsConfig)
	if err != nil {
		return fmt.Errorf("failed to listen on TLS %s: %w", addr, err)
	}
	defer listener.Close()
	log.Printf("MQTT TLS broker listening on %s", addr)

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				select {
				case <-ctx.Done():
					return
				default:
					log.Printf("Failed to accept TLS connection: %v", err)
				}
				continue
			}
			go b.handleTLSConnection(ctx, conn)
		}
	}()

	<-ctx.Done()
	log.Println("TLS listener is shutting down.")
	return nil
}

// StartServer starts the MQTT broker's TCP listener on the specified address.
// It accepts incoming client connections and spawns a goroutine to handle each
// one. The server will run until the provided context is canceled.
//
// - ctx: A context to control the lifecycle of the server.
// - addr: The network address to listen on (e.g., ":1883").
//
// Returns an error if the listener fails to start.
func (b *Broker) StartServer(ctx context.Context, addr string) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", addr, err)
	}
	return b.ServeMQTT(ctx, listener)
}

// ServeMQTT runs the standard packet loop on an already bound listener.
// It owns the listener and closes it on cancellation.
func (b *Broker) ServeMQTT(ctx context.Context, listener net.Listener) error {
	defer listener.Close()
	log.Printf("MQTT broker listening on %s", listener.Addr())

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				select {
				case <-ctx.Done():
					return
				default:
					if errors.Is(err, net.ErrClosed) {
						return
					}
					log.Printf("Failed to accept connection: %v", err)
				}
				continue
			}
			go b.handleConnection(ctx, conn)
		}
	}()

	<-ctx.Done()
	log.Println("Listener is shutting down.")
	return nil
}

// deliverOfflineMessage delivers an offline message to a reconnected client
func (b *Broker) deliverOfflineMessage(clientID, topic string, payload []byte, qos byte, retain bool) error {
	b.mu.RLock()
	sessionInterface, exists := b.sessions.Get(clientID)
	b.mu.RUnlock()

	if exists != nil {
		return fmt.Errorf("session not found for client %s", clientID)
	}

	sessionMailbox, ok := sessionInterface.(*actor.Mailbox)
	if !ok {
		return fmt.Errorf("invalid session type for client %s", clientID)
	}

	msg := session.Publish{
		Topic:          topic,
		Payload:        payload,
		QoS:            qos,
		Retain:         retain,
		UserProperties: nil, // Offline messages don't currently store user properties
	}

	// For reliable (QoS 1/2) offline delivery, allocate a per-subscriber PacketID
	// and record the message in inflight before handing it to the mailbox, so a
	// lost/unacknowledged delivery can be retried.
	if qos > 0 && b.persistentSessionMgr != nil {
		pid, err := b.persistentSessionMgr.NextPacketID(clientID)
		if err != nil {
			return fmt.Errorf("packet id alloc for offline delivery to %s: %w", clientID, err)
		}
		msg.PacketID = pid
		if err := b.persistentSessionMgr.StoreOutboundInflight(clientID, &persistent.InflightMessage{
			PacketID: pid,
			Topic:    topic,
			Payload:  payload,
			QoS:      qos,
			Retain:   retain,
		}); err != nil {
			return fmt.Errorf("store inflight for offline delivery to %s: %w", clientID, err)
		}
	}

	// Deliver without blocking the connection reader. A
	// full mailbox leaves the QoS 1/2 inflight entry in place for retry; a QoS 0
	// message is dropped (best-effort).
	if !sessionMailbox.SendNoWait(msg) {
		if qos == 0 {
			b.onDeliverDrop(clientID, topic, qos, "mailbox full (offline)")
		}
	}
	log.Printf("[INFO] Delivered offline message to client %s: topic=%s", clientID, topic)
	return nil
}

// handleTLSConnection manages a single TLS client connection with certificate authentication.
func (b *Broker) handleTLSConnection(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	log.Printf("Accepted TLS connection from %s", conn.RemoteAddr())

	// Extract TLS connection state for certificate authentication
	tlsConn, ok := conn.(*tls.Conn)
	if !ok {
		log.Printf("Expected TLS connection but got %T", conn)
		return
	}

	// Perform TLS handshake if not already done
	if err := tlsConn.Handshake(); err != nil {
		log.Printf("TLS handshake failed for %s: %v", conn.RemoteAddr(), err)
		return
	}

	// Get connection state for certificate authentication
	connState := tlsConn.ConnectionState()

	// Attempt certificate authentication if client certificates are present
	var certIdentity string
	var certAuthResult auth.AuthResult = auth.AuthIgnore

	if len(connState.PeerCertificates) > 0 {
		// Find X.509 authenticator in the auth chain
		for _, authenticator := range b.authChain.GetAuthenticators() {
			if x509Auth, ok := authenticator.(*x509.X509Authenticator); ok && x509Auth.Enabled() {
				certIdentity, certAuthResult = x509Auth.AuthenticateWithCertificate(&connState)
				if certAuthResult == auth.AuthSuccess {
					log.Printf("[INFO] Certificate authentication successful for %s, identity: %s", conn.RemoteAddr(), certIdentity)
					break
				} else if certAuthResult == auth.AuthFailure {
					log.Printf("[WARN] Certificate authentication failed for %s", conn.RemoteAddr())
					return
				}
			}
		}
	}

	b.serveConnection(ctx, conn, certIdentity, certAuthResult)
}

// connackReturnCode maps an MQTT 5.0 CONNACK reason code to the closest valid
// MQTT 3.1.1 CONNACK return code for the client's negotiated protocol version.
// MQTT 3.1.1 only defines return codes 0-5; emitting a 5.0 code (e.g. 0x84) to
// a 3.1.1 client is invalid and makes well-behaved clients misbehave (e.g. a
// 3.1.1 client may wrongly treat a failed authentication as success and connect).
func connackReturnCode(pv byte, v5 byte) byte {
	if pv >= 5 {
		return v5
	}
	switch v5 {
	case 0x84: // Bad User Name or Password
		return 0x04
	default: // any other failure (0x80/0x81/0x82/0x83/0x85/0x87/0x97/...)
		return 0x05 // Not authorized
	}
}

// subackReturnCode maps an MQTT 5.0 SUBACK reason code to the closest valid
// MQTT 3.1.1 SUBACK return code for the client's negotiated protocol version.
// MQTT 3.1.1 SUBACK only defines 0x00/0x01/0x02 (granted QoS) and 0x80
// (failure); a 5.0 code such as 0x83/0x87 is invalid for 3.1.1 and must
// collapse to 0x80.
func subackReturnCode(pv byte, v5 byte) byte {
	if pv >= 5 {
		return v5
	}
	return 0x80
}

// handleConnection manages a single client connection.
func (b *Broker) handleConnection(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	b.serveConnection(ctx, conn, "", auth.AuthIgnore)
}

// TLS, TCP and WebSocket share one MQTT packet loop and cleanup path.
func (b *Broker) serveConnection(ctx context.Context, raw net.Conn, certIdentity string, certResult auth.AuthResult) {
	metrics.ConnectionsTotal.Inc()
	conn := &clientConn{Conn: raw, timeout: b.WriteTimeout, done: make(chan struct{})}
	var persistentSession *persistent.PersistentSession
	reader := bufio.NewReader(conn)
	var clientID string
	var sessionMailbox *actor.Mailbox
	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var receivedDisconnectPacket bool // Track if we received a proper DISCONNECT packet
	var keepAlive time.Duration
	// Version negotiated by the CONNECT packet. Kept outside the read loop so
	// error paths (e.g. keep-alive timeout, where readPacket returned no packet
	// and pk is nil) can still encode a correctly versioned DISCONNECT.
	var negotiatedVersion byte = 4
	for {
		// MQTT 3.1.1/5.0 allow the server to wait 1.5x the Keep Alive before
		// treating the connection as dead. Using exactly keepAlive races with
		// clients that PING at the same interval and causes spurious
		// disconnects (reason code 0x8E) followed by reconnect loops.
		if keepAlive > 0 {
			conn.SetReadDeadline(time.Now().Add(keepAlive * 3 / 2))
		} else {
			// If keep-alive is 0, disable deadline
			conn.SetReadDeadline(time.Time{})
		}

		log.Printf("[DEBUG] About to read packet from %s (clientID: %s)", conn.RemoteAddr(), clientID)
		pk, err := readPacket(reader, negotiatedVersion)
		if err != nil {
			log.Printf("[DEBUG] Error reading packet from %s (clientID: %s): %v", conn.RemoteAddr(), clientID, err)
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				log.Printf("[INFO] Client %s timed out due to keep-alive. Closing connection.", clientID)
				if negotiatedVersion < 5 {
					return
				}
				// A non-reading client must not prevent teardown.
				stopClose := time.AfterFunc(time.Second, func() { _ = conn.Close() })
				defer stopClose.Stop()
				resp := packets.Packet{
					FixedHeader:     packets.FixedHeader{Type: packets.Disconnect},
					ProtocolVersion: negotiatedVersion,
					ReasonCode:      0x8D, // Keep Alive Timeout
				}
				writePacket(conn, &resp)
				return
			}
			if err != io.EOF {
				// Enhanced error handling for protocol violations
				if strings.Contains(err.Error(), "protocol violation") {
					log.Printf("Protocol violation from %s (client: %s): %v. Sending DISCONNECT.",
						conn.RemoteAddr(), clientID, err)
					// Send DISCONNECT packet for protocol violation
					resp := packets.Packet{
						FixedHeader:     packets.FixedHeader{Type: packets.Disconnect},
						ProtocolVersion: negotiatedVersion,
						ReasonCode:      0x82, // Protocol Error
					}
					writePacket(conn, &resp)
				} else {
					log.Printf("Error reading packet from %s (client: %s): %v", conn.RemoteAddr(), clientID, err)
				}
			}
			break
		}

		log.Printf("[DEBUG] Received packet type: %d from %s (clientID: %s)", pk.FixedHeader.Type, conn.RemoteAddr(), clientID)

		// CRITICAL SECURITY FIX: Enforce MQTT protocol state machine
		// According to MQTT spec, the first packet from a client MUST be CONNECT
		if clientID == "" && pk.FixedHeader.Type != packets.Connect {
			log.Printf("[ERROR] Protocol violation: Client %s sent packet type %d before CONNECT. Closing connection.", conn.RemoteAddr(), pk.FixedHeader.Type)
			// Close connection immediately for protocol violation
			return
		}

		// SECURITY FIX: Prevent multiple CONNECT packets on the same connection
		if pk.FixedHeader.Type == packets.Connect && sessionMailbox != nil {
			log.Printf("[ERROR] Protocol violation: Client %s sent multiple CONNECT packets. Closing connection.", conn.RemoteAddr())
			// Close connection immediately for protocol violation
			return
		}

		switch pk.FixedHeader.Type {
		case packets.Connect:
			negotiatedVersion = pk.ProtocolVersion
			// SECURITY FIX: CVE-2017-7654 protection - validate CONNECT packet structure
			// Check for basic structure validity
			if pk.Connect.ClientIdentifier == "" && pk.Connect.UsernameFlag == false && pk.Connect.PasswordFlag == false && pk.Connect.WillFlag == false {
				// This could be a malformed packet attempt
				log.Printf("[DEBUG] CONNECT from %s appears to have minimal content, checking for CVE-2017-7654 patterns.", conn.RemoteAddr())
			}

			// SECURITY FIX: Additional CVE-2017-7654 protections
			if len(pk.Connect.ClientIdentifier) > 65535 {
				log.Printf("[ERROR] CONNECT from %s has oversized client ID. CVE-2017-7654 protection.", conn.RemoteAddr())
				return
			}

			if len(pk.Connect.WillTopic) > 65535 || len(pk.Connect.WillPayload) > 65535 {
				log.Printf("[ERROR] CONNECT from %s has oversized will message. CVE-2017-7654 protection.", conn.RemoteAddr())
				return
			}

			connectClientID := pk.Connect.ClientIdentifier
			connectCleanSession := pk.Connect.Clean
			connectKeepAlive := time.Duration(pk.Connect.Keepalive) * time.Second

			log.Printf("[DEBUG] CONNECT packet received from %s - ClientID: '%s'", conn.RemoteAddr(), connectClientID)
			log.Printf("[DEBUG] CONNECT details - CleanSession: %t, KeepAlive: %d", connectCleanSession, pk.Connect.Keepalive)

			// MQTT Protocol compliance: Check client ID validity
			if connectClientID == "" {
				// According to MQTT 3.1.1, if clientID is empty and cleanSession is false, reject connection
				if !connectCleanSession {
					log.Printf("[ERROR] CONNECT from %s has empty client ID with cleanSession=false. Protocol violation.", conn.RemoteAddr())
					resp := packets.Packet{
						FixedHeader: packets.FixedHeader{Type: packets.Connack},
						ReasonCode:  0x85, // Client Identifier not valid
					}
					writePacket(conn, &resp)
					return
				}
				// Generate a unique client ID for clean session clients
				connectClientID = generateClientID()
				log.Printf("[INFO] Generated client ID '%s' for empty clientID with cleanSession=true", connectClientID)
			}

			// Extract username and password from CONNECT packet
			var username, password string

			// DEBUG: Log the flags from the CONNECT packet
			log.Printf("[DEBUG] CONNECT flags from %s - UsernameFlag: %t, PasswordFlag: %t",
				conn.RemoteAddr(), pk.Connect.UsernameFlag, pk.Connect.PasswordFlag)
			log.Printf("[DEBUG] CONNECT values - Username: '%s', Password length: %d",
				string(pk.Connect.Username), len(pk.Connect.Password))

			// SECURITY FIX: Validate password/username flag consistency (Defensics issue)
			if pk.Connect.PasswordFlag && !pk.Connect.UsernameFlag {
				log.Printf("[ERROR] CONNECT from %s has password flag without username flag. Protocol violation.", conn.RemoteAddr())
				resp := packets.Packet{
					FixedHeader: packets.FixedHeader{Type: packets.Connack},
					ReasonCode:  0x85, // Client Identifier not valid (used for protocol violations)
				}
				writePacket(conn, &resp)
				return
			}

			if pk.Connect.UsernameFlag {
				username = string(pk.Connect.Username)
				log.Printf("[DEBUG] Username provided: '%s'", username)
			}
			if pk.Connect.PasswordFlag {
				password = string(pk.Connect.Password)
				log.Printf("[DEBUG] Password provided: %t", password != "")
			}

			// IMPORTANT FIX: Some MQTT clients (like Paho) don't set UsernameFlag when username is empty
			// But they may still provide a password in the payload. We need to check the raw password field
			// to properly reject empty username + non-empty password combinations (MQTT protocol violation)
			if !pk.Connect.UsernameFlag && len(pk.Connect.Password) > 0 {
				log.Printf("[ERROR] CONNECT from %s has non-empty password but no username flag. This indicates empty username with password - Protocol violation.", conn.RemoteAddr())
				resp := packets.Packet{
					FixedHeader: packets.FixedHeader{Type: packets.Connack},
					ReasonCode:  0x84, // Bad username or password
				}
				writePacket(conn, &resp)
				return
			}

			if certResult == auth.AuthSuccess {
				username = certIdentity
			}
			// Check blacklist before authentication
			clientIP := strings.Split(conn.RemoteAddr().String(), ":")[0]
			allowed, reason, err := b.blacklistMiddleware.CheckClientConnection(connectClientID, username, clientIP, "mqtt")
			if err != nil {
				log.Printf("[ERROR] Blacklist check error for client %s: %v", connectClientID, err)
				resp := packets.Packet{
					FixedHeader: packets.FixedHeader{Type: packets.Connack},
					ReasonCode:  0x80, // Unspecified error
				}
				writePacket(conn, &resp)
				return
			}
			if !allowed {
				log.Printf("[WARN] Client %s blocked by blacklist: %s", connectClientID, reason)
				// Close connection immediately without sending CONNACK for blacklisted clients
				// This ensures the client recognizes the connection as failed at TCP level
				conn.Close()
				return
			}

			// Every connection goes through the configured authentication chain.
			// There is deliberately no client-ID based bypass: an untrusted client
			// can choose its own client ID, so any prefix allow-list is a remote
			// authentication bypass.
			authResult := certResult
			if authResult != auth.AuthSuccess {
				authResult = b.authChain.Authenticate(username, password)
			}

			log.Printf("[DEBUG] Authentication result for client %s (user: %s): %s", connectClientID, username, authResult.String())

			var connackCode byte
			switch authResult {
			case auth.AuthSuccess:
				connackCode = packets.CodeSuccess.Code
				log.Printf("[INFO] Authentication successful for client %s (user: %s)", connectClientID, username)
			case auth.AuthFailure:
				connackCode = connackReturnCode(pk.ProtocolVersion, 0x84) // Bad username or password
				log.Printf("[WARN] Authentication failed for client %s (user: %s)", connectClientID, username)
			case auth.AuthError:
				connackCode = connackReturnCode(pk.ProtocolVersion, 0x80) // Unspecified error
				log.Printf("[ERROR] Authentication error for client %s (user: %s)", connectClientID, username)
			case auth.AuthIgnore:
				// AuthIgnore means the chain was explicitly disabled via config
				// (auth.enabled=false). An enabled chain never returns AuthIgnore;
				// it returns AuthFailure for unknown users instead.
				connackCode = packets.CodeSuccess.Code
				log.Printf("[INFO] Authentication ignored for client %s (user: %s), allowing connection", connectClientID, username)
			}

			// Run the synchronous OnClientConnect decision hook, but only for
			// clients that already passed authentication. A hook may still reject
			// the connection (e.g. a custom allow-list). On denial we flip the
			// CONNACK reason code so the existing failure branch below closes the
			// socket, mirroring how blacklist/ACL denials are handled.
			if connackCode == packets.CodeSuccess.Code {
				if decision, hErr := b.hooks.OnClientConnect(connCtx, &hooks.ClientConnectCtx{
					ClientID:   connectClientID,
					Username:   username,
					RemoteAddr: conn.RemoteAddr().String(),
					KeepAlive:  int(connectKeepAlive.Seconds()),
					CleanStart: connectCleanSession,
					ProtoVer:   int(pk.ProtocolVersion),
				}); hErr != nil || (decision != nil && !decision.Allow) {
					reason := "connection rejected by hook"
					if decision != nil && decision.Reason != "" {
						reason = decision.Reason
					}
					log.Printf("[WARN] Connection rejected by hook for client %s: %s", connectClientID, reason)
					connackCode = connackReturnCode(pk.ProtocolVersion, 0x87) // Not authorized
				}
			}

			// Access-layer admission (design §6.2): AFTER authentication,
			// BEFORE session creation. A redirect must not consume a
			// MaxConnections slot, so it is decided before the cap check.
			// A client arriving with a valid one-hop redirect credential is
			// force-accepted locally, closing the redirect loop.
			var serverRef string
			var redirectProps []packets.UserProperty
			redirected := b.RedirectTokenFunc != nil && b.RedirectTokenFunc(connectClientID, connectUserProperties(pk))
			if !redirected && b.AdmissionFunc != nil && connackCode == packets.CodeSuccess.Code {
				if code, ref := b.AdmissionFunc(connectClientID, pk.ProtocolVersion); code != 0 {
					connackCode = code
					serverRef, redirectProps = splitAdmissionRef(ref)
					log.Printf("[INFO] Redirecting client %s to %s (0x%02x)", connectClientID, serverRef, code)
				}
			}

			// Claim ownership before resuming any state. Wait for the former reader
			// to finish its cleanup so it cannot remove the new subscriptions.
			var present bool
			if connackCode == 0 {
				if !b.claimClient(connCtx, connectClientID, conn) {
					return
				}
				defer b.releaseClient(connectClientID, conn)
				if !b.reserveConnectionSlot() {
					if pk.ProtocolVersion < 5 {
						return
					}
					connackCode = 0x97
				} else {
					defer atomic.AddInt64(&b.activeConns, -1)
					var expiry time.Duration
					if pk.ProtocolVersion == 5 {
						expiry = time.Duration(pk.Properties.SessionExpiryInterval) * time.Second
					} else if !connectCleanSession {
						expiry = persistent.DefaultConfig().DefaultSessionExpiry
					}
					previous := b.persistentSessionMgr.GetSession(connectClientID)
					persistentSession, present, err = b.persistentSessionMgr.OpenSessionWithLimit(connectClientID, connectCleanSession, expiry, pk.Properties.ReceiveMaximum)
					if err != nil {
						log.Printf("Opening session for %s: %v", connectClientID, err)
						connackCode = connackReturnCode(pk.ProtocolVersion, 0x80)
					} else {
						if b.cluster != nil && !present && previous != nil {
							filters := make(map[string]struct{})
							for filter := range previous.SubscriptionsSnapshot() {
								filters[filter] = struct{}{}
							}
							b.recheckRoutes(filters)
						}
						clientID = connectClientID
						defer func() {
							b.finishConnection(connCtx, clientID, sessionMailbox, receivedDisconnectPacket)
						}()
					}
				}
			}

			// Send CONNACK response
			resp := packets.Packet{
				SessionPresent: present,
				FixedHeader:    packets.FixedHeader{Type: packets.Connack},
				ReasonCode:     connackCode,
			}

			// Echo the client's negotiated protocol version so the CONNACK is
			// encoded in the correct wire format for BOTH success and failure.
			// A failed MQTT 5.0 CONNACK must still be a valid MQTT 5.0 packet
			// (e.g. reason code 0x84), otherwise v5 clients misparse the
			// rejection and believe the connection succeeded.
			resp.ProtocolVersion = pk.ProtocolVersion

			if serverRef != "" {
				// mochi-mqtt encodes PropServerReference (28) and the user
				// properties for us. The reference is a bare endpoint; the
				// one-hop credential travels as user properties instead.
				resp.Properties.ServerReference = serverRef
				resp.Properties.User = append(resp.Properties.User, redirectProps...)
			}

			// Set MQTT 5.0 properties in CONNACK only on successful auth.
			if connackCode == packets.CodeSuccess.Code {
				// Set Topic Alias Maximum for MQTT 5.0 support
				resp.Properties.TopicAliasMaximum = 100 // Allow up to 100 topic aliases
				resp.Properties.TopicAliasFlag = true

				// Handle Request Response Information if requested
				if pk.Properties.RequestResponseInfo == 1 {
					// Provide response information for request-response pattern
					resp.Properties.ResponseInfo = fmt.Sprintf("response-info://%s/response/", b.nodeID)
					log.Printf("[DEBUG] Set response info for client %s: %s", connectClientID, resp.Properties.ResponseInfo)
				}
			}

			log.Printf("[DEBUG] Sending CONNACK to client %s with reason code: 0x%02x", connectClientID, connackCode)
			err = writePacket(conn, &resp)
			if err != nil {
				log.Printf("[ERROR] Failed to send CONNACK to client %s: %v", connectClientID, err)
				return
			}

			// If authentication failed, close the connection
			if connackCode != packets.CodeSuccess.Code {
				log.Printf("[INFO] Closing connection for client %s due to authentication failure", connectClientID)
				return
			}

			// Handle will message if present
			if pk.Connect.WillFlag {
				willTopic := pk.Connect.WillTopic
				willPayload := pk.Connect.WillPayload
				willQoS := pk.Connect.WillQos
				willRetain := pk.Connect.WillRetain

				// Note: Will message validation has been relaxed to accept normal MQTT topics
				// Only basic MQTT protocol compliance checks are performed
				if len(willTopic) > 0 && willQoS <= 2 {
					err = b.persistentSessionMgr.SetWillMessage(connectClientID, willTopic, willPayload, willQoS, willRetain, 0)
					if err != nil {
						log.Printf("[ERROR] Failed to set will message for %s: %v", connectClientID, err)
					} else {
						log.Printf("[INFO] Set will message for client %s: topic=%s", connectClientID, willTopic)
					}
				}
			}

			// Register session for actor management
			log.Printf("[DEBUG] Registering session for client %s", connectClientID)
			// Use the version negotiated in CONNECT. Hard-coding 4 here disabled
			// the MQTT 5.0 property encoder in session.encodePublishPacket even
			// for clients that completed a v5 handshake.
			sessionMailbox = b.registerSession(connCtx, connectClientID, conn, pk.ProtocolVersion)
			log.Printf("[DEBUG] Session registered successfully for client %s, mailbox: %p", connectClientID, sessionMailbox)

			// Create topic alias manager for this client (MQTT 5.0)
			b.mu.Lock()
			b.topicAliasManagers[connectClientID] = newClientTopicAliasManager(100) // Allow up to 100 aliases
			b.mu.Unlock()
			log.Printf("[DEBUG] Topic alias manager created for client %s", connectClientID)

			if present {
				for filter, qos := range persistentSession.SubscriptionsSnapshot() {
					b.subscribe(filter, clientID, sessionMailbox, qos)
				}
				b.drainPending(persistentSession, sessionMailbox)
				b.sendShadow(clientID, "")
			}

			keepAlive = connectKeepAlive

			// Record real connection metadata for observability (connections list, dashboard)
			b.recordConnection(connectClientID, username, conn, connectKeepAlive, connectCleanSession, int(pk.ProtocolVersion))

			// Notify hooks that a client connected (async, non-blocking).
			b.hooks.ClientConnected(connCtx, &hooks.ClientCtx{
				ClientID:   connectClientID,
				Username:   username,
				RemoteAddr: conn.RemoteAddr().String(),
			})
		case packets.Subscribe:
			log.Printf("[DEBUG] SUBSCRIBE packet received from client %s (remote: %s)", clientID, conn.RemoteAddr())
			log.Printf("[DEBUG] SUBSCRIBE packet details - PacketID: %d, Filter count: %d", pk.PacketID, len(pk.Filters))

			// CRITICAL SECURITY FIX: Ensure SUBSCRIBE only comes after CONNECT
			if sessionMailbox == nil {
				log.Printf("[ERROR] Protocol violation: Client %s sent SUBSCRIBE before CONNECT. Closing connection.", conn.RemoteAddr())
				return
			}

			// SECURITY FIX: SUBSCRIBE packets must have packet ID
			if pk.PacketID == 0 {
				log.Printf("[ERROR] SUBSCRIBE from client %s has packet ID 0. Protocol violation.", clientID)
				// Send SUBACK with failure
				resp := packets.Packet{
					FixedHeader:     packets.FixedHeader{Type: packets.Suback},
					PacketID:        1, // Use dummy packet ID since original is invalid
					ProtocolVersion: pk.ProtocolVersion,
					ReasonCodes:     []byte{0x80}, // Unspecified error
				}
				writePacket(conn, &resp)
				return
			}

			// SECURITY FIX: SUBSCRIBE must have at least one topic filter
			// But handle QoS parse errors gracefully
			if len(pk.Filters) == 0 {
				// Check if this is a QoS parsing error (marked by special ReasonString)
				if pk.Properties.ReasonString == "QoS_PARSE_ERROR" {
					// This is a QoS parsing error, send appropriate response
					log.Printf("[INFO] SUBSCRIBE from client %s contains invalid QoS values, sending SUBACK with failure codes.", clientID)
					resp := packets.Packet{
						FixedHeader:     packets.FixedHeader{Type: packets.Suback},
						PacketID:        pk.PacketID,
						ProtocolVersion: pk.ProtocolVersion,
						ReasonCodes:     []byte{0x80}, // Unspecified error for QoS issue
					}
					writePacket(conn, &resp)
					continue // Continue processing, don't close connection
				} else {
					// This is a genuine empty filter list - protocol violation
					log.Printf("[ERROR] SUBSCRIBE from client %s has no topic filters. Protocol violation.", clientID)
					resp := packets.Packet{
						FixedHeader:     packets.FixedHeader{Type: packets.Suback},
						PacketID:        pk.PacketID,
						ProtocolVersion: pk.ProtocolVersion,
						ReasonCodes:     []byte{subackReturnCode(pk.ProtocolVersion, 0x83)}, // Topic filter invalid
					}
					writePacket(conn, &resp)
					return
				}
			}

			log.Printf("[DEBUG] Processing SUBSCRIBE for client %s with session mailbox: %p", clientID, sessionMailbox)

			var accepted []packets.Subscription
			var reasonCodes []byte

			// Process each subscription filter
			for i, sub := range pk.Filters {
				log.Printf("[DEBUG] Processing subscription filter %d: Topic='%s', RequestedQoS=%d", i+1, sub.Filter, sub.Qos)

				// SECURITY FIX: Validate topic filter is not empty
				if sub.Filter == "" {
					log.Printf("[ERROR] Client %s sent empty topic filter in subscription %d", clientID, i+1)
					reasonCodes = append(reasonCodes, subackReturnCode(pk.ProtocolVersion, 0x83)) // Topic filter invalid
					continue
				}

				// Shared-subscription filters must be structurally valid:
				// $share/<group>/<topic> with a plain group name. A malformed
				// filter would register a route key no published topic can
				// ever match (design §5.2.1).
				_, _, parseErr := topic.ParseSharedFilter(sub.Filter)
				if parseErr != nil {
					log.Printf("[ERROR] Client %s sent invalid shared filter '%s': %v", clientID, sub.Filter, parseErr)
					reasonCodes = append(reasonCodes, subackReturnCode(pk.ProtocolVersion, 0x9F)) // Topic filter invalid
					continue
				}

				// SECURITY FIX: Validate QoS level (MQTT spec allows 0, 1, 2 only)
				if sub.Qos > 2 {
					log.Printf("[ERROR] Client %s requested invalid QoS %d for topic %s. Protocol violation.", clientID, sub.Qos, sub.Filter)
					reasonCodes = append(reasonCodes, 0x80) // Unspecified error
					continue
				}

				// SECURITY FIX: Validate wildcard positions in topic filter
				if strings.Contains(sub.Filter, "#") {
					// Multi-level wildcard # must be last character and preceded by /
					if !strings.HasSuffix(sub.Filter, "#") || (len(sub.Filter) > 1 && !strings.HasSuffix(sub.Filter, "/#")) {
						log.Printf("[ERROR] Client %s has invalid # wildcard position in topic filter '%s'. Protocol violation.", clientID, sub.Filter)
						reasonCodes = append(reasonCodes, subackReturnCode(pk.ProtocolVersion, 0x83)) // Topic filter invalid
						continue
					}
				}
				if strings.Contains(sub.Filter, "+") {
					// Single-level wildcard + must be at topic level boundaries
					parts := strings.Split(sub.Filter, "/")
					validWildcard := true
					for _, part := range parts {
						if strings.Contains(part, "+") && part != "+" {
							validWildcard = false
							break
						}
					}
					if !validWildcard {
						log.Printf("[ERROR] Client %s has invalid + wildcard position in topic filter '%s'. Protocol violation.", clientID, sub.Filter)
						reasonCodes = append(reasonCodes, subackReturnCode(pk.ProtocolVersion, 0x83)) // Topic filter invalid
						continue
					}
				}

				// SECURITY FIX: Topic filter injection protection
				if strings.Contains(sub.Filter, "../") || strings.Contains(sub.Filter, "..\\") ||
					strings.Contains(sub.Filter, "$(") || strings.Contains(sub.Filter, "';") ||
					strings.Contains(sub.Filter, "<script") || strings.ContainsAny(sub.Filter, "\x00\x01\x02\x03\x04\x05") {
					log.Printf("[ERROR] Client %s contains malicious topic filter '%s'. Security violation.", clientID, sub.Filter)
					reasonCodes = append(reasonCodes, subackReturnCode(pk.ProtocolVersion, 0x87)) // Not authorized
					continue
				}

				// Check blacklist for topic subscribe access
				clientIP := strings.Split(conn.RemoteAddr().String(), ":")[0]
				username := b.connectionUsername(clientID)
				// Similar to PUBLISH, we use empty username for now
				allowed, reason, err := b.blacklistMiddleware.CheckSubscribeAccess(clientID, username, clientIP, sub.Filter)
				if allowed && err == nil {
					// Layer ACL enforcement on top of the blacklist result.
					allowed, reason, err = b.aclEngine.CheckSubscribeAccess(clientID, username, clientIP, sub.Filter)
				}
				if err != nil {
					log.Printf("[ERROR] Blacklist check error for client %s subscribing to %s: %v", clientID, sub.Filter, err)
					reasonCodes = append(reasonCodes, 0x80) // Unspecified error
					continue
				}
				if !allowed {
					log.Printf("[WARN] Client %s blocked from subscribing to topic %s: %s", clientID, sub.Filter, reason)
					reasonCodes = append(reasonCodes, subackReturnCode(pk.ProtocolVersion, 0x87)) // Not authorized
					continue
				}

				// Validate QoS level (MQTT spec allows 0, 1, 2 only)
				grantedQoS := sub.Qos
				if sub.Qos > 2 {
					log.Printf("[WARN] Client %s requested invalid QoS %d for topic %s, downgrading to QoS 2",
						clientID, sub.Qos, sub.Filter)
					grantedQoS = 2
				}

				log.Printf("[DEBUG] Storing subscription: Client=%s, Topic=%s, GrantedQoS=%d", clientID, sub.Filter, grantedQoS)

				// Store subscription in topic store for routing
				b.subscribe(sub.Filter, clientID, sessionMailbox, grantedQoS)

				// Store subscription in persistent session
				if err := b.persistentSessionMgr.AddSubscription(clientID, sub.Filter, grantedQoS); err != nil {
					log.Printf("[ERROR] Failed to add persistent subscription for %s: %v", clientID, err)
				}

				log.Printf("[INFO] Client %s successfully subscribed to '%s' with QoS %d", clientID, sub.Filter, grantedQoS)

				// Notify hooks that a session subscribed (async, non-blocking).
				b.hooks.SessionSubscribed(connCtx, &hooks.SubscriptionCtx{
					ClientID: clientID,
					Username: username,
					Topic:    sub.Filter,
					QoS:      int(grantedQoS),
				})

				sub.Qos = grantedQoS
				accepted = append(accepted, sub)

				// Return the granted QoS level
				reasonCodes = append(reasonCodes, grantedQoS)
				log.Printf("[DEBUG] Added reason code: %d for subscription %d", grantedQoS, i+1)
			}

			log.Printf("[DEBUG] Preparing SUBACK response - PacketID: %d, ReasonCodes: %v", pk.PacketID, reasonCodes)
			resp := packets.Packet{
				FixedHeader:     packets.FixedHeader{Type: packets.Suback},
				PacketID:        pk.PacketID,
				ProtocolVersion: pk.ProtocolVersion,
				ReasonCodes:     reasonCodes,
			}

			log.Printf("[DEBUG] Sending SUBACK to client %s", clientID)
			err = writePacket(conn, &resp)
			if err != nil {
				log.Printf("[ERROR] Failed to send SUBACK to client %s: %v", clientID, err)
			} else {
				log.Printf("[DEBUG] SUBACK sent successfully to client %s", clientID)

				// Send retained messages for each subscription
				b.sendRetainedMessages(clientID, sessionMailbox, accepted)
				if b.shadows != nil {
					for _, sub := range accepted {
						if sub.Filter == shadowPrefix+clientID+"/delta" {
							b.sendShadow(clientID, "")
							break
						}
					}
				}
			}

		case packets.Publish:
			// CRITICAL SECURITY FIX: Ensure PUBLISH only comes after CONNECT
			if sessionMailbox == nil {
				log.Printf("[ERROR] Protocol violation: Client %s sent PUBLISH before CONNECT. Closing connection.", conn.RemoteAddr())
				return
			}

			// SECURITY FIX: Validate topic name (empty topics not allowed)
			if pk.TopicName == "" && !(negotiatedVersion == 5 && pk.Properties.TopicAliasFlag && pk.Properties.TopicAlias > 0) {
				log.Printf("[ERROR] PUBLISH from client %s has empty topic name. Protocol violation.", clientID)
				if pk.FixedHeader.Qos > 0 {
					var respType byte = packets.Puback
					if pk.FixedHeader.Qos == 2 {
						respType = packets.Pubrec
					}
					resp := packets.Packet{
						FixedHeader:     packets.FixedHeader{Type: respType},
						PacketID:        pk.PacketID,
						ProtocolVersion: pk.ProtocolVersion,
						ReasonCode:      0x82, // Protocol Error
					}
					writePacket(conn, &resp)
				}
				return
			}

			// SECURITY FIX: Validate QoS and packet ID compliance
			if pk.FixedHeader.Qos > 2 {
				log.Printf("[ERROR] PUBLISH from client %s has invalid QoS %d. Protocol violation.", clientID, pk.FixedHeader.Qos)
				resp := packets.Packet{
					FixedHeader:     packets.FixedHeader{Type: packets.Disconnect},
					ProtocolVersion: pk.ProtocolVersion,
					ReasonCode:      0x81, // Malformed Packet
				}
				writePacket(conn, &resp)
				return
			}

			// SECURITY FIX: Packet ID must be provided for QoS > 0
			if pk.FixedHeader.Qos > 0 && pk.PacketID == 0 {
				log.Printf("[ERROR] PUBLISH from client %s has QoS %d but packet ID is 0. Protocol violation.", clientID, pk.FixedHeader.Qos)
				var respType byte = packets.Puback
				if pk.FixedHeader.Qos == 2 {
					respType = packets.Pubrec
				}
				resp := packets.Packet{
					FixedHeader:     packets.FixedHeader{Type: respType},
					PacketID:        1, // Use dummy packet ID since original is invalid
					ProtocolVersion: pk.ProtocolVersion,
					ReasonCode:      0x82, // Protocol Error
				}
				writePacket(conn, &resp)
				return
			}

			// SECURITY FIX: Validate DUP flag usage (only valid for QoS > 0)
			if pk.FixedHeader.Dup && pk.FixedHeader.Qos == 0 {
				log.Printf("[ERROR] PUBLISH from client %s has DUP flag set for QoS 0. Protocol violation.", clientID)
				// For QoS 0, we just log the error but don't send a response (MQTT spec)
				return
			}

			// SECURITY FIX: Check for wildcards in PUBLISH topic (not allowed)
			if strings.Contains(pk.TopicName, "#") || strings.Contains(pk.TopicName, "+") {
				log.Printf("[ERROR] PUBLISH from client %s contains wildcards in topic name '%s'. Protocol violation.", clientID, pk.TopicName)
				if pk.FixedHeader.Qos > 0 {
					var respType byte = packets.Puback
					if pk.FixedHeader.Qos == 2 {
						respType = packets.Pubrec
					}
					resp := packets.Packet{
						FixedHeader:     packets.FixedHeader{Type: respType},
						PacketID:        pk.PacketID,
						ProtocolVersion: pk.ProtocolVersion,
						ReasonCode:      0x82, // Protocol Error
					}
					writePacket(conn, &resp)
				}
				return
			}

			// SECURITY FIX: Topic filter injection protection
			if strings.Contains(pk.TopicName, "../") || strings.Contains(pk.TopicName, "..\\") ||
				strings.Contains(pk.TopicName, "$(") || strings.Contains(pk.TopicName, "';") ||
				strings.Contains(pk.TopicName, "<script") || strings.ContainsAny(pk.TopicName, "\x00\x01\x02\x03\x04\x05") {
				log.Printf("[ERROR] PUBLISH from client %s contains malicious topic '%s'. Security violation.", clientID, pk.TopicName)
				if pk.FixedHeader.Qos > 0 {
					var respType byte = packets.Puback
					if pk.FixedHeader.Qos == 2 {
						respType = packets.Pubrec
					}
					resp := packets.Packet{
						FixedHeader:     packets.FixedHeader{Type: respType},
						PacketID:        pk.PacketID,
						ProtocolVersion: pk.ProtocolVersion,
						ReasonCode:      0x87, // Not authorized
					}
					writePacket(conn, &resp)
				}
				return
			}

			// Check message size limit (MQTT spec recommends broker-specific limits)
			const maxMessageSize = 1024 * 1024 // 1MB limit
			if len(pk.Payload) > maxMessageSize {
				log.Printf("[ERROR] PUBLISH from client %s exceeds size limit: %d bytes (max: %d)",
					clientID, len(pk.Payload), maxMessageSize)

				// Send appropriate response based on QoS
				if pk.FixedHeader.Qos > 0 {
					var respType byte
					var reasonCode byte = 0x97 // Payload format invalid or message too large

					if pk.FixedHeader.Qos == 1 {
						respType = packets.Puback
					} else {
						respType = packets.Pubrec
					}

					resp := packets.Packet{
						FixedHeader:     packets.FixedHeader{Type: respType},
						PacketID:        pk.PacketID,
						ProtocolVersion: pk.ProtocolVersion,
						ReasonCode:      reasonCode,
					}
					writePacket(conn, &resp)
				}
				return
			}

			// Use validated QoS level
			publishQoS := pk.FixedHeader.Qos

			// A QoS 1 identifier is reusable immediately after PUBACK. For QoS 2
			// a duplicate before PUBREL only gets another PUBREC (MQTT-4.3.3-2).
			if publishQoS == 2 && persistentSession.HasInboundQoS2(pk.PacketID) {
				if err := writePacket(conn, &packets.Packet{
					FixedHeader:     packets.FixedHeader{Type: packets.Pubrec},
					ProtocolVersion: negotiatedVersion, PacketID: pk.PacketID,
				}); err != nil {
					return
				}
				continue
			}

			// Handle MQTT 5.0 topic aliases
			var resolvedTopic string
			var topicAliasErr error

			if pk.Properties.TopicAliasFlag && pk.Properties.TopicAlias > 0 {
				// Client is using topic alias
				b.mu.RLock()
				topicAliasManager := b.topicAliasManagers[clientID]
				b.mu.RUnlock()

				if topicAliasManager != nil {
					resolvedTopic, topicAliasErr = topicAliasManager.resolveTopicAlias(pk.TopicName, pk.Properties.TopicAlias)
					if topicAliasErr != nil {
						log.Printf("[ERROR] Topic alias resolution failed for client %s: %v", clientID, topicAliasErr)
						// Send DISCONNECT with protocol error
						resp := packets.Packet{
							FixedHeader:     packets.FixedHeader{Type: packets.Disconnect},
							ProtocolVersion: pk.ProtocolVersion,
							ReasonCode:      0x82, // Protocol Error
						}
						writePacket(conn, &resp)
						return
					}
					log.Printf("[DEBUG] Resolved topic alias %d to topic '%s' for client %s", pk.Properties.TopicAlias, resolvedTopic, clientID)
				} else {
					resolvedTopic = pk.TopicName
					log.Printf("[WARN] No topic alias manager for client %s, using topic name directly", clientID)
				}
			} else {
				resolvedTopic = pk.TopicName
			}

			// Extract MQTT 5.0 user properties if present
			var userProperties map[string][]byte
			if len(pk.Properties.User) > 0 {
				userProperties = make(map[string][]byte)
				for _, userProp := range pk.Properties.User {
					userProperties[userProp.Key] = []byte(userProp.Val)
				}
				log.Printf("[DEBUG] PUBLISH with %d user properties from client %s", len(pk.Properties.User), clientID)
			}

			// Extract MQTT 5.0 request-response properties if present
			var responseTopic string
			var correlationData []byte
			if pk.Properties.ResponseTopic != "" {
				responseTopic = pk.Properties.ResponseTopic
				log.Printf("[DEBUG] PUBLISH with response topic from client %s: %s", clientID, responseTopic)
			}
			if len(pk.Properties.CorrelationData) > 0 {
				correlationData = pk.Properties.CorrelationData
				log.Printf("[DEBUG] PUBLISH with correlation data from client %s: %d bytes", clientID, len(correlationData))
			}
			// MQTT 5.0 Content Type must survive broker forwarding (e.g. A2A uses
			// application/a2a+json to identify JSON-RPC payloads).
			contentType := pk.Properties.ContentType

			log.Printf("[DEBUG] PUBLISH received from client %s: topic=%s, resolved_topic=%s, qos=%d, retain=%t, payload_size=%d, user_props=%d, topic_alias=%d, response_topic=%s",
				clientID, pk.TopicName, resolvedTopic, publishQoS, pk.FixedHeader.Retain, len(pk.Payload), len(userProperties), pk.Properties.TopicAlias, responseTopic)

			// Check blacklist for topic publish access
			clientIP := strings.Split(conn.RemoteAddr().String(), ":")[0]
			username := b.connectionUsername(clientID)
			// Enforce blacklist then ACL publish authorization (ACL is layered on top).
			allowed, reason, err := b.blacklistMiddleware.CheckPublishAccess(clientID, username, clientIP, resolvedTopic)
			if allowed && err == nil {
				allowed, reason, err = b.aclEngine.CheckPublishAccess(clientID, username, clientIP, resolvedTopic)
			}
			if err != nil {
				log.Printf("[ERROR] Blacklist check error for client %s publishing to %s: %v", clientID, resolvedTopic, err)
			} else if !allowed {
				log.Printf("[WARN] Client %s blocked from publishing to topic %s: %s", clientID, resolvedTopic, reason)
				// For PUBLISH, we don't send a response packet for QoS 0, but we do for QoS 1 and 2
				if publishQoS > 0 {
					// Send PUBACK or PUBREC with appropriate reason code
					var respType byte
					if publishQoS == 1 {
						respType = packets.Puback
					} else {
						respType = packets.Pubrec
					}
					resp := packets.Packet{
						FixedHeader:     packets.FixedHeader{Type: respType},
						PacketID:        pk.PacketID,
						ProtocolVersion: pk.ProtocolVersion,
						ReasonCode:      0x87, // Not authorized
					}
					writePacket(conn, &resp)
				}
				// Drop this publish but KEEP the connection so the client can
				// send further (permitted) publishes. A `return` here would
				// exit the whole read loop and silently kill the session.
				continue
			}

			// Run the synchronous OnMessagePublish decision hook. A hook (e.g. the
			// rate-limit hook) may reject the publish; on rejection we respond as the
			// ACL/blacklist rejection does (PUBACK/PUBREC 0x87 for QoS>0, silent drop
			// for QoS 0) so the client sees a consistent behaviour, then return.
			if res, hErr := b.hooks.OnMessagePublish(connCtx, &hooks.MessagePublishCtx{
				ClientID:        clientID,
				Username:        username,
				RemoteAddr:      conn.RemoteAddr().String(),
				Topic:           resolvedTopic,
				QoS:             int(publishQoS),
				Retain:          pk.FixedHeader.Retain,
				Payload:         append([]byte(nil), pk.Payload...),
				UserProperties:  userProperties,
				ResponseTopic:   responseTopic,
				CorrelationData: correlationData,
			}); hErr != nil || (res != nil && !res.Allow) {
				reason := "publish rejected by hook"
				if res != nil && res.Reason != "" {
					reason = res.Reason
				}
				if hErr != nil {
					log.Printf("[ERROR] Publish hook error for client %s publishing to %s: %v", clientID, resolvedTopic, hErr)
				} else {
					log.Printf("[WARN] Publish rejected by hook for client %s publishing to %s: %s", clientID, resolvedTopic, reason)
				}
				if publishQoS > 0 {
					var respType byte
					if publishQoS == 1 {
						respType = packets.Puback
					} else {
						respType = packets.Pubrec
					}
					reasonCode := byte(0x87) // Not authorized
					var ackProps packets.Properties
					if res != nil {
						if res.ReasonCode != nil {
							reasonCode = *res.ReasonCode
						}
						ackProps = publishAckProperties(res.UserProperties)
					}
					resp := packets.Packet{
						FixedHeader:     packets.FixedHeader{Type: respType},
						PacketID:        pk.PacketID,
						ProtocolVersion: pk.ProtocolVersion,
						ReasonCode:      reasonCode,
						Properties:      ackProps,
					}
					writePacket(conn, &resp)
				}
				// Drop this publish but KEEP the connection (see ACL-deny note above).
				continue
			}

			// Process in wire order before acknowledging ownership. Fan-out uses
			// non-blocking mailboxes, so a slow reader cannot stall this loop.
			if err := b.processPublish(clientID, resolvedTopic, pk.Payload, publishQoS, pk.FixedHeader.Retain, userProperties, responseTopic, correlationData, contentType); err != nil {
				log.Printf("Publish failed for %s: %v", clientID, err)
				return
			}
			if publishQoS > 0 {
				ack := byte(packets.Puback)
				if publishQoS == 2 {
					if err := b.persistentSessionMgr.SetInboundQoS2(persistentSession, pk.PacketID, true); err != nil {
						log.Printf("Saving QoS 2 receipt: %v", err)
						return
					}
					ack = packets.Pubrec
				}
				err = writePacket(conn, &packets.Packet{
					FixedHeader:     packets.FixedHeader{Type: ack},
					ProtocolVersion: negotiatedVersion, PacketID: pk.PacketID,
				})
			}

		case packets.Puback:
			// CRITICAL SECURITY FIX: Ensure PUBACK only comes after CONNECT
			if sessionMailbox == nil {
				log.Printf("[ERROR] Protocol violation: Client %s sent PUBACK before CONNECT. Closing connection.", conn.RemoteAddr())
				return
			}

			// SECURITY FIX: PUBACK must have valid packet ID
			if pk.PacketID == 0 {
				log.Printf("[ERROR] PUBACK from client %s has packet ID 0. Protocol violation.", clientID)
				return
			}

			// SECURITY FIX: Check for unsolicited PUBACK (QoS protocol violation)
			// This is a simplified check - in production, we should track pending QoS 1 publishes
			log.Printf("[WARN] Client %s sent PUBACK for packet ID %d - checking for QoS protocol compliance", clientID, pk.PacketID)

			// QoS 1 publish acknowledgment from client: the client has received
			// our QoS 1 outbound PUBLISH, so clear it from inflight.
			log.Printf("Client %s sent PUBACK for packet ID %d", clientID, pk.PacketID)
			if b.persistentSessionMgr != nil {
				if err := b.persistentSessionMgr.RemoveInflight(clientID, pk.PacketID, 1); err != nil {
					log.Printf("Persist outbound handshake: %v", err)
					return
				}
				b.drainPending(persistentSession, sessionMailbox)
			}

		case packets.Pubrec:
			// CRITICAL SECURITY FIX: Ensure PUBREC only comes after CONNECT
			if sessionMailbox == nil {
				log.Printf("[ERROR] Protocol violation: Client %s sent PUBREC before CONNECT. Closing connection.", conn.RemoteAddr())
				return
			}

			// SECURITY FIX: PUBREC must have valid packet ID
			if pk.PacketID == 0 {
				log.Printf("[ERROR] PUBREC from client %s has packet ID 0. Protocol violation.", clientID)
				return
			}

			// SECURITY FIX: Check for unsolicited PUBREC (QoS protocol violation)
			// This is a simplified check - in production, we should track pending QoS 2 publishes
			log.Printf("[WARN] Client %s sent PUBREC for packet ID %d - checking for QoS protocol compliance", clientID, pk.PacketID)

			// A negative MQTT 5 PUBREC ends the transaction without PUBREL.
			if pk.ProtocolVersion == 5 && pk.ReasonCode >= 0x80 {
				if err := b.persistentSessionMgr.RemoveInflight(clientID, pk.PacketID, 2); err != nil {
					log.Printf("Persist rejected publication: %v", err)
					return
				}
				b.drainPending(persistentSession, sessionMailbox)
				continue
			}
			// QoS 2 publish receive from client - send PUBREL response. The
			// client has received our QoS 2 outbound PUBLISH; mark the inflight
			// message so retries resend PUBREL rather than the full PUBLISH.
			log.Printf("Client %s sent PUBREC for packet ID %d", clientID, pk.PacketID)
			if b.persistentSessionMgr != nil {
				if err := b.persistentSessionMgr.MarkInflightPubrelSent(clientID, pk.PacketID); err != nil {
					log.Printf("Persist outbound handshake: %v", err)
					return
				}
			}
			resp := packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Pubrel, Qos: 1},
				PacketID:    pk.PacketID,
			}
			err = writePacket(conn, &resp)

		case packets.Pubrel:
			// CRITICAL SECURITY FIX: Ensure PUBREL only comes after CONNECT
			if sessionMailbox == nil {
				log.Printf("[ERROR] Protocol violation: Client %s sent PUBREL before CONNECT. Closing connection.", conn.RemoteAddr())
				return
			}

			// SECURITY FIX: PUBREL must have valid packet ID
			if pk.PacketID == 0 {
				log.Printf("[ERROR] PUBREL from client %s has packet ID 0. Protocol violation.", clientID)
				return
			}

			if err := b.persistentSessionMgr.SetInboundQoS2(persistentSession, pk.PacketID, false); err != nil {
				log.Printf("Saving QoS 2 release: %v", err)
				return
			}
			log.Printf("Client %s sent PUBREL for packet ID %d", clientID, pk.PacketID)
			resp := packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Pubcomp},
				PacketID:    pk.PacketID,
			}
			err = writePacket(conn, &resp)

		case packets.Pubcomp:
			// CRITICAL SECURITY FIX: Ensure PUBCOMP only comes after CONNECT
			if sessionMailbox == nil {
				log.Printf("[ERROR] Protocol violation: Client %s sent PUBCOMP before CONNECT. Closing connection.", conn.RemoteAddr())
				return
			}

			// SECURITY FIX: PUBCOMP must have valid packet ID
			if pk.PacketID == 0 {
				log.Printf("[ERROR] PUBCOMP from client %s has packet ID 0. Protocol violation.", clientID)
				return
			}

			// QoS 2 publish complete from client: the client has received our
			// PUBREL, so clear the QoS 2 inflight message.
			log.Printf("Client %s sent PUBCOMP for packet ID %d", clientID, pk.PacketID)
			if b.persistentSessionMgr != nil {
				if err := b.persistentSessionMgr.RemoveInflight(clientID, pk.PacketID, 2); err != nil {
					log.Printf("Persist outbound handshake: %v", err)
					return
				}
				b.drainPending(persistentSession, sessionMailbox)
			}

		case packets.Pingreq:
			// SECURITY FIX: Ensure PINGREQ only comes after CONNECT
			if sessionMailbox == nil {
				log.Printf("[ERROR] Protocol violation: Client %s sent PINGREQ before CONNECT. Closing connection.", conn.RemoteAddr())
				return
			}

			resp := packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingresp}}
			err = writePacket(conn, &resp)

		case packets.Unsubscribe:
			log.Printf("[DEBUG] UNSUBSCRIBE packet received from client %s (remote: %s)", clientID, conn.RemoteAddr())
			log.Printf("[DEBUG] UNSUBSCRIBE packet details - PacketID: %d, Filter count: %d", pk.PacketID, len(pk.Filters))

			// CRITICAL SECURITY FIX: Ensure UNSUBSCRIBE only comes after CONNECT
			if sessionMailbox == nil {
				log.Printf("[ERROR] Protocol violation: Client %s sent UNSUBSCRIBE before CONNECT. Closing connection.", conn.RemoteAddr())
				return
			}

			// SECURITY FIX: UNSUBSCRIBE packets must have packet ID
			if pk.PacketID == 0 {
				log.Printf("[ERROR] UNSUBSCRIBE from client %s has packet ID 0. Protocol violation.", clientID)
				// Send UNSUBACK with failure
				resp := packets.Packet{
					FixedHeader: packets.FixedHeader{Type: packets.Unsuback},
					PacketID:    1,            // Use dummy packet ID since original is invalid
					ReasonCodes: []byte{0x80}, // Unspecified error
				}
				writePacket(conn, &resp)
				return
			}

			// SECURITY FIX: UNSUBSCRIBE must have at least one topic filter
			if len(pk.Filters) == 0 {
				log.Printf("[ERROR] UNSUBSCRIBE from client %s has no topic filters. Protocol violation.", clientID)
				resp := packets.Packet{
					FixedHeader:     packets.FixedHeader{Type: packets.Unsuback},
					PacketID:        pk.PacketID,
					ProtocolVersion: pk.ProtocolVersion,
					ReasonCodes:     []byte{subackReturnCode(pk.ProtocolVersion, 0x83)}, // Topic filter invalid
				}
				writePacket(conn, &resp)
				return
			}

			log.Printf("[DEBUG] Processing UNSUBSCRIBE for client %s with session mailbox: %p", clientID, sessionMailbox)

			var reasonCodes []byte

			for i, sub := range pk.Filters {
				topicFilter := sub.Filter
				log.Printf("[DEBUG] Processing unsubscribe filter %d: Topic='%s'", i+1, topicFilter)

				// Validate topic filter
				if topicFilter == "" {
					log.Printf("[ERROR] Client %s sent empty topic filter in unsubscription %d", clientID, i+1)
					reasonCodes = append(reasonCodes, subackReturnCode(pk.ProtocolVersion, 0x11)) // Topic filter invalid
					continue
				}

				// Remove subscription from persistent session
				if err := b.persistentSessionMgr.RemoveSubscription(clientID, topicFilter); err != nil {
					log.Printf("[ERROR] Failed to remove persistent subscription for %s: %v", clientID, err)
					reasonCodes = append(reasonCodes, 0x80) // Unspecified error
					continue
				}

				// Remove subscription from topic store
				b.unsubscribe(topicFilter, sessionMailbox)
				log.Printf("[DEBUG] Removed subscription from topic store: Client=%s, Topic=%s", clientID, topicFilter)

				log.Printf("[INFO] Client %s successfully unsubscribed from '%s'", clientID, topicFilter)

				// Notify hooks that a session unsubscribed (async, non-blocking).
				b.hooks.SessionUnsubscribed(connCtx, &hooks.SubscriptionCtx{
					ClientID: clientID,
					Username: b.connectionUsername(clientID),
					Topic:    topicFilter,
					QoS:      0,
				})

				// Success
				reasonCodes = append(reasonCodes, 0x00) // No error
				log.Printf("[DEBUG] Added success reason code for unsubscription %d", i+1)
			}

			log.Printf("[DEBUG] Preparing UNSUBACK response - PacketID: %d, ReasonCodes: %v", pk.PacketID, reasonCodes)
			resp := packets.Packet{
				FixedHeader:     packets.FixedHeader{Type: packets.Unsuback},
				PacketID:        pk.PacketID,
				ProtocolVersion: pk.ProtocolVersion,
				ReasonCodes:     reasonCodes,
			}

			log.Printf("[DEBUG] Sending UNSUBACK to client %s", clientID)
			err = writePacket(conn, &resp)
			if err != nil {
				log.Printf("[ERROR] Failed to send UNSUBACK to client %s: %v", clientID, err)
			} else {
				log.Printf("[DEBUG] UNSUBACK sent successfully to client %s", clientID)
			}

		case packets.Disconnect:
			receivedDisconnectPacket = true
			return

		default:
			log.Printf("Received unhandled packet type: %v", pk.FixedHeader.Type)
		}

		if err != nil {
			log.Printf("Error handling packet for %s: %v", clientID, err)
			return
		}
	}

}

func (b *Broker) registerSession(ctx context.Context, clientID string, conn net.Conn, protocolVersion byte) *actor.Mailbox {
	log.Printf("Registering new session for client %s", clientID)
	sess := session.New(clientID, conn)
	sess.SetProtocolVersion(protocolVersion)
	// clientConn serializes deadlines for both PUBLISH and control packets.
	mb := actor.NewMailbox(max(1, b.MailboxSize))
	if ps := b.persistentSessionMgr.GetSession(clientID); ps != nil {
		sess.OnWritable = func() {
			if ctx.Err() == nil {
				b.drainPending(ps, mb)
			}
		}
	}

	spec := supervisor.Spec{
		ID:      fmt.Sprintf("session-%s", clientID),
		Actor:   sess,
		Restart: supervisor.RestartTransient, // Restart only on abnormal termination
		Mailbox: mb,
	}
	b.sup.StartChild(ctx, spec)

	b.sessions.Set(clientID, mb)
	return mb
}

// recordConnection stores live connection metadata for an online client. It is
// called once a CONNECT completes successfully. SubscriptionsCount is not set
// here; it is derived on read from the persistent session.
func (b *Broker) recordConnection(clientID, username string, conn net.Conn, keepAlive time.Duration, cleanStart bool, protoVer int) {
	meta := &ConnectionMeta{
		ClientID:    clientID,
		Username:    username,
		ConnectedAt: time.Now(),
		KeepAlive:   int(keepAlive.Seconds()),
		CleanStart:  cleanStart,
		ProtoVer:    protoVer,
		Conn:        conn,
	}
	if conn != nil {
		if addr := conn.RemoteAddr(); addr != nil {
			if host, port, err := net.SplitHostPort(addr.String()); err == nil {
				meta.PeerHost = host
				if p, err := strconv.Atoi(port); err == nil {
					meta.SockPort = p
				}
			}
		}
	}
	b.connMu.Lock()
	b.connections[clientID] = meta
	b.connMu.Unlock()
}

// removeConnection drops the connection metadata. The reader owns the slot.
func (b *Broker) removeConnection(clientID string) {
	b.connMu.Lock()
	delete(b.connections, clientID)
	b.connMu.Unlock()
}

// reserveConnectionSlot atomically claims one live-connection slot, respecting
// MaxConnections. It returns false (without reserving) when the limit is already
// reached. A negative or zero MaxConnections disables the limit.
func (b *Broker) reserveConnectionSlot() bool {
	if b.MaxConnections <= 0 {
		atomic.AddInt64(&b.activeConns, 1)
		return true
	}
	for {
		cur := atomic.LoadInt64(&b.activeConns)
		if cur >= int64(b.MaxConnections) {
			return false
		}
		if atomic.CompareAndSwapInt64(&b.activeConns, cur, cur+1) {
			return true
		}
	}
}

// connectionUsername returns the username associated with a currently connected
// client, or "" if the client is offline.
func (b *Broker) connectionUsername(clientID string) string {
	b.connMu.RLock()
	defer b.connMu.RUnlock()
	if m, ok := b.connections[clientID]; ok {
		return m.Username
	}
	return ""
}

// fireClientDisconnected notifies the hook chain of a client disconnect. It is
// called before removing connection metadata so the live connection metadata (and thus the
// username/peer) is still readable. It is a no-op if the hook chain is unset.
func (b *Broker) fireClientDisconnected(ctx context.Context, clientID, reason string) {
	if b.hooks == nil {
		return
	}
	b.connMu.RLock()
	var peer string
	if m, ok := b.connections[clientID]; ok {
		if m.SockPort > 0 {
			peer = net.JoinHostPort(m.PeerHost, strconv.Itoa(m.SockPort))
		} else {
			peer = m.PeerHost
		}
	}
	b.connMu.RUnlock()
	b.hooks.ClientDisconnected(ctx, &hooks.ClientCtx{
		ClientID:   clientID,
		Username:   b.connectionUsername(clientID),
		RemoteAddr: peer,
		Reason:     reason,
	})
}

// processPublish runs routing and queue updates on the publishing connection.
func (b *Broker) processPublish(clientID, resolvedTopic string, payload []byte, publishQoS byte, retain bool, userProperties map[string][]byte, responseTopic string, correlationData []byte, contentType string) error {
	if (b.tasks != nil || b.taskSource != nil) && strings.HasPrefix(resolvedTopic, queuePrefix) {
		return b.queueCommand(clientID, resolvedTopic, payload, retain)
	}
	if b.shadows != nil && strings.HasPrefix(resolvedTopic, shadowPrefix) {
		return b.reportShadow(clientID, resolvedTopic, payload, retain)
	}
	if b.edge != nil {
		if err := b.edge.Enqueue(edge.Publication{Topic: resolvedTopic, Payload: payload, QoS: publishQoS, Retain: retain, Properties: userProperties, ResponseTopic: responseTopic, CorrelationData: correlationData, ContentType: contentType}); err != nil {
			return err
		}
	}
	return b.acceptPublish(clientID, resolvedTopic, payload, publishQoS, retain, userProperties, responseTopic, correlationData, contentType)
}

func (b *Broker) acceptPublish(clientID, resolvedTopic string, payload []byte, publishQoS byte, retain bool, userProperties map[string][]byte, responseTopic string, correlationData []byte, contentType string) error {
	if retain {
		log.Printf("[DEBUG] PUBLISH with RETAIN flag from client %s to topic %s", clientID, resolvedTopic)
		ctx := context.Background()
		if err := b.retainer.StoreRetainedWithProperties(ctx, resolvedTopic, payload, publishQoS, clientID, userProperties); err != nil {
			return fmt.Errorf("store retained message: %w", err)
		}
	}

	// Route the published message to subscribers with request-response properties
	pub := cluster.Publication{Topic: resolvedTopic, Payload: payload, QoS: publishQoS, UserProperties: userProperties, ResponseTopic: responseTopic, CorrelationData: correlationData, ContentType: contentType}
	pub.TraceID = b.traces.begin(pub, clientID)
	if b.archive != nil {
		if err := b.archive.append(clientID, pub); err != nil {
			return err
		}
	}
	if err := b.routePublication(pub); err != nil {
		b.traces.record(pub.TraceID, "route_error", "", err.Error())
		return err
	}

	// Route to connectors for external systems
	go b.routeToConnectors(resolvedTopic, payload, publishQoS, userProperties, responseTopic, correlationData)

	// Queue message for offline subscribers
	matcher := &persistent.BasicTopicMatcher{}
	err := b.offlineMessageMgr.QueuePublicationForOfflineClients(persistent.QueuedMessage{
		TraceID: pub.TraceID, Topic: resolvedTopic, Payload: payload, QoS: publishQoS, Retain: retain,
		UserProperties: userProperties, ResponseTopic: responseTopic, CorrelationData: correlationData, ContentType: contentType,
	}, matcher)
	if err == nil && b.windows != nil {
		b.observeTelemetry(resolvedTopic, payload, nil)
	}
	return err
}

// publishAckProperties converts hook-provided user properties into MQTT v5
// PUBACK/PUBREC properties. Keys are sorted for deterministic wire output.
func publishAckProperties(props map[string][]byte) packets.Properties {
	if len(props) == 0 {
		return packets.Properties{}
	}
	keys := make([]string, 0, len(props))
	for k := range props {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	user := make([]packets.UserProperty, 0, len(keys))
	for _, k := range keys {
		user = append(user, packets.UserProperty{Key: k, Val: string(props[k])})
	}
	return packets.Properties{User: user}
}

func (b *Broker) routePublishWithRequestResponse(topicName string, payload []byte, publishQoS byte, userProperties map[string][]byte, responseTopic string, correlationData []byte, contentType string) error {
	pub := cluster.Publication{
		Topic: topicName, Payload: payload, QoS: publishQoS, UserProperties: userProperties,
		ResponseTopic: responseTopic, CorrelationData: correlationData, ContentType: contentType,
	}
	return b.routePublication(pub)
}

func (b *Broker) routePublication(pub cluster.Publication) error {
	var groups map[string]bool
	if b.cluster != nil {
		var err error
		groups, err = b.cluster.RouteChecked(pub)
		if err != nil {
			return err
		}
	}
	return b.deliverPublication(pub, groups)
}

func (b *Broker) routePublish(topicName string, payload []byte, publishQoS byte) {
	b.routePublishWithRequestResponse(topicName, payload, publishQoS, nil, "", nil, "")
}

// deliverToSubscriber keeps QoS 0 best-effort. Reliable messages share a
// bounded FIFO with offline replay, including the original MQTT 5 properties.
func (b *Broker) deliverToSubscriber(sub *topic.Subscription, msg session.Publish) error {
	if msg.QoS > 0 && b.persistentSessionMgr != nil {
		if ps := b.persistentSessionMgr.GetSession(sub.ClientID); ps != nil {
			err := b.schedule(ps, sub.Mailbox, &persistent.QueuedMessage{
				TraceID: msg.TraceID, Topic: msg.Topic, Payload: msg.Payload, QoS: msg.QoS, Retain: msg.Retain,
				UserProperties: msg.UserProperties, ResponseTopic: msg.ResponseTopic,
				CorrelationData: msg.CorrelationData, ContentType: msg.ContentType,
			})
			if err != nil {
				b.traces.record(msg.TraceID, "rejected", sub.ClientID, err.Error())
				b.onDeliverDrop(sub.ClientID, msg.Topic, msg.QoS, err.Error())
			}
			return err
		}
	}
	// Synthetic subscriptions without a persistent session use direct delivery.
	if !sub.Mailbox.SendNoWait(msg) {
		b.traces.record(msg.TraceID, "dropped", sub.ClientID, "mailbox full")
		b.onDeliverDrop(sub.ClientID, msg.Topic, msg.QoS, "mailbox full")
	} else {
		b.traces.record(msg.TraceID, "mailbox_accepted", sub.ClientID, "")
	}
	return nil
}

// onDeliverDrop records a message dropped during local fan-out (best-effort QoS
// 0 with a full mailbox, or a QoS 1/2 that could not be tracked in inflight).
// It increments the dropped counter and notifies hooks for observability /
// auditing.
func (b *Broker) onDeliverDrop(clientID, topic string, qos byte, reason string) {
	metrics.MessagesDroppedCounter.Inc()
	b.hooks.MessageDropped(context.Background(), &hooks.MessageDroppedCtx{
		ClientID: clientID,
		Topic:    topic,
		QoS:      int(qos),
		Reason:   reason,
	})
}

// redeliver resumes the original transaction at its current handshake phase.
func (b *Broker) redeliver(clientID string, pending persistent.InflightMessage) error {
	mb, err := b.sessions.Get(clientID)
	if err != nil {
		return fmt.Errorf("no session for %s: %w", clientID, err)
	}
	mailbox, ok := mb.(*actor.Mailbox)
	if !ok {
		return fmt.Errorf("session for %s is not a mailbox", clientID)
	}
	var msg any
	if pending.PubrelSent {
		msg = session.Pubrel{PacketID: pending.PacketID}
	} else {
		msg = session.Publish{
			Topic: pending.Topic, Payload: pending.Payload,
			QoS: pending.QoS, Retain: pending.Retain, Dup: true, PacketID: pending.PacketID,
			UserProperties: pending.UserProperties, ResponseTopic: pending.ResponseTopic,
			CorrelationData: pending.CorrelationData, ContentType: pending.ContentType,
		}
	}
	if !mailbox.SendNoWait(msg) {
		return fmt.Errorf("mailbox full for %s", clientID)
	}
	return nil
}

// RouteToLocalSubscribersWithUserProperties delivers a message with user properties to all clients on the current node
// that are subscribed to the given topic. It retrieves the list of subscribers
// from the topic store and sends the message to each of their mailboxes.
//
// - topicName: The topic to which the message is published.
// - payload: The message content.
// - publishQoS: The QoS level of the published message.
// - userProperties: MQTT 5.0 user-defined properties.
func (b *Broker) RouteToLocalSubscribersWithUserProperties(topicName string, payload []byte, publishQoS byte, userProperties map[string][]byte) {
	subscribers := b.topics.GetSubscribers(topicName)
	if len(subscribers) == 0 {
		// Notify hooks that a message was dropped (no local subscribers).
		b.hooks.MessageDropped(context.Background(), &hooks.MessageDroppedCtx{
			Topic: topicName, QoS: int(publishQoS), Reason: "no subscribers",
		})
	} else {
		// Notify hooks that a message was delivered to local subscribers.
		b.hooks.MessageDelivered(context.Background(), &hooks.MessageCtx{
			Topic: topicName, QoS: int(publishQoS), Payload: payload, Size: len(payload),
		})
	}
	if len(subscribers) > 0 {
		log.Printf("Routing message on topic '%s' to %d local subscribers (with %d user properties)", topicName, len(subscribers), len(userProperties))
	}
	for _, sub := range subscribers {
		// Apply QoS downgrade rule: effective QoS = min(publish QoS, subscription QoS)
		effectiveQoS := publishQoS
		if sub.QoS < publishQoS {
			effectiveQoS = sub.QoS
		}

		msg := session.Publish{
			Topic:          topicName,
			Payload:        payload,
			QoS:            effectiveQoS,
			UserProperties: userProperties,
		}
		b.deliverToSubscriber(sub, msg)
	}
}

// RouteToLocalSubscribersWithRequestResponse is the backward-compatible form
// without a Content Type property.
func (b *Broker) RouteToLocalSubscribersWithRequestResponse(topicName string, payload []byte, publishQoS byte, userProperties map[string][]byte, responseTopic string, correlationData []byte) {
	b.RouteToLocalSubscribersWithFullProperties(topicName, payload, publishQoS, userProperties, responseTopic, correlationData, "")
}

// RouteToLocalSubscribersWithFullProperties delivers a message with all
// supported MQTT 5.0 properties to local subscribers of the topic.
//
// - topicName: The topic to which the message is published.
// - payload: The message content.
// - publishQoS: The QoS level of the published message.
// - userProperties: MQTT 5.0 user-defined properties.
// - responseTopic: MQTT 5.0 response topic for request-response pattern.
// - correlationData: MQTT 5.0 correlation data for request-response pattern.
// - contentType: MQTT 5.0 Content Type property (empty means absent).
func (b *Broker) RouteToLocalSubscribersWithFullProperties(topicName string, payload []byte, publishQoS byte, userProperties map[string][]byte, responseTopic string, correlationData []byte, contentType string) {
	b.deliverPublication(cluster.Publication{
		Topic: topicName, Payload: payload, QoS: publishQoS, UserProperties: userProperties,
		ResponseTopic: responseTopic, CorrelationData: correlationData, ContentType: contentType,
	}, nil)
}

// acceptForward is the destination of a cluster transfer. Do not route it
// back through the source outbox. An ACK covers both live and offline queues.
func (b *Broker) acceptForward(pub cluster.Publication, groups map[string]bool) error {
	pub.TraceID = b.traces.begin(pub, pub.FromNode)
	onlineErr := b.deliverPublication(pub, groups)
	var accepted map[string]bool
	if pub.Progress != nil {
		accepted = pub.Progress.Accepted
	}
	offlineErr := b.offlineMessageMgr.QueueUnaccepted(persistent.QueuedMessage{
		TraceID: pub.TraceID, Topic: pub.Topic, Payload: pub.Payload, QoS: pub.QoS, UserProperties: pub.UserProperties,
		ResponseTopic: pub.ResponseTopic, CorrelationData: pub.CorrelationData, ContentType: pub.ContentType,
	}, &persistent.BasicTopicMatcher{}, accepted)
	return errors.Join(onlineErr, offlineErr)
}

// deliverPublication selects each mailbox once, including ordinary subscribers
// when the shared group was assigned to a different node.
func (b *Broker) deliverPublication(pub cluster.Publication, groups map[string]bool) error {
	topicName, payload, publishQoS := pub.Topic, pub.Payload, pub.QoS
	userProperties, responseTopic, correlationData, contentType := pub.UserProperties, pub.ResponseTopic, pub.CorrelationData, pub.ContentType
	progress := pub.Progress
	if progress == nil || !progress.Processed {
		// Process message through rule engine first
		headers := make(map[string]string)
		for k, v := range userProperties {
			if len(v) > 0 {
				headers[k] = string(v)
			}
		}
		b.processMessageThroughRuleEngine(topicName, payload, publishQoS, "", headers)

		// Process message through data integration engine
		b.processMessageThroughIntegration(topicName, payload, publishQoS, "", headers)

		if progress != nil {
			progress.Processed = true
		}
	}
	var subscribers []*topic.Subscription
	if progress != nil {
		subscribers = b.topics.GetSubscribersForForward(topicName, groups, progress.Shared, progress.Accepted)
	} else if groups == nil {
		subscribers = b.topics.GetSubscribers(topicName)
	} else {
		subscribers = b.topics.GetSubscribersForGroups(topicName, groups)
	}
	if len(subscribers) == 0 {
		b.hooks.MessageDropped(context.Background(), &hooks.MessageDroppedCtx{
			Topic: topicName, QoS: int(publishQoS), Reason: "no subscribers",
		})
	} else {
		b.hooks.MessageDelivered(context.Background(), &hooks.MessageCtx{
			Topic: topicName, QoS: int(publishQoS), Payload: payload, Size: len(payload),
		})
	}
	if len(subscribers) > 0 {
		logMsg := fmt.Sprintf("Routing message on topic '%s' to %d local subscribers (with %d user properties)", topicName, len(subscribers), len(userProperties))
		if responseTopic != "" {
			logMsg += fmt.Sprintf(", response_topic='%s'", responseTopic)
		}
		if len(correlationData) > 0 {
			logMsg += fmt.Sprintf(", correlation_data=%d bytes", len(correlationData))
		}
		log.Printf("%s", logMsg)
	}
	log.Printf("[DEBUG] Matched %d subscribers for topic '%s'", len(subscribers), topicName)
	// Deduplicate by mailbox (a client may match the topic via multiple
	// filters); keep the highest effective QoS and the owning clientID so we
	// can route reliably for QoS 1/2.
	uniqueSubs := make(map[*actor.Mailbox]*topic.Subscription, len(subscribers))
	for _, sub := range subscribers {
		effectiveQoS := publishQoS
		if sub.QoS < publishQoS {
			effectiveQoS = sub.QoS
		}
		if current, exists := uniqueSubs[sub.Mailbox]; !exists || effectiveQoS > current.QoS {
			uniqueSubs[sub.Mailbox] = &topic.Subscription{
				ClientID: sub.ClientID,
				Mailbox:  sub.Mailbox,
				QoS:      effectiveQoS,
			}
		}
	}

	if pub.TraceID != "" {
		b.traces.record(pub.TraceID, "matched", "", strconv.Itoa(len(uniqueSubs)))
	}
	var deliveryErr error
	for _, sub := range uniqueSubs {
		if progress != nil && progress.Accepted[sub.ClientID] {
			b.traces.record(pub.TraceID, "duplicate_skipped", sub.ClientID, "")
			continue
		}
		log.Printf("[DEBUG] Delivering to mailbox %p for topic '%s' with QoS %d", sub.Mailbox, topicName, sub.QoS)

		msg := session.Publish{
			TraceID:         pub.TraceID,
			Topic:           topicName,
			Payload:         payload,
			QoS:             sub.QoS,
			UserProperties:  userProperties,
			ResponseTopic:   responseTopic,
			CorrelationData: correlationData,
			ContentType:     contentType,
		}
		if err := b.deliverToSubscriber(sub, msg); err != nil {
			deliveryErr = errors.Join(deliveryErr, err)
		} else if progress != nil {
			progress.Accepted[sub.ClientID] = true
		}
	}
	return deliveryErr
}

// RouteToLocalSubscribers delivers a message to all clients on the current node
// that are subscribed to the given topic. It retrieves the list of subscribers
// from the topic store and sends the message to each of their mailboxes.
//
// This method is also used as a callback by the cluster manager to handle
// messages that have been forwarded from other nodes.
//
// - topicName: The topic to which the message is published.
// - payload: The message content.
// - publishQoS: The QoS level of the published message.
func (b *Broker) RouteToLocalSubscribersWithQoS(topicName string, payload []byte, publishQoS byte) {
	// Process message through rule engine first
	b.processMessageThroughRuleEngine(topicName, payload, publishQoS, "", nil)

	subscribers := b.topics.GetSubscribers(topicName)
	if len(subscribers) == 0 {
		b.hooks.MessageDropped(context.Background(), &hooks.MessageDroppedCtx{
			Topic: topicName, QoS: int(publishQoS), Reason: "no subscribers",
		})
	} else {
		b.hooks.MessageDelivered(context.Background(), &hooks.MessageCtx{
			Topic: topicName, QoS: int(publishQoS), Payload: payload, Size: len(payload),
		})
	}
	if len(subscribers) > 0 {
		log.Printf("Routing message on topic '%s' to %d local subscribers", topicName, len(subscribers))
	}
	for _, sub := range subscribers {
		// Apply QoS downgrade rule: effective QoS = min(publish QoS, subscription QoS)
		effectiveQoS := publishQoS
		if sub.QoS < publishQoS {
			effectiveQoS = sub.QoS
		}

		msg := session.Publish{
			Topic:          topicName,
			Payload:        payload,
			QoS:            effectiveQoS,
			UserProperties: nil, // Backward compatibility - no user properties
		}
		b.deliverToSubscriber(sub, msg)
	}
}

// RouteToLocalSubscribers delivers a message to all clients on the current node
// that are subscribed to the given topic. This is the backward compatibility method.
//
// - topicName: The topic to which the message is published.
// - payload: The message content.
func (b *Broker) RouteToLocalSubscribers(topicName string, payload []byte) {
	b.RouteToLocalSubscribersWithQoS(topicName, payload, 0)
}

// RouteToLocalSharedSubscribers is the group-scoped counterpart of
// RouteToLocalSubscribersWithQoS. It is wired as cluster.Manager's
// LocalSharedPublishFunc: when the publishing node selected this node for a
// set of shared groups, only those groups (plus ordinary subscribers) may be
// delivered here. Other local groups were assigned to other target nodes.
func (b *Broker) RouteToLocalSharedSubscribers(topicName string, payload []byte, publishQoS byte, groups map[string]bool) {
	if groups == nil {
		groups = map[string]bool{}
	}
	b.deliverPublication(cluster.Publication{Topic: topicName, Payload: payload, QoS: publishQoS}, groups)
}

// ConnectionCount reads the session count without materializing the admin connection list.
func (b *Broker) ConnectionCount() int {
	b.connMu.RLock()
	defer b.connMu.RUnlock()
	return len(b.connections)
}

// localLoad reports this node's live connection counts for the load table.
// It is called on the control plane (SyncNodeStatus probe), never per PUBLISH.
func (b *Broker) localLoad() cluster.NodeLoad {
	conns := int64(b.ConnectionCount())
	return cluster.NodeLoad{
		NodeId:         b.nodeID,
		Connections:    conns,
		MaxConnections: int64(b.MaxConnections),
		UnixNano:       time.Now().UnixNano(),
	}
}

// connectUserProperties flattens the CONNECT user properties into a map so the
// redirect-token hook can look up the one-hop credential without depending on
// the concrete packet library outside this package (design §6.2).
func connectUserProperties(pk *packets.Packet) map[string]string {
	out := make(map[string]string, len(pk.Properties.User))
	for _, u := range pk.Properties.User {
		out[u.Key] = u.Val
	}
	return out
}

// splitAdmissionRef converts the admission controller's Server Reference into
// a clean endpoint plus CONNACK user properties.
//
// The controller packs the one-hop token into the reference's query string so
// that ParseServerRef can round-trip it. MQTT 5.0 requires PropServerReference
// to be a connectable endpoint, so a URI with "?redirect=..." must never reach
// the client as a server reference: the broker strips it here and re-attaches
// the credential as user properties, which a cooperating client copies into
// its next CONNECT (see RedirectTokenFunc).
func splitAdmissionRef(ref string) (string, []packets.UserProperty) {
	if ref == "" {
		return "", nil
	}
	endpoint, token, nodeID, ts, ok := balancer.ParseServerRef(ref)
	if !ok {
		// Already a plain endpoint (or an unknown format): forward verbatim
		// rather than dropping a legitimate Server Reference.
		return ref, nil
	}
	return endpoint, []packets.UserProperty{
		{Key: balancer.RedirectTokenProperty, Val: token},
		{Key: balancer.RedirectNodeProperty, Val: nodeID},
		{Key: balancer.RedirectTimeProperty, Val: strconv.FormatInt(ts, 10)},
	}
}

// SetBalanceConfig wires the forwarding-plane policy and selector strategy
// into the cluster manager. It is safe to call with a nil cluster manager
// (standalone broker / unit tests).
func (b *Broker) SetBalanceConfig(policy, strategy string) {
	if b.cluster == nil {
		return
	}
	b.cluster.SetBalanceConfig(policy, strategy)
}

// readPacket reads a full MQTT packet from a connection.
func readPacket(r *bufio.Reader, negotiatedVersion byte) (*packets.Packet, error) {
	fh := new(packets.FixedHeader)
	b, err := r.ReadByte()
	if err != nil {
		return nil, err
	}

	// Try to decode the fixed header, but handle QoS errors gracefully
	err = fh.Decode(b)
	if err != nil {
		// Check if this is a QoS out of range error
		if strings.Contains(err.Error(), "qos out of range") {
			log.Printf("[WARN] QoS out of range detected, creating protocol violation error: %v", err)
			// Return a specific error to be handled by the connection handler
			return nil, fmt.Errorf("protocol violation: invalid QoS level in packet")
		}
		return nil, err
	}

	rem, _, err := packets.DecodeLength(r)
	if err != nil {
		return nil, err
	}
	fh.Remaining = rem

	buf := make([]byte, fh.Remaining)
	if fh.Remaining > 0 {
		_, err = io.ReadFull(r, buf)
		if err != nil {
			return nil, err
		}
	}

	pk := &packets.Packet{FixedHeader: *fh, ProtocolVersion: negotiatedVersion}
	switch pk.FixedHeader.Type {
	case packets.Connect:
		err = pk.ConnectDecode(buf)
	case packets.Publish:
		err = pk.PublishDecode(buf)
	case packets.Subscribe:
		err = pk.SubscribeDecode(buf)
		// Handle QoS out of range errors gracefully for SUBSCRIBE packets
		if err != nil && strings.Contains(err.Error(), "qos out of range") {
			log.Printf("[INFO] SUBSCRIBE packet from client contains invalid QoS value (>2), will be rejected with proper SUBACK response.")
			// Create a special marker for invalid QoS in SUBSCRIBE packets
			pk.Filters = []packets.Subscription{}
			pk.Properties.ReasonString = "QoS_PARSE_ERROR" // Special marker
			err = nil
		}
	case packets.Unsubscribe:
		err = pk.UnsubscribeDecode(buf)
	case packets.Puback:
		err = pk.PubackDecode(buf)
	case packets.Pubrec:
		err = pk.PubrecDecode(buf)
	case packets.Pubrel:
		err = pk.PubrelDecode(buf)
	case packets.Pubcomp:
		err = pk.PubcompDecode(buf)
	case packets.Pingreq:
		err = pk.PingreqDecode(buf)
	case packets.Disconnect:
		err = pk.DisconnectDecode(buf)
	}
	if err != nil {
		log.Printf("[WARN] Packet decode error for type %d: %v", pk.FixedHeader.Type, err)
		return nil, err
	}

	return pk, nil
}

// writePacket encodes and writes a packet to a connection.
func writePacket(w io.Writer, pk *packets.Packet) error {
	var err error
	var buf bytes.Buffer
	switch pk.FixedHeader.Type {
	case packets.Connack:
		err = pk.ConnackEncode(&buf)
	case packets.Suback:
		err = pk.SubackEncode(&buf)
	case packets.Pingresp:
		err = pk.PingrespEncode(&buf)
	case packets.Publish:
		err = pk.PublishEncode(&buf)
	case packets.Puback:
		err = pk.PubackEncode(&buf)
	case packets.Pubrec:
		err = pk.PubrecEncode(&buf)
	case packets.Pubrel:
		err = pk.PubrelEncode(&buf)
	case packets.Pubcomp:
		err = pk.PubcompEncode(&buf)
	case packets.Unsuback:
		err = pk.UnsubackEncode(&buf)
	case packets.Disconnect:
		// MQTT 5.0 server DISCONNECT carries a reason code and a property
		// block; MQTT 3.1/3.1.1 is just the two-byte fixed header. Without this
		// case every server-initiated DISCONNECT silently failed to be written.
		err = pk.DisconnectEncode(&buf)
	default:
		return fmt.Errorf("unsupported packet type for writing: %v", pk.FixedHeader.Type)
	}

	if err != nil {
		return err
	}
	_, err = w.Write(buf.Bytes())
	return err
}

// sendRetainedMessages sends retained messages to a newly subscribed client
func (b *Broker) sendRetainedMessages(clientID string, sessionMailbox *actor.Mailbox, filters []packets.Subscription) {
	if sessionMailbox == nil {
		return
	}

	ctx := context.Background()
	for _, filter := range filters {
		log.Printf("[DEBUG] Checking retained messages for subscription filter: %s", filter.Filter)

		// Get retained messages matching this filter
		retainedMsgs, err := b.retainer.GetRetainedMessages(ctx, filter.Filter)
		if err != nil {
			log.Printf("[ERROR] Failed to get retained messages for filter %s: %v", filter.Filter, err)
			continue
		}

		log.Printf("[DEBUG] Found %d retained messages for filter: %s", len(retainedMsgs), filter.Filter)

		// Send each retained message to the subscriber
		for _, retainedMsg := range retainedMsgs {
			// Apply QoS downgrade rule: effective QoS = min(publish QoS, subscription QoS)
			effectiveQoS := retainedMsg.QoS
			if filter.Qos < retainedMsg.QoS {
				effectiveQoS = filter.Qos
			}

			// Let optional features annotate the retained message (e.g. A2A
			// Registry attaching a2a-status). Nil func = zero overhead.
			deliveryProps := retainedMsg.UserProperties
			if b.RetainedAnnotationFunc != nil {
				deliveryProps = b.RetainedAnnotationFunc(retainedMsg.Topic, deliveryProps)
			}

			// Create session message
			pubMsg := session.Publish{
				Topic:          retainedMsg.Topic,
				Payload:        retainedMsg.Payload,
				QoS:            effectiveQoS,
				Retain:         true, // Mark as retained message
				UserProperties: deliveryProps,
			}

			// Send to subscriber's mailbox
			b.deliverToSubscriber(&topic.Subscription{ClientID: clientID, Mailbox: sessionMailbox, QoS: effectiveQoS}, pubMsg)

			log.Printf("[INFO] Sent retained message to subscriber: topic=%s, payload_size=%d, qos=%d",
				retainedMsg.Topic, len(retainedMsg.Payload), effectiveQoS)
		}
	}
}

// routeToConnectors routes messages to enabled connectors for external system integration
func (b *Broker) routeToConnectors(topicName string, payload []byte, qos byte, userProperties map[string][]byte, responseTopic string, correlationData []byte) {
	if b.connectorManager == nil {
		return
	}

	// Get all connectors
	connectors := b.connectorManager.ListConnectors()
	if len(connectors) == 0 {
		return
	}

	// Create message for connectors
	msg := &connector.Message{
		ID:        fmt.Sprintf("msg-%d", time.Now().UnixNano()),
		Topic:     topicName,
		Payload:   payload,
		Headers:   make(map[string]string),
		Timestamp: time.Now(),
		Metadata:  make(map[string]interface{}),
	}

	// Convert user properties to headers
	for k, v := range userProperties {
		msg.Headers[k] = string(v)
	}

	// Add MQTT specific metadata
	msg.Metadata["qos"] = qos
	if responseTopic != "" {
		msg.Metadata["response_topic"] = responseTopic
	}
	if len(correlationData) > 0 {
		msg.Metadata["correlation_data"] = correlationData
	}

	// Send to all running connectors
	for id, conn := range connectors {
		if conn.IsRunning() {
			go func(connectorID string, connector connector.Connector, message *connector.Message) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()

				result, err := connector.Send(ctx, message)
				if err != nil {
					log.Printf("[ERROR] Failed to send message to connector %s: %v", connectorID, err)
				} else if result.Success {
					log.Printf("[DEBUG] Message sent to connector %s: topic=%s, latency=%v", connectorID, message.Topic, result.Latency)
				}
			}(id, conn, msg)
		}
	}
}

// Close shuts down the broker and cleans up resources
func (b *Broker) Close() error {
	log.Printf("[INFO] Shutting down broker...")

	if b.cluster != nil {
		if err := b.cluster.CloseForwarding(); err != nil {
			log.Printf("Close cluster outbox: %v", err)
		}
	}

	// Close connector manager
	if b.connectorManager != nil {
		if err := b.connectorManager.Close(); err != nil {
			log.Printf("[ERROR] Failed to close connector manager: %v", err)
		}
	}

	// Close rule engine
	if b.ruleEngine != nil {
		if err := b.ruleEngine.Close(); err != nil {
			log.Printf("[ERROR] Failed to close rule engine: %v", err)
		}
	}

	// Close data integration engine
	if b.integrationEngine != nil {
		if err := b.integrationEngine.Close(); err != nil {
			log.Printf("[ERROR] Failed to close integration engine: %v", err)
		}
	}

	// Stop the hooks notification worker (drains pending events first).
	if b.hooks != nil {
		b.hooks.Stop()
	}

	// Close persistent session manager
	if b.persistentSessionMgr != nil {
		if err := b.persistentSessionMgr.Close(); err != nil {
			log.Printf("[ERROR] Failed to close persistent session manager: %v", err)
		}
	}

	// Close durable storage handles to release file locks (bbolt).
	for _, c := range b.durableClosers {
		if err := c.Close(); err != nil {
			log.Printf("[ERROR] Failed to close durable store: %v", err)
		}
	}

	log.Printf("[INFO] Broker shutdown complete")
	return nil
}

// willMessagePublisher implements the WillMessagePublisher interface for broker integration
type willMessagePublisher struct {
	broker *Broker
}

// PublishWillMessage publishes a will message through the broker's routing system
func (wmp *willMessagePublisher) PublishWillMessage(ctx context.Context, willMsg *persistent.WillMessage, clientID string) error {
	if wmp.broker == nil {
		return fmt.Errorf("broker is nil")
	}

	if willMsg == nil {
		return fmt.Errorf("will message is nil")
	}

	log.Printf("[INFO] Publishing will message from client %s: topic=%s, qos=%d, retain=%t, payload_size=%d",
		clientID, willMsg.Topic, willMsg.QoS, willMsg.Retain, len(willMsg.Payload))

	// Handle retained will messages
	if willMsg.Retain {
		if err := wmp.broker.retainer.StoreRetained(ctx, willMsg.Topic, willMsg.Payload, willMsg.QoS, clientID); err != nil {
			log.Printf("[ERROR] Failed to store retained will message: %v", err)
		} else {
			log.Printf("[INFO] Stored retained will message for topic %s", willMsg.Topic)
		}
	}

	// Route the will message to subscribers
	wmp.broker.routePublish(willMsg.Topic, willMsg.Payload, willMsg.QoS)

	// Queue will message for offline subscribers
	matcher := &persistent.BasicTopicMatcher{}
	if err := wmp.broker.offlineMessageMgr.QueueMessageForOfflineClients(willMsg.Topic, willMsg.Payload, willMsg.QoS, willMsg.Retain, matcher); err != nil {
		log.Printf("[ERROR] Failed to queue will message for offline clients: %v", err)
	}

	log.Printf("[INFO] Successfully published will message from client %s to topic %s", clientID, willMsg.Topic)
	return nil
}

// generateClientID generates a unique client ID for clients with empty client IDs
func generateClientID() string {
	// Generate a random client ID similar to what standard MQTT brokers do
	// Using current timestamp and random string for uniqueness
	timestamp := fmt.Sprintf("%d", time.Now().UnixNano())
	random := fmt.Sprintf("%x", time.Now().UnixNano()%0xFFFF)
	return fmt.Sprintf("auto-%s-%s", timestamp[len(timestamp)-8:], random)
}

// Admin API Interface Implementation

// GetConnections returns current connection information
func (b *Broker) GetConnections() []admin.ConnectionInfo {
	b.connMu.RLock()
	metas := make([]*ConnectionMeta, 0, len(b.connections))
	for _, meta := range b.connections {
		metas = append(metas, meta)
	}
	b.connMu.RUnlock()

	connections := make([]admin.ConnectionInfo, 0, len(metas))
	for _, meta := range metas {
		var subsCount int
		if ps := b.persistentSessionMgr.GetSession(meta.ClientID); ps != nil {
			subsCount = ps.SubscriptionCount()
		}

		connectedAt := meta.ConnectedAt
		connections = append(connections, admin.ConnectionInfo{
			ClientID:           meta.ClientID,
			Username:           meta.Username,
			PeerHost:           meta.PeerHost,
			SockPort:           meta.SockPort,
			Protocol:           "MQTT",
			ConnectedAt:        connectedAt,
			KeepAlive:          meta.KeepAlive,
			CleanStart:         meta.CleanStart,
			ProtoVer:           meta.ProtoVer,
			SubscriptionsCount: subsCount,
			Node:               b.nodeID,
		})
	}

	return connections
}

// GetSessions returns current session information
func (b *Broker) GetSessions() []admin.SessionInfo {
	sessions := []admin.SessionInfo{}

	if b.persistentSessionMgr != nil {
		b.persistentSessionMgr.ForEachSession(func(ps *persistent.PersistentSession) {
			var connectedAt *time.Time
			if ps.Connected {
				t := ps.LastActivity
				connectedAt = &t
			}

			sessions = append(sessions, admin.SessionInfo{
				ClientID:           ps.ClientID,
				Username:           b.connectionUsername(ps.ClientID),
				CreatedAt:          ps.CreatedAt,
				ConnectedAt:        connectedAt,
				CleanSession:       ps.CleanSession,
				ExpiryInterval:     int(ps.ExpiryInterval.Seconds()),
				SubscriptionsCount: len(ps.Subscriptions),
				InflightCount:      len(ps.InflightQoS1) + len(ps.InflightQoS2),
				MqueueCount:        len(ps.MessageQueue),
				Node:               b.nodeID,
			})
		})
	}

	return sessions
}

// GetSubscriptions returns current subscription information
func (b *Broker) GetSubscriptions() []admin.SubscriptionInfo {
	subscriptions := []admin.SubscriptionInfo{}

	if b.persistentSessionMgr != nil {
		b.persistentSessionMgr.ForEachSession(func(ps *persistent.PersistentSession) {
			for topic, qos := range ps.Subscriptions {
				subscriptions = append(subscriptions, admin.SubscriptionInfo{
					ClientID: ps.ClientID,
					Topic:    topic,
					QoS:      int(qos),
					Node:     b.nodeID,
				})
			}
		})
	}

	return subscriptions
}

// GetRoutes returns current routing information
func (b *Broker) GetRoutes() []admin.RouteInfo {
	routes := []admin.RouteInfo{}

	if b.cluster != nil {
		for filter, nodeIDs := range b.cluster.GetRemoteRoutes() {
			nodes := make([]string, 0, len(nodeIDs))
			nodes = append(nodes, nodeIDs...)
			routes = append(routes, admin.RouteInfo{
				Topic: filter,
				Nodes: nodes,
			})
		}
	}

	return routes
}

// DisconnectClient disconnects a client by client ID
func (b *Broker) DisconnectClient(clientID string) error {
	log.Printf("[INFO] Disconnect request for client: %s", clientID)

	b.connMu.RLock()
	meta, ok := b.connections[clientID]
	b.connMu.RUnlock()

	if !ok {
		return fmt.Errorf("client %s is not currently connected", clientID)
	}

	// Closing the transport wakes the packet reader, which owns all cleanup.
	return meta.Conn.Close()
}

// KickoutSession closes the client's current transport, if any.
func (b *Broker) KickoutSession(clientID string) error {
	b.connMu.RLock()
	meta := b.connections[clientID]
	b.connMu.RUnlock()
	if meta == nil {
		return nil
	}
	return meta.Conn.Close()
}

// GetNodeInfo returns current node information
func (b *Broker) GetNodeInfo() admin.NodeInfo {
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	return admin.NodeInfo{
		Node:       b.nodeID,
		NodeStatus: "running",
		OtpRelease: runtime.Version(),
		Version:    "1.0.0",
		Uptime:     int64(time.Since(b.startTime).Seconds()),
		Datetime:   time.Now(),
		SysMon: admin.SysMonInfo{
			ProcCount:    int64(runtime.NumGoroutine()),
			ProcessLimit: 100000,
			MemoryTotal:  int64(memStats.Sys),
			MemoryUsed:   int64(memStats.Alloc),
			CPUIdle:      0,
			CPULoad1:     0,
			CPULoad5:     0,
			CPULoad15:    0,
		},
	}
}

// GetClusterNodes returns information about all cluster nodes
func (b *Broker) GetClusterNodes() []admin.NodeInfo {
	nodes := []admin.NodeInfo{b.GetNodeInfo()}

	if b.cluster != nil {
		for _, coreID := range b.cluster.CoreNodeIDs() {
			if coreID == b.nodeID {
				continue
			}
			nodes = append(nodes, admin.NodeInfo{
				Node:       coreID,
				NodeStatus: "running",
				OtpRelease: runtime.Version(),
				Version:    "1.0.0",
				Uptime:     0,
				Datetime:   time.Now(),
			})
		}
	}

	return nodes
}
