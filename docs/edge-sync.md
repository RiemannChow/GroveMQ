# Bidirectional cloud and edge synchronization

Configure each site with a stable broker node ID and persistent
`GROVEMQ_DATA_DIR`. The bridge is off unless `GROVEMQ_EDGE_LINKS` contains
a JSON array. Each URL is the remote dashboard origin. Use a reachable HTTPS
endpoint on each side. When the remote dashboard uses Basic authentication,
set username and the name of the local password environment variable.

Example for node `plant-1` with the peer `cloud`

```json
[{"peer":"cloud","url":"https://cloud.example.org","send":"plant-1/data/","receive":"plant-1/cmd/","username":"operator","passwordEnv":"CLOUD_DASHBOARD_PASSWORD"}]
```

Reciprocal configuration on node `cloud`

```json
[{"peer":"plant-1","url":"https://plant-1.example.org","send":"plant-1/cmd/","receive":"plant-1/data/","username":"operator","passwordEnv":"PLANT_DASHBOARD_PASSWORD"}]
```

Restart both nodes. Subscribe to `plant-1/data/temp` on the cloud and to
`plant-1/cmd/pump` on the edge. Publish into each site's send prefix and
observe delivery on its peer. If the peer is offline the local MQTT path,
rules and local agents continue operating within configured storage limits.
The remote delivery path includes routing, offline queues, rules and retained
state. Only local MQTT ingress enters the bridge. Place a publisher on a
node with the appropriate outbound link.

## Ownership and recovery

- Each prefix ends with a slash. Send and receive prefixes must be disjoint.
  Each inbound topic has exactly one remote owner. Do not publish locally
  under an inbound prefix. A conflicting local publish is rejected. Do not
  use this bridge for brokers already routing these topics to one another.
- A separate FIFO per peer uses `edge.db`. Each matching publication is
  committed locally before MQTT acceptance. The worker retries after 1–30
  seconds, including after restart. A failed link does not block another
  worker. Each direction requires network access to the other dashboard.
- Check `GET /api/v5/edge` for enqueued, acknowledged and received sequence
  numbers, pending bytes and retry state. Pending count is enqueued minus
  acknowledged. Acknowledged records are deleted. There is no age-based
  eviction. A full queue (10,000 messages or 256 MiB per peer) or an encoded
  record larger than 4 MiB rejects that publish before local fan-out.
- The receiver only accepts the next sequence and acknowledges already
  recorded retransmissions without executing them again. A sequence gap or
  a changed stream ID stops progress. Keep both databases and node IDs
  stable. After storage loss, reconcile application state and coordinate
  recovery on both peers before resuming. Do not discard one side's cursor.
- Semantics are at least once for accepted durable queue entries, not a
  distributed transaction. A crash after processing but before recording
  the receiver cursor, or after enqueue before local MQTT ACK, can repeat
  application work. Include an application event ID for idempotent effects.
  MQTT QoS 0 remains best effort on the client connection.
