# MQTT delivery and recovery

## Online backpressure

QoS 1 and 2 deliveries use a FIFO per session. The default in-flight window
is 100 packets. A full window or mailbox leaves pending messages in the
same bounded queue used for offline replay (10,000 by default). PUBACK,
PUBCOMP and mailbox progress resume delivery. PUBREC alone does not free
a slot. QoS 0 remains best effort.

Online overflow rejects the newest delivery and reports a drop. The MQTT
publish path closes the publishing connection without a success acknowledgement
on a failed reliable delivery. Fan-out is not transactional. Other subscribers
may already have received a copy, so applications should handle redelivery.
Clean sessions discard their backlog on disconnect. Persistent sessions retain
it until delivery or expiry. Offline overflow retains the existing drop-oldest policy.

## Cluster forwarding

QoS 1 and 2 forwards are accepted into the originating node's outbox before
acknowledging the publisher. With `GROVEMQ_DATA_DIR` set, `cluster-forward.db`
holds pending messages and the last 10,000 successful destination receipts.
Without a data directory both are in memory. Each destination has its own
FIFO. The node limits pending work to 10,000 messages and 256 MiB of encoded
data, with at most 32 simultaneous reliable RPCs. Reaching either queue limit
returns a publish error. QoS 0 remains best effort.

The origin retries missing peers, timeouts (3 s per attempt), negative responses
and mismatched acknowledgement IDs with exponential backoff from 100 ms to
5 s. The relay passes through the destination ACK. The destination suppresses
duplicate IDs within its receipt window. The outbox is local to the sender,
so keep that node's storage and identity across restarts.

This is at-least-once transport. A crash between delivery and recording a
receipt, partial fan-out, or a retry after receipt eviction can produce
duplicates. Publishers should use an application idempotency key where
duplicates matter. Upgrade receivers and relays first. Older receivers
that do not echo message IDs cannot complete the new ACK protocol.

## Session write-ahead log

Set `GROVEMQ_DATA_DIR` to a persistent directory and keep each node ID stable.
The bbolt backend appends synchronous, ordered delivery changes under
`session-wal-v1` inside `<root>/<node-id>/state.db`. Existing snapshots
remain readable. There is no separate file to rotate. A checkpoint replaces
the session snapshot and clears that session's log in one transaction.
Startup replays any remaining records before serving clients. Corrupt or
out-of-order records stop recovery and are left intact for investigation.

The journal covers persistent session queues, pending outbound packets,
PUBREL transitions and completed acknowledgements. Inbound QoS 2 receipts
use synchronous snapshot writes. Clean sessions and memory-only deployments
do not survive restarts. A failed journal append is reported to the publish
path before a successful MQTT acknowledgement. Synchronous writes add storage
latency. Keep the data directory on durable storage and measure throughput
with the expected number of persistent subscribers.

Recovery is local to the node. Cluster snapshot replication is asynchronous.
A local journal is not a distributed transaction across publishers, receivers
and external connectors. Before downgrading to a version without journal
support, shut down the current version cleanly so it checkpoints the log.
