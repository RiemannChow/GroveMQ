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
