# Delivery timeline

Set `GROVEMQ_TRACE=metadata` before startup to enable the dashboard page
`/api/v5/traces/view`. Open the page on each node and search for the same ID
to follow a reliable forward from its queue to the destination. A forward ACK
means the peer accepted the message. Check the destination for subscriber ACKs.

- `GET /api/v5/traces?topic=plant/1` lists the newest matching records.
- `GET /api/v5/traces/{id}` returns timestamped events. The target is the
  publisher, peer, or client according to the stage. The matched count is local.
- `GROVEMQ_TRACE=replay` additionally keeps small messages for a manual
  `POST /api/v5/traces/{id}/replay?client=reader`. This creates a fresh
  best-effort or queued delivery, bounded by the current ordinary subscription
  QoS. It does not rerun connectors, rules or retained writes. Replays may
  repeat application effects. The API never returns the stored body.

Default off. The window is in memory, 512 messages per node and 128 events per
message. Events in the middle can be omitted. Replay requires a body up to
64 KiB and an encoded record up to 96 KiB. History is diagnostic, not an
audit log. An ACK is a protocol transition, not proof of application processing.
QoS 0 forwarding has no shared reliable ID.
