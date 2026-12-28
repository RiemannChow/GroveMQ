# Per-connection backpressure

Enable `GROVEMQ_ADAPTIVE=1` to tune the outbound QoS 1/2 window per
connection. The negotiated Receive Maximum and broker cap always win.
The final handshake ACK moving average (weight 1/8) excludes retried
packets. At 1 s, a retransmission or a full outbound mailbox, the broker
halves the window at most once per second, down to one. After cooldown,
a full window of averages at or below 250 ms adds one slot. Reconnection
resets feedback. Packets already in flight finish normally.

Inspect `GET /api/v5/flow/{client}` on the owning node for negotiated
ceiling, current window, in-flight and queued counts and ACK latency in ms.
The existing bounded queue and overflow policy still apply. This control
does not adapt QoS 0, global memory or publisher ingress rates.
