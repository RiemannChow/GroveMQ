# Cloud and edge placement

An online Agent Card can advertise `"x-grovemq":{"site":"cloud","peer":"west","latencyMs":70,"capacity":4}`.
Omit `peer` for an independent connection. A named peer must be present
in `GROVEMQ_EDGE_LINKS` and outside its retry cycle. Health is sampled
each second. This is a sync-link signal, not a probe of the RPC path.
MQTT connectivity and agent registration are still required.

Add `placement=prefer-edge&maxLatencyMs=100` to the gateway auto skill
request, or use these fields on a job demand or workflow step.
`edge` and `cloud` are strict. The latency budget requires an advertised
positive latency at or below that limit. It cannot guarantee completion
time. Unspecified and `auto` allow both sites and unlabelled agents.

For RPCs, `prefer-edge` or `prefer-cloud` gives a scoring advantage
alongside load, failures, latency, cost and peer backlog. For pull jobs,
fallback workers can claim after two seconds from availability. Loss of
a link blocks new reservations without moving in-progress work. Standard
lease expiry and idempotent worker effects remain necessary.
