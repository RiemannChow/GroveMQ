# Sliding windows and device autonomy

Set `GROVEMQ_WINDOWS` to a JSON array. For the second rule also enable
`GROVEMQ_SHADOWS=1`. Leave out `desired` for event-only processing.

```json
[
  {"name":"heat","prefix":"line/","field":"temp","seconds":30,"samples":3,"high":80,"reset":60},
  {"name":"diagnostics","device":"sensor7","field":"temp","seconds":30,"samples":3,"high":80,"reset":60,"desired":{"sampling":"diagnostic"}}
]
```

Ordinary rules group accepted JSON publications by exact topic under
a literal prefix. Device rules observe numeric fields of accepted reported
patches from one named device. Only a device rule may request an explicit
desired patch. It compares the reported version and leaves a conflicting
change alone. Recovery emits an event without undoing the desired state.

Subscribe to `$grove/stream/heat` explicitly. Each rising or clearing
transition emits a QoS 1 JSON event with `eventId`, `source`, `field`,
`count`, `min`, `max`, `avg` and `alert`. A device patch also sets
`action` to `applied` or `rejected`. A workflow rule can match the exact
topic and the alert flag. Use approval steps for consequential actions.
`GET /api/v5/streams` reports resident sources, transitions, capacity
drops and failed operations. Event delivery and shadow updates are
independent. A failed event does not roll back an accepted measurement.

Each of up to 16 rules tracks the latest 128 samples per source in a
1–3600 second processing-time window. Up to 512 sources per rule,
512-byte source names and 64 KiB JSON payloads. Inactive windows reset
on new input. State is node-local and resets on restart. Repeated input
counts as another sample. Route a device consistently to one evaluator.
