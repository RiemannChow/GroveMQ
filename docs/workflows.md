# Durable A2A workflows

Enable the registry, `GROVEMQ_JOBS=1` and persistent storage. Submit a run
with POST `/api/v5/workflows`. Use a new run ID for each distinct input.

```json
{"id":"case17","org":"acme","unit":"plant","input":{"device":"pump"},
 "steps":[{"id":"logs","skill":"logs"},{"id":"vision","skill":"vision"},
 {"id":"diagnose","skill":"diag","needs":["logs","vision"]},
 {"id":"repair","skill":"repair","needs":["diagnose"],"when":"payload.score > 80","approval":true},
 {"id":"notify","skill":"notify","needs":["repair"],"onFailure":true}]}
```

Parallel roots use existing worker leases. Each worker receives input, run,
step and results keyed by direct dependency. Conditions evaluate the first
dependency result (or initial input) using the rule engine. A skipped upstream
skips downstream work. An onFailure step runs on a dead dependency. It must
implement compensation itself. The run still records the original failure.

GET `/api/v5/workflows` lists IDs. GET `/api/v5/workflows/case17` returns the
graph and states. POST `/api/v5/workflows/case17/approve/repair` releases a
waiting approval. IDs use letters, digits, underscores and hyphens up to 40
characters. Up to 64 steps are accepted. Reserve the wf_ job prefix.
One coordinator polls running graphs each second. Persisted run state and
deterministic job IDs allow restart recovery. Completed and failed runs are
terminal. Redriving a single dead job does not reopen its original graph.

## Trigger from an MQTT rule

With jobs enabled, the rule engine accepts this action on an enabled rule
such as `topic LIKE 'plant/%' AND payload.temp > 40`.

```json
{"type":"workflow","parameters":{"name":"hot","org":"acme","unit":"plant","steps":[{"id":"inspect","skill":"diag"}]}}
```

Publish `{"eventId":"sensor-17-45","temp":46}`. The top-level string eventId
(or configured eventKey) identifies a single run per organization, unit,
template name and topic. Repeat delivery of the same input reuses the run.
Reusing that ID with different input is an action error. Check rule metrics
and workflow states. A transport acknowledgement does not certify execution.
