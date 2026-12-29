# Cooperative jobs and checkpoints

For automatic broker failover see [Task HA](task-ha.md). The following defaults apply to a local coordinator.

Enable the A2A registry and `GROVEMQ_JOBS=1`. Use a stable broker node ID
and `GROVEMQ_DATA_DIR` for restart recovery. Send all calls for one queue to
the same coordinator. This admin API is for trusted worker services. It is
separate from synchronous gateway calls and shares their per-agent GPU and concurrency budget on this broker.

Use `/api/v5/a2a/jobs` as the base URL. Example JSON requests follow.

| Method and relative path | Body |
|---|---|
| POST to base | `{"id":"job-1","demand":{"org":"acme","unit":"plant","skill":"diag","priority":5},"input":{"batch":"day1"}}` |
| POST /claim | `{"worker":"acme/plant/a"}` |
| POST /job-1/heartbeat | `{"worker":"acme/plant/a","epoch":1}` |
| POST /job-1/checkpoint | `{"worker":"acme/plant/a","epoch":1,"revision":1,"data":{"offset":65}}` |
| POST /job-1/release | `{"worker":"acme/plant/a","epoch":1}` |
| POST /claim | `{"worker":"acme/plant/b"}` |
| POST /job-1/complete | `{"worker":"acme/plant/b","epoch":2,"data":{"processed":100}}` |
| GET /job-1 | No body |

1. Register both workers online with skill `diag`. Workers poll for work.
   HTTP 204 means wait before the next poll. The coordinator orders eligible
   work by priority then creation time and checks capacity, GPU and cost.
2. Use the returned epoch, input and checkpoint. Heartbeat every ten seconds.
   A checkpoint renews the 30-second lease and requires the next revision.
3. After release or expiry the next compatible poll reclaims the job. A stale
   write returns 409. Stop working immediately on conflict. Checkpoint numbers
   continue across leases. Retry identical result submissions safely.
4. A worker implements save and resume itself. Make external effects idempotent
   using the job ID and step. The coordinator cannot roll back remote effects.

Jobs remain available for inspection. The index includes completed jobs in
memory. This first version is for bounded workloads on a single coordinator,
without distributed leader election. Each request is limited to 1 MiB.

## Failure and recovery

POST `/api/v5/a2a/jobs/{id}/nack` with `{"worker":"acme/plant/a","epoch":1,"reason":"upstream timeout"}`.
Set `permanent` to true to quarantine immediately. NACKs and expired leases
consume the job's `maxAttempts` budget (default 5). Expiry is evaluated on
claim or dead-letter inspection. Voluntary release does not count as failure.

GET `/api/v5/a2a/dead-letters` lists failed records. POST
`/api/v5/a2a/dead-letters/{id}/redrive` with the observed `{"epoch":1}`
after fixing the cause. Input and checkpoint survive. A stale redrive returns
409. Configure a persistent data directory for restart recovery.

## Timed MQTT publications

Set `GROVEMQ_QUEUE=1` to enable schedules without a registry, or use
`GROVEMQ_JOBS=1` to enable both. POST `/api/v5/schedules` with
`{"id":"lamp-1","topic":"plant/lamp","payload":{"power":true},"qos":1,"delayMs":5000,"priority":7}`.
Use an RFC3339 `runAt` instead of delayMs for an absolute UTC time. GET or
DELETE `/api/v5/schedules/lamp-1` to inspect or cancel a pending entry.
IDs are unique across the local job namespace. The timer polls every 250 ms.
Each dispatch starts a new MQTT publication. Effects may repeat after a
crash. Queue acceptance does not establish device execution.

Cooperative jobs also accept runAt or delayMs and optional retryMs for
exponential retry backoff capped at one hour. Only due work competes for
priority (9 first), followed by creation time and job ID.
