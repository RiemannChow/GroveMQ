# A2A skill scheduling

Enable both the A2A registry and gateway. Publish an Agent Card with skill
`diag`, using the agent's address as its MQTT client ID. An optional top-level
card extension advertises local resources.

```json
{"x-grovemq":{"capacity":4,"gpu":2,"cost":15}}
```

The defaults are one concurrent call, zero GPUs and zero cost. Cost is an
integer in the operator's units. Keep the same units across the pool.
For new calls, use the existing gateway credentials and JSON-RPC body.

```http
POST /a2a/v1/acme/plant/auto?skill=diag&priority=7&gpu=1&maxCost=20
Content-Type: application/json

{"jsonrpc":"2.0","id":"1","method":"message/send","params":{"message":{"messageId":"m1","role":"user","parts":[{"text":"Check pump 3"}]}}}
```

Only online members of acme/plant with the exact skill ID qualify. A positive
maxCost caps cost. Reservations count local in-flight gateway RPCs and GPU
units. The score penalizes utilization, recent observed failure fraction,
mean RPC latency and cost. A lower score wins. Up to 256 calls can wait for
five seconds, in descending priority (0–9) then FIFO order. No match or
overload returns 503. No automatic retry of a dispatched RPC occurs.

Read the `GroveMQ-Agent` response header and use that exact address for
subsequent task methods or streaming. Explicit destinations work as before.
Check `GET /api/v5/a2a/scheduler` on the dashboard for waiting requests,
active calls, failures and average latency. These measurements reset on
restart. They measure gateway calls, including calls that return a submitted
task before the underlying work finishes.

The scheduler counts open job leases together with gateway RPCs for the
same agent on one broker. Active and GPU totals include both paths. The jobs
field counts active leases. Restoring the coordinator rebuilds these reservations.
RPC completion statistics exclude worker leases.
