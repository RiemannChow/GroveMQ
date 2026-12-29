# Consistent task state

The optional `pkg/taskha` backend uses a dedicated etcd v3 namespace.
Use an odd sized cluster of three or five members on separate failure
domains. The broker has no local write fallback for this store.

One writer holds a leased owner key. Jobs, workflow runs and agent context
are ordinary persistent keys under `/grovemq/v1/tasks/<namespace>/data/`.
Each mutation compares the current owner revision and lease inside the
same etcd transaction. Loss of the lease, missing quorum or an ambiguous
write retires the term. The next writer rebuilds from a revision-pinned
snapshot. An expired worker cannot complete a reassigned job with an old
worker epoch. Broker ownership and worker ownership have separate lifetimes.

Run `bash scripts/test-task-ha.sh` to start temporary loopback etcd members
and exercise election races, stale writes, pagination and quorum loss.
Set `GROVEMQ_TEST_ETCD` to an existing etcd binary to skip the test build.
The regular test suite skips process tests when this variable is unset.

This backend targets coordination data. Use compact inputs, checkpoints
and results. Configure all members with `--max-request-bytes=8388608` for
large jobs. Monitor database quota, snapshots and compaction. Never store
broker session traffic or unbounded telemetry in this namespace.

## Run two broker candidates

Configure the same namespace, feature switches and etcd endpoints on all
candidates. Set `NODE_ID` separately on each one. A namespace is required.
The first writer records whether Agent jobs and shared context are enabled.
A differently configured candidate refuses to become ready.

```sh
export NODE_ID=plant-a
export GROVEMQ_TASK_ETCD=https://kv1:2379,https://kv2:2379,https://kv3:2379
export GROVEMQ_TASK_NAMESPACE=plant
export GROVEMQ_TASK_TTL=12
export GROVEMQ_TASK_CA=/etc/grove/ca.pem
export GROVEMQ_TASK_CERT=/etc/grove/client.pem
export GROVEMQ_TASK_KEY=/etc/grove/client-key.pem
export GROVEMQ_QUEUE=1
export GROVEMQ_CONTEXT=1
./grovemq
```

For Agent jobs and workflows, also enable `broker.a2a_registry.enabled`
and `GROVEMQ_JOBS=1`. Make sure workers reconnect and publish their cards
on the owner after a switch. The local scheduler restores unexpired job
allocations. Gateway RPC statistics, the Agent directory, SQL rule
configuration, MQTT sessions and external side effects are outside this
lease. Provision matching rules and route task inputs to the current
owner. Shared memory uses the same lease when enabled.

Use the authenticated Dashboard endpoints on each broker.

- `GET /api/v5/task-ha` reports the quorum read, owner, term and local
  readiness. A reachable standby returns 200 here.
- `GET /api/v5/task-ha/ready` returns 200 only on the recovered owner.
  Use this for the **task** load balancer. General MQTT traffic can still
  go to other brokers. A standby rejects task requests with 503 and a
  retry hint. Queue commands return a business error on the reply topic.
  Existing MQTT connections require client reconnect or application retry.
- The TTL defaults to 12 seconds (5–300). Candidates poll once per second.
  Allow for lease expiry, polling and snapshot loading. Worker leases last
  30 seconds and survive a broker change. A worker that loses its lease
  must claim again. Use the same business ID when retrying an uncertain
  result and fence external effects with the worker epoch. A scheduled
  publish can repeat if its publisher dies before recording completion.

Leaving `GROVEMQ_TASK_ETCD` unset preserves the existing node-local mode.
Do not point independent active deployments at different stores for the
same workload. Start with an empty namespace or drain and reconcile local
jobs, workflows, schedules, dead letters and context before switching.
Local records are not imported. To roll back, stop HA writers and reconcile
the new records first. Do not run a direct rollback to stale local state.

The real-process test kills an owner without a voluntary release, waits
for automatic takeover, then checks the running worker lease, checkpoint,
context, queued work and human approval path. It also verifies that the
retired generation cannot submit a new job.
