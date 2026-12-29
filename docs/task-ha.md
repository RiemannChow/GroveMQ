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
