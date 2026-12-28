# Shared agent context

Set `GROVEMQ_CONTEXT=1` on a single writer node. Use the dashboard API
`/api/v5/a2a/context/{scope}/{owner}/{key}`. Scopes are task, session, shared
and device. A workflow can use its run ID as the owner of shared state.

PUT `/api/v5/a2a/context/shared/case17/diagnosis` with
`{"expected":0,"ttlSeconds":3600,"value":{"status":"review"}}`.
Zero creates a missing or expired entry. Supply the exact current version
to update. On 409 fetch the latest version and merge your changes.

GET reads the latest snapshot. Append `?version=2` to retrieve a retained
revision, or `?after=2` to wait up to 20 seconds for a newer value (204 on
timeout). Up to eight snapshots of 64 KiB per key are retained. Expired
values disappear from reads. Underlying bytes are reclaimed on subsequent
writes. Use a persistent data directory for restart recovery. This is a
trusted worker API. Scope names organize keys and do not grant access.
