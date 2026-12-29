#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Keep the test-only server and its transitive dependencies out of go.mod.
if [[ -z "${GROVEMQ_TEST_ETCD:-}" ]]; then
  scratch="$(mktemp -d)"
  trap 'rm -rf "$scratch"' EXIT
  (
    cd "$scratch"
    printf 'module local.test/etcd\n\ngo 1.25.1\n\nrequire go.etcd.io/etcd/server/v3 v3.6.5\n' > go.mod
    go build -mod=mod -o etcd go.etcd.io/etcd/server/v3
  )
  export GROVEMQ_TEST_ETCD="$scratch/etcd"
fi
go test -race -count=1 -timeout=180s -v ./pkg/taskha
