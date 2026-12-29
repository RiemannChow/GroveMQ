<p align="center">
  <img src="assets/images/logo-dark.png" alt="GroveMQ Logo" width="200" height="200">
</p>

<p align="center">
  <strong>A distributed messaging, task and device collaboration platform for AI agents and IoT.</strong>
</p>

<p align="center">
  <a href="README.md">English</a> · <a href="README.zh-CN.md">简体中文</a>
</p>

<p align="center">
  <a href="https://github.com/RiemannChow/GroveMQ/actions"><img src="https://img.shields.io/github/actions/workflow/status/RiemannChow/GroveMQ/ci.yml?branch=main" alt="Build Status"></a>
  <a href="https://github.com/RiemannChow/GroveMQ/blob/main/LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="License"></a>
  <a href="https://golang.org/"><img src="https://img.shields.io/badge/Go-1.25+-blue.svg" alt="Go Version"></a>
  <a href="https://github.com/RiemannChow/GroveMQ/releases"><img src="https://img.shields.io/github/v/release/RiemannChow/GroveMQ" alt="Latest Release"></a>
  <a href="https://goreportcard.com/report/github.com/RiemannChow/GroveMQ"><img src="https://goreportcard.com/badge/github.com/RiemannChow/GroveMQ" alt="Go Report Card"></a>
</p>

<p align="center">
  <a href="https://grovemq.riemann-chow.cn">Website</a> |
  <a href="docs/README.md">Documentation</a> |
  <a href="docs/guides/CONFIG_GUIDE.md">Configuration</a> |
  <a href="docs/guides/DEPLOYMENT.md">Deployment</a> |
  <a href="LICENSE">License</a>
</p>

---

# GroveMQ

GroveMQ combines an MQTT Broker, Agent Runtime, Task Engine and IoT Platform in Go. Devices publish events, rules can start workflows, and workers claim tasks according to skills and available capacity.

## 🏛️ Architecture

See the [product architecture](https://grovemq.riemann-chow.cn/architecture.html#platform) and [operations guide](docs/operations.md). Cluster routing forwards messages across brokers. Use a persistent directory for local recovery or enable [etcd-backed automatic takeover](docs/task-ha.md) for jobs, workflows and shared context.

[History](docs/history.md) · [MQTT queues](docs/mqtt-queue.md) · [Workflows](docs/workflows.md) · [Agent context](docs/agent-memory.md) · [Placement](docs/placement.md) · [Device streams](docs/device-streams.md)

![GroveMQ five-layer architecture sketch](assets/images/architecture-layers.png)

> Hand-drawn source: [architecture-layers.svg](assets/images/architecture-layers.svg)

[Capacity measurements and distributed validation](docs/capacity.md) cover one million indexed sessions and a separate test of 10,000 live MQTT connections.

## 🌟 Features

*   **Core MQTT v3.1.1 / v5.0 Broker**: Supports essential MQTT functionalities, including client connections (`CONNECT`), topic subscriptions (`SUBSCRIBE`), and message publishing (`PUBLISH`), with MQTT 5.0 properties and reason codes.
*   **Actor-Based Concurrency**: Leverages a lightweight, OTP-inspired actor model for robust and concurrent management of client sessions. Includes supervisors that follow the "let it crash" philosophy for fault tolerance.
*   **Dynamic Clustering**: Nodes can form a distributed cluster for high availability and cross-node message routing. Message routing between nodes is handled automatically; shared-subscription load balancing across nodes is opt-in (see `docs/design/LOAD_BALANCING.md`).
*   **Kubernetes-Native Discovery**: Automatically discovers peer nodes within a Kubernetes environment using a headless service, enabling seamless cluster formation.
*   **High-Performance Communication**: Utilizes gRPC for efficient and strongly-typed inter-node communication for routing, state synchronization, and cluster management.
*   **Prometheus Metrics**: Exposes key operational metrics (e.g., connection counts, actor restarts) in a Prometheus-compatible format for easy monitoring.
*   **A2A over MQTT (opt-in)**: A broker-neutral binding for cross-framework Agent discovery and task exchange. Retained Agent Cards on `$a2a/v1/discovery/...`, MQTT 5 properties for protocol semantics, request/status/artifact topic separation, HTTP JSON-RPC gateway for standard A2A SDKs, streaming, JWS/JWKS verification, identity binding, durable tasks and shared-subscription work pools. Disabled by default with zero regression. See [A2A_OVER_MQTT_SPEC.md](docs/design/A2A_OVER_MQTT_SPEC.md) and the [Agent capabilities page](https://grovemq.riemann-chow.cn/agent.html).

### How A2A over MQTT runs

An Agent publishes itself as a retained Card on `$a2a/v1/discovery/#`. Subscribers receive the full set of Cards the moment they connect — no registry service, no polling. Requests pair their replies through MQTT 5 `Response Topic` and `Correlation Data`, while status and artifacts travel on separate topics.

![A2A over MQTT discovery and task flow sketch](assets/images/a2a-discovery.png)

Work pools are a single `$share` subscription: multiple Workers share one filter, the Broker dispatches round-robin, and each task lands on exactly one Worker. Scaling out needs no change on the caller side.

![Shared subscription work pool sketch](assets/images/shared-subscription-pool.png)

> Hand-drawn sources: [a2a-discovery.svg](assets/images/a2a-discovery.svg) · [shared-subscription-pool.svg](assets/images/shared-subscription-pool.svg)

## Security note

[`config.yaml`](config.yaml) ships with **demo credentials** (for example `admin` / `admin123`) and authentication enabled so the broker is easy to try locally. These are **not** production credentials. Before exposing GroveMQ to any network, replace every password in `config.yaml`, disable the accounts you do not need, and review the TLS and ACL settings. The same demo credentials are used by the test suite, so keep them in sync if you change them.

## 🚀 Getting Started

### Prerequisites

*   Go (version 1.25 or later)
*   An MQTT client (e.g., [MQTTX](https://mqttx.app/) or `mosquitto-clients`)
*   Docker with the Compose v2 plugin (only for the Docker Compose cluster example)

### Building and Running

1.  **Clone the repository**:
    ```sh
    git clone https://github.com/RiemannChow/GroveMQ.git
    cd GroveMQ
    ```

2.  **Build the application**:
    ```sh
    go build ./cmd/grovemq
    ```
    This produces a `grovemq` binary in the repository root.

3.  **Run the broker** (from the repository root, so it can read [`config.yaml`](config.yaml)):
    ```sh
    ./grovemq
    ```
    The broker will start and listen for:
    *   MQTT connections on port `1883`.
    *   gRPC connections for clustering on port `8081`.
    *   Prometheus metrics on port `8082` at the `/metrics` endpoint.

### Connecting an MQTT Client

You can connect to the broker using any standard MQTT client.

*   **Host**: `localhost`
*   **Port**: `1883`

Once connected, you can subscribe to topics and publish messages to test the broker's functionality.

### Testing Cluster Functionality

GroveMQ supports distributed clustering for high availability and cross-node message routing. Access-layer (L4 / MQTT 5 redirect) and forwarding-layer (shared-subscription single-target) load balancing are configurable; see `docs/design/LOAD_BALANCING.md`. You can test the cluster functionality locally:

Nodes exchange routes and state over gRPC; on Kubernetes they form a cluster automatically via a headless service. Every node must advertise an address its peers can dial back.

![GroveMQ distributed cluster topology sketch](assets/images/cluster-topology.png)

> Hand-drawn source: [cluster-topology.svg](assets/images/cluster-topology.svg)

**Quick Start - 3-Node Cluster**:

```sh
# Start a 3-node cluster (builds ./bin/grovemq and starts nodes on 1883/1884/1885)
./scripts/start-cluster.sh

# Run the cluster test
go run ./cmd/cluster-test

# Stop the cluster
./scripts/stop-cluster.sh
```

The test verifies cross-node message routing by:
1. Connecting a subscriber to Node2 (port 1884)
2. Connecting a publisher to Node1 (port 1883)
3. Publishing a message from Node1 and verifying it reaches Node2's subscriber

**Using Docker Compose**:

```sh
# Start the cluster with Docker Compose v2
docker compose -f docker-compose-cluster.yaml up -d

# Stop the cluster
docker compose -f docker-compose-cluster.yaml down
```

**Durable state**: set `GROVEMQ_DATA_DIR` to a writable directory to persist
sessions and retained messages and to enable cluster state replication. Each
node stores its data under `<GROVEMQ_DATA_DIR>/<NODE_ID>`. The local cluster
script, the Docker Compose file and the Kubernetes StatefulSet all set it by
default (`./data`, `/data` with a per-node volume). Without it, all state is
in-memory and is lost on restart.

```sh
# Single-node run with durable state
GROVEMQ_DATA_DIR=./data ./bin/grovemq
```

**Peer addressing**: in a container or multi-host deployment each node must
advertise an address its peers can dial back. Set `NODE_ADVERTISE_ADDR` (e.g.
`grovemq-node2:8081` in Compose, `$(NODE_ID).grovemq-headless:8081` in
Kubernetes). The default `localhost:<grpc port>` is only correct for a
single-host development cluster; the shipped Compose and StatefulSet manifests
set it explicitly.

For detailed information about cluster testing, see:
- [Cluster Testing Guide](docs/testing/CLUSTER_TESTING_GUIDE.md) - How to deploy and test
- [E2E Test Report](docs/testing/CLUSTER_E2E_TEST_REPORT.md) - Detailed test results and bug fixes
- [Quick Summary](docs/testing/CLUSTER_TEST_SUMMARY.md) - Quick reference

## 🏗️ Project Structure

The repository is organized into the following main directories:

*   `cmd/grovemq`: The main application entrypoint, responsible for initializing and orchestrating all services.
*   `cmd/cluster-test`: Cluster testing tool for verifying cross-node message routing.
*   `pkg/`: Contains all the core packages of the broker.
    *   `actor`: A lightweight, OTP-inspired actor model for concurrency.
    *   `broker`: The central MQTT broker logic, responsible for handling connections and orchestrating message flow.
    *   `cluster`: Components for clustering, including the gRPC server/client and the cluster state manager.
    *   `discovery`: Service discovery, with a Kubernetes implementation for automatic peer finding.
    *   `metrics`: Defines and exposes Prometheus metrics for monitoring.
    *   `proto`: Contains the Protobuf definitions (`.proto` files) and generated Go code for gRPC-based cluster communication.
    *   `protocol/mqtt`: Low-level parsing and encoding of MQTT packets.
    *   `session`: An actor-based implementation for managing a single client session.
    *   `storage`: A generic key-value store interface with an in-memory implementation for session management.
    *   `supervisor`: An OTP-style supervisor for managing actor lifecycles and implementing fault tolerance.
    *   `topic`: A thread-safe store for managing topic subscriptions and routing.
*   `scripts/`: Utility scripts for cluster deployment, health checks, and testing.
*   `docs/`: Contains additional documentation on architecture and APIs.
*   `k8s/`: Kubernetes manifests for deploying the application.

## 📚 Documentation

**All documentation is organized in the [docs/](docs/) directory.**

### Delivery diagnostics, agents and connected devices

- [Delivery timelines and targeted replay](docs/delivery-timeline.md)
- [Skill-based A2A scheduling](docs/agent-scheduling.md)
- [Worker leases and resumable jobs](docs/checkpoint-jobs.md)
- [Device shadows and MQTT deltas](docs/device-shadows.md)
- [Bidirectional edge synchronization](docs/edge-sync.md)

### 📂 Quick Links

- **📖 [Documentation Index](docs/README.md)** - Complete documentation navigation
- **📖 [User Guides](docs/guides/)** - Deployment, configuration and troubleshooting
- **🧪 [Testing Guides](docs/testing/)** - Cluster, concurrency and E2E testing
- **🔥 [Chaos Engineering](docs/chaos/README.md)** - Chaos tooling, workflows and CLI
- **📊 [Reports](docs/reports/)** - Test reports and project status

### 🎯 For Different Roles

**New Users** → [Documentation Index](docs/README.md)

**Developers** → [Implementation Plan](docs/planning/PLAN.md) and [Module Map](docs/phase-0/mapping_table.md)

**Operators** → [Deployment Guide](docs/guides/DEPLOYMENT.md) and [Config Guide](docs/guides/CONFIG_GUIDE.md)

**Testers** → [Testing Documentation](docs/testing/) and [Chaos Engineering](docs/chaos/README.md)

### 📖 Code Documentation

The source code is documented using GoDoc conventions. The Go toolchain includes a built-in documentation viewer:

```sh
go doc ./...
go doc ./pkg/broker Broker
```

For a browsable local website, install the standalone `godoc` tool first (it is no longer bundled with Go), then start it:

```sh
go install golang.org/x/tools/cmd/godoc@latest
godoc -http=:6060
```

Open `http://localhost:6060/pkg/` and browse to the package you need.
