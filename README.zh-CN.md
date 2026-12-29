<p align="center">
  <img src="assets/images/logo-dark.png" alt="GroveMQ Logo" width="200" height="200">
</p>

<p align="center">
  <strong>面向 AI Agent 与物联网的分布式消息、任务及设备协作平台。</strong>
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
  <a href="https://grovemq.riemann-chow.cn">官网</a> |
  <a href="docs/README.md">文档中心</a> |
  <a href="docs/guides/CONFIG_GUIDE.md">配置指南</a> |
  <a href="docs/guides/DEPLOYMENT.md">部署指南</a> |
  <a href="LICENSE">许可证</a>
</p>

---

# GroveMQ

GroveMQ 使用 Go 实现 MQTT Broker、Agent Runtime、Task Engine 和 IoT Platform。设备通过 MQTT 上报事件，规则可以创建工作流，Agent 按技能和资源配额执行任务。

## 🏛️ 整体架构

查看[产品架构](https://grovemq.riemann-chow.cn/architecture.html#platform)和[协作控制台指南](docs/operations.md)。消息集群支持跨节点转发。默认使用本地持久化目录恢复任务。可配置 [etcd 租约与自动接管](docs/task-ha.md)，让备用节点恢复任务、工作流和共享上下文。

[历史回放](docs/history.md) · [MQTT 队列](docs/mqtt-queue.md) · [工作流](docs/workflows.md) · [共享记忆](docs/agent-memory.md) · [云边调度](docs/placement.md) · [设备流计算](docs/device-streams.md)

![GroveMQ 五层架构草图](assets/images/architecture-layers.png)

> 手绘源文件：[architecture-layers.svg](assets/images/architecture-layers.svg)

[容量实测与分机验收方法](docs/capacity.md)覆盖 100 万会话索引和 1 万真实 MQTT 连接，分别记录内存与延迟。

## 🌟 核心特性

*   **MQTT v3.1.1 / v5.0 协议内核**：支持客户端连接（`CONNECT`）、主题订阅（`SUBSCRIBE`）、消息发布（`PUBLISH`）等核心能力，并支持 MQTT 5.0 属性与原因码。
*   **基于 Actor 的并发模型**：采用轻量级、受 OTP 启发的 Actor 模型并发管理客户端会话；内置遵循 "let it crash" 理念的监督树，实现故障隔离与容错。
*   **动态集群**：多个节点可组成分布式集群，实现高可用与负载分担，节点间消息路由自动完成。
*   **Kubernetes 原生服务发现**：通过 Headless Service 自动发现 Kubernetes 环境中的对等节点，实现集群自动组建。
*   **高性能节点间通信**：使用 gRPC 完成路由、状态同步与集群管理，通信高效且类型安全。
*   **Prometheus 指标**：以 Prometheus 格式暴露连接数、Actor 重启次数等关键运维指标，便于监控告警。
*   **A2A over MQTT（可选启用）**：面向跨框架 Agent 发现与任务交换的 broker 中立绑定。通过 `$a2a/v1/discovery/...` 保留主题发布 Agent Card，用 MQTT 5 属性承载协议语义，请求/状态/工件主题分离；提供兼容标准 A2A SDK 的 HTTP JSON-RPC 网关、流式事件、JWS/JWKS 验签、身份绑定、任务持久化与共享订阅工作池。默认关闭，零回归。详见 [A2A_OVER_MQTT_SPEC.md](docs/design/A2A_OVER_MQTT_SPEC.md) 与[官网 Agent 能力页](https://grovemq.riemann-chow.cn/agent.html)。

### A2A over MQTT 怎么跑

Agent 把自己作为一条 retained Card 发布到 `$a2a/v1/discovery/#`，调用方只要订阅这个主题，连接的一刻就拿到全量卡片——没有注册服务，也没有轮询。请求用 MQTT 5 的 `Response Topic` + `Correlation Data` 配对回程，状态与工件各走各的主题。

![A2A over MQTT 发现与调用草图](assets/images/a2a-discovery.png)

工作池靠一个 `$share` 订阅实现：多个 Worker 共享同一个过滤器，Broker 轮询投递，一个任务只会落到一个 Worker 手里，横向扩容不用改请求方。

![共享订阅工作池草图](assets/images/shared-subscription-pool.png)

> 手绘源文件：[a2a-discovery.svg](assets/images/a2a-discovery.svg) · [shared-subscription-pool.svg](assets/images/shared-subscription-pool.svg)

## 安全提示

仓库中的 [`config.yaml`](config.yaml) 带有**演示用账号密码**（例如 `admin` / `admin123`）并默认开启认证，方便本地快速体验。这些**不能用于生产环境**。在将 GroveMQ 暴露到任何网络之前，请替换 `config.yaml` 中的全部密码、关闭不需要的账号，并仔细检查 TLS 与 ACL 配置。测试套件也使用同一套演示凭据，修改时请保持同步。

## 🚀 快速开始

### 环境要求

*   Go 1.25 或更高版本
*   MQTT 客户端（例如 [MQTTX](https://mqttx.app/) 或 `mosquitto-clients`）
*   已安装 Docker 及 Compose v2 插件（仅 Docker Compose 集群示例需要）

### 构建与运行

1.  **克隆仓库**：
    ```sh
    git clone https://github.com/RiemannChow/GroveMQ.git
    cd GroveMQ
    ```

2.  **构建应用**：
    ```sh
    go build ./cmd/grovemq
    ```
    构建完成后会在仓库根目录生成 `grovemq` 可执行文件。

3.  **启动 Broker**（请在仓库根目录执行，以便读取 [`config.yaml`](config.yaml)）：
    ```sh
    ./grovemq
    ```
    启动后将监听：
    *   MQTT 连接：`1883` 端口
    *   集群 gRPC 通信：`8081` 端口
    *   Prometheus 指标：`8082` 端口的 `/metrics` 路径

### 连接 MQTT 客户端

可以使用任意标准 MQTT 客户端连接：

*   **主机**：`localhost`
*   **端口**：`1883`

连接成功后即可订阅主题、发布消息，验证 Broker 功能。

### 验证集群功能

GroveMQ 支持分布式集群以实现高可用与负载分担，可在本地快速验证：

节点之间通过 gRPC 交换路由与状态；在 Kubernetes 中用 headless service 自动组队，每个节点必须通告一个对等节点可回连的地址。

![GroveMQ 分布式集群拓扑草图](assets/images/cluster-topology.png)

> 手绘源文件：[cluster-topology.svg](assets/images/cluster-topology.svg)

**快速启动 3 节点集群**：

```sh
# 启动 3 节点集群（构建 ./bin/grovemq，并在 1883/1884/1885 端口启动节点）
./scripts/start-cluster.sh

# 运行集群测试
go run ./cmd/cluster-test

# 停止集群
./scripts/stop-cluster.sh
```

该测试通过以下步骤验证跨节点消息路由：
1. 在 Node2（1884 端口）建立订阅者连接
2. 在 Node1（1883 端口）建立发布者连接
3. 从 Node1 发布消息，并确认消息送达 Node2 的订阅者

**使用 Docker Compose**：

```sh
# 使用 Docker Compose v2 启动集群
docker compose -f docker-compose-cluster.yaml up -d

# 停止集群
docker compose -f docker-compose-cluster.yaml down
```

**持久化状态**：设置 `GROVEMQ_DATA_DIR` 指向一个可写目录，即可持久化会话与保留消息，并启用集群状态复制。每个节点的数据存放在 `<GROVEMQ_DATA_DIR>/<NODE_ID>` 下。本地集群脚本、Docker Compose 文件与 Kubernetes StatefulSet 均已默认配置（分别为 `./data`、`/data` 并挂载每节点独立卷）。未设置时全部状态保存在内存中，重启即丢失。

```sh
# 单节点持久化运行
GROVEMQ_DATA_DIR=./data ./bin/grovemq
```

**对等节点地址**：在容器或多主机部署中，每个节点都必须通告一个对等节点可回连的地址，需设置 `NODE_ADVERTISE_ADDR`（例如 Compose 中为 `grovemq-node2:8081`，Kubernetes 中为 `$(NODE_ID).grovemq-headless:8081`）。默认的 `localhost:<gRPC 端口>` 仅适用于单机开发集群；仓库中的 Compose 与 StatefulSet 清单均已显式配置。

更多集群测试资料：
- [集群测试指南](docs/testing/CLUSTER_TESTING_GUIDE.md) —— 部署与测试步骤
- [E2E 测试报告](docs/testing/CLUSTER_E2E_TEST_REPORT.md) —— 详细结果与问题修复记录
- [测试摘要](docs/testing/CLUSTER_TEST_SUMMARY.md) —— 速查参考

## 🏗️ 项目结构

仓库主要目录说明：

*   `cmd/grovemq`：主程序入口，负责初始化与编排所有服务。
*   `cmd/cluster-test`：集群测试工具，用于验证跨节点消息路由。
*   `pkg/`：Broker 核心代码包。
    *   `actor`：轻量级、受 OTP 启发的 Actor 并发模型。
    *   `broker`：MQTT Broker 核心逻辑，负责连接处理与消息流转编排。
    *   `cluster`：集群组件，包含 gRPC 服务端/客户端与集群状态管理。
    *   `discovery`：服务发现，提供基于 Kubernetes 的自动对等节点发现实现。
    *   `metrics`：定义并暴露 Prometheus 监控指标。
    *   `proto`：Protobuf 定义（`.proto`）及 gRPC 生成的 Go 代码。
    *   `protocol/mqtt`：MQTT 报文的底层解析与编码。
    *   `session`：基于 Actor 的单客户端会话管理实现。
    *   `storage`：通用键值存储接口及用于会话管理的内存实现。
    *   `supervisor`：OTP 风格的监督器，管理 Actor 生命周期并实现容错。
    *   `topic`：线程安全的主题订阅与路由存储。
*   `scripts/`：集群部署、健康检查与测试相关的工具脚本。
*   `docs/`：架构与 API 等补充文档。
*   `k8s/`：用于部署应用的 Kubernetes 清单文件。

## 📚 文档

**全部文档统一存放在 [docs/](docs/) 目录。**

### 消息诊断、Agent 与设备协同

| 功能 | 启用与使用 |
|---|---|
| [消息时间线与定向回放](docs/delivery-timeline.md) | 设置 `GROVEMQ_TRACE=metadata`，打开管理端 `/api/v5/traces/view`。回放需选择 `replay` 模式 |
| [Agent 智能调度](docs/agent-scheduling.md) | 开启 A2A 注册表与网关，用 `auto?skill=diag` 选择在线 Agent |
| [长任务断点恢复](docs/checkpoint-jobs.md) | 开启注册表并设置 `GROVEMQ_JOBS=1`，由 Worker 领取任务和保存检查点 |
| [设备影子](docs/device-shadows.md) | 设置 `GROVEMQ_SHADOWS=1`，通过管理端更新期望状态，设备经 MQTT 同步差异 |
| [云边双向补传](docs/edge-sync.md) | 配置 `GROVEMQ_DATA_DIR` 和 `GROVEMQ_EDGE_LINKS`，为两端指定独立的收发主题前缀 |

### 📂 常用入口

- **📖 [文档索引](docs/README.md)** —— 完整的文档导航
- **📖 [使用指南](docs/guides/)** —— 部署、配置与故障排查
- **🧪 [测试文档](docs/testing/)** —— 集群、并发与 E2E 测试
- **🔥 [混沌工程](docs/chaos/README.md)** —— 混沌工具、工作流与 CLI
- **📊 [项目报告](docs/reports/)** —— 测试报告与项目状态

### 🎯 按角色阅读

**新用户** → [文档索引](docs/README.md)（含快速开始指引）

**开发者** → [实施计划](docs/planning/PLAN.md) 与 [模块映射](docs/phase-0/mapping_table.md)

**运维人员** → [部署指南](docs/guides/DEPLOYMENT.md) 与 [配置指南](docs/guides/CONFIG_GUIDE.md)

**测试人员** → [测试文档](docs/testing/) 与 [混沌工程](docs/chaos/README.md)

### 📖 代码文档

源码按 GoDoc 规范编写了注释。Go 工具链自带文档查看命令：

```sh
go doc ./...
go doc ./pkg/broker Broker
```

如需在本地以网页形式浏览，请先安装独立的 `godoc` 工具（Go 已不再内置），再启动服务：

```sh
go install golang.org/x/tools/cmd/godoc@latest
godoc -http=:6060
```

然后打开 `http://localhost:6060/pkg/`，浏览所需的包即可。
