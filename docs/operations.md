# GroveMQ 协作控制台

登录自建节点的 Dashboard，在导航栏选择 **Operations**，或访问同一地址的 `/operations`。默认端口为 `18083`。GitHub Pages 提供[产品架构](https://grovemq.riemann-chow.cn/architecture.html#platform)和操作说明。实际查询与操作只发往当前 Dashboard 所在的节点。

## 先配置所需的能力

| 模块 | 启用条件和说明 |
| --- | --- |
| MQTT Broker | [消息历史](history.md)需要 `GROVEMQ_DATA_DIR` 和 `GROVEMQ_HISTORY_PREFIX`。[自适应窗口](adaptive-flow.md)使用 `GROVEMQ_ADAPTIVE=1`。[投递轨迹](delivery-timeline.md)可按需采集。 |
| Agent Runtime | 在配置文件中设置 `broker.a2a_registry.enabled` 为 `true`，按[技能与配额](agent-scheduling.md)注册 Agent。可配置[云边调度](placement.md)及[共享记忆](agent-memory.md)。 |
| Task Engine | 设置 `GROVEMQ_JOBS=1` 并开启注册中心，启用[任务、定时消息、死信](checkpoint-jobs.md)和[工作流](workflows.md)。只用 [MQTT 任务队列](mqtt-queue.md)和定时消息可单独设置 `GROVEMQ_QUEUE=1`。 |
| IoT Platform | 分别配置[设备影子](device-shadows.md)、[云边同步](edge-sync.md)和[滑动窗口](device-streams.md)。遥测窗口默认只发事件，写入设备期望状态需要明确配置。 |

需要跨重启恢复时，请固定节点 ID，并把 `GROVEMQ_DATA_DIR` 指向持久卷。将同一队列、工作流和共享上下文的写入固定到一个节点。启用 [etcd 任务接管](task-ha.md) 后，通过 `/api/v5/task-ha/ready` 选择已恢复的写入节点，故障时重新连接。现有单机记录不会自动迁移。

## 从草稿到审批

1. 选择 **新建草稿**，填写组织、单元、运行 ID 和初始 JSON。组织和单元应该与目标 Agent 一致。需要保留精确值的长整数 ID 请表示成字符串。
2. 选择 **载入诊断示例**，预览两项并行任务汇合到诊断步骤，再进入人工审批的依赖图。也可逐项输入技能、站点和可选条件，勾选前置节点。删除步骤时先删依赖它的下游步骤。
3. 确认后提交。示例也会实际创建任务。草稿保留在当前页面，刷新前请先提交需要运行的内容。每个新实例使用不同的 ID。工作节点需要实现对应的技能并按[任务协议](checkpoint-jobs.md)领取、续租及上报结果。
4. 选择运行 ID，点击 **查看最新状态**。展开步骤定义核对输入和站点限制。待审批节点可在图中单独批准。审批完成后该步骤才有资格入队。
5. 点击 **死信队列** 查看失败原因。修复后可确认重投单个任务。重投会重新执行任务，已结束的工作流保持原状态。执行端需要按业务 ID 保证重复请求不会重复产生副作用。

顶部指标来自当前节点，可手动刷新。点击卡片查看明细。页面底部可以按 ID 查询客户端窗口、设备影子、任务、定时消息或投递轨迹。功能未开启或资源不存在时，请先检查节点和配置。
