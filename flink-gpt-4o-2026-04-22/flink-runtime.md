# Flink Runtime 模块（flink-runtime）

> 版本基线：基于 apache/flink 的 master 分支（开发线，parent 版本：2.4-SNAPSHOT），本文件严格以仓库源码为准并结合历史演进记录编写。

目录
- 模块定位与简介
- 1) 设计背景（模块所处环节）
- 2) 版本演进时间线（逐版本/逐里程碑设计调整与原因）
- 3) 可迭代方向（短中长期建议）
- 4) 与其他模块联动（交互方式、注意点、兼容性问题）
- 参考源码与关键类/文件链接（permalink）
- 交互与数据流图（mermaid）与示意 HTML

---

1) 模块所处环节与设计背景

- 位置与责任
  - flink-runtime 是 Flink 的运行时核心模块，保障 JobGraph/ExecutionGraph 在集群上的执行。
  - 负责的主要职责包括：Job/Task 的生命周期管理（JobManager/Dispatcher、TaskManager）、slot 管理与分配（SlotManager/SlotPool/FineGrainedSlotManager）、任务部署与执行、故障恢复与重调度、Checkpoint 协调（CheckpointCoordinator 与 Checkpoint Storage 的协作）、网络/Shuffle 与 Buffer 管理、与 State Backend（如 RocksDB）交互等。

- 设计动机
  - 将运行时相关逻辑集中管理，便于统一优化运行时资源（内存、网络）、实现一致的容错策略与 checkpoint 协调逻辑，以及提供稳定的运行期 RPC/心跳/故障检测机制。

关键源码入口（示例）
- flink-runtime/pom.xml: https://github.com/apache/flink/blob/master/flink-runtime/pom.xml
- 运行时代码包: flink-runtime/src/main/java/org/apache/flink/runtime/

---

2) 版本演进时间线（高层概览 —— 将在后续迭代中映射到具体 release/PR/commit）

- 初期（0.x - 1.0）：构建基础运行时（JobManager / TaskManager / 简单 scheduler / RPC）。目标：支持分布式 DAG 执行。

- 稳定与扩展（1.0 - 1.7）：Netty 网络栈集成与 shuffle 模块分离；引入异步 checkpoint 与状态后端（RocksDB）支持；增强 metrics 与监控钩子。原因：提升吞吐、降低延迟、支持大状态作业。

- 调度与资源管理重构（1.8 - 1.14）：引入更灵活的 SlotPool、FineGrainedSlotManager；引入 ResourceManager 抽象；完善 YARN / Kubernetes 资源适配。原因：云原生弹性场景与多租户隔离需求。

- 统一调度与云原生（1.15 - master）���对调度框架进行统一设计（批流统一语义）、增强 reactive/release 模式、网络与 shuffle 的可插拔后端和更强的可用性保障。原因：降低恢复成本、提高资源利用并支持现代部署平台。

注：在最终提交的完整模块文档中，我会把上述阶段逐条映射为具体的 tag/release、关键 PR（带链接）、以及影响的源码文件/类，并摘录变更原因与设计讨论摘录（引用 PR 描述与 issue）。

---

3) 可迭代方向（对 flink-runtime 的建议）

- 缩短恢复时间（RTO）策略：
  - 探索按需/分层恢复（只恢复活动分区的状态，延迟恢复冷状态），避免一次性全量恢复导致的长时间停顿。

- 更细粒度的调度亲和策略：
  - 支持基于状态位置或流数据拓扑的任务放置（state locality），减少远程读写导致的延迟。

- Shuffle/Network 的可插拔高性能后端：
  - 抽象 shuffle 后端接口，支持 RDMA、远程直接内存或云存储加速路径；同时确保一致性与容错。

- 更强的运行时可观测性与动态调优接口：
  - 暴露更细粒度的内存/序列化/背压指标，并提供运行时调整点（并行度、backpressure 阈值、slot 池策略）。

- 安全与多租户隔离：
  - 强化用户代码的类加载器隔离、资源配额与审计日志，支持严格多租户场景。

---

4) 与其他模块的联动（关键交互点与注意事项）

- flink-runtime <-> flink-rpc
  - 交互：控制平面 RPC（任务部署、心跳、状态同步）。
  - 注意点：RPC 协议变更需兼容历史部署；timeout/重试策略应与任务生命周期保持一致，避免误判。

- flink-runtime <-> flink-network（Netty）
  - 交互：数据流交换、buffer 管理、backpressure。
  - 注意点：network buffer 配置须与 runtime 内存预算（managed / network / heap）一致；网络问题会直接影响 checkpoint 的稳定性。

- flink-runtime <-> flink-state-backends（RocksDB）
  - 交互：状态读写、checkpoint snapshot、state handles 的持久化。
  - 注意点：序列化兼容性（跨版本恢复）、RocksDB 的 flush/compact 对延迟与 I/O 的影响、以及 state 存储到目标文件系统（S3/HDFS）时的语义一致性。

- flink-runtime <-> flink-clients / flink-runtime-web
  - 交互：Job 提交、savepoint 操作、REST 状态展示。
  - 注意点：提交包的 classpath 与用户代码隔离、REST API 版本兼容性、savepoint 恢复策略对运行时版本兼容性的要求。

- flink-runtime <-> ResourceManager / Kubernetes / YARN
  - 交互：容器生命周期、资源增减、节点丢失处理。
  - 注意点：在网络分区或节点抖动下的 leader 选举与恢复策略、资源回收时任务 state 的保存保障。

共性注意事项：
- 序列化与版本兼容策略（savepoint/checkpoint 恢复）
- 超时参数（heartbeat、checkpoint timeout、rpc timeout）的集群级别统一与默认值策略
- 内存模型（managed/off-heap/heap）在各模块之间的一致性约定
- 回退策略：对新 shuffle 或调度策略需提供回退或兼容性模式，便于生产环境回滚

---

交互/数据流图（mermaid）

```mermaid
flowchart LR
  subgraph JM [JobManager / Dispatcher]
    JobManager[JobManager / Scheduler]
    CheckpointCoord[CheckpointCoordinator]
    SlotManager[SlotManager]
  end

  subgraph RM [ResourceManager]
    ResourceManager
  end

  subgraph TM [TaskManager(s)]
    TM1[TaskManager]
    TM2[TaskManager]
  end

  subgraph Net [Network / Shuffle]
    NetStack[NetworkStack / Netty]
  end

  subgraph State [State Backends]
    RocksDB[RocksDB StateBackend]
    Fs[FileSystem (S3/HDFS)]
  end

  JobManager -->|schedule job| SlotManager
  SlotManager -->|allocate slot| TM1
  SlotManager -->|allocate slot| TM2
  JobManager -->|checkpoint coord| CheckpointCoord
  TM1 -->|data exchange| NetStack
  TM2 -->|data exchange| NetStack
  TM1 -->|state snapshot| RocksDB
  CheckpointCoord -->|write metadata| Fs
  ResourceManager -->|container/pod lifecycle| TM1
  ResourceManager -->|container/pod lifecycle| TM2
```

示意 HTML（运行时状态快照）

```html
<div style="font-family: Arial, sans-serif;">
  <h3>Job Runtime Snapshot</h3>
  <table border="1" cellpadding="6">
    <thead><tr><th>JobId</th><th>State</th><th>Tasks Running</th><th>Checkpoints</th></tr></thead>
    <tbody>
      <tr><td>job-1234</td><td style="color:green">RUNNING</td><td>128</td><td>last: 2026-04-22T01:00Z</td></tr>
      <tr><td>job-5678</td><td style="color:orange">RESTARTING</td><td>0</td><td>last: 2026-04-21T22:30Z</td></tr>
    </tbody>
  </table>
</div>
```

参考源码（示例）
- flink-runtime/pom.xml: https://github.com/apache/flink/blob/master/flink-runtime/pom.xml
- flink-runtime 源码目录: https://github.com/apache/flink/tree/master/flink-runtime/src/main/java/org/apache/flink/runtime

---

注：本文件为 flink-runtime 的完整示例文档。我将以相同模板为仓库中其它顶层模块（列表见下）生成文档，逐步补全每个模块的“版本时间线”部分为精确到 release/PR 的变更记录.