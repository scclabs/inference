# 架构与编排机制

## 控制器总览

```text
InferenceService ──► InferenceServiceReconciler（纯函数 Compile 管线 + 指纹门控 + O(1) Pod/Node 索引）
                       ├─ 成组调度: Volcano / scheduler-plugins PodGroup（spec.scheduling.gangScheduling）
                       ├─ 工作负载: Deployment（单机 / Canary 独立镜像覆盖 / Prefill+Decode+PDRouter）或 LeaderWorkerSet（多机）
                       ├─ 服务与路由: ClusterIP Service + Prefill/Decode 内部 Service + InferencePool + InferenceObjective + EPP
                       ├─ 弹性与隔离: KEDA ScaledObject / HTTPScaledObject + PDB + NetworkPolicy
                       └─ 运维自愈: Node Watch 驱动 GPU/RDMA 节点故障秒级摘流与驱逐 + Pod 失败根因诊断 + TTL/闲置自动关停

LoRABinding ───────► LoRABindingReconciler（按基座分片 + 零 N+1 读取）──► Base LoRA ConfigMap + EPP 注册（支持原生 PVC/URI 或可选 ModelHub）
RolloutChannel ────► RolloutChannelReconciler（EndpointSlice Watch + 连接池/mTLS）──► 逐 Pod 并发广播 Sleep/UpdateWeights/Flush/WakeUp
ModelRoute ────────► ModelRouteReconciler（动态端口解析 + 零泄漏 Fallback）──► Gateway API HTTPRoute（多后端权重 + autoFailover）
```

`pkg/inferpack` 为无 I/O 纯函数编译器，通过统一 `Compile()` 管线输出全部期望对象与 SpecHash 注解；`internal/ports` 与 `internal/adapters` 将外部平台（`ModelHub`、`Workspace InstanceType`）完全隔离为可插拔适配器；`internal/controller` 负责跨命名空间安全策略、有界指纹缓存零写放大、O(1) 内存索引、水平分片与状态/指标回写。商业定价、租户级 Token 限流与计费账本由上层网关与独立 `metering` 承担。

## 拓扑与自定义引擎

| `topology.mode` | 编译产物 | 说明 |
| --- | --- | --- |
| `SingleNode` | `Deployment`（支持 Canary 独立 `canaryEngineOverrides` 与 Spot 先扩后缩策略） | 适用于单机可容纳的模型；Canary 副本独立统计，不污染主 `readyReplicas` |
| `MultiNode` | `LeaderWorkerSet`（`<name>-lws`） | Leader 与 Worker 成组调度，支持 vLLM Ray 与 SGLang 原生分布式 |
| `Disaggregated` | `<name>-prefill` + `<name>-decode` + 可选 `<name>-pd-router` Deployment 及对应内部 Service | Prefill 池不挂接外部流量标签 `infer.scclabs.dev/serving`，启用 `disaggregatedRouter` 时主 Service 流量 100% 经由 PD Router 编排且服务就绪严格校验 PD Router 就绪 |
| `Auto` | 自动推导 | 当 `tensorParallelSize × pipelineParallelSize > resourcesPerWorker.gpus` 时自动选择 `MultiNode` |

引擎支持 `vllm`、`sglang`、`triton` 与 `custom`：
- `engine.type: custom` 或显式设置 `command`/`args`/`workingDir`/`servingPort` 支持任意自定义镜像与推理框架。
- 所有引擎容器自动注入标准上下文环境变量（`INFERSVC_NAME`、`INFERSVC_NAMESPACE`、`INFERSVC_ROLE`、`INFERSVC_MODEL_PATH`、`INFERSVC_SERVING_PORT`、`INFERSVC_KV_TRANSFER_BACKEND`，开启 RDMA 时注入 `NCCL_IB_DISABLE=0`、`NCCL_DEBUG=WARN`），用户显式配置优先（受保护的 `VLLM_CACHE_SALT` 与 KV 传输变量除外）。
- 引擎端口由 `engine.servingPort`（缺省 `8000`）统一驱动至容器端口、Service、探针、InferencePool、NetworkPolicy、RolloutChannel 与 **ModelRoute HTTPRoute**。

## 性能、资源与规模优化架构

- **O(1) 内存热路径索引**：`PodHealthIndex` 与 `NodeHealthIndex` 通过裁剪后的 Informer 实时增量维护（Node 仅保留 <500B 健康/污点/不可调度摘要，Pod 丢弃容器与环境大字段），彻底消除热路径直连 APIServer Get/List 与 `LoRABinding` N+1 读取。
- **有界指纹门控 + 零反射 Typed Diff**：`FingerprintCache`（默认 100k 有界 LRU + FNV-1a 128-bit）与 `infer.scclabs.dev/spec-hash` 注解协同工作，稳态 Reconcile 零反射、零 APIServer 写入；任何 Owned 子对象外部漂移立即触发指纹失效并自愈。
- **低基数指标与共享/轻量 EPP**：默认上报低基数聚合指标 `infersvc_services_by_phase`（可选关闭高基数 per-service 指标）；支持 `Disabled` / `Shared` / `Dedicated` 三种 EPP 模式。
- **全链路水平分片**：4 个控制器在 Predicate、MapFunc 与 Reconcile 入口三重校验 `OwnsShard`（`LoRABinding` 按目标基座分片），配合 Helm `StatefulSet` 自动序号发现（`--shard-id=-1`）与可选标签过滤支持 100,000+ 推理服务线性扩展。

## 成组调度、Spot 容错、硬件自愈与生命周期

- **Gang Scheduling**：自动探测 Volcano 或 scheduler-plugins `PodGroup` CRD，按拓扑计算 `minMember` / `minResources`；CRD 缺失时优雅降级上报 `GangSchedulingReady=False / GangCRDAbsent`。
- **Spot 抢占与自动切流**：`billingMode: Spot` 默认启用 `MaxSurge=1, MaxUnavailable=0` 先扩后缩；通过 Pod `DisruptionTarget` 与 `Node` Watch 感知抢占置为 `Preempting`；`ModelRoute` 健康态 `fallbackServiceRef` 权重为 `0`（零流量泄漏），主池全部不可用时自动 100% 切流并在恢复后自动切回。
- **硬件故障自愈**：`Node` Watch 实时感知 `GPUProblem`、`RDMAUnhealthy`、`NVLinkUnhealthy`、`DCGMHealthError`、`NodeReady!=True` 与可配置坏卡污点，自动移除 `infer.scclabs.dev/serving` 并打上 `infer.scclabs.dev/isolated=true` 摘流，可选自动驱逐重建。
- **结构化根因诊断与 TTL/闲置关停**：自动归类 `OOMKilled`、`ImagePullFailure`、`InitContainerFailed`、`EngineCrash`；`ttlSecondsAfterReady` / `idleStopSeconds` 到期后在不改写用户 `spec` 的前提下自动停机释放 GPU。

## RL 训推协同（RolloutChannel）

`RolloutChannel` Watch 受管 `EndpointSlice`，严格过滤并解析目标 `RLRollout` 推理池内全部 Ready Pod IPv4/IPv6 地址（拒绝 FQDN/非 Pod 端点防 SSRF），通过复用的长连接 HTTP/mTLS 客户端和有界并发池执行三阶段同步屏障（`/sleep` Level 1/2 → `/update_weights` → `/reset_prefix_cache` + `/wake_up`），以 `status.syncStartedAt` 精确统计端到端同步耗时；瞬态故障保留 `<name>-rollout` ConfigMap 并退避重试。

## 纵深安全与可插拔集成

- `SecurityPolicy` 在 **Admission Webhook 与 Reconciler 双端强制执行**：默认安全 RDMA 模式为 `IB`（禁止未授权租户直接申请 `hostNetwork: true` 绕过 `NetworkPolicy`）；`storageUri` 与 `prometheusAddress` 均执行 SSRF 防护（拦截回环、云元数据、IPv4-mapped IPv6 与内嵌凭据）；支持镜像前缀白名单、Prometheus 主机白名单、`customMetricQueries` 命名空间隔离校验、CSI 驱动白名单与 Secret 显式挂载标签 `infer.scclabs.dev/allow-mount=true`。
- 外部私有集成（`ModelHub`、`Workspace`）默认关闭，开启时通过 `internal/adapters` 接入；所有可选集成开关同步控制 Helm RBAC 与 Manager 运行时，严格遵守最小权限原则。
