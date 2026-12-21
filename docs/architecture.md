# 架构与编排机制

## 控制器总览

```text
ClusterInferenceFlavor (只读硬件模板) ──┐ (内存只读展开，不改写用户 spec)
                                       ▼
InferenceDeployment ──► InferenceDeploymentReconciler（纯函数 Compile 管线 + 指纹门控 + O(1) Pod/Node 索引）
                       ├─ 成组调度: Volcano / scheduler-plugins PodGroup（spec.scheduling.gangScheduling）
                       ├─ 工作负载: Deployment（单机 / Prefill+Decode+PDRouter）或 LeaderWorkerSet（多机），支持 initContainers/sidecars
                       ├─ 服务与发现: ClusterIP Service + Prefill/Decode Service + 可选 <name>-workers Headless Service
                       ├─ 推理网关: InferencePool + InferenceObjective + EPP + 可选 1:1 HTTPRoute（spec.expose）/ InferenceModelRewrite
                       ├─ 弹性与隔离: KEDA ScaledObject（含原生 cron Trigger）/ HTTPScaledObject + PDB + NetworkPolicy（含 extraIngressRules）
                       └─ 运维自愈: Node Watch 驱动 GPU/RDMA 故障秒级摘流与驱逐 + Pod 失败根因诊断 + ActivityProbe 真实闲置/TTL 停机

InferenceRoute ────────► InferenceRouteReconciler（1:N 权重灰度 + 零泄漏 Fallback + 冲突检测）──► Gateway API HTTPRoute / InferenceModelRewrite
```

`pkg/compiler` 为无 I/O 纯函数编译器，通过统一 `Compile()` 管线输出全部期望对象与 SpecHash 注解；`pkg/spi` 与 `pkg/manager` 向外部 Go 宿主暴露 `ModelSourceResolver`、`FlavorResolver`、`ActivityProbe` 与 `RegisterControllers`；`internal/adapters` 提供零依赖内置实现（`builtin`、`activity`）与默认关闭的可选外部适配器（`modelhub`、`workspace`）。商业定价、租户级 Token 限流与计费账本由上层网关与独立 `metering` 承担。

## 拓扑、声明式 EngineProfile 与异构硬件

| `topology.mode` | 编译产物 | 说明 |
| --- | --- | --- |
| `SingleNode` | `Deployment`（支持 Spot 先扩后缩与 Sidecar 定向注入） | 适用于单机可容纳的模型 |
| `MultiNode` | `LeaderWorkerSet`（`<name>-lws`） | Leader 与 Worker 成组调度，支持 `vllm`（Ray）、`vllm-mp` 与 `sglang` 原生分布式；两者均携带 `inference.scclabs.dev/engine-worker=true` |
| `Disaggregated` | `<name>-prefill` + `<name>-decode` + 可选 `<name>-pd-router` Deployment 及对应内部 Service | Prefill 池不挂接外部流量标签 `inference.scclabs.dev/serving`；`pd-router` 与 `epp` 不携带 `engine-worker` 标签 |
| `Auto` | 自动推导 | 当 `tensorParallelSize × pipelineParallelSize > 有效加速器数` 时自动选择 `MultiNode` |

- **声明式 `EngineProfile` 注册表**：内置 `vllm`、`vllm-mp`、`sglang`、`triton` 与 `custom`，外部宿主可通过 `EngineProfileRegistry.Register(...)` 注册任意引擎（如 TensorRT-LLM、TGI、MindIE），不修改上游代码。
- **异构加速器与高速网络**：`WorkerResources.Accelerator` 支持自定义扩展资源名（如 `amd.com/gpu`、`huawei.com/Ascend910`）、节点产品标签或 Kubernetes DRA `resourceClaimTemplateName`；`WorkerResources.NetworkDevice` 支持自定义网络资源名（如 `vpc.amazonaws.com/efa`）与 `envOverrides`，避免硬编码 NVIDIA/NCCL。
- **通用辅助机制**：`initContainers`/`sidecars` 默认强制最小安全上下文与共享卷挂载；`discovery.headlessService` 创建 `<name>-workers` Headless Service 选择全部真实 GPU Worker Pod；`networkPolicy.extraIngressRules` 允许向指定对端命名空间/Pod 放行 `extraPorts`。

## 网关分层与 KEDA 原生 Cron

- **1:1 快捷暴露（`InferenceDeployment.spec.expose`）**：无需额外创建 `InferenceRoute`，`Compile()` 直接生成 `ideploy-route-<name>` `HTTPRoute`（按 EPP 状态自动选择 `InferencePool` 或 `Service` 后端），关闭后自动回收。
- **1:N 多池编排（`InferenceRoute`）**：支持 `modelNames` 多逻辑模型名、自定义 `match`（默认 `X-Gateway-Model-Name`，设为 `"-"` 时按路径/域名匹配）、`routeAnnotations`、可选 `InferenceModelRewrite` 与 Spot→Guaranteed 零泄漏 `autoFailover`；若检测到后端同时开启重叠 `spec.expose`，上报 `ExposureConflict=True / DuplicateSingleServiceExposure`。
- **无私有网关硬编码**：当 `gatewayRef.name` 与 `--default-gateway-name` 均为空时，明确上报 `GatewayRefRequired`，绝不回退硬编码网关名。
- **KEDA 原生 `cron` Trigger**：`CronSchedules` 直接编译为 KEDA 原生 `type: cron` 触发器，移除控制器整点定时唤醒与指纹抖动，保证 `Compile()` 在任意时间戳输出完全一致的 `SpecHash`。

## 性能、安全与自愈

- **O(1) 内存热路径索引与有界指纹缓存**：`PodHealthIndex` / `NodeHealthIndex` 裁剪 Informer 缓存，`FingerprintCache`（100k LRU）+ `SpecHash` 实现稳态零写；2 个控制器全链路 `OwnsShard` 水平分片。
- **真实闲置检测（`ActivityProbe`）**：默认读取外部心跳注解 `inference.scclabs.dev/last-active-at`（绝不自刷新时间戳），可选开启 `--enable-prometheus-activity-probe` 基于真实流量推进 `status.lastActiveTime`。
- **纵深安全**：`SecurityPolicy` 在 Webhook 与 Reconciler 双端一致执行，覆盖 `allowedFetcherImagePrefixes`、`allowedEPPImagePrefixes`、`allowedSidecarImagePrefixes`、`allowedPrometheusHosts`、`allowedCSIDrivers`、SSRF 防护、默认 `IB` 禁用未授权租户 `HostNetwork` 与 `inference.scclabs.dev/allow-mount=true` Secret 授权。
