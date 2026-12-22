# 架构与编排机制

## 控制器总览

```text
ClusterInferenceFlavor (只读硬件模板) ──┐ (内存只读展开，不改写用户 spec)
                                       ▼
InferenceDeployment ──► InferenceDeploymentReconciler（纯函数 Compile 管线 + 64分片 SIEVE 指纹 + 64分片 PodHealthIndex）
                       ├─ 成组调度: Volcano / scheduler-plugins PodGroup（spec.scheduling.gangScheduling，支持自定义 schedulerName）
                       ├─ 工作负载: Deployment（单机 / Prefill+Decode+PDRouter）或零反射强类型 LeaderWorkerSet（多机），支持 initContainers/sidecars
                       ├─ 服务与发现: ClusterIP Service + Prefill/Decode Service + 可选 <name>-workers Headless Service
                       ├─ 推理网关: InferencePool + InferenceObjective + Dedicated EPP + 可选 1:1 HTTPRoute（spec.expose）/ InferenceModelRewrite
                       ├─ 弹性与隔离: KEDA ScaledObject（含跨午夜拆分原生 cron Trigger）/ HTTPScaledObject + PDB + Worker/EPP 分离 NetworkPolicy
                       └─ 运维自愈: Node Informer Watch 驱动 GPU/RDMA 故障秒级摘流与驱逐 + Pod 失败根因诊断 + 后台批量 ActivityProbe 真实闲置/TTL 停机

InferenceRoute ────────► InferenceRouteReconciler（1:N 权重灰度 + 影子镜像 + 零泄漏 Fallback + O(1) ReferenceGrantIndex）──► Gateway API HTTPRoute / InferenceModelRewrite
```

`pkg/compiler` 为无 I/O 纯函数编译器，按单一职责拆分为 `compile.go`、`validate.go`、`pod_builder.go`、`workload.go`、`lws_types.go`、`flavor.go`、`role_plan.go`、`resource_bill.go` 等子模块，通过统一 `Compile()` 管线输出全部期望对象与派生 SpecHash 注解；`pkg/spi` 与 `pkg/manager` 向外部 Go 宿主暴露 `ModelSourceResolver`、`FlavorResolver`、`ActivityProbe` 与 `RegisterControllers`；`internal/adapters` 仅保留零外部依赖内置实现（`builtin`、`activity`），彻底移除私有平台适配器耦合。商业定价、租户级 Token 限流与计费账本由上层网关与独立计费系统承担。

## 拓扑、声明式 EngineProfile 与异构硬件

| `topology.mode` | 编译产物 | 说明 |
| --- | --- | --- |
| `SingleNode` | `Deployment`（支持 Spot 先扩后缩与 Sidecar 定向注入） | 适用于单机可容纳的模型（含显式 `gpus: 0` 纯 CPU 推理） |
| `MultiNode` | 强类型 `LeaderWorkerSet`（`<name>-lws`） | Leader 与 Worker 成组调度，支持 `vllm`（Ray）、`vllm-mp` 与 `sglang` 原生分布式；两者均携带 `inference.scclabs.dev/engine-worker=true` |
| `Disaggregated` | `<name>-prefill` + `<name>-decode`（可按并行规模分别编译为 Deployment 或多机 LWS）+ 可选 `<name>-pd-router` Deployment 及对应内部 Service | Prefill 池不挂接外部流量标签 `inference.scclabs.dev/serving`；`pd-router` 与 `epp` 不携带 `engine-worker` 标签；仅当所有期望角色均达标时上报 `Ready` |
| `Auto` | 自动推导 | 当 `tensorParallelSize × pipelineParallelSize > 有效加速器数` 时自动选择 `MultiNode` |

- **声明式 `EngineProfile` 注册表**：内置 `vllm`、`vllm-mp`、`sglang`、`triton` 与 `custom`，支持引擎级活动查询模板与 KV Cache PromQL 校验，外部宿主可通过 `EngineProfileRegistry.Register(...)` 注册任意引擎（如 TensorRT-LLM、TGI、MindIE）而无需修改上游代码。
- **异构加速器与高速网络**：`WorkerResources.Accelerator` 支持自定义扩展资源名（如 `amd.com/gpu`、`huawei.com/Ascend910`）、节点产品标签或 Kubernetes DRA `resourceClaimTemplateName`；`WorkerResources.NetworkDevice` 支持自定义网络资源名（如 `vpc.amazonaws.com/efa`）与 `envOverrides`；`nodeSelector` 严格遵循 `用户显式 > 角色/顶层 Flavor > 加速器产品标签` 优先级。
- **通用辅助机制**：`initContainers`/`sidecars` 在准入校验与渲染构建双端强制最小安全上下文（禁止 `privileged`、`allowPrivilegeEscalation`、`capabilities.add`、`seccomp=Unconfined`、`procMount=Unmasked`、`runAsUser=0`、`seLinuxOptions`）；`preStopSleepSeconds` 编译为 Kubernetes 原生 `LifecycleHandler.Sleep`（无 `/bin/sh` 依赖）；`discovery.headlessService` 创建 `<name>-workers` Headless Service 选择全部真实 GPU Worker Pod；`networkPolicy` 将 `role=epp` 与工作负载隔离并独立渲染 `<name>-epp-netpol`。

## 网关分层、EPP 与 KEDA 原生 Cron

- **1:1 快捷暴露（`InferenceDeployment.spec.expose`）**：无需额外创建 `InferenceRoute`，`Compile()` 直接生成 `ideploy-route-<name>` `HTTPRoute`（按 EPP 状态自动选择 `InferencePool` 或 `Service` 后端），关闭后自动回收。
- **1:N 多池编排（`InferenceRoute`）**：支持 `modelNames` 多逻辑模型名（超过 8 个时自动拆分为多条 `HTTPRoute` Rule 以满足 Gateway API v1 限制）、影子流量镜像 `mirrors`（自动跳过 `Stopped` 目标）、自定义 `match`（默认 `X-Gateway-Model-Name`，设为 `"-"` 时按路径/域名匹配）、`routeAnnotations`、可选 `InferenceModelRewrite` 与 Spot→Guaranteed 零泄漏 `autoFailover`；全部主后端缺失时明确降级为 `Degraded / NoAvailableBackends`；若检测到后端同时开启重叠 `spec.expose`，上报 `ExposureConflict=True / DuplicateSingleServiceExposure`。
- **纯粹 EPP 生命周期（`Dedicated` / `Disabled`）**：移除历史 `Shared` ExternalName 桥接模式；切换为 `Disabled` 时自动级联清理历史 EPP `Deployment`/`Service`/`ServiceAccount`/`Role`/`RoleBinding` 与 `InferencePool`。
- **KEDA 原生 `cron` Trigger 与 SSA 副本无冲突**：`CronSchedules` 直接编译为 KEDA 原生 `type: cron` 触发器，且自动将跨午夜时段（如 `22→6`）拆分为两条合法 KEDA Cron 规则；KEDA 生效时主 SSA FieldOwner 永不接管 `spec.replicas` 所有权，避免覆盖 KEDA 动态弹性副本数。

## 性能、规模设计与纵深安全

- **高并发无锁/分片热路径**：
  - 64 分片无指针 SIEVE `FingerprintCache`（`[16]byte` 固定值指纹，零 GC 扫描压力），指纹仅哈希透传注解且严格隔离心跳注解 `inference.scclabs.dev/last-active-at`，外部子对象漂移自动标记 `MarkDrift` 强制自愈；
  - 64 分片增量 `PodHealthIndex` 实现 O(1) 读取，并直接复用 Informer 裁剪后的 `Node` 缓存（消除冗余 `NodeHealthIndex`）；
  - `LeaderWorkerSet` 强类型直出 `MarshalApplyJSON()`（零 `DefaultUnstructuredConverter` 反射）与派生 `StampDerivedSpecHash`；
  - `InferenceRoute` 维护 O(1) `ReferenceGrantIndex`、`FingerprintCache`、跨分片 `APIReader` 回退，以及默认零分配内联 FNV-1a 水平分片（含 `InferenceRouteDefaulter` 自动打分片标签）。
- **非阻塞后台批量 `ActivityProbe`**：默认读取外部心跳注解 `inference.scclabs.dev/last-active-at`；启用 `--enable-prometheus-activity-probe` 后由后台 `manager.Runnable` 以单次聚合 PromQL 批量刷新原子快照（含 SSRF 拨号校验与指数退避），Reconcile 热路径仅执行 O(1) 无锁内存读。
- **纵深零信任安全**：`SecurityPolicy` 在 Webhook 与 Reconciler 展开 `flavorRef` **之前**双端一致执行（防止 `flavorRef` 绕过 `DenyTenantHostNetwork`），默认关闭 `allowCustomPrometheusAddress` 与 `allowCustomMetricQueries`，覆盖 `allowedEngineImagePrefixes` / `allowedFetcherImagePrefixes` / `allowedEPPImagePrefixes` / `allowedSidecarImagePrefixes`（路径边界安全匹配）、`allowedPrometheusHosts`、SSRF（含 CGNAT `100.64.0.0/10` 与 IPv6 ULA `fc00::/7`）、PromQL 单/反引号及取反防绕过、`CSI.NodePublishSecretRef` 权限检查、以及按有效 `BackendKind` 精确匹配的跨命名空间 `ReferenceGrant` 校验。
