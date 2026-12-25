# 架构与编排机制

## 控制器总览

```text
ClusterInferenceFlavor (只读硬件模板) ──┐ (内存只读展开，不改写用户 spec)
                                       ▼
InferenceDeployment ──► InferenceDeploymentReconciler（纯函数 Compile 管线 + 轻量指纹缓存 + 原生 Pod/Node FieldIndexer）
                       ├─ 成组调度: Volcano / scheduler-plugins PodGroup（spec.scheduling.gangScheduling，队列读标准 kueue.x-k8s.io/queue-name 标签）
                       ├─ 工作负载: 按 roles[] 编译为 Deployment 或零反射强类型 LeaderWorkerSet（含原生 Sidecar initContainers + 受限 SecurityContext）
                       ├─ 服务与发现: 主 Serving Service + P/D 内部 Service + roles[].ports[].expose 端口 Service + 可选 <name>-workers Headless Service
                       ├─ 推理网关: InferencePool + InferenceObjective + Dedicated EPP + 可选 1:1 HTTPRoute（spec.expose）/ InferenceModelRewrite
                       ├─ 弹性与隔离: KEDA ScaledObject（按角色绑定 Deployment/LWS，含跨午夜拆分原生 cron Trigger）/ HTTPScaledObject + PDB + Worker/EPP 分离 NetworkPolicy
                       └─ 运维自愈: Node Informer Watch + 原生 spec.nodeName FieldIndexer 驱动 GPU/RDMA 故障秒级摘流与驱逐（发射 SuspectedNodeFault Event）+ 实时资源回读 + startingStep / workerSummary 诊断 + 后台批量 ActivityProbe
InferenceRoute ────────► InferenceRouteReconciler（1:N 权重灰度 + 影子镜像 + 零泄漏 Fallback + O(1) ReferenceGrantIndex）──► Gateway API HTTPRoute / InferenceModelRewrite
```

`pkg/compiler` 为无 I/O 纯函数编译器，按单一职责拆分为 `compile.go`、`validate.go`、`pod_builder.go`、`resources.go`、`volumes.go`、`scheduling.go`、`workload.go`、`lws_types.go`、`flavor.go`、`role_plan.go` 等子模块，仅暴露收敛后的核心 SDK 入口，通过统一 `Compile()` 管线输出全部期望对象、派生 SpecHash 注解、`Endpoints` 列表与动态角色回收集合（`KeepDeployments` / `KeepLWS` / `KeepServices` / `KeepPDBs` / `KeepScaledObjects`）；`pkg/spi` 与 `pkg/manager` 向外部 Go 宿主暴露 `ModelSourceResolver`、`FlavorResolver`、`ActivityProbe` 与 `RegisterControllers`；`internal/adapters` 仅保留零外部依赖内置实现（`builtin`、`activity`）。商业定价、租户级 Token 限流与计费账本由上层网关与独立计费系统承担。

## 统一 `roles[]` 拓扑、声明式 EngineProfile 与异构硬件

| `roles[].kind` | `workloadMode` | 编译产物 | 说明 |
| --- | --- | --- | --- |
| `Serving` | `Auto` / `SingleNode` / `MultiNode` | `Deployment`（`<name>` 或 `<name>-<role>`）或 `LeaderWorkerSet`（`<name>-lws`） | 单机或统一多机推理角色，默认携带 `inference.scclabs.dev/serving=true` |
| `Prefill` | `Auto` / `SingleNode` / `MultiNode` | `<name>-<role>`（`Deployment` 或 `LWS`）+ 内部 Service | 永不携带外部流量标签 `inference.scclabs.dev/serving`；独立异构 `flavorRef` / `resources` / `autoscaling` |
| `Decode` | `Auto` / `SingleNode` / `MultiNode` | `<name>-<role>`（`Deployment` 或 `LWS`）+ 内部 Service | 当不存在 `Router` 角色时承载 `serving=true`；当存在 `Router` 角色时由 `Router` 统一接管对外入口 |
| `Router` | `SingleNode` | `<name>-<role>` `Deployment` + 主 Serving 流量入口 | 轻量级 P/D 路由代理（默认不请求 GPU，不携带 `engine-worker=true`），统一承载 `serving=true` |
| `Worker` | `Auto` / `SingleNode` / `MultiNode` | `<name>-<role>`（`Deployment` 或 `LWS`） | 通用辅助计算/编码/批处理工作角色，支持自定义 `command`/`args`/`script` 与 `ports[].expose` |

- **`Auto` 推导规则**：当单个角色的 `tp × pp > 单 Pod 有效加速卡数` 或显式设置 `groupSize > 1` 时，自动编译为 `LeaderWorkerSet`（否则编译为轻量 `Deployment`）。多角色间可自由混搭（如单机 Prefill + 多机 LWS Decode + 单机 Router），且在角色增删/改名时由 `applier.go` 依据 `Keep*` 集合自动回收孤儿资源。
- **声明式 `EngineProfile` 注册表**：内置 `vllm`、`vllm-mp`、`sglang`、`triton` 与 `custom`，支持引擎级活动查询模板与 KV Cache PromQL 校验，外部宿主可通过 `EngineProfileRegistry.Register(...)` 注册任意引擎（如 TensorRT-LLM、TGI、MindIE）而无需修改上游代码。
- **三层清晰的资源与规格合并**：所有角色专属计算属性（`resources`、`resourceClaimTemplateName`、`shmRatio`、`rdma`、`rdmaMode`、`ports`、`podLabels`、`podAnnotations`、`autoscaling`）均统一声明在 `spec.roles[]` 上；资源合并遵循简洁的 `角色显式 / 生效 Flavor（角色级 > 顶层） > 引擎默认` 规则（且当 Flavor 管理加速器/高速网络时由 Flavor 统一接管防绕过）。启用 `omitDefaultResources` 时可省略默认 CPU/Memory 注入以完全交由外部 Mutating Webhook 填充，同时控制器从实时 `Deployment` / `LeaderWorkerSet` 容器模板回读实际资源、`gpuType` 与 `resolvedTotalGPUs` 写入 `status`。
- **通用辅助机制**：
  - `initContainers[]` 与 `sidecars[]` 共享统一的 `AuxContainerSpec` 基类（含 `command`/`args` 或 `script`、`resources`、`env`、`roles[]`、`shareModelVolume`、`leaderOnly`），在准入与构建双端强制最小安全上下文；`sidecars[]` 编译为 Kubernetes 1.29+ 原生 Sidecar（`initContainers` + `restartPolicy: Always`），并支持 `readyCheck` 映射为 `startupProbe`；
  - `volumes[]` 采用标准 K8s 五选一子对象（`persistentVolumeClaim` / `secret` / `configMap` / `emptyDir` / `csi`）并支持按 `roles[]` 定向挂载；
  - `roles[].podLabels` / `roles[].podAnnotations` 支持透传业务或外部 Webhook 标签（保留前缀 `kueue.x-k8s.io/`、`inference.scclabs.dev/`、`app.kubernetes.io/`、`leaderworkerset.x-k8s.io/` 在 CEL 与 Webhook 双端拦截）；
  - `roles[].ports[]` 支持通过 `expose: true` 与 `exposeTarget: Leader | All` 自动生成专属 ClusterIP Service 并回报 `status.endpoints[]`；
  - `preStopSleepSeconds` 编译为 Kubernetes 原生 `LifecycleHandler.Sleep`（无 `/bin/sh` 依赖）；`discovery.headlessService` 创建 `<name>-workers` Headless Service 选择全部真实 GPU Worker Pod；`networkPolicy` 将 `role=epp` 与工作负载隔离并独立渲染 `<name>-epp-netpol`。

## 网关分层、EPP 与 KEDA 原生 Cron

- **1:1 快捷暴露（`InferenceDeployment.spec.expose`）**：无需额外创建 `InferenceRoute`，`Compile()` 直接生成 `ideploy-route-<name>` `HTTPRoute`（按 EPP 状态自动选择 `InferencePool` 或 `Service` 后端），关闭后自动回收。
- **1:N 多池编排（`InferenceRoute`）**：支持 `modelNames` 多逻辑模型名（超过 8 个时自动拆分为多条 `HTTPRoute` Rule 以满足 Gateway API v1 限制）、影子流量镜像 `mirrors`（自动跳过 `Stopped` 目标）、自定义 `match`（默认 `X-Gateway-Model-Name`，设为 `"-"` 时按路径/域名匹配）、`routeAnnotations`、可选 `InferenceModelRewrite` 与 Spot→Guaranteed 零泄漏 `autoFailover`；全部主后端缺失时明确降级为 `Degraded / NoAvailableBackends`；若检测到后端同时开启重叠 `spec.expose`，上报 `ExposureConflict=True / DuplicateSingleServiceExposure`。
- **纯粹 EPP 生命周期（`Dedicated` / `Disabled`）**：切换为 `Disabled` 时自动级联清理历史 EPP `Deployment`/`Service`/`ServiceAccount`/`Role`/`RoleBinding` 与 `InferencePool`。
- **KEDA 原生 `cron` Trigger 与 SSA 副本无冲突**：`CronSchedules` 直接编译为 KEDA 原生 `type: cron` 触发器，自动拆分跨午夜时段（如 `22→6`）；KEDA 生效时主 SSA FieldOwner 永不接管对应工作负载的 `spec.replicas` 所有权。

## 性能、简洁性与纵深安全

- **低开销热路径与原生 Informer 索引**：
  - 轻量有界 `FingerprintCache`（`[16]byte` 固定值指纹），仅哈希透传注解且严格隔离心跳注解 `inference.scclabs.dev/last-active-at`，外部子对象漂移自动标记 `MarkDrift` 强制自愈；
  - 直接基于 `controller-runtime` 原生 `FieldIndexer`（`metadata.labels.service` 与 `spec.nodeName`）在本地 Informer 内存中 O(1) 查询 Pod 诊断与故障节点关联部署，零双份影子状态同步成本；Informer 裁剪后的 `Deployment` 保留首容器资源与 `nodeSelector` 摘要，实现 O(1) 实时资源/GPU 回读；
  - `LeaderWorkerSet` 强类型直出 `MarshalApplyJSON()`（零 `DefaultUnstructuredConverter` 反射）与派生 `stampDerivedSpecHash`；
  - `InferenceRoute` 维护 O(1) `ReferenceGrantIndex` 与 `FingerprintCache`。
- **非阻塞后台批量 `ActivityProbe`**：默认读取外部心跳注解 `inference.scclabs.dev/last-active-at`；启用 `features.activityProbe.prometheusEnabled` 后由后台 `manager.Runnable` 以单次聚合 PromQL 批量刷新原子快照（含 SSRF 拨号校验与指数退避），Reconcile 热路径仅执行 O(1) 无锁内存读。
- **纵深零信任安全**：`SecurityPolicy` 在 Webhook 与 Reconciler 展开 `flavorRef` **之前**双端一致执行（防止 `flavorRef` 绕过 `DenyTenantHostNetwork`），支持 `RequireNonRoot` 强制非 root 执行，默认关闭 `allowCustomPrometheusAddress` 与 `allowCustomMetricQueries`，覆盖 `allowedEngineImagePrefixes` / `allowedFetcherImagePrefixes` / `allowedEPPImagePrefixes` / `allowedSidecarImagePrefixes`（路径边界安全匹配）、`allowedPrometheusHosts`、SSRF（含 CGNAT `100.64.0.0/10` 与 IPv6 ULA `fc00::/7`）、PromQL 防绕过、`CSI.NodePublishSecretRef` 权限检查与按有效 `BackendKind` 精确匹配的跨命名空间 `ReferenceGrant` 校验。
