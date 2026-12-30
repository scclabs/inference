# 架构与编排机制

## 控制器总览

```text
InferenceDeployment ──► InferenceDeploymentReconciler（无 I/O 纯函数 Compile + 轻量指纹缓存 + 原生 Pod/Node FieldIndexer）
                       ├─ 成组调度: Volcano / scheduler-plugins PodGroup（spec.gangScheduling，跨全角色按 minReplicas×groupSize 聚合，统一继承顶层 priorityClassName）
                       ├─ 工作负载: 按 roles[].groupSize 编译为 Deployment (1) 或零反射强类型 LeaderWorkerSet (>=2，支持 worker 异构命令与 Leader-only 探针)
                       ├─ 服务与发现: 主 Serving Service（严格仅暴露 servingPorts）+ 多角色内部 <name>-<role> Service + ports[].expose 端口 Service + 可选 <name>-workers Headless Service
                       ├─ 推理网关: GAIE InferencePool（多端口 targetPorts[] + failureMode）+ InferenceObjective + 多副本可配置 EPP + 可选同命名空间 1:1 HTTPRoute（spec.expose）
                       ├─ 弹性与高可用: KEDA ScaledObject（原生 triggers[] 直通 + 默认集群 Prometheus 安全注入 + HPA scaleDown 防抖）+ Deployment/LWS 统一 RollingUpdate + PDB
                       └─ 运维自愈: Node Informer + spec.nodeName FieldIndexer 驱动 GPU/RDMA 故障秒级摘流（含 LWS 同 group-index Leader 整组联动摘流）与驱逐（发射 SuspectedNodeFault Event）+ O(1) 实时资源/GPU 回读
```

`pkg/compiler` 为无 I/O 纯函数编译器，按单一职责拆分为 `compile.go`、`validate.go`、`pod_builder.go`、`resources.go`、`volumes.go`、`scheduling.go`、`workload.go`、`lws_types.go`、`role_plan.go`、`llmd.go`、`gang.go`、`gateway.go`、`autoscaling.go`、`pdb.go`、`probes.go`、`lifecycle.go`、`security.go` 等子模块，通过统一 `Compile()` 管线输出全部期望对象、派生 `AnnotationSpecHash`、`Endpoints` 列表与动态角色回收集合（`KeepDeployments` / `KeepLWS` / `KeepServices` / `KeepPDBs` / `KeepScaledObjects`）。跨部署多版本权重灰度与流量镜像直接使用上游标准 Gateway API `HTTPRoute` 指向 `ipool-<name>` 或 `<name>` Service。

## 正交 `roles[]` 拓扑与双形态 P/D 分离

| 角色配置组合 | 编译产物 | 典型用途 |
| --- | --- | --- |
| 单角色（`groupSize: 1`，`ingress` 默认 `true`） | `<name>` `Deployment` | 常规单机推理服务，Pod 携带 `inference.scclabs.dev/serving=true` |
| 单角色多机（`groupSize >= 2`） | `<name>-lws` `LeaderWorkerSet` | 跨机分布式推理（支持可选 `worker` 块覆盖无头 Worker 启动命令；仅 Leader 携带 `serving=true` 与 `startupProbe`/`readinessProbe`） |
| 多角色 + 独立 Router（仅 `router` 设 `ingress: true`） | `<name>-prefill` + `<name>-decode[-lws]` + `<name>-router` | `sglang-router` / Mooncake 独立协调器 P/D 分离；Router 通过内部确定性 `<name>-<role>` Service 访问 P/D |
| 多角色 + `llm-d` 无 Router（`prefill` 与 `decode` 均设 `ingress: true` + `leaderOnly` Sidecar） | `<name>-prefill` + `<name>-decode[-lws]` | `llm-d` 官方原生 P/D 分离：EPP 通过 `podLabels` 区分 P/D 候选并将请求路由至 Decode Leader Pod 的原生 `routing-proxy` Sidecar |

- **标准六选一 `volumes[]` 与原生 Sidecar**：`volumes[]` 直接支持 `image`（K8s 原生 OCI `ImageVolume`）、`persistentVolumeClaim`、`secret`、`configMap`、`emptyDir`、`csi` 六种标准卷源与 `roles[]` 定向挂载，编译器自动按 `shmRatio`（默认 `0.5`）注入内存型 `/dev/shm`；`initContainers[]` 与 `sidecars[]` 强制最小非特权 `SecurityContext`，且支持 `roles[]` 与 `leaderOnly: true` 正交组合。
- **实时资源回读与外部 Webhook 协同**：启用 `omitDefaultResources: true` 时可省略默认 CPU/Memory 注入交由集群外部 Mutating Webhook 填充，控制器在 O(1) Informer 缓存中从落盘 `Deployment` / `LeaderWorkerSet` 容器模板回读真实 `resources`、`gpuType` 与 `resolvedTotalGPUs` 写入 `status`。

## GAIE / `llm-d`、KEDA 直通弹性与多版本网关路由

- **生产级 EPP 与多端口 DP**：`servingPorts`（默认 `[8000]`）同步写入主 Service 与 `InferencePool.spec.targetPorts[]`；`spec.epp` 支持多副本高可用（`replicas`）、`failureMode`（`FailOpen` / `FailClose`）、`priority`（`InferenceObjective`）以及挂载自定义 `EndpointPickerConfig` 的 `configMapRef` / `args` / `env`。默认按部署创建隔离的 `<name>-epp` `ServiceAccount`/`Role`/`RoleBinding`，亦可通过 `--epp-service-account`（`epp.serviceAccountName`）复用命名空间预置只读 `ServiceAccount` 以实现最小权限算子部署。当 Worker 因 KEDA `minReplicas: 0` 缩零时，EPP Deployment 保持常驻以支撑唤醒观测；仅在 `spec.suspend: true` 或 `ttlSecondsAfterReady` 到期时随工作负载一并缩容至 0。
- **1:1 快捷暴露与 1:N 原生 `HTTPRoute`**：单实例组配置 `spec.expose` 直接生成同命名空间 `ideploy-route-<name>` `HTTPRoute`（支持通过 `spec.expose.auth` 声明式下发 `auth.scclabs.dev/{mode,secret,strip-authorization}` 对接 `gateway-authz` 执行 OpenAI 兼容 API Key `Bearer` / `Basic` 认证，且仅只读校验同命名空间 `Opaque` + `auth.scclabs.dev/credentials=true` Secret，变更鉴权不触发工作负载 Pod 重启）；多实例组权重灰度与影子镜像直接使用上游标准 Gateway API `HTTPRoute` 绑定多个 `ipool-<name>`。
- **KEDA 原生 Trigger 直通与 HPA 缩容防抖**：`roles[].autoscaling` 自动绑定对应角色的 `Deployment` 或 `LeaderWorkerSet` 并退让 SSA `spec.replicas` 所有权；`triggers[]` 原生直通 KEDA（支持本地 IANA 时区 `cron` 与自动注入集群默认地址的 `prometheus`），并将 `scaleDownStabilizationSeconds` / `maxScaleDownPods` 编译至底层 HPA `behavior.scaleDown`。

## 性能与纵深零信任安全

- **单一 Validating Webhook 与低开销热路径**：淘汰 Mutating Defaulter Webhook，所有默认值由 OpenAPI Schema `+kubebuilder:default` 与纯函数编译器确定性提供；保留有界 `FingerprintCache`（带子对象外部漂移 `MarkDrift` 自愈）、裁剪版 Informer 缓存、原生 `FieldIndexer`（`metadata.labels.service` 与 `spec.nodeName`）及零反射 `LeaderWorkerSet.MarshalApplyJSON()`。
- **纵深零信任安全（`SecurityPolicy` 双端校验）**：
  - `AllowedKEDATriggerTypes`（默认仅放行 `prometheus`、`cron`、`cpu`、`memory`）结合 `DenyCustomPrometheusAddress`（默认拒绝租户覆盖 `prometheus` `serverAddress`）全路径阻断 KEDA SSRF；
  - `ProbeSpec` 显式剔除 `httpGet.host` 根治 kubelet 探针 SSRF；
  - `DenyTenantHostNetwork`（默认拒绝 `roles[].hostNetwork=true`，放行时自动配置 `ClusterFirstWithHostNet`）、`RequireNonRoot`、`RequireSecretMountLabel`、镜像前缀边界安全匹配、CSI Driver 白名单与保留标签前缀拦截在 Validating Webhook 与 Reconciler 双端一致执行。
