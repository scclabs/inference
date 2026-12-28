# inference

`inference` 是面向 Kubernetes 集群的纯粹云原生分布式大模型推理与训推协同编排 Operator（API 组 `inference.scclabs.dev/v1alpha1`）。它以**单一核心 CRD `InferenceDeployment`（简称 `ideploy`）** 为声明式契约，底层 100% 编译至上游标准原语——`Deployment`、`LeaderWorkerSet`、Volcano / scheduler-plugins `PodGroup`、Gateway API / `llm-d`（GAIE `InferencePool` / `InferenceObjective` / EPP / `HTTPRoute`）与 KEDA `ScaledObject`，**零黑盒参数推导、零外部私有平台依赖**，并对外提供无 I/O 纯函数编译器 [`pkg/compiler`](pkg/compiler/) 与可嵌入管理器装配 [`pkg/manager`](pkg/manager/) Go SDK。

## 核心能力与单一 CRD 设计

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InferenceDeployment` | `ideploy` | Namespace | 多角色推理部署单元：基于零黑盒 `roles[]`（显式 `groupSize` + `ingress` + 原生 `ResourceList`）与原生六选一 `volumes[]`（含 OCI `ImageVolume`），编译为 `Deployment` / 强类型 `LeaderWorkerSet`（支持异构多机 P/D 分离与 Worker 异构命令）、Gang `PodGroup`、严格端口隔离 `Service`（含内部角色 Service、`ports[].expose` 与可选 `<name>-workers` Headless Service）、多副本高可用 `EPP` + `InferencePool`（支持单 Pod 多端口 `targetPorts[]` 与 `EndpointPickerConfig` 挂载）、可选 1:1 `HTTPRoute`（`spec.expose`）、KEDA `ScaledObject`（直通原生 `triggers[]` + HPA 缩容防抖）与 `PDB`。跨池金丝雀灰度与流量镜像直接使用上游标准 Gateway API `HTTPRoute`。 |

关键特性：
- **极简正交 `roles[]`（零 `TP/PP` 猜谜、零 `kind` 枚举）**：`groupSize: 1`（默认）确定性编译为 `Deployment`，`groupSize >= 2` 编译为 `LeaderWorkerSet`（可选 `worker` 块覆盖无头 Worker 启动命令，且仅在 Leader 挂载流量探针）；通过 `ingress: true` 正交标记接流角色，同时原生支持**独立 Router 型 P/D 分离**与 **`llm-d` 官方无 Router 型 P/D 分离**（EPP + `leaderOnly` Routing Sidecar）。
- **100% 贴合 Kubernetes 原生存储、算力与探针**：模型与缓存统一由 `spec.volumes[]`（`image` / `persistentVolumeClaim` / `secret` / `configMap` / `emptyDir` / `csi` 六选一 + `roles[]` 定向挂载）承载；算力使用原生 `resources` map（对称渲染 `Requests == Limits`，兼容外部 Mutating Webhook 注入与 `status` 实时资源/GPU 回读）；`sidecars[]` 编译为 K8s 1.29+ 原生 Sidecar（支持 `roles[]` + `leaderOnly` 正交组合）；`ProbeSpec` 显式剔除 `httpGet.host` 根治 kubelet 探针 SSRF。
- **生产级 GAIE / `llm-d` 与 KEDA 直通弹性**：`servingPorts` 支持单 Pod 多 DP 端口独立打分；`epp` 支持高可用多副本、`FailOpen`/`FailClose`、`ConfigMap` 插件配置挂载及 Worker 缩零期间常驻；`roles[].autoscaling` 直通 KEDA 原生 `triggers[]`（原生支持本地 IANA 时区 `cron` 与默认集群 Prometheus 安全注入）并编译 HPA `scaleDown` 防抖窗口。
- **多机整组硬件故障自愈与单一 Validating Webhook**：Node Informer + 原生 `FieldIndexer` 驱动 GPU/RDMA 故障秒级摘流与驱逐（LWS 任一 Worker 节点坏卡时按 `group-index` 同步摘除同组 Leader 接流标签，并发射标准 `SuspectedNodeFault` Warning Event）；全仓仅维护单一 Fail-Closed `ValidatingWebhookConfiguration`（无 Mutating Webhook 漂移）。

## 快速开始

使用 Helm 安装 `inference`（支持 Kubernetes 1.29+；`volumes[].image` 需 kubelet 支持 `ImageVolume`）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace
```

生产加固配置或外部 Mutating Webhook 模式可直接叠加内置 Profile（详见 [`charts/inference/`](charts/inference/)）：

```bash
# 生产加固配置（2 副本 HA + LeaderElection + PDB + Fail-Closed Validating Webhook + RequireNonRoot + HTTPS 指标）
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  -f charts/inference/values-production.yaml \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system

# 外部机型/GPU 注入 Webhook 模式（省略默认 CPU/Memory，由外部 Webhook 注入并实时回读 status）
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  -f charts/inference/values-external-webhook.yaml
```

验证安装并创建推理实例组样例（详见 [`config/samples/`](config/samples/)）：

```bash
kubectl -n inference-system get deploy,pod
kubectl get crd inferencedeployments.inference.scclabs.dev
kubectl apply -f config/samples/inference_v1alpha1_inferencedeployment.yaml
kubectl get ideploy -A
```

本地校验：

```bash
make manifests generate fmt vet && make check-consistency && make test-race && make fuzz && make test-e2e && make lint && make helm-lint
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [`docs/quickstart.md`](docs/quickstart.md) | 从安装到单文件直出网关与原生 `HTTPRoute` 多池灰度的快速入门 |
| [`docs/architecture.md`](docs/architecture.md) | 单一控制器架构、正交 `roles[]` / GAIE / KEDA 编译管线、高性能索引与零信任安全模型 |
| [`docs/crd.md`](docs/crd.md) | `InferenceDeployment` 完整 YAML 示例、状态回读字段与原生 `HTTPRoute` 灰度示例 |
| [`docs/deployment.md`](docs/deployment.md) | 前置条件、Helm 安装与升级、Profile 预设、最小权限 RBAC、Chart/Manager 参数 |
| [`docs/operations.md`](docs/operations.md) | 观测命令、Prometheus 指标与常见状态排查 |
| [`docs/development.md`](docs/development.md) | 目录结构、开发红线、本地校验命令与 CI/CD 发布 |
| [`docs/api-simplification-plan.md`](docs/api-simplification-plan.md) | `v0.9.0` 单一 CRD 极简重构与生产增强实施方案 |
| [`docs/gateway-authz-integration-plan.md`](docs/gateway-authz-integration-plan.md) | `inference` × `gateway-authz` OpenAI API Key 认证与访问控制落地方案 |

## 许可

Apache License 2.0，详见 [LICENSE](LICENSE)。
