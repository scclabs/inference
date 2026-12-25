# inference

`inference` 是面向 Kubernetes 集群的纯粹云原生分布式大模型推理与训推协同编排 Operator（API 组 `inference.scclabs.dev/v1alpha1`）。它基于 Gateway API / `llm-d`（Gateway API Inference Extension）、`LeaderWorkerSet` 与 Volcano / scheduler-plugins `PodGroup` 编排异构推理工作负载，**零外部私有平台依赖独立部署**，并对外提供无 I/O 纯函数编译器 [`pkg/compiler`](pkg/compiler/)、扩展 SPI [`pkg/spi`](pkg/spi/) 与可嵌入管理器装配 [`pkg/manager`](pkg/manager/) Go SDK 供上层平台自由组合扩展。

## 核心能力与 CRD

`inference` 由无 I/O 纯函数编译器 [`pkg/compiler`](pkg/compiler/)、公开插件 SPI [`pkg/spi`](pkg/spi/)、可嵌入管理器装配 [`pkg/manager`](pkg/manager/) 与 [`internal/controller`](internal/controller/) 组成（2 个核心控制器 + 1 个集群级只读硬件规格 CRD）：

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InferenceDeployment` | `ideploy` | Namespace | 版本化推理计算实例组：基于统一 `roles[]`（`Serving` / `Prefill` / `Decode` / `Router` / `Worker`）与原生 `ResourceList` 编译为 `Deployment` / 强类型 `LeaderWorkerSet`（支持异构多机 P/D 分离）、Gang `PodGroup`、`Service`（含端口直出 `ports[].expose` 与可选 `<name>-workers` Headless Service）、`InferencePool` + `InferenceObjective` + Dedicated `EPP`、可选 1:1 `HTTPRoute`（`spec.expose`）、KEDA `ScaledObject`（含跨午夜拆分原生 `cron` Trigger）、`PDB` 与工作负载/EPP 隔离 `NetworkPolicy` |
| `InferenceRoute` | `iroute` | Namespace | 1:N 多实例组逻辑推理路由（支持 `modelNames` 多模型汇聚、影子镜像流量 `mirrors`、自定义匹配头/路径与 `routeAnnotations`），编译为 Gateway API `HTTPRoute`（权重灰度 + 抢占/故障零泄漏 `autoFailover` + `DuplicateSingleServiceExposure` 冲突告警） |
| `ClusterInferenceFlavor` | `cif` | Cluster | 内置集群级只读硬件/加速器/高速网络规格模板（采用原生 Kubernetes `resources` map + DRA `resourceClaimTemplateName` + `rdmaMode` / `nodeSelector` / `tolerations`），由顶层或角色级 `flavorRef` 在内存中只读展开，严禁改写用户 `spec` |

关键特性：
- **统一 `roles[]` 拓扑与原生 `ResourceList`**：摒弃割裂的 `SingleNode / MultiNode / Disaggregated` 嵌套分支，以统一的 `spec.roles[]` 数组同时覆盖单机、多机分布式、异构 P/D 分离与自定义 Worker 角色；直接使用原生 Kubernetes `resources` map（`cpu`、`memory`、`nvidia.com/gpu`、`amd.com/gpu`、`rdma/hca` 等），天然兼容纯 CPU、异构加速卡及外部 Mutating Webhook 资源/GPU 注入与状态回读。
- **可扩展引擎、原生 Sidecar 与灵活命令模式**：声明式 `EngineProfile` 注册表内置 `vllm`、`vllm-mp`、`sglang`、`triton`、`custom` 且支持宿主扩展与自省（`ListDescriptors`）；角色与辅助容器均支持 `command` / `args` 与多行 `script`（`sh -c`）互斥执行；`sidecars[]` 编译为 Kubernetes 1.29+ 原生 Sidecar（`initContainers` + `restartPolicy: Always` + `readyCheck` 映射为 `startupProbe`）。
- **纯机制扩展与训推协同**：支持标准 K8s 子对象风格按角色定向挂载的 `volumes[]`（`persistentVolumeClaim` / `secret` / `configMap` / `emptyDir` / `csi`）、角色级 `podLabels` / `podAnnotations` 透传（含保留前缀护栏）、`roles[].ports[].expose` 按角色/Leader 直出服务与 `status.endpoints[]` 回报、`discovery.headlessService`（跨全拓扑暴露真实 GPU Worker 端点）以及 `networkPolicy.extraIngressRules`。
- **零外部私有耦合与可插拔 SPI**：核心仓库开箱支持 Kubernetes 原生 OCI `ImageVolume`（`modelSource.ociImage`）、直挂 `PVC`（含 `checkpointSubPath` 热切换）、中立契约 `storageUri` 与内置 `ClusterInferenceFlavor`；队列直接复用标准 `metadata.labels["kueue.x-k8s.io/queue-name"]`；外部模型目录或外部机型规格通过 `pkg/spi` 的 `ModelSourceResolver` / `FlavorResolver` 在下游 Go 宿主按需注入。
- **可观测状态与韧性自愈**：带外部漂移自愈的轻量 `FingerprintCache`（与心跳注解隔离）、基于原生 `controller-runtime` `FieldIndexer` 的 Pod/Node 诊断与坏卡映射、后台批量聚合 `PrometheusActivityProbe`、零反射强类型 `LeaderWorkerSet` 与 O(1) `ReferenceGrantIndex`；输出 `startingStep` 启动细分阶段、`workerSummary` 全量 Pod 计数、分角色实时资源/GPU 回读（`status.roles[]` & `resolvedTotalGPUs`）、`status.endpoints[]` 与坏卡秒级摘流驱逐（发射标准 `SuspectedNodeFault` Warning Event）。

## 快速开始

使用 Helm 安装 `inference`（支持 Kubernetes 1.29+；1.30+ 默认原生 `PreStop.Sleep`，在含旧版 Pod Webhook 的集群可设 `features.preStopMode=exec`；`modelSource.ociImage` 需 kubelet 支持 `ImageVolume`）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace
```

如需使用生产推荐配置或外部 Mutating Webhook 模式，可直接复用内置 Profile（详见 [`charts/inference/`](charts/inference/)）：

```bash
# 生产加固配置（2 副本 HA + LeaderElection + PDB + Webhook Fail-Closed + RequireNonRoot + HTTPS 指标）
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  -f charts/inference/values-production.yaml \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system

# 外部机型/GPU 注入 Webhook 模式（省略默认 CPU/Memory，由 Webhook 注入并回读 status）
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  -f charts/inference/values-external-webhook.yaml
```

验证安装并创建推理实例组样例（详见 [`config/samples/`](config/samples/)）：

```bash
kubectl -n inference-system get deploy,pod
kubectl get crd | grep inference.scclabs.dev
kubectl apply -f config/samples/inference_v1alpha1_clusterinferenceflavor.yaml
kubectl apply -f config/samples/inference_v1alpha1_inferencedeployment_oci_flavor.yaml
kubectl get cif,ideploy,iroute -A
```

本地校验：

```bash
make manifests generate fmt vet && make check-consistency && make test-race && make fuzz && make lint && make helm-lint
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [`docs/quickstart.md`](docs/quickstart.md) | 从安装到单文件直出网关与多池路由的快速入门 |
| [`docs/architecture.md`](docs/architecture.md) | 控制器架构、统一 `roles[]` / SPI / EngineProfile 扩展机制、高性能索引与安全模型 |
| [`docs/crd.md`](docs/crd.md) | 3 个 CRD YAML 示例、关键 `status` 字段与跨命名空间策略 |
| [`docs/deployment.md`](docs/deployment.md) | 前置条件、Helm 安装与升级、Profile 预设、最小权限 RBAC、Chart/Manager 参数 |
| [`docs/operations.md`](docs/operations.md) | 观测命令、Prometheus 指标与常见状态排查 |
| [`docs/development.md`](docs/development.md) | 目录结构、开发红线、本地校验命令与 CI/CD 发布 |
| [`docs/crd-alignment-plan.md`](docs/crd-alignment-plan.md) | CRD 风格对齐实施方案（统一 `roles[]`、原生资源、标准卷与状态回读） |
| [`docs/implementation-plan.md`](docs/implementation-plan.md) | 项目演进、极简重构、性能优化与安全审计实施方案 |
| [`docs/archive/`](docs/archive/) | 历史演进规划归档（WS-1~WS-7、M0~M4） |

## 许可

Apache License 2.0，详见 [LICENSE](LICENSE)。
