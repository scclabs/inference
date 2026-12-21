# inference

`inference` 是面向 Kubernetes 集群的纯粹云原生分布式大模型推理与训推协同编排 Operator（API 组 `inference.scclabs.dev/v1alpha1`）。它基于 Gateway API / `llm-d`（Gateway API Inference Extension）、`LeaderWorkerSet` 与 Volcano / scheduler-plugins `PodGroup` 编排异构推理工作负载，既可**零外部私有依赖独立部署**，也可作为类 veMLP 服务平台的零胶水内核或通过公开的 [`pkg/compiler`](pkg/compiler/)、[`pkg/spi`](pkg/spi/) 与 [`pkg/manager`](pkg/manager/) Go SDK 嵌入上层平台。

## 核心能力与 CRD

`inference` 由无 I/O 纯函数编译器 [`pkg/compiler`](pkg/compiler/)、公开插件 SPI [`pkg/spi`](pkg/spi/)、可嵌入管理器装配 [`pkg/manager`](pkg/manager/) 与 [`internal/controller`](internal/controller/) 组成（2 个核心控制器 + 1 个集群级只读硬件规格 CRD）：

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InferenceDeployment` | `ideploy` | Namespace | 版本化推理计算实例组：编译为 `Deployment` / `LeaderWorkerSet`（支持多机异构 P/D 分离）、Gang `PodGroup`、`Service`（含可选 `<name>-workers` Headless Service）、`InferencePool` + `InferenceObjective` + `EPP`、可选 1:1 `HTTPRoute`（`spec.expose`）、KEDA `ScaledObject`（含原生 `cron` Trigger）、`PDB` 与 `NetworkPolicy` |
| `InferenceRoute` | `iroute` | Namespace | 1:N 多实例组逻辑推理路由（支持 `modelNames` 多模型汇聚、影子镜像流量 `mirrors`、自定义匹配头/路径与 `routeAnnotations`），编译为 Gateway API `HTTPRoute`（权重灰度 + 抢占/故障零泄漏 `autoFailover` + `DuplicateSingleServiceExposure` 冲突告警） |
| `ClusterInferenceFlavor` | `cif` | Cluster | 内置集群级只读硬件/加速器/高速网络规格模板（支持 GPU/NPU/TPU/DRA 与 IB/Multus/EFA），由顶层或角色级 `flavorRef` 在内存中只读展开，严禁改写用户 `spec` |

关键特性：
- **可扩展引擎、异构多机 P/D 分离与零 I/O 算卡 SDK**：声明式 `EngineProfile` 注册表内置 `vllm`、`vllm-mp`、`sglang`、`triton`、`custom` 且允许宿主扩展并自省能力（`ListDescriptors`）；内部统一 `RolePlan` 支持 Prefill 与 Decode 选用异构 `flavorRef` 且按并行规模自动编译为多机 `LeaderWorkerSet`，同源导出零 I/O `CalculateResourceBill()` 供平台配额预检。
- **纯机制扩展与训推协同**：支持 `initContainers` / `sidecars`（按角色定向注入与最小安全基线）、`discovery.headlessService`（跨单机/MultiNode/Disaggregated 暴露真实 GPU Worker 端点）及 `networkPolicy.extraIngressRules`（向 `training` `TrainTask` 精细放行高速端口）。
- **独立运行与灵活模型源**：开箱支持 Kubernetes 原生 OCI `ImageVolume`（`modelSource.ociImage`）、直挂 `PVC`（含 `checkpointSubPath` 热切换）、中立契约 `storageUri` 与可插拔 `externalRef`；`ModelHub` 与 `Workspace InstanceType` 适配器默认关闭。
- **1:1 快捷暴露 + 1:N 多池编排**：单实例组可通过 `InferenceDeployment.spec.expose` 直出 `ideploy-route-<name>` `HTTPRoute`；跨池灰度、影子流量镜像（`RequestMirror`）与 `Preemptible → Guaranteed` 抢占零损切流交由独立 `InferenceRoute` 编排。
- **白盒状态流、韧性自愈与真实闲置停机**：输出 `Queued` 排队态、分角色 `status.roles` 进度与标准化 `Condition.Reason` 根因枚举；支持坏卡毫秒级摘流驱逐（`hardwareFaultHealing`）、KEDA 原生 `cron` 触发器及基于外部心跳注解 / Prometheus `ActivityProbe` 的真实 `idleStopSeconds` 停机。

## 快速开始

使用 Helm 安装 `inference`（要求 Kubernetes 1.28+）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace
```

如需启用准入 Webhook（需已安装 `cert-manager`）、默认 Gateway 与共享 EPP 模式：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set webhook.enabled=true \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system \
  --set epp.defaultMode=Shared --set epp.shared.enabled=true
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
| [`docs/architecture.md`](docs/architecture.md) | 控制器架构、RolePlan/SPI/EngineProfile 扩展机制、拓扑编译、Gang 调度与硬件自愈 |
| [`docs/crd.md`](docs/crd.md) | 3 个 CRD YAML 示例、关键 `status` 字段与跨命名空间策略 |
| [`docs/deployment.md`](docs/deployment.md) | 前置条件、Helm 安装与升级、Chart/Manager 参数与本地开发部署 |
| [`docs/operations.md`](docs/operations.md) | 观测命令与常见状态排查 |
| [`docs/development.md`](docs/development.md) | 目录结构、开发红线、本地校验命令与 CI/CD 发布 |
| [`docs/standalone-api-evolution.md`](docs/standalone-api-evolution.md) | 独立运行与纯机制化接口演进历史规范（WS-1 ~ WS-7） |
| [`docs/mlp-and-maas-foundation-plan.md`](docs/mlp-and-maas-foundation-plan.md) | 训推协同、MaaS 推理底座与类 veMLP 双态架构落地执行方案（M0 ~ M4） |

## 许可

Apache License 2.0，详见 [LICENSE](LICENSE)。
