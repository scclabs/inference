# infersvc

`infersvc` 是面向 Kubernetes 集群的纯粹云原生分布式大模型推理编排 Operator（API 组 `infer.scclabs.dev/v1alpha2`）。它基于 Gateway API / `llm-d`（Gateway API Inference Extension）、`LeaderWorkerSet` 与 Volcano / scheduler-plugins `PodGroup` 编排异构推理工作负载，既可**零外部私有依赖独立部署**，也可通过公开的 [`pkg/spi`](pkg/spi/) 与 [`pkg/manager`](pkg/manager/) Go SDK 嵌入上层平台。

## 核心能力与 CRD

`infersvc` 由无 I/O 纯函数编译器 [`pkg/inferpack`](pkg/inferpack/)、公开插件 SPI [`pkg/spi`](pkg/spi/)、可嵌入管理器装配 [`pkg/manager`](pkg/manager/) 与 [`internal/controller`](internal/controller/) 组成（2 个核心控制器 + 1 个集群级只读硬件规格 CRD）：

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InferenceService` | `isvc` | Namespace | 推理模型池：编译为 `Deployment` / `LeaderWorkerSet`、Gang `PodGroup`、`Service`（含可选 `<name>-workers` Headless Service）、`InferencePool` + `InferenceObjective` + `EPP`、可选 1:1 `HTTPRoute`（`spec.expose`）、KEDA `ScaledObject`（含原生 `cron` Trigger）、`PDB` 与 `NetworkPolicy` |
| `ModelRoute` | `mroute` | Namespace | 1:N 多池逻辑模型路由（支持 `modelNames` 多模型汇聚、自定义匹配头/路径与 `routeAnnotations`），编译为 Gateway API `HTTPRoute`（权重灰度 + Spot/故障零泄漏 `autoFailover` + `DuplicateSingleServiceExposure` 冲突告警） |
| `ClusterInferenceFlavor` | `cif` | Cluster | 内置集群级只读硬件/加速器/高速网络规格模板（支持 GPU/NPU/TPU/DRA 与 IB/Multus/EFA），由 `spec.flavorRef` 在内存中只读展开，严禁改写用户 `spec` |

关键特性：
- **可扩展引擎与异构硬件无关**：声明式 `EngineProfile` 注册表内置 `vllm`、`vllm-mp`、`sglang`、`triton`、`custom` 且允许宿主按需扩展；`AcceleratorSpec`（含 Kubernetes DRA `resourceClaimTemplateName`）与 `NetworkDeviceSpec`（含 `envOverrides`）全面解耦 NVIDIA/NCCL 硬编码。
- **纯机制扩展与训推协同**：支持 `initContainers` / `sidecars`（按角色定向注入、默认最小安全基线与镜像前缀白名单）、`discovery.headlessService`（跨单机/MultiNode/Disaggregated 暴露真实 GPU Worker 端点）及 `networkPolicy.extraIngressRules`（向 RL 训练或同步对端精细放行高速端口）。
- **独立运行与灵活模型源**：开箱支持 Kubernetes 原生 OCI `ImageVolume`（`modelSource.ociImage`，免 InitContainer 拷贝）、直挂 `PVC`（`modelSource.pvc`，含 `checkpointSubPath` 热切换）、中立契约 `storageUri`（`STORAGE_URI`/`MOUNT_PATH`/`CREDENTIALS_DIR`）与可插拔 `externalRef`；`ModelHub` 与 `Workspace InstanceType` 适配器默认关闭。
- **1:1 快捷暴露 + 1:N 多池编排**：单池服务可直接通过 `InferenceService.spec.expose` 输出 `isvc-route-<name>` `HTTPRoute`；跨池灰度与 Spot→Guaranteed `autoFailover` 交由独立 `ModelRoute` 编排；默认对齐 `X-Gateway-Model-Name` 且移除私有网关名硬编码（缺失时上报 `GatewayRefRequired`）。
- **大规模调度、韧性自愈与真实闲置停机**：支持 Volcano / scheduler-plugins `PodGroup`、坏卡自动摘流驱逐（`hardwareFaultHealing`）、结构化根因诊断、KEDA 原生 `cron` 触发器（时间无关幂等编译），以及基于外部心跳注解 / Prometheus `ActivityProbe` 的真实 `idleStopSeconds` 停机。

## 快速开始

使用 Helm 安装 `infersvc`（要求 Kubernetes 1.28+）：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace
```

如需启用准入 Webhook（需已安装 `cert-manager`）、默认 Gateway 与共享 EPP 模式：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace \
  --set webhook.enabled=true \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system \
  --set epp.defaultMode=Shared --set epp.shared.enabled=true
```

验证安装并创建推理服务样例（详见 [`config/samples/`](config/samples/)）：

```bash
kubectl -n infersvc-system get deploy,pod
kubectl get crd | grep infer.scclabs.dev
kubectl apply -f config/samples/infer_v1alpha2_clusterinferenceflavor.yaml
kubectl apply -f config/samples/infer_v1alpha2_inferenceservice_oci_flavor.yaml
kubectl get cif,isvc,mroute -A
```

本地校验：

```bash
make manifests generate fmt vet && make check-consistency && make test-race && make fuzz && make lint && make helm-lint
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [`docs/quickstart.md`](docs/quickstart.md) | 从安装到单文件直出网关与多池路由的快速入门 |
| [`docs/architecture.md`](docs/architecture.md) | 控制器架构、SPI/EngineProfile 扩展机制、拓扑编译、Gang 调度与硬件自愈 |
| [`docs/crd.md`](docs/crd.md) | 3 个 CRD YAML 示例、关键 `status` 字段与跨命名空间策略 |
| [`docs/deployment.md`](docs/deployment.md) | 前置条件、Helm 安装与升级、Chart/Manager 参数与本地开发部署 |
| [`docs/operations.md`](docs/operations.md) | 观测命令与常见状态排查 |
| [`docs/development.md`](docs/development.md) | 目录结构、开发红线、本地校验命令与 CI/CD 发布 |
| [`docs/standalone-api-evolution.md`](docs/standalone-api-evolution.md) | 独立运行与纯机制化接口演进实施规范 |

## 许可

Apache License 2.0，详见 [LICENSE](LICENSE)。
