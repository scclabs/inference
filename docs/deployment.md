# 部署与配置

## 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.29+（原生 Sidecar `initContainers[].restartPolicy=Always` 需 1.29+；1.30+ 默认原生 `Lifecycle.Sleep`，在含旧版 Pod Mutating Webhook 的集群可设 `features.preStopMode=exec`；`modelSource.ociImage` 需 kubelet 支持 `ImageVolume` / 1.33+） | — |
| Gateway API | 可选，`gateway.networking.k8s.io/v1`（`HTTPRoute`） | `InferenceRoute` 与 `spec.expose` 跳过 `HTTPRoute` 应用（`GatewayAPIAbsent`） |
| Gateway API Inference Extension | 可选，`inference.networking.k8s.io/v1`（`InferencePool`） | `InferenceDeployment` 上报 `InferencePoolReady=False / InferencePoolCRDAbsent` 并通过主 Service 直连 |
| Volcano / scheduler-plugins | 可选，`PodGroup` CRD | 启用 `gangScheduling` 时上报 `GangSchedulingReady=False / GangCRDAbsent` 并回退默认调度器 |
| LeaderWorkerSet | 可选，`leaderworkerset.x-k8s.io/v1` | `MultiNode` 角色无法创建 `LWS` |
| KEDA | 可选，`keda.sh/v1alpha1`（`ScaledObject`） | 启用 `autoscaling` 时上报 `AutoscalingReady=False / KEDACRDAbsent`（不回退 CPU HPA） |
| cert-manager | 可选，`webhook.enabled=true` 时需要 | 签发准入 Webhook TLS 证书并自动注入 Validating/Mutating CA |

> **外部模型目录与机型系统集成**：主仓已彻底剥离私有平台适配器。若需对接外部模型注册中心或外部集群规格 CRD，可在下游 Go 宿主中组合 [`pkg/spi`](../pkg/spi/) 与 [`pkg/manager`](../pkg/manager/) 注入自定义 `ModelSourceResolver` / `FlavorResolver`；若集群通过外部 Pod Mutating Webhook 按 `podLabels` / `podAnnotations` 注入 GPU 与节点调度规则，可直接启用 `values-external-webhook.yaml`（`features.omitDefaultResources=true`）。

## Helm 安装与升级

标准独立集群开箱安装（零外部私有 CRD 依赖）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system
```

使用内置 Helm Profile 预设：

```bash
# 生产加固配置（Webhook Fail-Closed + Dedicated EPP + RequireNonRoot + Prometheus 闲置探测）
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  -f charts/inference/values-production.yaml \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system

# 外部 Mutating Webhook 协同配置（省略默认 CPU/Memory/SHM 注入，由外部 Webhook 接管并回读 status）
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  -f charts/inference/values-external-webhook.yaml
```

最小权限命名空间作用域部署（仅对指定命名空间创建 `Role` + `RoleBinding`，`ClusterRole` 仅保留集群级只读权限）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set 'watchNamespaces={ai-team-a,ai-team-b}'
```

超大规模多片部署（`StatefulSet` 自动按 Pod 序号分配分片 + 准入分片标签过滤 + 默认低基数指标）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set webhook.enabled=true \
  --set sharding.totalShards=8 --set sharding.useStatefulSet=true \
  --set sharding.enableShardLabelFilter=true \
  --set epp.defaultMode=Disabled
```

> 当 `sharding.enableShardLabelFilter=true` 且 `sharding.totalShards > 1` 时，Chart 自动将 `MutatingWebhookConfiguration` 的 `failurePolicy` 切换为 `Fail`，确保新建 `InferenceDeployment` 与 `InferenceRoute` 均正确写入 `inference.scclabs.dev/shard` 标签。

## Chart 与 Manager 核心参数

[`charts/inference/values.yaml`](../charts/inference/values.yaml) 与 [`cmd/config.go`](../cmd/config.go)（亦支持 `--config <yaml-path>` 结构化配置，显式 CLI 参数优先覆盖配置文件）核心参数：

| Chart 参数 | Manager CLI 参数 | 默认 | 说明 |
| --- | --- | --- | --- |
| `webhook.enabled` / `timeoutSeconds` | `--enable-webhooks` | `false` / `10` | 启用 `InferenceDeployment` 与 `InferenceRoute` 准入 Webhook（自动使用 `RollingUpdate` `maxUnavailable=0` 且默认禁用 HTTP/2） |
| `concurrency.maxConcurrentReconciles` | `--max-concurrent-reconciles` | `8` | 单控制器最大并发调谐协程数 |
| `kubeAPI.qps` / `kubeAPI.burst` | `--kube-api-qps` / `--kube-api-burst` | `100` / `200` | Kubernetes API Server 客户端速率限制 |
| `epp.defaultMode` | `--default-epp-mode` | `Dedicated` | `Dedicated` 或 `Disabled`；设为 `Disabled`（或禁用 Gateway 集成）时自动移除 `roles`/`rolebindings`/`serviceaccounts` RBAC |
| `gateway.default{Name,Namespace,SectionName}` | `--default-gateway-{name,namespace,section-name}` | `""` | `spec.expose` 与 `InferenceRoute` 省略 `gatewayRef` 时的默认 Gateway；两者皆空时上报 `GatewayRefRequired` |
| `gateway.defaultModelHeader` | `--default-model-header` | `X-Gateway-Model-Name` | `HTTPRoute` 匹配逻辑模型名的默认 HTTP Header（设为 `"-"` 禁用） |
| `sharding.totalShards` / `useStatefulSet` / `enableShardLabelFilter` | `--shard-id=-1` / `--total-shards` / `--enable-shard-label-filter` | `1` / `true` / `false` | 大于 1 时自动部署 `StatefulSet` 按 `POD_NAME` 序号全链路分片，Leader Election ID 自动隔离为 `inference.scclabs.dev-shard-<id>` |
| `watchNamespaces` | `--watch-namespaces` | `[]` | 非空时创建每命名空间 `Role` + `RoleBinding`，`ClusterRole` 仅保留集群级只读权限 |
| `integrations.{gang,lws,gateway,keda}.enabled` | `--enable-{gang,lws,gateway,keda}-integration` | `true` | 同时控制 Helm RBAC 与 Manager 运行时集成开关 |
| `features.preStopMode` | `--prestop-handler-mode` | `sleep` | `sleep`（原生 `Lifecycle.Sleep`，支持 Distroless）或 `exec`（`/bin/sh -c "sleep N"`，兼容会裁剪 `SleepAction` 的旧版 Pod Webhook） |
| `features.omitDefaultResources` | `--omit-default-resources` | `false` | 设为 `true` 时不自动注入默认 CPU/Memory/SHM，适用于外部 Mutating Webhook 注入机型与 GPU 资源的场景 |
| `features.defaultWorkerCPU` / `defaultWorkerMemory` / `defaultShmSize` | `--default-worker-cpu` / `--default-worker-memory` / `--default-shm-size` | `""`（回退 `4`/`16Gi`/`8Gi`） | 自定义未指定资源与 Flavor 时的默认单 Worker CPU、内存与 `/dev/shm` 大小 |
| `features.hardwareFaultHealing.enabled` | `--enable-hardware-fault-healing` | `true` | 控制 Node 健康 Watch 与 Pod 摘流/驱逐权限（触发时发射标准 `SuspectedNodeFault` Warning Event） |
| `features.activityProbe.prometheusEnabled` | `--enable-prometheus-activity-probe` | `false` | 启动后台批量聚合 `PrometheusActivityProbe` 驱动 `idleStopSeconds`（默认仅读心跳注解） |
| `defaultRDMAMode` / `defaultStorageInitializerImage` | `--default-rdma-mode` / `--default-storage-initializer-image` | `IB` / `""` | 默认安全 RDMA 模式；使用 `storageUri` 时需在 CR 中指定 `fetcherImage` 或配置此默认镜像 |
| `spotTolerationKey` / `tenantLabelKey` | `--spot-toleration-key` / `--tenant-label-key` | `cloud.kubernetes.io/spot` / `""` | 中立 Spot 污点键与可选租户盐标签键（空时默认使用 Namespace） |
| `metrics.perDeploymentMetrics` | `--enable-per-deployment-metrics` | `false` | 默认仅输出低基数聚合指标 `inference_deployments_by_phase`；按需开启单实例明细指标 |
| `monitoring.serviceMonitor.tlsConfig` | — | `insecureSkipVerify: false` | 安全指标抓取时的 CA 文件、ServerName 与证书校验策略 |
| `security.requireNonRoot` | `--require-non-root` | `false` | 强制所有推理工作负载容器以非 root 用户运行（禁止 `runAsUser: 0` 或 `runAsNonRoot: false`） |
| `security.allowCustomPrometheusAddress` / `allowCustomMetricQueries` | `--allow-custom-prometheus-address` / `--allow-custom-metric-queries` | `false` / `false` | 多租户默认 fail-closed，禁止租户任意覆盖 Prometheus 地址或自定义 PromQL |
| `security.allowed{Engine,Fetcher,EPP,Sidecar}ImagePrefixes` | `--allowed-*-image-prefixes` | `[]` | 在 Webhook 与 Reconciler **双端强制**的路径边界安全镜像前缀白名单 |
| `security.allowedPrometheusHosts` / `allowedCSIDrivers` / `requireSecretMountLabel` | `--allowed-prometheus-hosts` / `--allowed-csi-drivers` / `--require-secret-mount-label` | 空 / `false` | Prometheus 主机、CSI 驱动白名单与 Secret `inference.scclabs.dev/allow-mount=true` 授权策略 |
| `propagateLabelPrefixes` / `propagateAnnotationPrefixes` | `--propagate-label-prefixes` / `--propagate-annotation-prefixes` | `kueue.x-k8s.io/` | 透传至工作负载 Pod 的标签/注解前缀 |
