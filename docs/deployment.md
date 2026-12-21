# 部署与配置

## 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.28+（使用 `modelSource.ociImage` 原生卷需 kubelet 支持 `ImageVolume`） | — |
| Gateway API | 可选，`gateway.networking.k8s.io/v1`（`HTTPRoute`） | `InferenceRoute` 与 `spec.expose` 跳过 `HTTPRoute` 应用（`GatewayAPIAbsent`） |
| Gateway API Inference Extension | 可选，`inference.networking.k8s.io/v1`（`InferencePool`） | `InferenceDeployment` 上报 `InferencePoolReady=False / InferencePoolCRDAbsent` 并通过主 Service 直连 |
| Volcano / scheduler-plugins | 可选，`PodGroup` CRD | 启用 `gangScheduling` 时上报 `GangSchedulingReady=False / GangCRDAbsent` 并回退默认调度器 |
| LeaderWorkerSet | 可选，`leaderworkerset.x-k8s.io/v1` | `MultiNode` 拓扑无法创建 `LWS` |
| KEDA | 可选，`keda.sh/v1alpha1`（`ScaledObject`） | 启用 `spec.autoscaling` 时上报 `AutoscalingReady=False / KEDACRDAbsent`（不回退 CPU HPA） |
| ModelHub / Workspace | 可选，**默认关闭**（需通过 `integrations.{modelhub,workspace}.enabled=true` 按需开启） | 纯原生集群可直接使用内置 `ClusterInferenceFlavor` + `modelSource.{ociImage,pvc,storageUri}` |
| cert-manager | 可选，`webhook.enabled=true` 时需要 | 签发准入 Webhook TLS 证书 |

## Helm 安装与升级

标准独立集群开箱安装（零外部私有 CRD 依赖）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system
```

生产推荐（启用全量准入 Webhook、RollingUpdate 无中断升级、共享 EPP 与 Prometheus 闲置探测）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set webhook.enabled=true \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system \
  --set epp.defaultMode=Shared --set epp.shared.enabled=true \
  --set features.activityProbe.prometheusEnabled=true
```

超大规模多片部署（`StatefulSet` 自动按 Pod 序号分配分片 + 低基数指标）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set sharding.totalShards=8 --set sharding.useStatefulSet=true \
  --set metrics.perDeploymentMetrics=false \
  --set epp.defaultMode=Disabled
```

## Chart 与 Manager 核心参数

[`charts/inference/values.yaml`](../charts/inference/values.yaml) 与 [`cmd/main.go`](../cmd/main.go) 核心参数：

| Chart 参数 | Manager CLI 参数 | 默认 | 说明 |
| --- | --- | --- | --- |
| `webhook.enabled` | `--enable-webhooks` | `false` | 启用 `InferenceDeployment` 与 `InferenceRoute` 准入 Webhook（生产启用后自动使用 `RollingUpdate` `maxUnavailable=0`） |
| `epp.defaultMode` | `--default-epp-mode` | `Dedicated` | `Dedicated`、`Shared` 或 `Disabled`；非 `Dedicated` 时自动移除全集群 `roles`/`rolebindings`/`serviceaccounts` RBAC |
| `gateway.default{Name,Namespace,SectionName}` | `--default-gateway-{name,namespace,section-name}` | `""` | `spec.expose` 与 `InferenceRoute` 省略 `gatewayRef` 时的默认 Gateway；两者皆空时上报 `GatewayRefRequired` |
| `gateway.defaultModelHeader` | `--default-model-header` | `X-Gateway-Model-Name` | `HTTPRoute` 匹配逻辑模型名的默认 HTTP Header（设为 `"-"` 禁用） |
| `sharding.totalShards` / `useStatefulSet` | `--shard-id=-1` / `--total-shards` | `1` / `true` | 大于 1 时自动部署 `StatefulSet` 按 `POD_NAME` 序号全链路分片 |
| `watchNamespaces` | `--watch-namespaces` | `[]` | 可选命名空间白名单限制缓存范围 |
| `integrations.modelhub.enabled` | `--enable-modelhub-adapter` | `false` | 是否启用可选 `ModelHub` 适配器与对应 RBAC |
| `integrations.workspace.enabled` | `--enable-workspace-adapter` | `false` | 是否启用可选 `Workspace` `InstanceType` 适配器与对应 RBAC |
| `integrations.{gang,lws,gateway,keda}.enabled` | `--enable-{gang,lws,gateway,keda}-integration` | `true` | 同时控制 Helm RBAC 与 Manager 运行时集成开关 |
| `features.hardwareFaultHealing.enabled` | `--enable-hardware-fault-healing` | `true` | 控制 Node 健康 Watch 与 Pod 摘流/驱逐权限 |
| `features.activityProbe.prometheusEnabled` | `--enable-prometheus-activity-probe` | `false` | 基于 Prometheus 流量指标驱动 `idleStopSeconds`（默认仅读心跳注解） |
| `defaultRDMAMode` / `defaultStorageInitializerImage` | `--default-rdma-mode` / `--default-storage-initializer-image` | `IB` / 内置默认 | 默认安全 RDMA 模式与 `storageUri` 拉取器镜像 |
| `spotTolerationKey` / `tenantLabelKey` | `--spot-toleration-key` / `--tenant-label-key` | `cloud.kubernetes.io/spot` / `""` | 中立 Spot 污点键与可选租户盐标签键（空时默认使用 Namespace） |
| `security.allowed*` / `requireSecretMountLabel` | `--allowed-*-prefixes` / `--allowed-csi-drivers` / `--require-secret-mount-label` | 空 / `false` | 在 Webhook 与 Reconciler **双端强制**的镜像（Fetcher/EPP/Sidecar）、Prometheus、CSI 白名单与 Secret 挂载授权策略 |
| `propagateLabelPrefixes` / `propagateAnnotationPrefixes` | `--propagate-label-prefixes` / `--propagate-annotation-prefixes` | `kueue.x-k8s.io/` | 透传至工作负载 Pod 的标签/注解前缀 |
