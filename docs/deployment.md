# 部署与配置

## 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.28+ | — |
| Gateway API | 可选，`gateway.networking.k8s.io/v1`（`HTTPRoute`） | `ModelRoute` 跳过 `HTTPRoute` 应用（`GatewayAPIAbsent`） |
| Gateway API Inference Extension | 可选，`inference.networking.k8s.io/v1`（`InferencePool`） | `InferenceService` 上报 `InferencePoolReady=False / InferencePoolCRDAbsent` 并通过主 Service 直连 |
| Volcano / scheduler-plugins | 可选，`PodGroup` CRD | 启用 `gangScheduling` 时上报 `GangSchedulingReady=False / GangCRDAbsent` 并回退默认调度器 |
| LeaderWorkerSet | 可选，`leaderworkerset.x-k8s.io/v1` | `MultiNode` 拓扑无法创建 `LWS` |
| KEDA | 可选，`keda.sh/v1alpha1`（`ScaledObject`） | 启用 `spec.autoscaling` 时上报 `AutoscalingReady=False / KEDACRDAbsent`（不回退 CPU HPA） |
| ModelHub / Workspace | 可选，**默认关闭**（需通过 `integrations.{modelhub,workspace}.enabled=true` 按需开启） | 裸 Kubernetes 集群零私有 CRD / 零私有 RBAC 独立运行 |
| cert-manager | 可选，`webhook.enabled=true` 时需要 | 签发准入 Webhook TLS 证书 |

## Helm 安装与升级

标准独立集群开箱安装（零外部私有 CRD 依赖）：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace
```

生产推荐（启用全量准入 Webhook、RollingUpdate 无中断升级、共享 EPP 与 Workspace InstanceType 集成）：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace \
  --set webhook.enabled=true \
  --set epp.defaultMode=Shared --set epp.shared.enabled=true \
  --set integrations.workspace.enabled=true
```

超大规模多片部署（`StatefulSet` 自动按 Pod 序号分配分片 + 低基数指标）：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace \
  --set sharding.totalShards=8 --set sharding.useStatefulSet=true \
  --set metrics.perServiceMetrics=false \
  --set epp.defaultMode=Disabled
```

## Chart 与 Manager 核心参数

[`charts/infersvc/values.yaml`](../charts/infersvc/values.yaml) 与 [`cmd/main.go`](../cmd/main.go) 核心参数：

| Chart 参数 | Manager CLI 参数 | 默认 | 说明 |
| --- | --- | --- | --- |
| `webhook.enabled` | `--enable-webhooks` | `false` | 启用全部 4 个 CRD 的准入 Webhook（生产启用后自动使用 `RollingUpdate` `maxUnavailable=0`） |
| `epp.defaultMode` | `--default-epp-mode` | `Dedicated` | `Dedicated`、`Shared` 或 `Disabled`；非 `Dedicated` 时自动移除全集群 `roles`/`rolebindings`/`serviceaccounts` RBAC |
| `sharding.totalShards` / `useStatefulSet` | `--shard-id=-1` / `--total-shards` | `1` / `true` | 大于 1 时自动部署 `StatefulSet` 按 `POD_NAME` 序号全链路分片（4 个控制器均生效） |
| `watchNamespaces` | `--watch-namespaces` | `[]` | 可选命名空间白名单限制缓存范围 |
| `integrations.modelhub.enabled` | `--enable-modelhub-adapter` | `false` | 是否启用 `ModelHub` 适配器与对应 RBAC（同时作用于 `InferenceService` 与 `LoRABinding`） |
| `integrations.workspace.enabled` | `--enable-workspace-adapter` | `false` | 是否启用 `Workspace` `InstanceType` 适配器与对应 RBAC |
| `integrations.{gang,lws,gateway,keda}.enabled` | `--enable-{gang,lws,gateway,keda}-integration` | `true` | 同时控制 Helm RBAC 与 Manager 运行时集成开关 |
| `features.hardwareFaultHealing.enabled` | `--enable-hardware-fault-healing` | `true` | 控制 Node 健康 Watch 与 Pod 摘流/驱逐权限 |
| `defaultRDMAMode` | `--default-rdma-mode` | `IB` | 未显式声明 `rdmaMode` 时的默认模式（安全默认 `IB`，避免普通租户误获 `hostNetwork`） |
| `security.allowTenantHostNetwork` | `--allow-tenant-host-network` | `false` | 是否允许未通过 `instanceTypeRef` 的租户直接声明 `rdmaMode=HostNetwork` |
| `security.allowed*` / `requireSecretMountLabel` | `--allowed-*-prefixes` / `--allowed-csi-drivers` / `--require-secret-mount-label` | 空 / `false` | 在 Webhook 与 Reconciler **双端强制**的安全白名单与 Secret 挂载授权标签策略 |
| `metrics.perServiceMetrics` / `secureServing` | `--enable-per-service-metrics` / `--metrics-secure` | `true` / `false` | 大规模集群建议关闭 per-service 指标改用聚合指标 `infersvc_services_by_phase`，并开启 HTTPS 鉴权抓取 |
| `rolloutHTTPControl` / `rollout.*` | `--enable-rollout-http-control` / `--rollout-*` | `false` / `32` | 开启 `RolloutChannel` 逐 Pod 并发 HTTP/mTLS 控制与并发上限 |
| `propagateLabelPrefixes` / `propagateAnnotationPrefixes` | `--propagate-label-prefixes` / `--propagate-annotation-prefixes` | `workspace.scclabs.dev/,kueue.x-k8s.io/` | 透传至工作负载 Pod 的标签/注解前缀 |
