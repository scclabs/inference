# 部署与配置

## 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.28+ | — |
| Gateway API | `gateway.networking.k8s.io/v1`（`HTTPRoute`） | `ModelRoute` 跳过 `HTTPRoute` 应用（`GatewayAPIAbsent`） |
| Gateway API Inference Extension | `inference.networking.k8s.io/v1`（`InferencePool`） | `InferenceService` 跳过 `InferencePool`（`InferencePoolCRDAbsent`） |
| Volcano / scheduler-plugins | 可选，`PodGroup` CRD | 启用 `gangScheduling` 时记录 `GangCRDAbsent` 并回退默认调度器 |
| LeaderWorkerSet | 可选，`leaderworkerset.x-k8s.io/v1` | `MultiNode` 拓扑无法创建 `LWS` |
| KEDA | 可选，`keda.sh/v1alpha1`（`ScaledObject`） | 启用 `spec.autoscaling` 时上报 `AutoscalingReady=False / KEDACRDAbsent`（不回退 CPU HPA） |
| ModelHub / Workspace | 可选，可通过 `--enable-*-adapter=false` 关闭 | 独立运行无需安装 |
| cert-manager | 可选，`webhook.enabled=true` 时需要 | 签发准入 Webhook TLS 证书 |

## Helm 安装与升级

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace
```

启用全部 4 个 CRD 的准入校验 Webhook 与共享 EPP：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace \
  --set webhook.enabled=true \
  --set epp.defaultMode=Shared --set epp.shared.enabled=true
```

## Chart 与 Manager 参数

[`charts/infersvc/values.yaml`](../charts/infersvc/values.yaml) 与 [`cmd/main.go`](../cmd/main.go) 核心参数：

| Chart 参数 | Manager CLI 参数 | 默认 | 说明 |
| --- | --- | --- | --- |
| `webhook.enabled` | `--enable-webhooks` | `false` | 启用全部 4 个 CRD 的准入 Webhook（含 `InferenceService` Defaulter） |
| `epp.defaultMode` | `--default-epp-mode` | `Dedicated` | `Dedicated`、`Shared` 或 `Disabled` |
| `sharding.shardID` / `totalShards` | `--shard-id` / `--total-shards` | `0` / `1` | 一致性哈希水平分片 |
| `integrations.modelhub.enabled` | `--enable-modelhub-adapter` | `true` | 是否启用 `ModelHub` 适配器与对应 RBAC |
| `integrations.workspace.enabled` | `--enable-workspace-adapter` | `true` | 是否启用 `Workspace` `InstanceType` 适配器与对应 RBAC |
| `integrations.gang.enabled` | — | `true` | 授予 Volcano / scheduler-plugins `PodGroup` RBAC |
| `propagateLabelPrefixes` | `--propagate-label-prefixes` | `workspace.scclabs.dev/,kueue.x-k8s.io/` | 透传至工作负载 Pod 的标签前缀列表 |
| `rolloutHTTPControl` | `--enable-rollout-http-control` | `false` | 开启 `RolloutChannel` 逐 Pod HTTP 同步控制 |
| `prometheusAddress` | `--prometheus-address` | `http://prometheus-operated.monitoring.svc:9090` | KEDA 默认 Prometheus 服务器地址 |
| `security.allowed*` | `--allowed-*-prefixes` / `--allowed-prometheus-hosts` | 空 | 准入安全白名单 |
