# 部署与配置

## 前置条件

| 依赖 | 要求 | 缺失时 |
| --- | --- | --- |
| Kubernetes | 1.29+（原生 Sidecar `initContainers[].restartPolicy=Always` 需 1.29+；1.30+ 默认原生 `Lifecycle.Sleep`，旧集群可设 `features.preStopMode=exec`；`volumes[].image` 需 kubelet 支持 `ImageVolume`） | — |
| Gateway API | 可选，`gateway.networking.k8s.io/v1`（`HTTPRoute`） | `spec.expose` 跳过 `HTTPRoute` 应用（`GatewayAPIAbsent`） |
| Gateway API Inference Extension | 可选，`inference.networking.k8s.io/v1`（`InferencePool`） | 上报 `InferencePoolReady=False / InferencePoolCRDAbsent` 并通过主 Service 直连 |
| Volcano / scheduler-plugins | 可选，`PodGroup` CRD | 启用 `gangScheduling` 时上报 `GangSchedulingReady=False / GangCRDAbsent` 并回退默认调度器 |
| LeaderWorkerSet | 可选，`leaderworkerset.x-k8s.io/v1` | `groupSize >= 2` 角色无法创建 `LeaderWorkerSet`，上报 `phase=Degraded` 及 `LeaderWorkerSetReady=False / LeaderWorkerSetCRDAbsent` |
| KEDA | 可选，`keda.sh/v1alpha1`（`ScaledObject`） | 启用 `autoscaling` 时上报 `AutoscalingReady=False / KEDACRDAbsent` |
| cert-manager | 可选，`webhook.enabled=true` 时需要 | 签发准入 Webhook TLS 证书并自动注入 `ValidatingWebhookConfiguration` CA |

## Helm 安装与升级

Helm Chart 将所有运行参数渲染到受管理的 `ConfigMap`（`/etc/inference/config.yaml`），并通过 `--config=/etc/inference/config.yaml` 与 `checksum/config` 注解驱动自动滚动生效：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system
```

使用内置 Helm Profile 预设：

```bash
# 生产加固配置（2 副本 HA + LeaderElection + PDB + Fail-Closed Validating Webhook + RequireNonRoot + HTTPS 指标）
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  -f charts/inference/values-production.yaml \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system

# 外部 Mutating Webhook 协同配置（省略默认 CPU/Memory 注入，由外部 Webhook 接管并实时回读 status）
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  -f charts/inference/values-external-webhook.yaml
```

最小权限命名空间作用域部署（仅对指定命名空间创建 `Role` + `RoleBinding`，`ClusterRole` 仅保留集群级只读 Node/Auth 权限）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set 'watchNamespaces={ai-team-a,ai-team-b}'
```

多租户最小权限 EPP 部署（复用每个租户命名空间已预置的只读 `ServiceAccount`，该 SA 需具备对 `pods`、`inferencepools`、`inferenceobjectives`、`inferencemodelrewrites` 的 `get`/`list`/`watch` 权限；设置后算子不再为每个部署创建 `ServiceAccount`/`Role`/`RoleBinding`，且 Helm Chart 自动从算子 `ClusterRole`/`Role` 中移除 `serviceaccounts`/`roles`/`rolebindings` 写权限）：

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set epp.serviceAccountName=epp-viewer
```

## Chart 与 Manager 核心参数

[`charts/inference/values.yaml`](../charts/inference/values.yaml) 与 [`cmd/config.go`](../cmd/config.go) 核心参数：

| Chart 参数 | Config YAML 字段 / CLI 参数 | 默认 | 说明 |
| --- | --- | --- | --- |
| `webhook.enabled` / `timeoutSeconds` | `enableWebhooks` / `--enable-webhooks` | `false` / `10` | 启用单一 Fail-Closed `InferenceDeployment` Validating Webhook |
| `concurrency.maxConcurrentReconciles` | `maxConcurrentReconciles` / `--max-concurrent-reconciles` | `8` | 控制器最大并发调谐协程数 |
| `kubeAPI.qps` / `kubeAPI.burst` | `kubeAPIQPS` / `kubeAPIBurst` | `100` / `200` | Kubernetes API Server 客户端速率限制 |
| `epp.defaultEnabled` | `defaultEPPEnabled` / `--default-epp-enabled` | `true` | `spec.epp.enabled` 省略时是否默认创建 `InferencePool` 与 Dedicated EPP（单实例仍可通过 `spec.epp.enabled` 显式覆盖） |
| `epp.defaultImage` | `defaultEPPImage` / `--default-epp-image` | `registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0` | `spec.epp.image` 省略时的默认 Dedicated EPP 镜像（适用于私有镜像仓库代理环境） |
| `epp.serviceAccountName` | `eppServiceAccountName` / `--epp-service-account` | `""` | 可选的租户命名空间预置只读 `ServiceAccount` 名称（需对 `pods`、`inferencepools`、`inferenceobjectives`、`inferencemodelrewrites` 具备 `get`/`list`/`watch` 权限）；设置后跳过单部署 EPP `ServiceAccount`/`Role`/`RoleBinding` 创建并裁剪算子 RBAC/SA 写权限（从默认切换至预置 SA 时自动回收算子此前创建的 `<name>-epp` RBAC/SA，遇到 `403 Forbidden` 优雅忽略） |
| `gateway.default{Name,Namespace,SectionName}` | `defaultGateway{Name,Namespace,SectionName}` | `""` | `spec.expose` 省略 `gatewayRef` 时的默认 Gateway；两者皆空时上报 `GatewayRefRequired` |
| `gateway.defaultModelHeader` | `defaultModelHeader` / `--default-model-header` | `X-Gateway-Model-Name` | `HTTPRoute` 匹配逻辑模型名的默认 HTTP Header（设为 `"-"` 禁用） |
| `watchNamespaces` | `watchNamespaces` / `--watch-namespaces` | `[]` | 非空时创建每命名空间 `Role` + `RoleBinding` |
| `integrations.{gang,lws,gateway,keda}.enabled` | `enable{Gang,LWS,Gateway,KEDA}Integration` | `true` | 同时控制 Helm RBAC 与 Manager 运行时集成开关（`gateway.enabled=false` 时自动裁剪 GAIE/`HTTPRoute` 及 EPP `roles`/`rolebindings`/`serviceaccounts` RBAC；与 `security.requireSecretMountLabel=false` 同时关闭时亦裁剪只读 `secrets` RBAC） |
| `features.preStopMode` | `preStopHandlerMode` / `--prestop-handler-mode` | `sleep` | `sleep`（原生 `Lifecycle.Sleep`）或 `exec`（`/bin/sh -c "sleep N"`） |
| `omitDefaultResources` | `omitDefaultResources` / `--omit-default-resources` | `false` | 设为 `true` 时不自动注入默认 CPU/Memory，适用于外部 Mutating Webhook 注入机型与 GPU 资源 |
| `defaultWorkerCPU` / `defaultWorkerMemory` / `defaultShmSize` | `defaultWorker{CPU,Memory}` / `defaultShmSize` | `"8"` / `"32Gi"` / `"8Gi"` | 角色未指定资源时的默认 CPU、内存与 `/dev/shm` 回退大小 |
| `features.hardwareFaultHealing.enabled` / `unhealthyNodeTaints` | `enableHardwareFaultHealing` / `unhealthyNodeTaints` | `true` / `["nvidia.com/gpu=unhealthy","node.kubernetes.io/out-of-service"]` | 控制 Node 健康 Watch、致命硬件故障污点规则与 Pod 摘流/驱逐权限（发射标准 `SuspectedNodeFault` Event） |
| `prometheusAddress` | `prometheusAddress` / `--prometheus-address` | `http://prometheus-operated.monitoring.svc:9090` | KEDA `prometheus` 触发器未指定 `serverAddress` 时自动注入的默认地址 |
| `metrics.perDeploymentMetrics` | `enablePerDeploymentMetrics` | `false` | 默认仅输出低基数聚合指标 `inference_deployments_by_phase{namespace,phase}` |
| `security.allowedKEDATriggerTypes` | `allowedKEDATriggerTypes` | `[prometheus,cron,cpu,memory]` | 允许在 `roles[].autoscaling.triggers[].type` 使用的 KEDA 触发器类型白名单 |
| `security.allowCustomPrometheusAddress` | `allowCustomPrometheusAddress` | `false` | 默认禁止租户在 KEDA `prometheus` 触发器中覆盖 `serverAddress`（防 SSRF） |
| `security.allowTenantHostNetwork` | `allowTenantHostNetwork` | `false` | 默认禁止租户请求 `roles[].hostNetwork=true` |
| `security.requireNonRoot` / `requireSecretMountLabel` | `requireNonRoot` / `requireSecretMountLabel` | `false` / `false` | 强制非 root 运行与 Secret `inference.scclabs.dev/allow-mount=true` 挂载授权 |
| `security.allowed{Engine,EPP,Sidecar}ImagePrefixes` | `allowed{Engine,EPP,Sidecar}ImagePrefixes` | `[]` | 双端一致校验的镜像仓库路径边界前缀白名单（`Engine` 同时覆盖 `volumes[].image.reference`） |
| `security.allowedCSIDrivers` / `enforceCSIDriverAllowlist` | `allowedCSIDrivers` / `enforceCSIDriverAllowlist` | `[]` / `false` | 内联 CSI 驱动白名单控制 |
| `propagateLabelPrefixes` / `propagateAnnotationPrefixes` | `propagate{Label,Annotation}Prefixes` | `["kueue.x-k8s.io/"]` | 从 `InferenceDeployment` 透传至工作负载 Pod 的标签/注解前缀 |
