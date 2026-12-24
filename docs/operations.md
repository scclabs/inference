# 观测与运维

## 常用检查命令

```bash
kubectl get cif,ideploy,iroute -A
kubectl get ideploy <name> -o jsonpath='{.status}' | jq .
kubectl get ideploy <name> -o jsonpath='{.status.roles}' | jq .
kubectl get ideploy <name> -o jsonpath='{.status.endpoints}' | jq .
kubectl get ideploy <name> -o jsonpath='{.status.workerSummary}' | jq .
kubectl get podgroups.scheduling.volcano.sh -A
kubectl get inferencepools.inference.networking.k8s.io -A
kubectl get httproutes.gateway.networking.k8s.io -A
kubectl get events --field-selector reason=SuspectedNodeFault -A
```

> Manager 默认输出生产 JSON 结构化采样日志（本地调试可传 `--zap-devel=true`）。

## Prometheus 指标

| 指标名 | 默认启用 | 说明 |
| --- | --- | --- |
| `inference_deployments_by_phase{namespace,capacity_policy,engine,phase}` | 是 | 低基数聚合部署数（100k+ 规模安全） |
| `inference_deployment_phase{namespace,name,capacity_policy,engine,phase}` | 否（`--enable-per-deployment-metrics=true`） | 单实例当前阶段指示器 |
| `inference_deployment_ready_replicas{namespace,name}` / `inference_deployment_desired_replicas{namespace,name}` | 否（`--enable-per-deployment-metrics=true`） | 单实例就绪/期望副本数 |
| `inference_cold_start_duration_seconds{namespace,engine,topology}` | 是 | 创建至首次 `Ready` 冷启动耗时直方图 |
| `inference_reconcile_errors_total{controller,reason}` | 是 | 调谐失败计数 |
| `inference_hardware_fault_isolations_total{namespace,action,reason}` | 是 | 硬件故障摘流/驱逐计数（`reason` 归一化为有界枚举） |
| `inference_pod_diagnosis_total{namespace,category}` | 是 | 结构化 Pod 失败根因计数 |
| `inference_activity_probe_errors_total` | 是 | 后台批量 Prometheus 活跃探测同步失败计数 |

## 常见状态排查

| 现象 | 排查方向 |
| --- | --- |
| `phase=Queued`（`Ready=False / Unschedulable`） | 节点资源不足或 Gang `PodGroup` 尚未成组就绪，查看 `status.workerSummary`、`status.roles[]` 与 Pod 调度事件 |
| `phase=Starting` 且停留在某个 `status.startingStep` | 按细分阶段定位：`AllocatingResources`（等待调度/配额）、`PullingImage`（拉取镜像慢或受限）、`MountingStorage`（等待 PVC/CSI/Model 初始化挂载）、`StartingContainers`（原生 Sidecar `readyCheck` 或主引擎加载权重中） |
| `phase=Degraded` 且 `status.failureDiagnosis` 非空 | 查看 `WorkloadDiagnosis` Condition（区分 `OOMKilled`、`ImagePullFailure`、`InitContainerFailed`、`EngineCrash`） |
| `phase=Preempting` | Pod 收到 `DisruptionTarget` 或 Spot 节点出现抢占/不可调度污点；配置 `InferenceRoute.spec.fallbackDeploymentRef` 后自动 100% 切流 |
| `HardwareHealth=False` 且 `status.isolatedPods > 0` | 宿主机触发 GPU/RDMA 故障 Condition 或坏卡污点，算子已自动摘除故障 Pod 流量并向 `Node` 发射标准 `SuspectedNodeFault` Warning Event（开启 `autoEvict` 时自动重建） |
| `phase=Stopped` 且 `LifecycleAutoStopped=True` | 触发 `ttlSecondsAfterReady` 或真实闲置 `idleStopSeconds` 停机（或在用户主动设置 `spec.suspend=true` 后停止）；外部网关心跳可通过注解 `inference.scclabs.dev/last-active-at` 续期（不触发子对象重写），或开启 `--enable-prometheus-activity-probe` |
| `status.resolvedTotalGPUs` 或 `status.roles[].gpuType` 与预期不符 | 控制器直接从已渲染/经外部 Webhook 变更后的 `Deployment`/`LWS` 模板回读 `resources` 与 `nodeSelector`；检查 `flavorRef`、角色 `resources` 或外部 Mutating Webhook 注入结果 |
| `InferencePoolReady=True`（`EPPDisabled`）或 `InferencePoolReady=False`（`InferencePoolCRDAbsent`） | `eppMode=Disabled` 时上报 `InferencePoolReady=True (EPPDisabled)` 并直连主 `Service`；未安装 GAIE CRD 时上报 `InferencePoolReady=False (InferencePoolCRDAbsent)` |
| `ExposeReady=False` 或 `InferenceRoute Ready=False`（`GatewayRefRequired`） | 既未在 CR 中配置 `gatewayRef.name` 也未在 Manager 配置 `--default-gateway-name` |
| `InferenceRoute` `phase=Degraded`（`NoAvailableBackends`）或 `BackendsReady=False`（`BackendsMissing`） | 所引用的全部主后端 `InferenceDeployment` 均不存在时进入 `Degraded / NoAvailableBackends`；部分后端缺失时上报 `BackendsReady=False / BackendsMissing` |
| `ExposureConflict=True`（`DuplicateSingleServiceExposure`） | `InferenceRoute` 引用的后端 `InferenceDeployment` 同时开启了重叠网关与模型名的 `spec.expose`；请关闭单池 `spec.expose` 交由 `InferenceRoute` 统一接管 |
| `GangSchedulingReady=False`（`GangCRDAbsent`） | 集群未安装对应 Volcano / scheduler-plugins `PodGroup` CRD，已回退默认调度器 |
| `phase=Degraded` 且 `LeaderWorkerSetReady=False`（`LeaderWorkerSetCRDAbsent`） | 集群未安装 `leaderworkerset.x-k8s.io/v1` CRD 或禁用了 LWS 集成，无法创建多机 `LeaderWorkerSet` 工作负载 |
| `AutoscalingReady=False`（`KEDACRDAbsent` / `KEDAHTTPAddOnCRDAbsent`） | 集群未安装 KEDA `ScaledObject` 或 HTTP Add-on `HTTPScaledObject` CRD，算子不会回退到无效的 CPU HPA |
| `phase=Degraded` 且 `FlavorReady=False`（`FlavorUnavailable`） | 检查 `spec.flavorRef` / `roles[].flavorRef` 对应的 `ClusterInferenceFlavor` 是否存在，或外部 `apiGroup/kind` 是否已通过 `pkg/spi` 注册自定义 `FlavorResolver` |
| `phase=Degraded` 且 `CacheReady=False`（`ModelSourceUnavailable` / `UnsupportedModelKind`） | 检查自定义 `ModelSourceResolver` 或改用内置 `modelSource.{ociImage,pvc,storageUri}` |
| `CrossNamespaceDenied` | 在目标对象加 `inference.scclabs.dev/allow-cross-namespace: "true"` 或配置目标命名空间、且 `to[].kind` 与实际后端类型匹配的 Gateway API `ReferenceGrant` |
