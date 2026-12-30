# 观测与运维

## 常用检查命令

```bash
kubectl get ideploy -A
kubectl get ideploy <name> -o jsonpath='{.status}' | jq .
kubectl get ideploy <name> -o jsonpath='{.status.roles}' | jq .
kubectl get ideploy <name> -o jsonpath='{.status.endpoints}' | jq .
kubectl get ideploy <name> -o jsonpath='{.status.workerSummary}' | jq .
kubectl get podgroups.scheduling.volcano.sh -A
kubectl get inferencepools.inference.networking.k8s.io -A
kubectl get httproutes.gateway.networking.k8s.io -A
kubectl get scaledobjects.keda.sh -A
kubectl get events --field-selector reason=SuspectedNodeFault -A
```

> Manager 默认输出生产 JSON 结构化采样日志（本地调试可传 `--zap-devel=true`）。

## Prometheus 指标

| 指标名 | 默认启用 | 说明 |
| --- | --- | --- |
| `inference_deployments_by_phase{namespace,phase}` | 是 | 低基数聚合部署数（100k+ 规模安全） |
| `inference_deployment_phase{namespace,name,phase}` | 否（`--enable-per-deployment-metrics=true`） | 单实例当前阶段指示器 |
| `inference_deployment_ready_replicas{namespace,name}` / `inference_deployment_desired_replicas{namespace,name}` | 否（`--enable-per-deployment-metrics=true`） | 单实例就绪/期望工作负载 Pod 数 |
| `inference_cold_start_duration_seconds{namespace}` | 是 | 创建至首次 `Ready` 冷启动耗时直方图 |
| `inference_reconcile_errors_total{controller,reason}` | 是 | 调谐失败计数 |
| `inference_hardware_fault_isolations_total{namespace,action,reason}` | 是 | 硬件故障摘流/驱逐计数（`reason` 归一化为有界枚举） |
| `inference_pod_diagnosis_total{namespace,category}` | 是 | 结构化 Pod 失败根因计数 |

## 常见状态排查

| 现象 | 排查方向 |
| --- | --- |
| `phase=Queued`（`Ready=False / Unschedulable` 或 `QueuePending`） | 节点资源不足或 Gang `PodGroup` 尚未成组就绪，查看 `status.workerSummary`、`status.roles[]` 与 Pod 调度事件 |
| `phase=Starting` 且停留在某个 `status.startingStep` | 按细分阶段定位：`AllocatingResources`（等待调度/配额）、`PullingImage`（拉取容器或 OCI 模型卷镜像）、`MountingStorage`（等待 PVC/CSI/Init 挂载）、`StartingContainers`（原生 Sidecar `readyCheck` 或主引擎加载权重中） |
| `phase=Degraded` 且 `status.failureDiagnosis` 非空 | 查看 `WorkloadDiagnosis` Condition（区分 `OOMKilled`、`ImagePullFailure`、`InitContainerFailed`、`EngineCrash`） |
| `HardwareHealth=False` 且 `status.isolatedPods > 0` | 宿主机触发 GPU/RDMA 故障 Condition 或坏卡污点，算子已自动摘除故障 Pod（及同 LWS `group-index` 的 Leader Pod）流量标签并向 `Node` 发射标准 `SuspectedNodeFault` Warning Event（开启 `autoEvict` 时自动驱逐重建） |
| `phase=Stopped` 且 `LifecycleAutoStopped=True` | 触发 `ttlSecondsAfterReady` 定时停机（或用户主动设置 `spec.suspend=true`） |
| `status.resolvedTotalGPUs` 或 `status.roles[].gpuType` 与预期不符 | 控制器从实际落盘的 `Deployment`/`LWS` 模板回读 `resources` 与 `nodeSelector`；检查角色 `resources` 或外部 Mutating Webhook 注入结果 |
| `InferencePoolReady=True`（`EPPDisabled`）或 `InferencePoolReady=False`（`InferencePoolCRDAbsent` / `EPPRBACForbidden`） | `epp.enabled=false` 时上报 `EPPDisabled` 并直连主 `Service`；未安装 GAIE CRD 或命名空间策略禁止创建 Dedicated EPP `RoleBinding` 时分别上报 `InferencePoolCRDAbsent` / `EPPRBACForbidden`，自动清理半成品 RBAC 并优雅回退至主 `Service` 直连（若集群限制算子创建单部署 RBAC/SA，可通过 `--epp-service-account` / `epp.serviceAccountName` 复用命名空间预置只读 `ServiceAccount`） |
| `ExposeReady=False`（`GatewayRefRequired`） | 既未在 `spec.expose.gatewayRef.name` 指定 Gateway，也未在 Manager 配置 `--default-gateway-name` |
| `GangSchedulingReady=False`（`GangCRDAbsent`） | 集群未安装 Volcano / scheduler-plugins `PodGroup` CRD，已回退默认调度器 |
| `phase=Degraded` 且 `LeaderWorkerSetReady=False`（`LeaderWorkerSetCRDAbsent`） | 集群未安装 `leaderworkerset.x-k8s.io/v1` CRD 或禁用了 LWS 集成，无法创建 `groupSize >= 2` 多机工作负载 |
| `AutoscalingReady=False`（`KEDACRDAbsent`） | 集群未安装 KEDA `ScaledObject` CRD |
