# 观测与运维

## 常用检查命令

```bash
kubectl get cif,isvc,mroute -A
kubectl get isvc <name> -o jsonpath='{.status}' | jq .
kubectl get podgroups.scheduling.volcano.sh -A
kubectl get inferencepools.inference.networking.k8s.io -A
kubectl get httproutes.gateway.networking.k8s.io -A
```

## 常见状态排查

| 现象 | 排查方向 |
| --- | --- |
| `phase=Degraded` 且 `status.failureDiagnosis` 非空 | 查看 `WorkloadDiagnosis` Condition（区分 `OOMKilled`、`ImagePullFailure`、`InitContainerFailed`、`EngineCrash`） |
| `phase=Preempting` | Pod 收到 `DisruptionTarget` 或 Spot 节点出现抢占/不可调度污点；配置 `ModelRoute.spec.fallbackServiceRef` 后将自动切流 |
| `HardwareHealth=False` 且 `status.isolatedPods > 0` | 宿主机触发 GPU/RDMA 故障 Condition 或坏卡污点，算子已自动摘除故障 Pod 流量（开启 `autoEvict` 时自动重建） |
| `phase=Stopped` 且 `LifecycleAutoStopped=True` | 触发 `ttlSecondsAfterReady` 或真实闲置 `idleStopSeconds` 停机；外部网关心跳可通过注解 `infer.scclabs.dev/last-active-at` 续期，或开启 `--enable-prometheus-activity-probe` |
| `ExposeReady=False` 或 `ModelRoute Ready=False`（`GatewayRefRequired`） | 既未在 CR 中配置 `gatewayRef.name` 也未在 Manager 配置 `--default-gateway-name` |
| `ExposureConflict=True`（`DuplicateSingleServiceExposure`） | `ModelRoute` 引用的后端 `InferenceService` 同时开启了重叠网关与模型名的 `spec.expose`；请关闭单池 `spec.expose` 交由 `ModelRoute` 统一接管 |
| `GangSchedulingReady=False`（`GangCRDAbsent`） | 集群未安装对应 Volcano / scheduler-plugins `PodGroup` CRD，已回退默认调度器 |
| `AutoscalingReady=False`（`KEDACRDAbsent`） | 集群未安装 KEDA `ScaledObject` CRD，算子不会回退到无效的 CPU HPA |
| `InferencePoolReady=False`（`InferencePoolCRDAbsent`） | 集群未安装 GAIE `InferencePool` CRD；主 `Service` 仍可直接提供推理流量，安装 GAIE CRD 后自动同步 |
| `phase=Degraded` 且 `FlavorReady=False` / `InstanceTypeReady=False` | 检查 `spec.flavorRef` 对应的 `ClusterInferenceFlavor`（或旧 `instanceTypeRef` 与 `--enable-workspace-adapter`）是否存在 |
| `phase=Degraded` 且 `CacheReady=False`（`ModelSourceUnavailable`） | 检查外部模型源对象，或改用 `modelRef.ociImage` / `pvcName` / `storageUri` |
| `CrossNamespaceDenied` | 在目标对象加 `infer.scclabs.dev/allow-cross-namespace: "true"` 或配置 Gateway API `ReferenceGrant` |
