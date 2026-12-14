# 观测与运维

## 常用检查命令

```bash
kubectl get isvc,lora,rchan,mroute -A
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
| `phase=Stopped` 且 `LifecycleAutoStopped=True` | 触发 `ttlSecondsAfterReady` 或 `idleStopSeconds` 自动关停；更新 spec（如延长 TTL 或移除 lifecycle）即可恢复运行 |
| `GangSchedulingReady=False`（`GangCRDAbsent`） | 集群未安装对应 Volcano / scheduler-plugins `PodGroup` CRD，已回退默认调度器 |
| `AutoscalingReady=False`（`KEDACRDAbsent`） | 集群未安装 KEDA `ScaledObject` CRD，算子不会回退到无效的 CPU HPA |
| `InferencePoolReady=False`（`InferencePoolCRDAbsent`） | 集群未安装 GAIE `InferencePool` CRD；主 `Service` 仍可直接提供推理流量，安装 GAIE CRD 后自动同步 |
| `phase=Degraded` 且 `InstanceTypeReady=False` | 检查 `spec.instanceTypeRef` 是否存在、Workspace API 是否安装或 `--enable-workspace-adapter` 是否启用 |
| `phase=Degraded` 且 `CacheReady=False`（`ModelSourceUnavailable`） | 检查 `modelRef.name` 对应的 `ModelArtifact`，或改用 `modelRef.pvcName` / `storageUri` |
| `CrossNamespaceDenied` | 在目标对象加 `infer.scclabs.dev/allow-cross-namespace: "true"` 或配置 Gateway API `ReferenceGrant` |
