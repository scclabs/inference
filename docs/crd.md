# CRD 参考

API 组为 `infer.scclabs.dev/v1alpha1`。完整样例清单位于 [`config/samples/`](../config/samples/)（`test/samples` 会在 envtest 中逐个校验）。

## InferenceService

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: InferenceService
metadata:
  name: qwen3-32b-shared-base
  namespace: infer-shared
spec:
  displayName: "Qwen3-32B 共享基座推理池"
  desiredState: Running                  # Running | Stopped
  poolMode: SharedMultiLoRA              # DedicatedTenant | PublicMaaS | SharedMultiLoRA | RLRollout
  billingMode: OnDemand                  # OnDemand | Spot
  queueName: ondemand                    # 可选：Kueue LocalQueue / Volcano Queue
  instanceTypeRef: gpu-5090-2x           # 可选：引用集群级 workspace InstanceType
  modelRef:
    pvcName: models-pvc
    subPath: Qwen3-32B
    checkpointSubPath: step-1200         # 可选：共享 PVC 训练 Checkpoint 子目录热切换
  engine:
    type: vllm                           # vllm | sglang | triton | custom
    image: vllm/vllm-openai:latest
    servingPort: 8000                    # 可选：自定义推理端口，默认 8000
    maxModelLen: 32768
    gpuMemoryUtilization: "0.90"
  volumes:
    - name: compile-cache
      emptyDir: {}                       # 支持 claimName / emptyDir / configMapName / secretName / csi
      mountPath: /tmp/inductor-cache
  topology:
    mode: Auto                           # Auto | SingleNode | MultiNode | Disaggregated
    replicas: 2
    tensorParallelSize: 2
    pipelineParallelSize: 1
    resourcesPerWorker:
      gpus: 2
      gpuModel: NVIDIA-GeForce-RTX-5090
      cpu: "16"
      memory: 160Gi
      shmRatio: "0.5"
  scheduling:
    gangScheduling:
      enabled: true
      provider: auto                     # auto | volcano | scheduler-plugins
  availability:
    pdb:
      enabled: true
      minAvailable: "1"
    hardwareFaultHealing:
      enabled: true
      autoIsolate: true
      autoEvict: true
  lifecycle:
    ttlSecondsAfterReady: 7200           # 可选：就绪后定时自动关停
    idleStopSeconds: 1800                # 可选：闲置超时自动关停
  routingAndCache:
    kvCacheRoutingMode: Heuristic        # Heuristic | PreciseEvents
    enforceTenantCacheSalt: true
    priority: 100                        # 映射至 GAIE InferenceObjective.spec.priority
  multiLoRA:
    enabled: true
    maxActiveLoRAsPerReplica: 16
    maxCPULoRAsPerReplica: 64
    maxLoRARank: 64
  autoscaling:
    minReplicas: 1
    maxReplicas: 8
    scaleUpQueueDepthThreshold: 12
    scaleUpKVCacheThresholdPercent: 82
    stabilizationWindowSeconds: 180
```

`status` 关键字段：
- `phase`：`WarmingCache` / `Starting` / `Ready` / `Updating` / `Preempting` / `Degraded` / `Stopped` / `ScaledToZero`
- `failureDiagnosis`、`isolatedPods`、`readySince`、`lastActiveTime`
- `activeModelDigest`、`instanceType`、`boundModelCache`
- `inferencePoolName`、`eppServiceEndpoint`
- `readyReplicas`、`desiredReplicas`、`activeLoRABindings`
- `currentRevision`、`canaryRevision`、`conditions[]`

## LoRABinding

将 LoRA 适配器挂载至 `SharedMultiLoRA` 基座池（支持通过 `adapterSource` 直挂 PVC/URI 零依赖运行，或开启 `ModelHub` 后通过 `adapterArtifactRef` 绑定）：

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: LoRABinding
metadata:
  name: acme-finance-copilot-v1
  namespace: forge-acme
spec:
  exposedModelName: "acme/finance-copilot:v1.2"
  adapterSource:                         # 独立集群推荐：无需 ModelHub
    pvcName: lora-adapters-pvc
    subPath: finance-v1.2
  # adapterArtifactRef:                  # 开启 ModelHub 适配器时可选
  #   namespace: forge-acme
  #   name: finance-qwen3-lora-r32
  targetBaseServiceRef:
    namespace: infer-shared
    name: qwen3-32b-shared-base
```

## RolloutChannel

协调上游训练任务与 `poolMode: RLRollout` `InferenceService` 的逐 Pod 并发权重同步：

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: RolloutChannel
metadata:
  name: grpo-finance-rollout-chan
  namespace: forge-acme
spec:
  trainTaskRef:
    namespace: forge-acme
    name: grpo-finance-run04
  rolloutServiceRef:
    name: qwen3-32b-rl-rollout-pool
  targetPolicyVersion: "step-1200"
  checkpointPath: "/checkpoints/grpo-run04/step-1200"
  transport:
    protocol: nccl-rdma                  # nccl-rdma | nixl-rdma
    sleepLevel: 2                        # 1: 卸载至 CPU RAM; 2: 彻底清空权重供共卡训练复用
    drainTimeoutSeconds: 30
    abortInFlightOnTimeout: true
    flushEPPAndEngineKVCache: true
    rendezvous:
      masterAddr: grpo-run04-master.forge-acme.svc
      masterPort: 29500
      worldSize: 8
      groupName: grpo-sync-group
```

`status`：`phase`（`Idle` / `Draining` / `SyncingWeights` / `FlushingCache` / `Serving` / `Faulted`）、`activePolicyVersion`、`syncedEndpoints`、`totalSyncCount`。

## ModelRoute

编译为 Gateway API `HTTPRoute`，支持多后端权重分流与 Spot/故障自动切流（`autoFailover`）：

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: ModelRoute
metadata:
  name: public-qwen3-32b
  namespace: infer-public
spec:
  modelName: "Qwen/Qwen3-32B"
  visibility: Public                     # Public | TenantPrivate
  gatewayRef:
    name: shared
    namespace: gateway-system
  autoFailover: true                     # 主后端全部 Preempting/Degraded/Stopped 时自动 100% 切往 fallback
  backends:
    - serviceRef:
        name: qwen3-32b-prod-v1
      weight: 90
    - serviceRef:
        name: qwen3-32b-canary-v2
      weight: 10
  fallbackServiceRef:
    name: qwen3-32b-shared-backup
```

## 跨命名空间策略

所有跨命名空间引用默认拒绝（fail-closed），需由目标对象注解（`infer.scclabs.dev/allow-cross-namespace: "true"` 或 `infer.scclabs.dev/allowed-namespaces`）或目标命名空间 Gateway API `ReferenceGrant` 显式授权。
