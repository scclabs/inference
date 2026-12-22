# CRD 参考

API 组为 `inference.scclabs.dev/v1alpha1`，包含 **3 个 CRD**：`ClusterInferenceFlavor`（Cluster 级只读硬件规格）、`InferenceDeployment`（Namespace 级推理池）与 `InferenceRoute`（Namespace 级 1:N 多池路由）。所有 CRD 均内置 Kubernetes CEL（`XValidation`）静态校验规则，完整样例位于 [`config/samples/`](../config/samples/)（`test/samples` 会在 envtest 中逐个校验）。

## ClusterInferenceFlavor

集群管理员维护的只读算力/加速器/高速网络模板（简称 `cif`），由 `InferenceDeployment.spec.flavorRef`（或 P/D 角色级 `flavorRef`）在内存中只读展开：

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: ClusterInferenceFlavor
metadata:
  name: gpu-l20-1x
spec:
  cpu: "16"
  memory: 64Gi
  shmRatio: "0.5"
  accelerator:
    resourceName: nvidia.com/gpu          # 支持 amd.com/gpu、resourceClaimTemplateName (DRA) 等
    count: 1
    productLabelKey: nvidia.com/gpu.product
    productLabelValue: NVIDIA-L20
  networkDevice:
    resourceName: rdma/hca                # 可选：如 vpc.amazonaws.com/efa
    count: 0
    mode: IB                              # IB | Multus | HostNetwork
  nodeSelector:
    kubernetes.io/os: linux
  tolerations:
    - key: nvidia.com/gpu
      operator: Exists
      effect: NoSchedule
```

## InferenceDeployment

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: InferenceDeployment
metadata:
  name: qwen3-8b
  namespace: default
spec:
  desiredState: Running                  # Running | Stopped
  queueName: ondemand                    # 可选：Kueue LocalQueue / Volcano Queue
  flavorRef:
    name: gpu-l20-1x                     # 可选：引用 ClusterInferenceFlavor（或外部 SPI 解析的 apiGroup/kind）
  modelSource:
    ociImage: ghcr.io/models/qwen3-8b:fp8  # 支持 ociImage（需 kubelet ImageVolume）/ pvc / storageUri / externalRef
    ociImagePullPolicy: IfNotPresent
  engine:
    type: vllm                           # vllm | vllm-mp | sglang | triton | custom（可扩展注册）
    image: vllm/vllm-openai:v0.9.2
    servingPort: 8000
    maxModelLen: 32768
    gpuMemoryUtilization: "0.90"
  volumes:
    - name: compile-cache
      emptyDir: {}                       # 严格单选一源：claimName / emptyDir / configMapName / secretName / csi
      mountPath: /tmp/inductor-cache
  sidecars:                              # 可选：如多 LoRA 动态同步 Sidecar（仅允许非特权最小安全上下文）
    - targetRoles: [serving, decode]
      shareModelVolume: true
      container:
        name: lora-syncer
        image: ghcr.io/example/lora-syncer:v0.1.0
  discovery:
    headlessService: false               # true 时渲染 <name>-workers Headless Service 暴露全拓扑 GPU Worker
  expose:                                # 可选：单池 1:1 直出 Gateway API HTTPRoute (ideploy-route-<name>)
    enabled: true
    gatewayRef:
      name: ai-gateway
      namespace: gateway-system
    modelNames: ["qwen3-8b"]
    match:
      pathPrefix: /v1
      modelHeaderName: X-Gateway-Model-Name   # 设为 "-" 禁用 Header 匹配
  topology:
    mode: Auto                           # Auto | SingleNode | MultiNode | Disaggregated
    replicas: 2
    tensorParallelSize: 1
    pipelineParallelSize: 1
    resourcesPerWorker:
      gpus: 1                            # 显式设为 0 支持纯 CPU 推理
  scheduling:
    capacityPolicy: Guaranteed           # Guaranteed | Preemptible（抢占容忍 + Surge-before-Evict）
    gangScheduling:
      enabled: true
      provider: auto                     # auto | volcano | scheduler-plugins
      schedulerName: ""                  # 可选：覆盖默认 volcano / scheduler-plugins 调度器名
  availability:
    pdb:
      enabled: true
      minAvailable: "1"                  # 与 maxUnavailable 互斥（CEL 校验）
    preStopSleepSeconds: 15              # 原生 Kubernetes LifecycleHandler.Sleep（无需 /bin/sh）
    hardwareFaultHealing:
      enabled: true
      autoIsolate: true
      autoEvict: true
  lifecycle:
    ttlSecondsAfterReady: 7200           # 可选：就绪后定时自动关停
    idleStopSeconds: 1800                # 可选：基于 ActivityProbe 的真实闲置关停
  routingAndCache:
    eppMode: Dedicated                   # Dedicated | Disabled
    kvCacheRoutingMode: Heuristic        # Heuristic | PreciseEvents
    enforceTenantCacheSalt: true
    priority: 100                        # 映射至 GAIE InferenceObjective.spec.priority
  autoscaling:
    minReplicas: 1
    maxReplicas: 8
    scaleUpQueueDepthThreshold: 12
    scaleUpKVCacheThresholdPercent: 82
    cronSchedules:                       # 原生编译为 KEDA type=cron Trigger（自动支持跨午夜拆分）
      - name: weekday-peak
        startHourUTC: 9
        endHourUTC: 18
        daysOfWeek: [1, 2, 3, 4, 5]
        minReplicas: 4
```

`status` 关键字段：
- `phase`：`WarmingCache` / `Queued` / `Starting` / `Ready` / `Updating` / `Preempting` / `Degraded` / `Stopped` / `ScaledToZero`
- `roles[]`：分角色（`serving` / `prefill` / `decode` / `pd-router`）的工作负载类型、名称、期望/就绪/已更新副本数与展开后的 Flavor
- `failureDiagnosis`、`isolatedPods`、`readySince`、`lastActiveTime`
- `activeModelDigest`、`flavor`、`boundModelCache`
- `inferencePoolName`、`eppServiceEndpoint`、`httpRouteName`
- `readyReplicas`、`desiredReplicas`、`currentRevision`、`conditions[]`

## InferenceRoute

面向 1:N 多池权重灰度、影子镜像（`mirrors`）、多逻辑模型名汇聚与 Preemptible→Guaranteed 零泄漏自动切流（`autoFailover`）：

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: InferenceRoute
metadata:
  name: public-qwen3-32b
  namespace: default
spec:
  modelNames: ["Qwen/Qwen3-32B", "finance-lora"]
  gatewayRef:
    name: shared
    namespace: gateway-system
  match:
    pathPrefix: /v1
    modelHeaderName: X-Gateway-Model-Name
  routeAnnotations:
    gateway.example.com/tier: production
  autoFailover: true                     # 主后端全部 Preempting/Degraded/Stopped 时自动 100% 切往 fallback
  backends:                              # CEL 保证总 weight > 0
    - deploymentRef:
        name: qwen3-32b-prod-v1
      weight: 90
    - deploymentRef:
        name: qwen3-32b-canary-v2
      weight: 10
  mirrors:                               # 可选：异步影子镜像流量（Stopped 目标自动剔除）
    - deploymentRef:
        name: qwen3-32b-shadow-v3
      percent: 5
  fallbackDeploymentRef:
    name: qwen3-32b-shared-backup
```

## 跨命名空间策略

所有跨命名空间引用默认拒绝（fail-closed），需由目标对象注解（`inference.scclabs.dev/allow-cross-namespace: "true"` 或 `inference.scclabs.dev/allowed-namespaces`）或目标命名空间 Gateway API `ReferenceGrant` 显式授权，且 `ReferenceGrant` 的 `to[].kind` 必须与实际后端类型（`InferencePool` / `Service` / `InferenceDeployment`）严格匹配。
