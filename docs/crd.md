# CRD 参考

API 组为 `inference.scclabs.dev/v1alpha1`，包含 **3 个 CRD**：`ClusterInferenceFlavor`（Cluster 级只读硬件规格）、`InferenceDeployment`（Namespace 级推理池）与 `InferenceRoute`（Namespace 级 1:N 多池路由）。所有 CRD 均内置 Kubernetes CEL（`XValidation`）静态校验规则，完整样例位于 [`config/samples/`](../config/samples/)（`test/samples` 会在 envtest 中逐个校验）。

## ClusterInferenceFlavor

集群管理员维护的只读算力/加速器/高速网络模板（简称 `cif`），采用标准 Kubernetes `resources` map（`cpu`、`memory`、`nvidia.com/gpu`、`amd.com/gpu`、`rdma/hca` 等），由 `InferenceDeployment.spec.flavorRef` 或角色级 `spec.roles[].flavorRef` 在内存中只读展开：

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: ClusterInferenceFlavor
metadata:
  name: gpu-l20-1x
spec:
  resources:
    cpu: "16"
    memory: 64Gi
    nvidia.com/gpu: "1"                   # 支持任意加速卡与 RDMA 资源（如 amd.com/gpu、rdma/hca）
  shmRatio: "0.5"                         # 默认 /dev/shm 占 memory 比例
  rdmaMode: IB                            # IB | Multus | HostNetwork
  # resourceClaimTemplateName: ""         # 可选：Kubernetes DRA ResourceClaimTemplate
  nodeSelector:
    kubernetes.io/os: linux
    nvidia.com/gpu.product: NVIDIA-L20
  tolerations:
    - key: nvidia.com/gpu
      operator: Exists
      effect: NoSchedule
  runtimeClassName: nvidia                # 可选：为引用此规格的引擎 Pod 指定 RuntimeClass（不影响 CPU Router）
  podAnnotations:                         # 可选：如 Multus 网络注解
    k8s.v1.cni.cncf.io/networks: rdma-net
  envOverrides:                           # 可选：硬件相关环境变量覆盖
    NCCL_IB_DISABLE: "0"
```

## InferenceDeployment

采用统一 `spec.roles[]`（1–8 个角色）声明单机、多机、异构 P/D 分离及自定义 Worker 拓扑；使用标准 `metadata.labels["kueue.x-k8s.io/queue-name"]` 接入 Kueue / Volcano 队列，使用 `spec.suspend` 控制启停：

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: InferenceDeployment
metadata:
  name: qwen3-8b
  namespace: default
  labels:
    kueue.x-k8s.io/queue-name: ondemand   # 标准队列标签（透传至 PodGroup 与工作负载）
spec:
  suspend: false                          # true 时缩容至 0 并进入 Phase=Stopped
  flavorRef:
    name: gpu-l20-1x                      # 可选：顶层默认规格（可被角色级 flavorRef 覆盖）
  modelSource:
    ociImage: ghcr.io/models/qwen3-8b:fp8 # 支持 ociImage（需 kubelet ImageVolume）/ pvc / storageUri / externalRef
    ociImagePullPolicy: IfNotPresent
  engine:
    type: vllm                            # vllm | vllm-mp | sglang | triton | custom（可扩展注册）
    image: vllm/vllm-openai:v0.9.2
    servingPort: 8000
    maxModelLen: 32768
    gpuMemoryUtilization: "0.90"
  # 统一角色数组：单机只需 1 个 Serving 角色；P/D 分离声明 Prefill + Decode (+ 可选 Router)
  roles:
    - name: serving
      kind: Serving                       # Serving | Prefill | Decode | Router | Worker
      replicas: 2
      workloadMode: Auto                  # Auto | SingleNode | MultiNode
      parallelism:
        tensorParallelSize: 1
        pipelineParallelSize: 1
      resources:                          # 可选：原生 ResourceList（与 flavorRef / 顶层 spec.resources 合并）
        nvidia.com/gpu: "1"
      # command / args 或 script（二选一互斥）；podLabels / podAnnotations 可透传自定义业务或外部 Webhook 标签
  ports:                                  # 可选：声明额外端口并按需自动创建 ClusterIP Service 与 status.endpoints[]
    - name: metrics
      containerPort: 9090
      appProtocol: http
      expose: true
      exposeTarget: All                   # Leader | All
  volumes:                                # 标准 K8s 卷子对象（严格五选一）+ 按 roles[] 定向挂载
    - name: compile-cache
      emptyDir: {}                        # persistentVolumeClaim | secret | configMap | emptyDir | csi
      mountPath: /tmp/inductor-cache
      roles: [serving]                    # 省略时挂载到所有角色
  sidecars:                               # Kubernetes 1.29+ 原生 Sidecar（initContainers + restartPolicy=Always）
    - name: lora-syncer
      image: ghcr.io/example/lora-syncer:v0.1.0
      roles: [serving]
      shareModelVolume: true
      readyCheck:                         # 编译为原生 Sidecar startupProbe，就绪前阻塞主引擎启动
        httpGet:
          path: /healthz
          port: 8090
  securityContext:                        # 可选受限 Pod/容器安全上下文（Webhook 与 Reconciler 双端校验）
    runAsNonRoot: true
    runAsUser: 1000
    fsGroup: 1000
  discovery:
    headlessService: false                # true 时渲染 <name>-workers Headless Service 暴露全拓扑 GPU Worker
  expose:                                 # 可选：单池 1:1 直出 Gateway API HTTPRoute (ideploy-route-<name>)
    enabled: true
    gatewayRef:
      name: ai-gateway
      namespace: gateway-system
    modelNames: ["qwen3-8b"]
    match:
      pathPrefix: /v1
      modelHeaderName: X-Gateway-Model-Name # 设为 "-" 禁用 Header 匹配
  scheduling:
    capacityPolicy: Guaranteed            # Guaranteed | Preemptible（抢占容忍 + Surge-before-Evict）
    gangScheduling:
      enabled: true
      provider: auto                      # auto | volcano | scheduler-plugins
      schedulerName: ""                   # 可选：覆盖默认调度器名
  availability:
    pdb:
      enabled: true
      minAvailable: "1"                   # 与 maxUnavailable 互斥（CEL 校验）
    preStopSleepSeconds: 15               # 原生 Kubernetes LifecycleHandler.Sleep（无需 /bin/sh）
    hardwareFaultHealing:
      enabled: true
      autoIsolate: true
      autoEvict: true
  lifecycle:
    ttlSecondsAfterReady: 7200            # 可选：就绪后定时自动关停
    idleStopSeconds: 1800                 # 可选：基于 ActivityProbe 的真实闲置关停
  routingAndCache:
    eppMode: Dedicated                    # Dedicated | Disabled
    kvCacheRoutingMode: Heuristic         # Heuristic | PreciseEvents
    enforceTenantCacheSalt: true
    priority: 100                         # 映射至 GAIE InferenceObjective.spec.priority
  autoscaling:                            # 单角色可配在顶层；多角色（如 P/D）配在对应 roles[].autoscaling
    minReplicas: 1
    maxReplicas: 8
    scaleUpQueueDepthThreshold: 12
    scaleUpKVCacheThresholdPercent: 82
    cronSchedules:                        # 原生编译为 KEDA type=cron Trigger（自动支持跨午夜拆分）
      - name: weekday-peak
        startHourUTC: 9
        endHourUTC: 18
        daysOfWeek: [1, 2, 3, 4, 5]
        minReplicas: 4
```

`status` 关键字段：
- `phase`：`WarmingCache` / `Queued` / `Starting` / `Ready` / `Updating` / `Preempting` / `Degraded` / `Stopped` / `ScaledToZero`
- `startingStep`：`Starting` 阶段的细分进度（`AllocatingResources` / `PullingImage` / `MountingStorage` / `StartingContainers`）
- `workerSummary`：全拓扑工作负载 Pod 聚合计数（`desired` / `scheduled` / `running` / `ready` / `failed`）
- `resolvedTotalGPUs`：从实际 `Deployment` / `LeaderWorkerSet` 模板回读聚合的总加速卡数（自动反映外部 Mutating Webhook 注入的资源）
- `roles[]`：分角色状态（`name`、`kind`、`workloadKind`、`workloadName`、`flavor`、`gpuType`、`gpus`、`resources`、`desiredReplicas`、`readyReplicas`、`updatedReplicas`）
- `endpoints[]`：统一服务端点列表（主服务、P/D 内部服务、`ports[].expose` 服务与外部 Gateway 地址）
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
  autoFailover: true                      # 主后端全部 Preempting/Degraded/Stopped 时自动 100% 切往 fallback
  backends:                               # CEL 保证总 weight > 0
    - deploymentRef:
        name: qwen3-32b-prod-v1
      weight: 90
    - deploymentRef:
        name: qwen3-32b-canary-v2
      weight: 10
  mirrors:                                # 可选：异步影子镜像流量（Stopped 目标自动剔除）
    - deploymentRef:
        name: qwen3-32b-shadow-v3
      percent: 5
  fallbackDeploymentRef:
    name: qwen3-32b-shared-backup
```

## 跨命名空间策略

所有跨命名空间引用默认拒绝（fail-closed），需由目标对象注解（`inference.scclabs.dev/allow-cross-namespace: "true"` 或 `inference.scclabs.dev/allowed-namespaces`）或目标命名空间 Gateway API `ReferenceGrant` 显式授权，且 `ReferenceGrant` 的 `to[].kind` 必须与实际后端类型（`InferencePool` / `Service` / `InferenceDeployment`）严格匹配。
