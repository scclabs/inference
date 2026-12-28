# CRD 参考

API 组为 `inference.scclabs.dev/v1alpha1`，全仓仅包含 **1 个核心 CRD**：`InferenceDeployment`（Namespace 级，简称 `ideploy`），内置重度 Kubernetes CEL（`XValidation`）静态校验规则。完整样例位于 [`config/samples/`](../config/samples/)（由 `test/samples` 在真实 `kube-apiserver` 中逐一校验）。

## InferenceDeployment

采用正交 `spec.roles[]`（1–8 个角色，`groupSize=1` 编译为 `Deployment`，`groupSize>=2` 编译为 `LeaderWorkerSet`）与原生六选一 `spec.volumes[]` 声明单机、多机及异构 P/D 分离推理工作负载；使用标准 `metadata.labels["kueue.x-k8s.io/queue-name"]` 接入 Kueue LocalQueue（Volcano `PodGroup.spec.queue` 由 `spec.gangScheduling.queue` 独立控制，默认 `"default"`），使用 `spec.suspend` 控制启停：

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: InferenceDeployment
metadata:
  name: qwen3-32b
  namespace: default
  labels:
    kueue.x-k8s.io/queue-name: prod-gpu       # Kueue LocalQueue 标签（自动透传至 PodGroup 与工作负载 metadata.labels）
spec:
  suspend: false                              # true 时工作负载与 EPP 缩容至 0，清理 ScaledObject/HTTPRoute，Phase=Stopped
  servingPorts: [8000]                        # 主服务端口列表（严格用于主 Service 与 InferencePool.spec.targetPorts[]）
  priorityClassName: high-priority-gpu        # 可选：统一作用于所有角色 Pod 与 Gang PodGroup
  securityContext:                            # 可选受控 Pod 安全上下文（兼容 PSA restricted）
    runAsNonRoot: true
    runAsUser: 1000
    fsGroup: 1000

  # 标准 K8s 六选一卷（image | persistentVolumeClaim | secret | configMap | emptyDir | csi）+ roles[] 定向挂载
  volumes:
    - name: model
      mountPath: /models
      readOnly: true
      roles: [serving]                        # 省略时挂载至全部角色
      image:                                  # K8s 原生 OCI ImageVolume（或改用 persistentVolumeClaim）
        reference: ghcr.io/models/qwen3-32b:fp8
        pullPolicy: IfNotPresent
    - name: compile-cache
      mountPath: /var/cache/inductor
      emptyDir:
        medium: Memory

  # Kubernetes 1.29+ 原生 Sidecar（支持 roles[] 与 leaderOnly 正交组合）
  sidecars:
    - name: lora-syncer
      image: ghcr.io/example/lora-syncer:v0.1.0
      roles: [serving]
      shareVolumes: true
      readyCheck:                             # 渲染为原生 Sidecar startupProbe，就绪前阻塞主容器启动
        httpGet:
          path: /healthz
          port: 8090

  # 统一计算角色数组（1~8 个角色）
  roles:
    - name: serving
      ingress: true                           # 单角色时默认 true；多角色时标记接入主 Service 与 InferencePool 的角色
      replicas: 2
      groupSize: 1                            # 1 -> Deployment；>=2 -> LeaderWorkerSet（可选配 worker: {command/args/script}）
      image: vllm/vllm-openai:v0.9.2
      args:
        - --model=/models
        - --served-model-name=Qwen/Qwen3-32B
        - --tensor-parallel-size=4
      resources:                              # 原生 ResourceList（对称渲染 Requests == Limits）
        cpu: "32"
        memory: 256Gi
        nvidia.com/gpu: "4"
      nodeSelector:
        nvidia.com/gpu.product: NVIDIA-H20
      readinessProbe:                         # 轻量 SSRF 安全 ProbeSpec（httpGet | tcpSocket | grpc | exec 四选一）
        httpGet:
          path: /health
          port: 8000
      ports:                                  # 可选：声明额外端口，expose=true 时生成独立 Service 并回报 status.endpoints[]
        - name: metrics
          containerPort: 9090
          appProtocol: http
          expose: true
          exposeTarget: All                   # Leader | All
      autoscaling:                            # 可选：直通 KEDA ScaledObject triggers[] + HPA 缩容防抖
        minReplicas: 1
        maxReplicas: 6
        cooldownPeriod: 300
        scaleDownStabilizationSeconds: 300
        maxScaleDownPods: 1
        triggers:
          - type: prometheus
            metadata:
              # serverAddress 省略时自动注入集群默认 --prometheus-address
              query: avg(inference_pool_per_pod_queue_size{name="ipool-qwen3-32b",namespace="default"})
              threshold: "10"
          - type: cron
            metadata:
              timezone: Asia/Shanghai
              start: 0 9 * * 1-5
              end: 0 21 * * 1-5
              desiredReplicas: "3"

  epp:                                        # GAIE / llm-d InferencePool + Dedicated EPP 配置
    enabled: true
    replicas: 2
    failureMode: FailOpen                     # FailClose | FailOpen
    priority: 100                             # 非空时渲染 GAIE InferenceObjective
    # configMapRef: { name: epp-config }      # 可选：只读挂载至 /etc/epp
    # args: ["--config-file=/etc/epp/config.yaml"]

  expose:                                     # 非空时直接生成同命名空间 1:1 HTTPRoute (ideploy-route-<name>)
    gatewayRef:
      name: ai-gateway
      namespace: gateway-system
    # hostnames 省略且 Manager 配置 --default-gateway-base-domain 时自动生成单级域名 <label>--<namespace>.<baseDomain>
    hostnames: ["qwen3-32b--default.example.com"]
    modelNames: ["Qwen/Qwen3-32B"]
    match:
      pathPrefix: /v1
      modelHeaderName: X-Gateway-Model-Name   # 设为 "-" 禁用 Header 匹配
    auth:                                     # 可选：声明网关 ext_authz 认证（如 scclabs/gateway-authz）
      mode: Bearer                            # Bearer (Authorization: Bearer / X-Api-Key) | Basic
      secretRef:
        name: qwen3-32b-auth                  # 同命名空间 Opaque Secret，须携带 auth.scclabs.dev/credentials=true
      stripAuthorization: true                # Bearer 默认 true，Basic 默认 false

  headlessService: false                      # true 时生成 <name>-workers Headless Service 选择全部工作负载 Pod

  gangScheduling:                             # 非空时启用跨全角色聚合 PodGroup（与 minReplicas=0 互斥）
    provider: auto                            # auto | volcano | scheduler-plugins
    # queue: default                          # 可选：Volcano PodGroup.spec.queue（省略时默认 "default"）

  availability:
    rollout:                                  # 同时作用于 Deployment 与 LeaderWorkerSet
      maxSurge: 1
      maxUnavailable: 0
    pdb:
      minAvailable: "1"                       # 与 maxUnavailable 互斥
    preStopSleepSeconds: 15
    hardwareFaultHealing:                     # 非空时启用节点 GPU/RDMA 故障摘流（含 LWS 同组 Leader 联动摘流）与驱逐
      autoIsolate: true
      autoEvict: true

  ttlSecondsAfterReady: 7200                  # 可选：基于 status.readySince 定时自动关停
```

### `status` 关键字段
- `phase`：`Queued` / `Starting` / `Ready` / `Updating` / `Degraded` / `Stopped` / `ScaledToZero`
- `startingStep`：`Starting` 阶段的细分进度（`AllocatingResources` / `PullingImage` / `MountingStorage` / `StartingContainers`）
- `workerSummary`：全拓扑工作负载 Pod 聚合计数（`total` / `pending` / `running` / `ready` / `failed`）
- `resolvedTotalGPUs`：从实际 `Deployment` / `LeaderWorkerSet` 模板回读聚合的总加速卡数（自动反映外部 Mutating Webhook 注入资源）
- `roles[]`：分角色状态（`name`、`ingress`、`groupSize`、`workloadKind`、`workloadName`、`gpuType`、`gpus`、`resources`、`desiredReplicas`、`readyReplicas`、`updatedReplicas`）
- `endpoints[]`：统一服务端点列表（主服务、多角色内部服务、`<name>-workers`、EPP、`ports[].expose` 服务与外部网关 URL）
- `url`：对外暴露的主访问地址（如 `https://<name>--<ns>.<baseDomain>[:<port>]/v1`，默认显示在 `kubectl get ideploy` 的 `URL` 列）
- `inferencePoolName`、`eppServiceEndpoint`、`httpRouteName`
- `failureDiagnosis`、`isolatedPods`、`readySince`、`currentRevision`、`conditions[]`

## 多部署金丝雀灰度与流量镜像（标准 Gateway API `HTTPRoute`）

跨多个版本化 `InferenceDeployment` 的权重分流或流量镜像无需自定义路由 CRD，直接使用上游标准 Gateway API `HTTPRoute` 指向各部署产出的 `ipool-<name>`（或关闭 EPP 时的 `<name>` `Service`）：

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: qwen3-32b-canary
  namespace: default
spec:
  parentRefs:
    - group: gateway.networking.k8s.io
      kind: Gateway
      name: ai-gateway
      namespace: gateway-system
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /v1
          headers:
            - name: X-Gateway-Model-Name
              value: Qwen/Qwen3-32B
      backendRefs:
        - group: inference.networking.k8s.io
          kind: InferencePool
          name: ipool-qwen3-32b-v1
          port: 8000
          weight: 90
        - group: inference.networking.k8s.io
          kind: InferencePool
          name: ipool-qwen3-32b-v2
          port: 8000
          weight: 10
```
