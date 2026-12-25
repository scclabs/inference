# 单一 CRD 极简重构与生产增强实施方案（`v0.9.0`）

> **目标版本**：`v0.9.0`（API 组 `inference.scclabs.dev/v1alpha1`，保留唯一核心 CRD `InferenceDeployment`）  
> **核心原则**：**去黑盒推导、去重复包装、100% 贴合 Kubernetes 原生语义、坚守 *Mechanism, not Policy***。底层继续 100% 编译至上游标准原语（`Deployment`、`LeaderWorkerSet`、Volcano / scheduler-plugins `PodGroup`、GAIE `InferencePool` / `InferenceObjective` / EPP、Gateway API `HTTPRoute`、KEDA `ScaledObject`）。

---

## 1. 背景与重构目标

在 `v0.8.0` 统一 `roles[]` 的基础上，现有 API 与控制器仍存在四类可大幅精简与加固的空间：
1. **多 CRD 职责重叠**：
   - `ClusterInferenceFlavor` 重复包装了原生 `ResourceList` + `nodeSelector` / `tolerations`，与 Kubernetes 原生算力声明及集群侧 Mutating Webhook 职责重叠；
   - `InferenceRoute` 95% 的字段均在重复包装上游标准 Gateway API `HTTPRoute`（原生 `HTTPRoute` 本就支持多 `InferencePool` / `Service` 的 `weight` 灰度与 `RequestMirror` 镜像）。
2. **隐式黑盒推导容易失真且阻碍新架构接入**：
   - 基于 `tp × pp > 单 Pod 加速卡数` 自动猜 `Deployment` 还是 `LeaderWorkerSet`（在外部 Webhook 注入 GPU 时无法静态推导，且无法跟进 `DP / EP / CP` 等引擎新并行参数）；
   - 硬编码 `roles[].kind`（`Serving | Prefill | Decode | Router | Worker`）限制了 `llm-d` 官方无独立 Router 的“EPP 直选 P+D + Decode Routing Sidecar”等新型数据面架构；
   - `modelSource` 重复包装了原生 `PersistentVolumeClaim`、K8s `ImageVolume` 与 `InitContainer`；
   - `autoscaling` 发明了锁死 UTC 整数小时的 `cronSchedules` 与硬编码引擎指标名，既丢失了 KEDA 原生时区/触发器能力，又引入了跨午夜拆分与自定义 PromQL 注入复杂度。
3. **顶层与角色级字段重复 & 非核心包装膨胀**：
   - `spec.engine` 与 `spec.roles[]` 重复定义镜像、启动命令与环境变量；
   - 内置 `spec.networkPolicy`、跨命名空间 `ReferenceGrantIndex` 与后台轮询 Prometheus 的 `lifecycle.idleStopSeconds` 增加了不必要的控制器状态、RBAC 权限与安全攻击面；
   - 仅为填补自定义枚举默认值而维护了 `MutatingWebhookConfiguration`（每次变更增加一次 APIServer Webhook 往返且易与 GitOps 产生 diff 漂移）。
4. **多机推理与 GAIE/KEDA 生产细节缺口**：
   - 多机 `LeaderWorkerSet` 下，部分框架（如 vLLM Ray 模式）Leader 与 Worker 启动命令不同，且无头 Worker 不监听 HTTP 服务端口，若同挂 HTTP `readinessProbe` 会导致 Worker 永久 Unready；
   - 旧版限制了 `sidecars[].roles` 与 `sidecars[].leaderOnly` 互斥，无法表达“仅在 `decode` 角色的 LWS Leader Pod 上注入 Routing Sidecar”；
   - 主 `<name>` Service 旧逻辑混入了角色的内部附加端口；EPP 缺乏多副本 HA、`EndpointPickerConfig` 挂载与单 Pod 多端口 DP `targetPorts[]`；KEDA 缺乏非零缩容防抖（HPA `scaleDown` 稳定窗口）；LWS Worker 节点坏卡时未联动摘除同组 Leader Pod 的接流标签。

### 核心落地目标
1. **全仓收敛为唯一 CRD `InferenceDeployment`（简称 `ideploy`）+ 单一 Validating Webhook**：移除 `ClusterInferenceFlavor`、`InferenceRoute` 与 `MutatingWebhookConfiguration`（默认值全部收敛至 OpenAPI Schema `+kubebuilder:default` 与编译器纯函数默认值）。
2. **零黑盒角色拓扑（`roles[]`）与多机 Leader/Worker 精细支持**：
   - 移除 `spec.engine`、`parallelism`（`tp`/`pp`）、`workloadMode` 与 `roles[].kind`；
   - 用显式 **`groupSize`（默认 `1`）** 决定编译产物（`1` $\rightarrow$ `Deployment`，`>=2` $\rightarrow$ `LeaderWorkerSet`）；支持可选 **`worker` 命令覆盖块**（覆盖 vLLM Ray 等 Leader/Worker 异构命令场景），且在 `groupSize >= 2` 时默认仅在 LWS Leader Pod 挂载流量探针；
   - 用显式 **`ingress: bool`**（单角色默认 `true`）决定哪些角色挂入主 `Service`（严格仅暴露 `servingPorts`）与 `InferencePool`。
3. **存储原生化与安全精简探针**：
   - 移除 `modelSource`，在 `spec.volumes[]` 补齐 K8s 原生 **`image`（`corev1.ImageVolumeSource`）** 形成严格六选一标准卷；解除 `sidecars[].roles` 与 `leaderOnly` 的错误互斥；
   - 采用单一轻量的 **`ProbeSpec`**（字段名 100% 对齐 K8s 原生 `Probe` 的 `httpGet`/`tcpSocket`/`grpc`/`exec`，但**显式剔除 `httpGet.host` 以根治 kubelet 探针 SSRF**，同时避免全量内嵌 `corev1.Probe` / `corev1.Affinity` 导致 CRD Schema 膨胀）。
4. **KEDA 原生 Trigger 直通、缩容防抖与 Trigger 类型白名单**：
   - 直通 KEDA `triggers[]`（原生支持 `cron` 本地时区与任意指标），自动注入安全默认 Prometheus 地址，并通过 `SecurityPolicy.AllowedKEDATriggerTypes` 白名单封堵非 Prometheus 触发器的 SSRF 绕过；
   - 新增 `scaleDownStabilizationSeconds` / `maxScaleDownPods` 编译至 HPA `behavior.scaleDown`；校验层明确拦截 `minReplicas: 0` 与 `gangScheduling` 的死锁组合。
5. **补齐 GAIE、主机网络受控开关与多机整组摘流**：
   - `spec.servingPorts` 支持单 Pod 多端口 DP 渲染至 `InferencePool.spec.targetPorts[]`；`spec.epp` 支持 `replicas`、`failureMode`、`configMapRef` / `args` / `env` 及 Worker 缩零期间常驻；
   - `roles[].hostNetwork`（默认 `false`，受 `SecurityPolicy.AllowTenantHostNetwork` Fail-Closed 管控）启用时自动设置 `dnsPolicy: ClusterFirstWithHostNet`；
   - `availability.rollout` 同步作用于 `Deployment` 与 `LeaderWorkerSet`；`hardwareFaultHealing` 在 LWS 任一节点故障时按 `leaderworkerset.x-k8s.io/group-index` **整组联动摘除同组 Leader 流量标签**。

---

## 2. 新 `InferenceDeployment` API 详细设计

### 2.1 新旧 Schema 映射与裁减总表

| 能力域 | 旧设计（`v0.8.0`） | 新设计（`v0.9.0`） | 变更收益 |
| --- | --- | --- | --- |
| **硬件规格** | `ClusterInferenceFlavor` CRD + `flavorRef` + `spi.FlavorResolver` | **移除**；直接使用 `roles[].resources`（原生 `ResourceList`）+ `nodeSelector` / `tolerations` / `podLabels`（保留 `status` 实时资源与 GPU 回读） | 减少 1 个 CRD 与整套 SPI/状态分支 |
| **多池路由** | `InferenceRoute` CRD + `InferenceRouteReconciler` + `ReferenceGrantIndex` | **移除**；单池直出用同命名空间 `spec.expose`，多池灰度/镜像直接用上游标准 Gateway API `HTTPRoute` | 减少 1 个 CRD、1 个控制器与跨命名空间授权索引 |
| **准入 Webhook** | Mutating Defaulter + 2 个 Validating Webhooks | **仅保留 1 个 Fail-Closed Validating Webhook**（默认值交由 CRD OpenAPI `+kubebuilder:default`） | 消除每次写入的额外 Webhook 往返与 GitOps diff 漂移 |
| **引擎与命令** | 顶层 `spec.engine` + `roles[]` 双层定义 + `EngineProfile` 参数代拼 | **移除 `spec.engine` 与 `EngineProfile`**；镜像、命令（`command`/`args` 或 `script`）、探针统一归入 `roles[]` | 零双层覆盖冲突，引擎新增 CLI 参数无需改 Operator |
| **单机/多机拓扑** | `workloadMode` + `parallelism: {tp, pp, expertParallel, groupSize}` | `roles[].groupSize`（`1` $\rightarrow$ `Deployment`，`>=2` $\rightarrow$ `LeaderWorkerSet`）+ 可选 `roles[].worker` 覆盖 LWS Worker 启动命令 | 确定性 100%，完美兼顾 SGLang 同命令与 vLLM Ray 异构命令 |
| **角色类型与端口** | `roles[].kind` 枚举 + 主 Service 混入全部附加端口 | `roles[].ingress`（单角色默认 `true`）；主 `<name>` Service 严格只暴露 `servingPorts`，附加端口走 `<name>-<role>` 或 `ports[].expose` | 同时兼容独立 Router P/D 与 `llm-d` 无 Router 原生 P/D，无端口泄漏 |
| **模型与存储** | `spec.modelSource`（`ociImage`/`pvc`/`storageUri`/`externalRef`）+ `spec.volumes[]` | **移除 `modelSource`**；`spec.volumes[]` 升级为 `image` / `persistentVolumeClaim` / `secret` / `configMap` / `emptyDir` / `csi` 原生六选一 + `roles[]` | 支持多模型挂载、按角色精准挂载，省去 `model-fetcher` |
| **健康探针** | 6 个自定义探针结构体 | 单一精简 `ProbeSpec`（对齐 K8s 原生字段名，含 `httpGet`/`tcpSocket`/`grpc`/`exec`，剔除 `httpGet.host`） | 压缩 80% CRD Schema 展开体积，根治 kubelet 探针 SSRF |
| **调度与网络** | 角色级与顶层重复调度字段 + `capacityPolicy` + `rdmaMode` + `networkPolicy` | 顶层统一 `priorityClassName`（防同一 `PodGroup` 内优先级冲突）与 `gangScheduling`；角色级 `nodeSelector`/`tolerations`/`hostNetwork`；**移除 `networkPolicy`** | 杜绝 Gang 优先级死锁，大幅收敛 RBAC 权限 |
| **GAIE / EPP** | `routingAndCache`（含引擎参数耦合与私有注解）+ 单 `servingPort` | `spec.servingPorts`（默认 `[8000]`）+ `spec.epp`（`enabled`, `replicas`, `failureMode`, `priority`, `image`, `configMapRef`, `args`, `env`, `resources`） | 解锁 EPP 高可用、插件配置与单卡多端口 DP |
| **KEDA 弹性** | 私有阈值字段 + UTC `cronSchedules` + 后台 `ActivityProbe`（`idleStopSeconds`） | `roles[].autoscaling` 直通 KEDA `triggers[]` + Trigger 类型白名单 + 默认集群 Prometheus 注入 + `scaleDownStabilizationSeconds`；**移除 `idleStopSeconds`** | 支持本地时区 Cron、防非零缩容抖动，移除后台 Prometheus 轮询 |

### 2.2 核心 Go 类型结构规范（`api/v1alpha1/`）

指针类型统一采用“**非 `nil` 即启用**”（如 `expose`、`gangScheduling`、`pdb`、`hardwareFaultHealing` 均无需冗余的 `enabled: bool` 开关；仅 `epp` 因支持继承集群全局默认开启策略而保留 `enabled: *bool`）：

```go
type InferenceDeploymentSpec struct {
	// Suspend 挂起所有工作负载、EPP、ScaledObject 与 HTTPRoute（缩容至 0，Phase=Stopped）。
	Suspend bool `json:"suspend,omitempty"`

	// ServingPorts 声明主推理服务端口列表（未填时默认 [8000]），严格用于主 <name> Service 与 InferencePool.spec.targetPorts[]。
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	ServingPorts []int32 `json:"servingPorts,omitempty"`

	// PriorityClassName 统一设置整个部署所有工作负载 Pod 与 PodGroup 的调度优先级（避免同一 Gang 内优先级不一致）。
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// ImagePullSecrets 配置所有角色与辅助容器共享的镜像拉取凭据。
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// SecurityContext 配置受控 Pod 级 UID/GID/FSGroup/RunAsNonRoot（兼容 PSA restricted）。
	SecurityContext *PodSecurityContextSpec `json:"securityContext,omitempty"`

	// Volumes 声明挂载至全部或指定角色的标准卷（image / persistentVolumeClaim / secret / configMap / emptyDir / csi 严格六选一）。
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=32
	Volumes []VolumeSpec `json:"volumes,omitempty"`

	// InitContainers 声明受限前置初始化容器（强制非特权 SecurityContext，支持 roles[] 与 leaderOnly 正交组合）。
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=4
	InitContainers []AuxContainerSpec `json:"initContainers,omitempty"`

	// Sidecars 声明 Kubernetes 1.29+ 原生 Sidecar 容器（initContainers + restartPolicy=Always，支持 roles[] 与 leaderOnly 正交组合）。
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=4
	Sidecars []SidecarSpec `json:"sidecars,omitempty"`

	// Roles 定义 1~8 个计算角色拓扑（单机 Deployment、多机 LeaderWorkerSet 或异构多角色组合）。
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	Roles []RoleSpec `json:"roles"`

	// EPP 配置 GAIE / llm-d InferencePool、InferenceObjective 与 Dedicated EPP（省略时按控制器默认 epp.defaultEnabled 决定）。
	EPP *EPPSpec `json:"epp,omitempty"`

	// Expose 非空时自动生成同命名空间 1:1 Gateway API HTTPRoute (ideploy-route-<name>)。
	Expose *ExposeSpec `json:"expose,omitempty"`

	// HeadlessService 为 true 时渲染 <name>-workers (clusterIP: None, publishNotReadyAddresses: true)，
	// 选中该部署下全部 roles[] 工作负载 Pod（严格排除 EPP Pod）供分布式训推协同直连发现。
	HeadlessService bool `json:"headlessService,omitempty"`

	// GangScheduling 非空时渲染跨所有角色聚合计算的 Volcano / scheduler-plugins PodGroup。
	GangScheduling *GangSchedulingSpec `json:"gangScheduling,omitempty"`

	// Availability 配置滚动升级步长（同时作用于 Deployment 与 LWS）、PDB、优雅停机与宿主机硬件故障整组摘流自愈。
	Availability *AvailabilitySpec `json:"availability,omitempty"`

	// TTLSecondsAfterReady 可选在部署首次进入 Ready（基于 status.readySince 持久化计时）指定秒数后自动挂起。
	TTLSecondsAfterReady *int64 `json:"ttlSecondsAfterReady,omitempty"`
}

// WorkerExecSpec 可选覆盖 groupSize >= 2 时 LeaderWorkerSet 无头 Worker Pod 的启动命令（如 vLLM Ray worker）。
type WorkerExecSpec struct {
	Command []string `json:"command,omitempty"`
	Args    []string `json:"args,omitempty"`
	Script  string   `json:"script,omitempty"` // 与 command/args CEL 互斥
}

type RoleSpec struct {
	Name string `json:"name"`
	// Ingress 标记该角色（LWS 下为其 Leader Pod）是否承载主推理流量（打上 serving=true 接入主 Service 与 InferencePool）。
	// 单角色（len(spec.roles)==1）省略时默认 true；多角色时至少需有 1 个角色显式设为 true。
	Ingress *bool `json:"ingress,omitempty"`
	// Replicas 为静态副本数（未设置且未启用 autoscaling 时默认 1；启用 autoscaling 时退让 SSA 所有权）。
	Replicas *int32 `json:"replicas,omitempty"`
	// GroupSize 为单副本包含的 Pod 数（默认 1 -> Deployment；>=2 -> LeaderWorkerSet，size=groupSize）。
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=128
	GroupSize int32 `json:"groupSize,omitempty"`

	Image           string                 `json:"image"`
	ImagePullPolicy corev1.PullPolicy      `json:"imagePullPolicy,omitempty"`
	Command         []string               `json:"command,omitempty"`
	Args            []string               `json:"args,omitempty"`
	Script          string                 `json:"script,omitempty"` // 与 command/args CEL 互斥
	// Worker 仅在 groupSize >= 2 时可用；未设置时 LWS Worker 复用角色主 command/args/script。
	Worker          *WorkerExecSpec        `json:"worker,omitempty"`
	WorkingDir      string                 `json:"workingDir,omitempty"`
	Ports           []ContainerPortSpec    `json:"ports,omitempty"`  // 支持 expose: true + exposeTarget: Leader|All
	Env             []corev1.EnvVar        `json:"env,omitempty"`
	EnvFrom         []corev1.EnvFromSource `json:"envFrom,omitempty"`

	Resources                 corev1.ResourceList `json:"resources,omitempty"` // 对称渲染 Requests == Limits
	ResourceClaimTemplateName string              `json:"resourceClaimTemplateName,omitempty"`
	ShmRatio                  string              `json:"shmRatio,omitempty"`  // 默认 "0.5" 自动挂载内存型 /dev/shm

	// 探针采用单一轻量 ProbeSpec（LWS groupSize >= 2 时 StartupProbe/ReadinessProbe 仅挂载于 Leader Pod，避免无头 Worker 误判失活）。
	StartupProbe   *ProbeSpec `json:"startupProbe,omitempty"`
	ReadinessProbe *ProbeSpec `json:"readinessProbe,omitempty"`
	LivenessProbe  *ProbeSpec `json:"livenessProbe,omitempty"`

	NodeSelector     map[string]string   `json:"nodeSelector,omitempty"`
	Tolerations      []corev1.Toleration `json:"tolerations,omitempty"`
	RuntimeClassName *string             `json:"runtimeClassName,omitempty"`
	// HostNetwork 受 SecurityPolicy.AllowTenantHostNetwork 默认拒绝保护；放行启用时自动设置 dnsPolicy: ClusterFirstWithHostNet。
	HostNetwork      bool                `json:"hostNetwork,omitempty"`
	PodLabels        map[string]string   `json:"podLabels,omitempty"`
	PodAnnotations   map[string]string   `json:"podAnnotations,omitempty"`

	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`
}

// ProbeSpec 对齐 K8s 原生 Probe 字段命名，支持 httpGet / tcpSocket / grpc / exec 四选一，
// 显式剔除 httpGet.host 防御 kubelet SSRF，并大幅减小 CRD OpenAPI Schema 体积。
type ProbeSpec struct {
	HTTPGet             *HTTPGetProbeSpec   `json:"httpGet,omitempty"`
	TCPSocket           *TCPSocketProbeSpec `json:"tcpSocket,omitempty"`
	GRPC                *GRPCProbeSpec      `json:"grpc,omitempty"`
	Exec                *ExecProbeSpec      `json:"exec,omitempty"`
	InitialDelaySeconds int32               `json:"initialDelaySeconds,omitempty"`
	PeriodSeconds       int32               `json:"periodSeconds,omitempty"`
	TimeoutSeconds      int32               `json:"timeoutSeconds,omitempty"`
	SuccessThreshold    int32               `json:"successThreshold,omitempty"`
	FailureThreshold    int32               `json:"failureThreshold,omitempty"`
}

type EPPSpec struct {
	Enabled      *bool                        `json:"enabled,omitempty"`
	Replicas     *int32                       `json:"replicas,omitempty"`     // 默认 1，生产可设 2+
	FailureMode  string                       `json:"failureMode,omitempty"`  // FailClose | FailOpen
	Priority     *int32                       `json:"priority,omitempty"`     // 非空时渲染 GAIE InferenceObjective
	Image        string                       `json:"image,omitempty"`
	ConfigMapRef *corev1.LocalObjectReference `json:"configMapRef,omitempty"` // 挂载只读卷至 /etc/epp
	Args         []string                     `json:"args,omitempty"`         // 追加至基础 --pool-name 等参数之后
	Env          []corev1.EnvVar              `json:"env,omitempty"`
	Resources    corev1.ResourceList          `json:"resources,omitempty"`
}

type KEDATriggerSpec struct {
	Type              string                       `json:"type"` // 受 SecurityPolicy.AllowedKEDATriggerTypes 白名单管控
	Name              string                       `json:"name,omitempty"`
	Metadata          map[string]string            `json:"metadata"`
	AuthenticationRef *corev1.LocalObjectReference `json:"authenticationRef,omitempty"`
	UseCachedMetrics  bool                         `json:"useCachedMetrics,omitempty"`
}

type AutoscalingSpec struct {
	MinReplicas                   *int32            `json:"minReplicas,omitempty"` // 默认 1，支持 0（与 gangScheduling 互斥）
	MaxReplicas                   int32             `json:"maxReplicas"`
	PollingInterval               *int32            `json:"pollingInterval,omitempty"`
	CooldownPeriod                *int32            `json:"cooldownPeriod,omitempty"`                // 1 -> 0 缩零冷却（秒）
	ScaleDownStabilizationSeconds *int32            `json:"scaleDownStabilizationSeconds,omitempty"` // N -> N-1 HPA 缩容防抖窗口（秒）
	MaxScaleDownPods              *int32            `json:"maxScaleDownPods,omitempty"`              // 每 60s 最多缩容副本数
	Triggers                      []KEDATriggerSpec `json:"triggers"`
}
```

`InferenceDeploymentStatus` 保留高信噪比实时回读字段（注意保留 `ReadySince` 与 `CurrentRevision` 以支撑跨控制器重启的 `TTLSecondsAfterReady` 精确计时与版本追踪）：
- `phase`（`Queued` / `Starting` / `Ready` / `Updating` / `Degraded` / `Stopped` / `ScaledToZero`）与 `startingStep`
- `observedGeneration`、`currentRevision`、`readySince`、`message`、`failureDiagnosis`
- `readyReplicas`、`desiredReplicas`、`resolvedTotalGPUs`、`isolatedPods`、`workerSummary`
- `inferencePoolName`、`eppServiceEndpoint`、`httpRouteName`、`endpoints[]`
- `roles[]`（`name`、`ingress`、`groupSize`、`workloadKind`、`workloadName`、`gpus`、`gpuType`、`resources`、`desiredReplicas`、`readyReplicas`、`updatedReplicas`）
- `conditions[]`

### 2.3 关键 CEL 静态校验与纵深安全不变量

1. **角色、多机与 Gang 互斥校验**：
   - `size(self.roles) == 1 ? (!has(self.roles[0].ingress) || self.roles[0].ingress) : self.roles.exists(r, has(r.ingress) && r.ingress)`；
   - `!has(r.worker) || (has(r.groupSize) && r.groupSize >= 2)`（`worker` 命令覆盖仅在多机 LWS 下合法）；
   - `!has(self.gangScheduling) || self.roles.all(r, !has(r.autoscaling) || !has(r.autoscaling.minReplicas) || r.autoscaling.minReplicas > 0)`（**禁止 `gangScheduling` 与 `minReplicas: 0` 缩零同时开启**，防止 `0 -> 1` 唤醒与 `PodGroup` 预留死锁）；
   - `sidecars[]` 与 `initContainers[]` 允许 `roles: [...]` 与 `leaderOnly: true` 正交组合（例如仅在 `decode` 角色的 LWS Leader Pod 上注入 Sidecar）。
2. **卷与挂载路径安全**：
   - `volumes[]` 严格校验六选一（`image` / `persistentVolumeClaim` / `secret` / `configMap` / `emptyDir` / `csi`）；
   - 保留卷名 `dshm`、`epp-config` 禁止占用；禁止挂载至 `/proc`、`/sys`、`/dev`、`/etc`、`/var/run/secrets` 等系统路径及任何含 `..` 的越界路径。
3. **零信任安全策略（`SecurityPolicy` 双端一致校验）**：
   - **KEDA SSRF 全路径封堵**：新增 `AllowedKEDATriggerTypes`（默认白名单 `["prometheus", "cron", "cpu", "memory"]`）；当 `type == "prometheus"` 时，`metadata.serverAddress` 留空自动注入集群 `--default-prometheus-address`，且在 `AllowCustomPrometheusAddress == false`（默认）时拒绝租户指定自定义地址；
   - **探针 SSRF 根治**：`ProbeSpec.HTTPGet` 不暴露 `host` 字段，kubelet 仅对 Pod 自身 IP 发起探测；
   - **主机网络与特权隔离**：`roles[].hostNetwork` 在 `AllowTenantHostNetwork == false`（默认）时直接拒绝；辅助容器强制注入非特权 `SecurityContext`（`runAsNonRoot=true`、`allowPrivilegeEscalation=false`、`drop=["ALL"]`）；
   - **镜像、Secret 与标签护栏**：保留 `AllowedEngineImagePrefixes`（覆盖 `roles[].image` 与 `volumes[].image.reference`）、`AllowedSidecarImagePrefixes`、`AllowedEPPImagePrefixes`、`RequireSecretMountLabel`、`RequireNonRoot`、CSI 白名单及保留标签前缀拦截。

---

## 3. 典型场景参考 YAML

### 3.1 单池部署（原生 OCI 模型卷 + KEDA 本地时区 Cron & 防抖 + 1:1 网关直出）

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: InferenceDeployment
metadata:
  name: qwen3-32b
  namespace: ai-serving
  labels:
    kueue.x-k8s.io/queue-name: prod-gpu
spec:
  servingPorts: [8000]
  volumes:
    - name: model
      mountPath: /models
      readOnly: true
      image:
        reference: ghcr.io/models/qwen3-32b:fp8
        pullPolicy: IfNotPresent
  roles:
    - name: serving
      image: vllm/vllm-openai:v0.9.2
      args:
        - --model=/models
        - --served-model-name=Qwen/Qwen3-32B
        - --tensor-parallel-size=4
      resources:
        cpu: "32"
        memory: 256Gi
        nvidia.com/gpu: "4"
      readinessProbe:
        httpGet:
          path: /health
          port: 8000
      autoscaling:
        minReplicas: 1
        maxReplicas: 6
        cooldownPeriod: 300
        scaleDownStabilizationSeconds: 300
        maxScaleDownPods: 1
        triggers:
          - type: prometheus
            metadata:
              query: avg(inference_pool_per_pod_queue_size{name="ipool-qwen3-32b",namespace="ai-serving"})
              threshold: "10"
          - type: cron
            metadata:
              timezone: Asia/Shanghai
              start: 0 9 * * 1-5
              end: 0 21 * * 1-5
              desiredReplicas: "3"
  epp:
    enabled: true
    replicas: 2
    failureMode: FailOpen
    priority: 100
  expose:
    gatewayRef:
      name: ai-gateway
      namespace: gateway-system
    modelNames: ["Qwen/Qwen3-32B"]
  availability:
    pdb:
      minAvailable: "1"
    preStopSleepSeconds: 15
    hardwareFaultHealing:
      autoIsolate: true
      autoEvict: true
```

### 3.2 `llm-d` 原生无独立 Router 的异构多机 P/D 分离（EPP + Leader-Only Sidecar + LWS Worker 异构命令 + Gang）

*(注：若采用 `sglang-router` 独立 Router 模式，只需增设一个 `router` 角色标 `ingress: true`，并将 `prefill` / `decode` 的 `ingress` 省略即可。)*

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: InferenceDeployment
metadata:
  name: deepseek-v3-pd
  namespace: ai-serving
  labels:
    kueue.x-k8s.io/queue-name: prod-reserved
spec:
  servingPorts: [8000]
  priorityClassName: high-priority-gpu
  volumes:
    - name: model
      mountPath: /models
      readOnly: true
      persistentVolumeClaim:
        claimName: shared-models-pvc
      subPath: deepseek-v3-fp8
  sidecars:
    - name: routing-proxy
      image: ghcr.io/llm-d/llm-d-routing-sidecar:v0.2.0
      roles: [decode]
      leaderOnly: true                          # 仅注入在 decode 角色的 LWS Leader Pod 上，Worker Pod 零冗余开销
      args: ["--port=8000", "--decoder-port=8001"]
      ports:
        - name: proxy
          containerPort: 8000
      readyCheck:
        httpGet:
          path: /healthz
          port: 8000
  roles:
    - name: prefill
      ingress: true
      replicas: 2
      groupSize: 1                              # 单机 8 卡 Deployment
      image: vllm/vllm-openai:v0.9.2
      args: ["--model=/models", "--port=8000", "--tensor-parallel-size=8"]
      podLabels:
        llm-d.ai/role: prefill
      resources:
        cpu: "64"
        memory: 512Gi
        nvidia.com/gpu: "8"
        rdma/hca: "4"
      nodeSelector:
        nvidia.com/gpu.product: NVIDIA-H20
      readinessProbe:
        httpGet:
          path: /health
          port: 8000
    - name: decode
      ingress: true
      replicas: 2
      groupSize: 2                              # 双机 16 卡 LeaderWorkerSet（仅 Leader Pod 挂 serving=true 与 readinessProbe）
      image: vllm/vllm-openai:v0.9.2
      script: |
        ray start --head --port=6379 && \
        vllm serve /models --port=8001 --tensor-parallel-size=8 --pipeline-parallel-size=2
      worker:                                   # LWS 无头 Worker 专属启动命令（若为 SGLang 同脚本模式则无需填写 worker 块）
        script: |
          ray start --address=${LWS_LEADER_ADDRESS}:6379 --block
      podLabels:
        llm-d.ai/role: decode
      resources:
        cpu: "64"
        memory: 512Gi
        nvidia.com/gpu: "8"
        rdma/hca: "4"
      nodeSelector:
        nvidia.com/gpu.product: NVIDIA-H800
      readinessProbe:
        httpGet:
          path: /health
          port: 8001
  epp:
    enabled: true
    replicas: 2
    failureMode: FailOpen
    configMapRef:
      name: epp-pd-profile-config
    args: ["--config-file=/etc/epp/config.yaml"]
  gangScheduling:
    provider: auto
  availability:
    rollout:
      maxSurge: 1
      maxUnavailable: 0
    hardwareFaultHealing:
      autoIsolate: true
      autoEvict: true
```

### 3.3 多版本灰度与流量镜像（直接使用上游标准 Gateway API `HTTPRoute`）

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: qwen3-canary-route
  namespace: ai-serving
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

---

## 4. 分阶段实施步骤（文件级落地清单）

### Phase 1：API Schema 重构与代码生成（`api/v1alpha1/` & `config/crd/`）
1. **删除废弃 CRD 类型文件**：
   - 删除 `api/v1alpha1/clusterinferenceflavor_types.go`
   - 删除 `api/v1alpha1/inferenceroute_types.go`
2. **重写唯一核心 CRD 定义**：
   - `api/v1alpha1/common_types.go`：清理 `TypedObjectRef`、`ExternalModelRef`、`ModelSource`、`PVCModelSource`、`RDMAMode*`、`AnnotationAllowCrossNamespace`、`AnnotationAllowedNamespaces`、`AnnotationLastActiveAt`、`LabelFlavor`、`LabelPDRole*`；保留标准工作负载/LWS/队列/隔离标签、`ObjectRef`、`RouteMatchSpec` 与 `SuspectedNodeFault` 事件常量。
   - `api/v1alpha1/inferencedeployment_spec.go`：落地 `InferenceDeploymentSpec`、`RoleSpec`、`WorkerExecSpec`、`ProbeSpec`（含 `GRPCProbeSpec`，无 `httpGet.host`）、`VolumeSpec`（含 `Image *corev1.ImageVolumeSource`）、`AuxContainerSpec`（解除 `roles` 与 `leaderOnly` 互斥）、`SidecarSpec`、`EPPSpec`、`ExposeSpec`、`AutoscalingSpec`、`KEDATriggerSpec`、`GangSchedulingSpec`、`AvailabilitySpec` 及全部 CEL `XValidation` 规则。
   - `api/v1alpha1/inferencedeployment_status.go`：移除 `Flavor`、`ActiveModelDigest`、`BoundModelCache`、`LastActiveTime`、`DeploymentPhaseWarmingCache`、`DeploymentPhasePreempting`；保留 `CurrentRevision`、`ReadySince`、`StartingStep`、`ResolvedTotalGPUs`、`WorkerSummary`、`Endpoints`、`Roles`（含 `Ingress`、`GroupSize`、实时回读的 `Resources`/`GPUs`/`GPUType`）。
   - `api/v1alpha1/inferencedeployment_types.go`：同步顶层 CEL 规则（多角色 `ingress` 存在性、`gangScheduling` 与 `minReplicas==0` 互斥、`volumes`/`initContainers`/`sidecars` 的 `roles[]` 引用校验）。
3. **更新 Kustomize 清单并生成**：
   - 更新 `config/crd/kustomization.yaml` 仅保留 `bases/inference.scclabs.dev_inferencedeployments.yaml`，删除其余两个旧 `bases/*.yaml`；
   - 执行 `make manifests generate` 自动同步 `zz_generated.deepcopy.go` 与 `charts/inference/templates/crd.yaml`。

### Phase 2：纯函数编译器重构与瘦身（`pkg/compiler/`）
1. **直接删除已退役模块**：
   - 删除 `pkg/compiler/flavor.go`、`pkg/compiler/engine_profile.go`、`pkg/compiler/networkpolicy.go`、`pkg/compiler/lifecycle.go`（`TTLSecondsAfterReady` 简化为 20 行纯函数）。
2. **核心编译管线更新**：
   - `role_plan.go`：`groupSize >= 2` 编译为 `LeaderWorkerSet`（`PodsPerReplica = groupSize`），`groupSize == 1` 编译为 `Deployment`；单角色默认 `ServesTraffic = true`，多角色按 `role.Ingress != nil && *role.Ingress` 判定；移除全部 `FlavorSpec`、`TP/PP` 与 `RoleKind` 分支。
   - `volumes.go`：移除 `ModelMountSpec` 与 `buildModelFetcherInitContainer`；自动挂载 `/dev/shm`（按 `role.ShmRatio` 或默认 `0.5`）后，统一遍历 `spec.Volumes`（支持 6 种原生卷源与 `roles[]` 过滤）；支持 `auxMatchesRole` 同时应用 `roles[]` 与 `leaderOnly` 过滤。
   - `pod_builder.go`、`probes.go` & `workload.go`：
     - 支持 LWS Worker 使用 `role.Worker` 覆盖 `command`/`args`/`script`；在 LWS Worker Pod 上跳过 `StartupProbe` 与 `ReadinessProbe`（仅保留可选 `LivenessProbe`）；
     - 当 `role.HostNetwork == true` 时自动设置 `PodSpec.DNSPolicy = corev1.DNSClusterFirstWithHostNet`；
     - 将 `Availability.Rollout` 同步映射至 `Deployment.spec.strategy.rollingUpdate` 与 `LeaderWorkerSet.spec.rolloutStrategy.rollingUpdateConfiguration`。
   - `llmd.go` & `gateway.go`：
     - 移除 `CompileInferenceRoute`；
     - 主 `<name>` Service 严格只暴露 `EffectiveServingPorts(svc)`（不再混入内部角色附加端口）；每个多角色自动渲染 `<name>-<role>` 内部 Service；`ports[].expose: true` 继续渲染独立端口 Service 并汇总至 `status.endpoints[]`；
     - `renderInferencePool` 渲染多端口 `spec.targetPorts[]` 与 `endpointPickerRef.failureMode`；
     - `renderEPPDeployment` 支持 `epp.replicas`、`epp.configMapRef`（挂载 `/etc/epp`）、`epp.args`、`epp.env`、`epp.resources`，且在 Worker `minReplicas == 0` 缩零期间保持 EPP 常驻（仅在 `Suspend` 或 TTL 停止时缩 0）。
   - `autoscaling.go`：直通渲染 `Autoscaling.Triggers`（`type == "prometheus"` 且缺省 `serverAddress` 时自动填入集群 `defaultPromAddr`）；将 `ScaleDownStabilizationSeconds` 与 `MaxScaleDownPods` 编译至 `spec.advanced.horizontalPodAutoscalerConfig.behavior.scaleDown`；移除跨午夜 Cron 拆分器与 `HTTPScaledObject` 旧耦合。
   - `gang.go`：跨所有角色按 `minReplicas × groupSize` 汇总 `PodGroup` 的 `minMember` 与 `minResources`，并统一继承顶层 `spec.priorityClassName`。
   - `validate.go` & `security.go`：实施 `AllowedKEDATriggerTypes` 白名单、`prometheus` Trigger `serverAddress` 防篡改、OCI `volumes[].image.reference` 镜像前缀白名单、`AllowTenantHostNetwork`、路径安全与保留标签护栏。

### Phase 3：控制器、Webhook、Manager 与指标瘦身（`internal/`、`pkg/`、`cmd/`）
1. **移除外部 SPI、多池路由与后台探针依赖**：
   - 删除 `pkg/spi/` 与 `internal/adapters/`；
   - 删除 `internal/controller/inferenceroute_controller.go`、`internal/controller/flavor.go` 及 `ReferenceGrantIndex`。
2. **升级 `InferenceDeploymentReconciler` 与单一 Validating Webhook**：
   - `inferencedeployment_controller.go`、`applier.go` & `status.go`：移除 `Flavor`、`ModelSource` 预热与 `NetworkPolicy` 调谐；保留 `FingerprintCache`、SSA 无冲突 `replicas` 协同、动态角色孤儿回收（`Keep*` 集合）与 O(1) Informer 实时资源/GPU 回读；
   - `fault_healing.go`：移除 `CapacityPolicyPreemptible` 分支；当故障节点影响带有 `leaderworkerset.x-k8s.io/name` 与 `leaderworkerset.x-k8s.io/group-index` 的任一 LWS Pod（含 Worker）时，在本地缓存中查找同 LWS、同 `group-index` 的 Leader Pod 一并标记 `isolated=true` 并摘除 `serving=true` 标签，同时发射 `SuspectedNodeFault` 事件；
   - `webhooks.go`：**删除 `InferenceDeploymentDefaulter`（Mutating Webhook）与 `InferenceRouteValidator`**，全仓仅注册单一 Fail-Closed `InferenceDeploymentValidator`；
   - `internal/metrics/`：移除 `InferenceRoute` 相关指标及已废弃的 `WarmingCache` / `Preempting` Phase 枚举。
3. **清理 `pkg/manager/setup.go` 与 `cmd/config.go` 废弃配置项**：
   - 删除 `SpotTolerationKey`、`DefaultRDMAMode`、`DefaultStorageInitializerImage`、`EnablePrometheusActivityProbe`、`ActivityProbe*`、`TenantLabelKey`、`AllowedFetcherImagePrefixes`、`AllowedPrometheusHosts`、`AllowCustomMetricQueries`、`ModelResolver`、`FlavorResolver`、`EngineProfiles`；
   - 新增 `DefaultEPPEnabled bool`（默认 `true`）与 `SecurityPolicy.AllowedKEDATriggerTypes []string`。

### Phase 4：Helm Chart、RBAC、文档样例与一致性门禁更新（`charts/`、`config/`、`hack/`、`AGENTS.md`）
1. **Helm Chart 与最小化 RBAC**：
   - 更新 `charts/inference/templates/webhook.yaml`（移除整个 `MutatingWebhookConfiguration` 及 `inferenceroutes` 准入规则，仅保留 `ValidatingWebhookConfiguration`）；
   - 更新 `charts/inference/templates/rbac.yaml` 与 `_helpers.tpl`（移除 `inferenceroutes`、`clusterinferenceflavors`、`networkpolicies`、`referencegrants`、`http.keda.sh` 等多余权限）；
   - 精简 `charts/inference/values.yaml`、`values-production.yaml`、`values-external-webhook.yaml`、`templates/configmap.yaml`，并将 `Chart.yaml` 升至 `0.9.0`。
2. **文档、红线、样例与门禁脚本同步**：
   - 重写 `config/samples/` 样例集（单机极简、OCI 模型 + KEDA、独立 Router P/D、`llm-d` 原生 EPP + Leader-Only Sidecar P/D、RL Headless 协同、原生 `HTTPRoute` 多池灰度样例）；
   - 同步更新 `AGENTS.md`（移除 `flavorRef` 旧红线，确立单 `InferenceDeployment` 零黑盒红线）、`README.md` 与 `docs/{architecture,crd,deployment,development,operations,quickstart}.md`；
   - 更新 `hack/check-consistency.sh`（校验无 MutatingWebhook 残留、禁止 `ClusterInferenceFlavor` / `InferenceRoute` / `ModelSource` / `EngineProfile` 回流）及 `Makefile` 中的 `fuzz` 目标函数名。

### Phase 5：全量自动化测试与静态门禁
按序执行并通过全套本地校验命令：
```bash
make manifests generate fmt vet
make check-consistency
make lint
make test-race
make fuzz
make test-e2e
make helm-lint helm-template
```

### Phase 6：开发集群 `bz1-dev1` 端到端实测
1. 构建开发镜像并在 `bz1-dev1` 集群升级 `inference-system/inference`（同步单一 CRD 与单一 Validating Webhook，清理旧 `inferenceroutes` / `clusterinferenceflavors` CRD）；
2. 在临时测试命名空间逐项实测：
   - CEL 与 Webhook 负向拦截（无 `ingress` 多角色、`gangScheduling` + `minReplicas: 0` 死锁组合、未授权 KEDA Trigger 类型或自定义 Prometheus `serverAddress`、租户直开 `hostNetwork`、非法卷挂载路径、保留标签前缀）；
   - 单角色 `InferenceDeployment` + OCI/PVC 卷 + `expose` 直出 `HTTPRoute` + 主 Service 端口隔离 + `status.resolvedTotalGPUs` / `endpoints[]` 实时回读 + `suspend` 挂起恢复；
   - 多角色异构 P/D 分离（`groupSize: 1` `Deployment` + `groupSize: 2` `LeaderWorkerSet` 含 `worker` 异构命令与 `leaderOnly` Sidecar + Volcano `PodGroup` + 多副本 EPP）；
   - KEDA `ScaledObject`（默认集群 Prometheus 注入 + `Asia/Shanghai` Cron + HPA `scaleDown.stabilizationWindowSeconds` 渲染验证）；
   - LWS Worker 节点模拟故障 condition 触发同组 Leader 秒级联动摘流与 `SuspectedNodeFault` 事件；
3. 清理全部临时测试资源后提交 PR。
