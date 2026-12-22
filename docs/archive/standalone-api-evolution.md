> **归档说明**：本文档为历史演进设计规范（WS-1 ~ WS-7），部分历史概念（如内建 `modelhub`/`workspace` 适配器、`EPPMode=Shared` 等）已按 [`../implementation-plan.md`](../implementation-plan.md) 剥离或重构；当前生效架构与接口请以 [`../architecture.md`](../architecture.md) 与 [`../crd.md`](../crd.md) 为准。

# 独立运行与纯机制化接口演进实施规范

本文档将 `infersvc` **“只提供机制、不绑定特定框架与上层应用（Mechanism, not Policy）”** 以及 **“作为零私有依赖独立项目开箱即用（Standalone-First）”** 的架构设计转化为可分步落地的工程实施手册。

---

## 1. 设计目标与云原生底座分层边界

### 1.1 对标火山引擎 veMLP 与阿里云 PAI 的职责边界

对标成熟的云原生 AI 基础设施分层，`infersvc` 严格定位于 **“Kubernetes 分布式推理工作负载与流量编排内核”**，不越界承担上层 MaaS 资产管理或 RL 训练框架内部的数据面高频通信：

| 层次与场景 | 上层应用 / 训练框架职责（`infersvc` **越界层，予以剥离**） | `infersvc` 核心底座职责（**只提供通用机制**） |
| --- | --- | --- |
| **MaaS 与多 LoRA 推理**<br>*(参考火山方舟 + veMLP / 阿里云百炼 + PAI-EAS)* | **方舟 / 百炼层**：管理微调 LoRA 资产目录、校验 Base Digest 与 Rank 兼容性、商业计费与租户配额（对应下线 **`LoRABinding` CRD** 与 **`spec.multiLoRA`**）。 | **veMLP / PAI-EAS 底座层**：提供共享动态存储卷（`volumes`）、通用辅助容器编排（`sidecars`，承载 `llm-d` `lora-syncer` 等）、多逻辑模型名网关路由（`ModelRoute.spec.modelNames` + `llm-d` EPP 指标亲和选点）。 |
| **RL 训推分离与权重同步**<br>*(参考 veMLP + `verl` / PAI-DLC + `ChatLearn` & `ROLL`)* | **`verl` / `ROLL` 运行时层**：Ray/gRPC 点对点高频屏障协调、异步新鲜度反压（Staleness Control）、跨并行策略张量分桶重分片（TP/PP Re-sharding）与 NCCL/NIXL 集合广播（对应下线 **`RolloutChannel` CRD**）。 | **基础设施编排层**：编排异构 GPU 推理池、RDMA 高速网络、Gang 成组调度、**全拓扑 GPU Worker Headless 直连发现**、**对端训练集群 `NetworkPolicy` 高速端口放行**，以及低频 `checkpointSubPath` / `ModelRoute` 双池无损切流。 |

| **流量路由与高可用容灾**<br>*(参考 PAI-EAS 单服务直出 + 多服务组路由 / Gateway API)* | **七层通用网关策略层**：鉴权、Token 限流、商业可见性、通用 L7 跨域/重写 Filter（交由 Gateway API 原生策略或上层 AI Gateway 处理，下线 `visibility` / `cors` 封装）。 | **双层流量编排层**：① **单池 1:1 快捷直出**（`InferenceService.spec.expose` 在 `Compile()` 内顺带渲染单池 `HTTPRoute`，单 YAML 开箱即用）；② **多池 1:N 独立路由**（精简版 `ModelRoute` 专职异构池灰度、多模型名汇聚与 Spot 抢占预警零泄漏主动切流 `autoFailover`）。 |

### 1.2 核心演进目标

1. **核心 CRD 极致提纯与单池极简体验兼得**：下线越界的 `LoRABinding` 与 `RolloutChannel` 两个控制器与 CRD，剥离 `PoolMode`、`BillingMode`、`Visibility`、`Rollout.Action` 等商业与命令式字段，将项目收敛为 **2 个核心业务空间原语（`InferenceService` 支持可选 1:1 `spec.expose` 单池直出 + 精简版 `ModelRoute` 专职 1:N 跨池灰度与 `autoFailover` 容灾）+ 1 个内置集群级只读硬件规格（`ClusterInferenceFlavor`）**。
2. **不绑定单一推理框架与硬件厂商**：消除编译器内对 `vllm` CLI 参数、`ray start` Shell 脚本、`VLLM_CACHE_SALT`、`nvidia.com/gpu` 及 `rdma/hca` 的硬编码，转为声明式 `EngineProfile` 与通用异构加速设备资源契约。
3. **零外部私有平台强依赖**：清理公共 API 与默认参数中的 `*.scclabs.dev` 外部系统印记与私有 `model-fetcher` 镜像耦合；原生支持 Kubernetes `ImageVolume`（OCI 模型卷）与内置 `ClusterInferenceFlavor`。
4. **开放极简 Go SDK 扩展边界（SPI）**：将仅剩的 3 个纯粹底层扩展接口提炼至公开的 `pkg/spi` 与 `pkg/manager`，支持第三方以 Go Library 方式嵌入或定制，无需 Fork 仓库。

### 1.3 实施红线（继承自 `AGENTS.md`）

- **禁止手工编辑生成物**：修改 `api/*/*_types.go` 或 `+kubebuilder` 标记后，必须执行 `make manifests generate` 自动同步 `config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`zz_generated.*.go` 与 `charts/infersvc/templates/crd.yaml`。
- **Flavor / InstanceType 只读内存展开**：集群级规格模板仅在 Reconcile 内存中合并计算并回写 `status`，严禁改写用户 `spec`；目标缺失或适配器未启用时以 `FlavorUnavailable` / `InstanceTypeUnavailable` 降级且不渲染工作负载。
- **最小权限与零冗余缓存**：随着 `LoRABinding` 与 `RolloutChannel` 下线，同步收缩控制器对 `ConfigMap`（写权限与全局缓存）及 `EndpointSlice` 的多余 RBAC 与 Informer 内存占用。
- **全量校验门禁**：每个实施单元（Workstream）合入前必须通过 `make manifests generate fmt vet && make check-consistency && make lint && make test-race && make fuzz && make helm-lint helm-template`。

---

## 2. 分阶段实施路线图与依赖关系

整体演进拆分为 **7 个独立可交付、单职责的 PR 级工作流（Workstream）**，按 **“先开放纯净 SPI 与修复生命周期契约（零 CRD 破坏） → 补齐容器/发现/引擎/硬件/路由通用机制（向后兼容扩展） → 下线越界 CRD 与商业字段（`v1alpha2` 提纯）”** 推进：

```text
Phase 1: 运行时契约修复与纯净公开 SPI（零 CRD 破坏）
  ├─ WS-1: 开放极简 pkg/spi 编程扩展层（仅 3 个核心接口）与可嵌入 Manager Builder
  └─ WS-2: 修复 Lifecycle 空闲探测契约（ActivityProbe）并将灰度职责收口至 ModelRoute

Phase 2: 容器、网络发现、框架、硬件与网关机制通用化（CRD 向后兼容扩展）
  ├─ WS-3: 补齐通用 Sidecar 容器、全拓扑 Headless Worker 直连发现与对端 NetworkPolicy（承接多 LoRA 与 RL 训推分离）
  ├─ WS-4: 声明式 EngineProfile 注册表与异构加速卡/高速网络设备模型解耦
  ├─ WS-5: 模型源（原生 OCI ImageVolume + ExternalRef）、内置 ClusterInferenceFlavor 与私有域名清理
  └─ WS-6: 单池 1:1 快捷暴露（InferenceService.spec.expose）、精简版 ModelRoute 1:N 编排与 KEDA 原生 Cron 编译

Phase 3: 顶层 Schema 极致提纯（v1alpha2 演进）
  └─ WS-7: 下线 LoRABinding 与 RolloutChannel 两大越界 CRD，瘦身 ModelRoute（移除 visibility/cors），清理 PoolMode / BillingMode / MultiLoRA / Rollout.Action 并收缩 RBAC 与 Informer
```

---

## 3. 各工作流详细实施规范

### WS-1：开放极简公开 Go SPI 扩展层（`pkg/spi`）

#### 现状问题
`internal/ports/ports.go` 位于 `internal/` 下，外部 Go Module 无法 import 并注入自定义模型中心或算力规格解析器。

#### 目标接口设计
新建 `pkg/spi/` 包，**仅导出 3 个经得起长期演进的底层机制接口**（计划下线的 `AdapterArtifactResolver` 与 `rollout.Coordinator` 保留在 `internal/` 维持 `v1alpha1` 过渡，绝不污染公开 SPI）：

```go
// pkg/spi/spi.go
package spi

import (
	"context"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

type ModelMountResult struct {
	Mount   inferpack.ModelMountSpec
	Ready   bool
	Reason  string
	Message string
}

type AuthorizeCrossNamespaceFunc func(
	ctx context.Context,
	reader client.Reader,
	srcNS, srcGroup, srcKind string,
	targetObj client.Object,
	targetGroup, targetKind, targetNS, targetName string,
) (bool, error)

// 1. 模型源解析扩展点（对接 PVC / OCI ImageVolume / 对象存储 / 任意外部模型仓库）
type ModelSourceResolver interface {
	ResolveModel(ctx context.Context, svc *v1.InferenceService) (ModelMountResult, error)
}

// 2. 集群算力规格只读解析扩展点（对接内置 ClusterInferenceFlavor / Kueue ResourceFlavor / Workspace InstanceType）
type FlavorResolver interface {
	ResolveFlavor(ctx context.Context, ref v1.TypedObjectRef) (shape inferpack.InstanceTypeShape, resourceVersion string, err error)
}

// 3. 服务流量活跃度探测扩展点（供 idleStopSeconds 闲置自动关停使用）
type ActivityProbe interface {
	LastActiveTime(ctx context.Context, svc *v1.InferenceService) (*time.Time, error)
}
```

#### 逐文件实施步骤
1. **新增 `pkg/spi/spi.go`**：导出上述 3 个核心接口、`ModelMountResult` 及标准 `Reason*` 常量。
2. **新增 `pkg/manager/setup.go`**：封装 `RegisterControllers(mgr ctrl.Manager, opts Options) error`，允许外部二进制注入自定义 `spi.*` 与 `EngineProfileRegistry` 组装独立 Operator，让 `cmd/main.go` 退化为薄启动入口。
3. **更新内部引用**：将 `internal/adapters/{builtin,modelhub,workspace}` 与 `internal/controller` 切换至 `pkg/spi`。

#### 验收标准
- 编写独立包测试（`pkg/manager/setup_test.go`），验证外部 Go 包仅依赖 `pkg/spi` + `pkg/manager` 即可注入自定义 `ModelSourceResolver`、`FlavorResolver` 与 `ActivityProbe` 启动控制器。

---

### WS-2：修正声明式生命周期与灰度路由契约

#### 现状问题
1. `internal/controller/inferenceservice_controller.go` 在 `Ready` 分支中每满 5 分钟无条件将 `status.lastActiveTime` 覆盖为 `now`，导致只要存在任意调谐事件，`spec.lifecycle.idleStopSeconds`（>300s）永远不会触发关停，且缺少真实的流量活跃度采集机制。
2. `InferenceService.spec.rollout` 内部维护命令式 `action: "promote" | "rollback"`，既不改写主 `spec.engine`（无法真正晋升），生成的 `<svc>-canary` Service 也未被 `InferencePool` 或 `ModelRoute` 消费，造成职责重叠与灰度断链。

#### 目标设计
1. **真实活跃度探测机制（`spi.ActivityProbe`）**：
   - 删除 `inferenceservice_controller.go` 中假刷新 `status.lastActiveTime` 的逻辑；仅在 `ReadySince` 首次建立时提供基准时间（`EvaluateLifecycle` 在 `LastActiveTime == nil` 时自动回退至 `ReadySince`）。
   - 提供两个内置 `spi.ActivityProbe` 实现：
     - `AnnotationHeartbeatProbe`（默认零依赖）：读取外部网关/Activator 更新的注解 `infer.scclabs.dev/last-active-at`（RFC3339 时间戳），避免外部组件直接写 `/status` 造成乐观锁冲突。
     - `PrometheusActivityProbe`（配置 `--enable-prometheus-activity-probe` 时启用）：通过可配置 PromQL 判定近期请求活跃度并由控制器单点回写 `status.lastActiveTime`。
2. **灰度职责收口至 `ModelRoute`**：
   - 标记废弃 `InferenceService.spec.rollout.action` 与 `canaryEngineOverrides`（`InferenceService` 仅保留标准 `RollingUpdate` 的 `maxSurge` / `maxUnavailable`）。
   - 多版本金丝雀发布统一通过创建两个独立 `InferenceService`（如 `qwen3-v1`、`qwen3-v2`）并由 `ModelRoute.spec.backends[].weight` 控制流量比例，完全符合 GitOps 声明式模型且天然打通 `InferencePool` 与 `autoFailover`。

#### 逐文件实施步骤
1. **修改 `internal/controller/inferenceservice_controller.go`**：移除 5 分钟自刷新逻辑；接入 `r.ActivityProbe.LastActiveTime(ctx, &svc)`。
2. **新增 `internal/adapters/activity/{annotation.go,prometheus.go}`**：实现两种内置 `ActivityProbe`（Prometheus 客户端复用 `pkg/inferpack.ValidateHTTPURLNoSSRF`）。
3. **更新样例与废弃标记**：在 `api/v1alpha1/inferenceservice_types.go` 为 `Canary`、`CanaryEngineOverrides`、`Action` 添加 `Deprecated` 注释，将 `config/samples/infer_v1alpha1_inferenceservice_canary_hardened.yaml` 调整为标准滚动升级 / `ModelRoute` 双后端灰度示例。

#### 验收标准
- 新增回归单测：当 `idleStopSeconds: 600` 时，模拟第 310 秒触发无关 Node/Pod Reconcile 事件，验证 `LastActiveTime` **不会**被重置，且在第 600 秒准时进入 `Stopped`（`Reason=AutoStoppedByIdle`）。
- 验证更新 `infer.scclabs.dev/last-active-at` 注解或 Prometheus 返回活跃流量时，`LastActiveTime` 正常推进并顺延关停窗口。

---

### WS-3：补齐通用 `Sidecar`、全拓扑 Worker 直连发现与对端 `NetworkPolicy` 机制

本工作流用 **3 个零框架绑定的 Kubernetes 原生基础设施机制**，完整替代原先越界且在多机/PD 分离拓扑下存在断链的 `LoRABinding` 与 `RolloutChannel`。

#### 现状问题
1. `InferenceService` 只允许渲染单个 `engine` 容器，用户无法挂载 `llm-d` 标准 `lora-syncer`、权重同步代理或监控 Sidecar。
2. 主 Service 仅选择 `infer.scclabs.dev/serving=true` 的入口 Pod（漏掉了 `MultiNode` LWS 的全部 Worker GPU Pod，且在启用 `disaggregatedRouter` 的 P/D 分离模式下仅选中无状态的 `pd-router`），外部 RL 训练框架（如 `verl`、`ROLL`、`OpenRLHF`）无法发现全部真实 GPU Worker 建立点对点控制与 NCCL/NIXL 集合通信。
3. `pkg/inferpack/networkpolicy.go` 对跨命名空间 `allowedIngressNamespaces` 硬编码只放行 `servingPort`（8000），阻断了跨命名空间训练集群访问推理 Worker 的 `extraPorts`（控制端口、NIXL/RDMA 握手端口）。

#### 目标设计

##### A. 通用 `Sidecar` / `InitContainer` 容器扩展（承接动态多 LoRA 等辅助能力）
在 `api/v1alpha1/inferenceservice_types.go` 中新增：

```go
// InferSidecarSpec 声明挂载至推理工作负载 Pod 的辅助容器（如 LoRA 动态同步器、对象存储热拉取器等）。
type InferSidecarSpec struct {
	// Container 定义标准 Kubernetes 容器规格（自动强制注入非特权 SecurityContext）。
	Container corev1.Container `json:"container"`
	// TargetRoles 限定该 Sidecar 注入的拓扑角色（如 ["serving", "decode", "leader"]）；为空时注入全部引擎 Worker Pod。
	// +optional
	TargetRoles []string `json:"targetRoles,omitempty"`
	// ShareModelVolume 为 true（默认）时自动挂载与主引擎一致的 /models 权重卷及 spec.volumes。
	// +kubebuilder:default=true
	// +optional
	ShareModelVolume *bool `json:"shareModelVolume,omitempty"`
}
```
- `InferenceServiceSpec` 新增 `initContainers []corev1.Container` 与 `sidecars []InferSidecarSpec`。
- **安全约束**：`SecurityPolicy` 强制覆写所有辅助容器 `AllowPrivilegeEscalation=false`、`Capabilities.Drop=["ALL"]`，校验挂载路径与 Secret 授权标签，并支持 `AllowedSidecarImagePrefixes` 镜像白名单。

##### B. 全拓扑 GPU Worker 直连服务发现机制（承接 `verl` / `ROLL` 训推分离数据面）
在 `api/v1alpha1/inferenceservice_types.go` 中新增 `InferDiscoverySpec`：

```go
// InferDiscoverySpec 配置面向外部协同系统（如分布式 RL 训练框架）的 Pod 级直连服务发现。
type InferDiscoverySpec struct {
	// HeadlessService 为 true 时渲染 <name>-workers Headless Service (clusterIP: None)，
	// 选中该服务下全部真实 GPU 引擎 Worker Pod（含 SingleNode、MultiNode LWS Leader+Worker、Disaggregated Prefill+Decode，
	// 严格排除 pd-router、canary 与 epp），供外部训练控制器通过 DNS SRV 或 EndpointSlice 直连全部 GPU 节点。
	// +optional
	HeadlessService bool `json:"headlessService,omitempty"`
	// PublishNotReadyAddresses 控制是否在 Pod 就绪前发布 DNS 记录（用于分布式进程组提前建链握手）。
	// +optional
	PublishNotReadyAddresses bool `json:"publishNotReadyAddresses,omitempty"`
}
```
- 为所有引擎 GPU Worker Pod 统一打上中立标签 `infer.scclabs.dev/engine-worker: "true"`（`pd-router` 与 `epp` 不打该标签），`<name>-workers` Headless Service 通过 `{infer.scclabs.dev/service: <name>, infer.scclabs.dev/engine-worker: "true"}` 精确覆盖全拓扑每一个 GPU Worker，并暴露 `servingPort` + 全部 `extraPorts`。

##### C. 精细化对端入站 `NetworkPolicy` 放行机制
在 `InferNetworkPolicySpec` 中新增 `extraIngressRules`（或支持授权对端访问 `extraPorts`）：

```go
// InferNetworkPeerRule 允许特定命名空间/Pod（如 RL 训练集群）访问推理 Worker 的指定端口或全部 extraPorts。
type InferNetworkPeerRule struct {
	// Namespace 匹配对端命名空间（kubernetes.io/metadata.name）。
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// PodSelector 可选进一步收敛对端 Pod 标签（如选中特定训练作业 Pod）。
	// +optional
	PodSelector *metav1.LabelSelector `json:"podSelector,omitempty"`
	// AllowExtraPorts 为 true 时放行 servingPort 及 spec.extraPorts 中声明的全部端口（如控制与 Rendezvous 端口）。
	// +optional
	AllowExtraPorts bool `json:"allowExtraPorts,omitempty"`
	// Ports 可选显式指定放行的端口列表。
	// +optional
	Ports []InferPort `json:"ports,omitempty"`
}
```

#### 逐文件实施步骤
1. **修改 `api/v1alpha1/inferenceservice_types.go`**：新增 `InferSidecarSpec`、`InferDiscoverySpec`、`InferNetworkPeerRule` 及 `InferenceServiceSpec.{InitContainers,Sidecars,Discovery}`。
2. **修改 `pkg/inferpack/topology.go`、`pkg/inferpack/llmd.go`、`pkg/inferpack/compile.go`**：
   - 在 `buildWorkerPodTemplate` 中注入 `infer.scclabs.dev/engine-worker: "true"`、`initContainers` 与按角色过滤的 `sidecars`；
   - 新增 `RenderWorkersHeadlessService(svc)` 并在未启用时加入 `plan.PruneServices`。
3. **修改 `pkg/inferpack/networkpolicy.go`、`pkg/inferpack/security.go`**：渲染 `InferNetworkPeerRule` 并对 `sidecars`/`initContainers` 执行与主容器同等级的纵深安全校验。
4. **新增无绑定样例**：在 `config/samples/` 新增两个纯机制样例（① `sidecars` + 动态卷多 LoRA 样例；② `discovery.headlessService` + RDMA + `extraPorts` 训推分离推理池样例）。

#### 验收标准
- 单测验证：在 `MultiNode`（LWS）与启用 `disaggregatedRouter` 的 `Disaggregated` 拓扑下，`<name>-workers` Headless Service 精确选中 Leader+Worker 或 Prefill+Decode GPU Pod，且绝不选中 `pd-router` 与 `epp`。
- 单测验证：配置 `InferNetworkPeerRule` 后，生成的 `NetworkPolicy` 仅对指定训练 Namespace + PodSelector 开放 `extraPorts`，对普通 `allowedIngressNamespaces` 仍严格只开放 `servingPort`。

---

### WS-4：声明式 `EngineProfile` 注册表与异构加速设备解耦

#### 现状问题
1. `pkg/inferpack/topology.go`、`autoscaling.go`、`probes.go` 通过 `switch engineType` 硬编码 vLLM CLI 参数、`ray start` Shell 脚本与 `VLLM_CACHE_SALT`；非 vLLM 引擎设置高级字段会被静默丢弃。
2. 硬件资源硬编码 `nvidia.com/gpu`、`nvidia.com/gpu.product`（大小写启发式猜测）与 `rdma/hca`。

#### 目标设计

##### A. 声明式 `EngineProfile` 注册机制
在 `pkg/inferpack/engine_profile.go` 中抽离引擎差异，彻底消除分散的 `switch engineType`：

```go
type EngineCapabilities struct {
	MaxModelLen          bool
	GPUMemoryUtilization bool
	PreciseKVCacheEvents bool
	CPUOffload           bool
	ExpertParallel       bool
}

type EngineProfile struct {
	Name                 string
	DefaultCommand       []string
	BuildArgs            func(ctx EngineRenderContext) []string
	BuildMultiNodeSpec   func(ctx EngineRenderContext, role MultiNodeRole) (command []string, args []string, err error)
	DefaultReadinessPath string
	DefaultLivenessPath  string
	CacheSaltEnvVar      string // 如 vLLM 为 "VLLM_CACHE_SALT"，无对应机制的引擎留空
	DefaultKVCachePromQL func(svcName, namespace string) string
	Capabilities         EngineCapabilities
}
```
- 内置注册 `vllm`、`vllm-mp`（无 Ray 原生多进程分布式）、`sglang`、`triton`、`custom`，开放 `EngineProfileRegistry` 允许通过 `pkg/manager` 或配置文件注册 `trtllm`、`llamacpp`、`mindie` 等任意引擎。
- `InferEngineSpec.Type` 去掉 CRD 封闭 `Enum` 限制；当某 Profile 不支持某高级字段（且用户未显式覆盖 `args`）时，在校验阶段明确报错而非静默忽略。

##### B. 异构加速卡与高速网络通用资源模型
在 `api/v1alpha1/common_types.go` 的 `WorkerResources` 中新增通用结构（保留原 `gpus` / `rdmaHCA` 作为向后兼容简写）：

```go
type AcceleratorSpec struct {
	// ResourceName 默认 "nvidia.com/gpu"，可配置 "amd.com/gpu"、"huawei.com/Ascend910"、"google.com/tpu" 等。
	// +kubebuilder:default="nvidia.com/gpu"
	// +optional
	ResourceName string `json:"resourceName,omitempty"`
	// +kubebuilder:validation:Minimum=0
	Count int32 `json:"count"`
	// ProductLabelKey 显式指定节点型号标签键（为空时不隐式猜测注入 nvidia.com/gpu.product）。
	// +optional
	ProductLabelKey string `json:"productLabelKey,omitempty"`
	// +optional
	ProductLabelValue string `json:"productLabelValue,omitempty"`
	// ResourceClaimTemplateName 可选对接 Kubernetes DRA (Dynamic Resource Allocation)。
	// +optional
	ResourceClaimTemplateName string `json:"resourceClaimTemplateName,omitempty"`
}

type NetworkDeviceSpec struct {
	// ResourceName 默认 "rdma/hca"，可配置 "vpc.amazonaws.com/efa" 等。
	// +kubebuilder:default="rdma/hca"
	// +optional
	ResourceName string `json:"resourceName,omitempty"`
	// +kubebuilder:validation:Minimum=0
	Count int32 `json:"count,omitempty"`
	// +kubebuilder:validation:Enum=IB;Multus;HostNetwork
	// +optional
	Mode string `json:"mode,omitempty"`
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
	// EnvOverrides 按网络栈注入通信环境变量（替代硬编码 NCCL_*）。
	// +optional
	EnvOverrides map[string]string `json:"envOverrides,omitempty"`
}
```

#### 逐文件实施步骤
1. **新增 `pkg/inferpack/engine_profile.go`**：收敛 `topology.go`、`probes.go`、`autoscaling.go` 中的引擎差异逻辑。
2. **修改 `api/v1alpha1/common_types.go`、`api/v1alpha1/inferenceservice_types.go`**：新增 `AcceleratorSpec`、`NetworkDeviceSpec`，放开 `EngineType` 封闭枚举。
3. **修改 `pkg/inferpack/topology.go`、`pkg/inferpack/gang.go`、`pkg/inferpack/instancetype.go`**：按归一化后的资源键计算 Pod `resources` 与 `PodGroup.minResources`。

#### 验收标准
- 单测验证：`amd.com/gpu` + `vpc.amazonaws.com/efa` + 动态注册 `trtllm` Profile 全链路渲染 Deployment / LWS / PodGroup / KEDA 无任何 `nvidia.com/gpu` 或 `vllm` 硬编码残留。

---

### WS-5：模型源、算力规格与私有平台印记解耦（独立项目开箱即用）

#### 现状问题
1. `ModelRef` 混杂了 ModelHub 专有字段 `name`，且 `storageUri` 默认依赖未开源规范的私有镜像 `ghcr.io/scclabs/model-fetcher:v0.1.0`。
2. `instanceTypeRef` 仅支持 `workspace.scclabs.dev/v1alpha1 InstanceType`，独立部署集群缺少内置算力规格 CRD，无法在无 `workspace` 组件时使用规格复用与受控 `HostNetwork`。
3. `api/v1alpha1/common_types.go`、`pkg/inferpack/topology.go`、`internal/controller/fault_healing.go`、`cmd/main.go` 硬编码了 `workspace.scclabs.dev/*`、`scclabs.dev/spot`、`nodehealth.scclabs.dev/unhealthy`、`trainjob.scclabs.dev` 等私有域名默认值。

#### 目标设计

##### A. 原生 OCI `ImageVolume` 与插件化 `ExternalRef` 模型源
1. **原生 OCI 模型镜像卷（`ociImage`）**：利用 Kubernetes 原生 `corev1.ImageVolumeSource`，由 kubelet / CRI 直接挂载并复用节点镜像缓存，**免除私有 `model-fetcher` InitContainer 与 `EmptyDir` 双倍空间拷贝**。
2. **通用外部模型中心引用（`externalRef: *ExternalModelRef`）**：将原 `modelRef.{name,version}` 泛化为通用外部模型引用（`{apiGroup, kind, namespace, name, version}`，可对接 Kubeflow Model Registry、Fluid `Dataset` 或可选 ModelHub `ClusterModel`/`Model` Adapter），核心 API 不再出现特定私有平台名词。
3. **中立化 Storage Initializer 契约**：保留 `storageUri` 时，改为通过 `--default-storage-initializer-image` 配置拉取器镜像，并注入标准环境变量（`STORAGE_URI`、`MOUNT_PATH`、`CREDENTIALS_DIR`）兼容社区开源拉取器。

##### B. 内置集群级只读 `ClusterInferenceFlavor` 与通用 `FlavorRef`
1. 新增轻量集群级 CRD `ClusterInferenceFlavor`，包含 `accelerator`、`networkDevice`、`cpu`、`memory`、`shmRatio`、`nodeSelector`、`tolerations`。
2. `InferenceServiceSpec` 支持 `flavorRef *TypedObjectRef`（默认指向内置 `ClusterInferenceFlavor`，亦可指向 Kueue `ResourceFlavor` 或可选 `workspace` `InstanceType`；保留 `instanceTypeRef` 兼容）。
3. **严格遵守红线**：`ClusterInferenceFlavor` **仅在内存中只读展开**并回写 `status.flavor`，严禁改写用户 `spec`；缺失时置 `FlavorUnavailable` 且不渲染工作负载。

##### C. 清理外部私有域名常量
- 从 `api/v1alpha1/common_types.go` 移除 `LabelWorkspaceName` 与 `LabelInstanceType`（迁入 `internal/adapters/workspace`，核心打标改用 `infer.scclabs.dev/flavor`）。
- `DefaultPropagateLabelPrefixes` 默认仅保留上游标准 `["kueue.x-k8s.io/"]`；`DefaultSpotTolerationKey` 改为中立键 `cloud.kubernetes.io/spot`（保留 `--spot-toleration-key`）；`DefaultUnhealthyNodeTaints` 移除 `nodehealth.scclabs.dev/unhealthy`。

#### 逐文件实施步骤
1. **新增 `api/v1alpha1/clusterinferenceflavor_types.go` 与 `internal/adapters/builtin/flavor.go`**。
2. **修改 `api/v1alpha1/common_types.go`、`pkg/inferpack/topology.go`**：新增 `TypedObjectRef`，支持 `ociImage`（`ImageVolumeSource`）与 `externalRef`。
3. **更新 RBAC 与控制器 Watch**：为 `clusterinferenceflavors` 添加只读 `get;list;watch` marker，同步 `charts/infersvc/templates/rbac.yaml`，在 `InferenceServiceReconciler` 中按索引 Watch Flavor 变更并纳入指纹计算。

#### 验收标准
- 在关闭 `--enable-modelhub-adapter` 与 `--enable-workspace-adapter` 的纯原生集群中，使用 `ClusterInferenceFlavor` + `ociImage` 可零外部依赖完整编排工作负载。
- `git grep "workspace.scclabs.dev\|modelhub.scclabs.dev\|trainjob.scclabs.dev" api/ pkg/` 返回 **0 条结果**。

---

### WS-6：单池 1:1 快捷暴露（`spec.expose`）、精简版 `ModelRoute`（1:N 编排）与 KEDA 原生 Cron

#### 现状问题
1. **80% 单池场景被迫维护双 CRD，而多池路由又不能合并耦合生命周期**：简单单实例部署不得不额外编写一个 `ModelRoute` YAML；但若把多池路由强行合并进 `InferenceService`，又会破坏计算与流量生命周期解耦（导致 Spot → OnDemand 跨池 `autoFailover` 归属权冲突与异构双池灰度无法表达）。
2. **`ModelRoute` 存在私有网关硬编码与 L7 字段冗余**：`pkg/inferpack/gateway.go` 硬编码默认网关名 `infersvc-ai-gateway` 与私有请求头 `x-infersvc-model: <modelName>`，无法直接配合标准 Envoy AI Gateway / Kgateway / GAIE `Body-Based Routing`（常用 `X-Gateway-Model-Name`）工作；且封装了 `visibility`、`cors` 等与核心模型路由无关的七层字段。
3. **KEDA Cron 控制面定时重写放大**：`pkg/inferpack/autoscaling.go` 在控制器内按当前时间动态改写 `ScaledObject.spec.minReplicaCount/maxReplicaCount`，导致整点自唤醒写放大。

#### 目标设计

##### A. 职责分层：`InferenceService.spec.expose`（1:1 单池直出）+ 精简版 `ModelRoute`（1:N 跨池编排）
对齐 PAI-EAS / veMLP“单服务直出 + 多服务组路由分离”体验，同时严格保持生命周期解耦：

1. **共用网关匹配契约 `RouteMatchSpec`**（定义于 `api/v1alpha1/common_types.go` 或 `modelroute_types.go`）：
   ```go
   type RouteMatchSpec struct {
   	// PathPrefix 默认 "/v1"。
   	// +kubebuilder:default="/v1"
   	// +optional
   	PathPrefix string `json:"pathPrefix,omitempty"`
   	// ModelHeaderName 指定匹配逻辑模型名的 HTTP Header 键。
   	// 为空时使用 Manager 全局 --default-model-header（默认对齐上游常用 "X-Gateway-Model-Name"）；
   	// 设为 "-" 时不按 Header 匹配（适用于独立 Hostname 或独立 PathPrefix 路由）。
   	// +optional
   	ModelHeaderName string `json:"modelHeaderName,omitempty"`
   	// EmitInferenceModelRewrite 为 true 时，同步渲染上游 GAIE InferenceModelRewrite 资源。
   	// +optional
   	EmitInferenceModelRewrite bool `json:"emitInferenceModelRewrite,omitempty"`
   }
   ```
2. **`InferenceService.spec.expose`（1:1 单池开箱即用语法糖，纯函数 `Compile()` 内直出）**：
   ```go
   // InferExposeSpec 为单池场景提供可选的 1:1 Gateway API HTTPRoute 快捷暴露，无需额外创建 ModelRoute。
   // 需要跨池金丝雀灰度或 Spot->OnDemand 跨池 autoFailover 时，应关闭此项并交由独立 ModelRoute 接管。
   type InferExposeSpec struct {
   	// +optional
   	Enabled bool `json:"enabled,omitempty"`
   	// GatewayRef 为空时继承 Manager 全局 --default-gateway-name / --default-gateway-namespace。
   	// +optional
   	GatewayRef *ObjectRef `json:"gatewayRef,omitempty"`
   	// GatewaySectionName 为空时继承 Manager 全局 --default-gateway-section-name。
   	// +kubebuilder:validation:MaxLength=253
   	// +optional
   	GatewaySectionName string `json:"gatewaySectionName,omitempty"`
   	// ModelNames 指定对外暴露的一个或多个逻辑模型名（如基座名 + 多个静态/Sidecar LoRA 名）；为空时默认 [metadata.name]。
   	// +optional
   	ModelNames []string `json:"modelNames,omitempty"`
   	// +optional
   	Hostnames []string `json:"hostnames,omitempty"`
   	// +optional
   	Match *RouteMatchSpec `json:"match,omitempty"`
   	// +kubebuilder:validation:Minimum=0
   	// +optional
   	RequestTimeoutSeconds int32 `json:"requestTimeoutSeconds,omitempty"`
   	// RouteAnnotations 透传自定义注解至生成的 HTTPRoute。
   	// +optional
   	RouteAnnotations map[string]string `json:"routeAnnotations,omitempty"`
   }
   ```
   - **零额外控制器**：在 `inferpack.Compile()`（`CompiledPlan.HTTPRoute`）中直接复用 `RenderHTTPRoute` 纯函数渲染名为 `isvc-route-<svcName>` 的 `HTTPRoute`（与 `ModelRoute` 生成的 `mroute-<routeName>` 命名空间隔离、永不重名）：
     - 当 `EffectiveEPPMode != Disabled` 时，后端自动指向 `InferencePool`（`ipool-<svcName>`）；当 `EPPMode == Disabled` 时，自动回退指向 `Service`（`<svcName>`），端口自动取 `EffectiveServingPort(svc)`；
     - 当 `spec.expose.enabled` 关闭或 `DesiredState == Stopped`（可选保留或清理）时，自动加入 `plan.PruneUnstructured` 清理 `isvc-route-<svcName>`，并在 `InferenceServiceStatus` 新增 `httpRouteName` 回写状态。
3. **精简版 `ModelRoute`（专职 1:N 多池权重灰度、多模型名汇聚与 Spot 抢占预警 `autoFailover`）**：
   - `ModelRouteSpec` 新增 `modelNames []string`（兼容原 `modelName`）、`match *RouteMatchSpec` 与 `routeAnnotations map[string]string`；将 `visibility` 与 `cors` 标记废弃（WS-7 移除，通用 L7 策略交还给 Gateway API 原生机制）。
   - Manager 复用 `--default-gateway-name` / `--default-gateway-namespace` / `--default-gateway-section-name`（当 `gatewayRef` 与 `--default-gateway-name` 均为空时明确上报 `GatewayRefRequired`，移除 `renderHTTPRouteParentRef` 中对 `"infersvc-ai-gateway"` 的硬编码回退），并新增 `--default-model-header`。
   - **1:1 与 1:N 双写冲突防护**：`ModelRouteReconciler` 在校验后端 `InferenceService` 时，若检测到某后端同时开启了 `spec.expose.enabled == true` 且存在相同的网关 + 重叠逻辑模型名，记录明确的 `Warning` Event 与 Condition（`Reason=DuplicateSingleServiceExposure`），引导用户在升级为多池 `ModelRoute` 时关闭单池 `spec.expose`，防止同一网关出现重复路由规则。

##### B. KEDA 原生 `cron` Trigger 编译
- 修改 `pkg/inferpack/autoscaling.go`：将 `AutoscalingSpec.CronSchedules` 直接编译为 `ScaledObject.spec.triggers` 中的 KEDA 原生 `type: cron` 触发器，移除控制器 `NextCronTransition` 整点 `RequeueAfter` 轮询改写逻辑。

#### 逐文件实施步骤
1. **修改 `api/v1alpha1/inferenceservice_types.go`、`api/v1alpha1/modelroute_types.go`**：新增 `RouteMatchSpec`、`InferExposeSpec`（及 `InferenceServiceStatus.HTTPRouteName`）、`ModelRouteSpec.{ModelNames,Match,RouteAnnotations}`。
2. **修改 `pkg/inferpack/gateway.go`、`pkg/inferpack/compile.go`**：统一抽取 `HTTPRoute` 纯函数渲染内核，支持 `RenderServiceHTTPRoute(svc, opts)` 并在 `CompiledPlan` 中管理 `isvc-route-<svcName>` 的生命周期与自动回收。
3. **修改 `internal/controller/inferenceservice_controller.go`、`internal/controller/modelroute_controller.go`、`cmd/main.go`、`charts/infersvc/values.yaml`**：接入 `--default-model-header`，移除 `"infersvc-ai-gateway"` 硬编码回退，并增加 `DuplicateSingleServiceExposure` 冲突告警。
4. **修改 `pkg/inferpack/autoscaling.go`**：切换为 KEDA 原生 `cron` Trigger 并移除时间依赖。

#### 验收标准
- 单测与 envtest 验证：仅创建 1 个开启 `spec.expose.enabled: true` 的 `InferenceService`（无需 `ModelRoute`），`Compile()` 自动产出指向 `ipool-<name>`（或 `EPPMode=Disabled` 时指向 Service `<name>`）的 `isvc-route-<name>` `HTTPRoute`；关闭 `spec.expose.enabled` 后自动回收该 `HTTPRoute`。
- 单测验证：`ModelRoute` 编排 Spot 主池 + Guaranteed 备池 `autoFailover` 及 `modelNames: ["lora-a", "lora-b"]` 正常切流；当后端仍开启重叠 `spec.expose` 时准确上报 `DuplicateSingleServiceExposure` Warning。
- 单测验证：含 `CronSchedules` 的 `InferenceService` 在不同时间戳 `Compile()` 输出完全一致的 `SpecHash`。

---

### WS-7：顶层 Schema 极致提纯与 `LoRABinding` / `RolloutChannel` 正式下线（`v1alpha2`）

完成 WS-1 ~ WS-6 的机制补齐后，在 `v1alpha2` 中正式移除两个越界 CRD 及所有业务策略/命令式残留，将整个系统提纯为 **2 个核心业务空间控制器（`InferenceService` + `ModelRoute`）+ 1 个集群级只读硬件规格（`ClusterInferenceFlavor`）**：

| 下线的 `v1alpha1` 资源 / 字段 | 纯机制替代方案 | 架构与运维收益 |
| --- | --- | --- |
| **`LoRABinding` CRD** + `spec.multiLoRA` + `status.activeLoRABindings` | `InferenceService`（`volumes` + `sidecars` + `engine.args/env`） + `ModelRoute.spec.modelNames` + `llm-d` EPP 指标亲和路由 | 剥离上层 MaaS 微调资产业务与 vLLM 专有参数，零侵入支持任意 PEFT / Sidecar 形态 |
| **`RolloutChannel` CRD** + `internal/rollout` HTTP 广播器 | `InferenceService.spec.discovery.headlessService`（全拓扑 GPU Worker 发现） + `InferNetworkPeerRule`（对端高速端口放行） + RL 框架（`verl` / `ROLL`）数据面直连；低频更新走 `checkpointSubPath` / `ModelRoute` 切流 | 消除 K8s etcd 高频状态机写风暴、NCCL 阻塞死锁风险以及多机/PD 分离端点漏选缺陷 |
| `InferenceService.spec.poolMode` (`DedicatedTenant` / `PublicMaaS` / `SharedMultiLoRA` / `RLRollout`) | 删除该枚举；调度优先级由 `spec.routingAndCache.priority` 独立表达 | 彻底消除商业租户形态枚举，所有底层机制完全正交组合 |
| `InferenceService.spec.billingMode` (`OnDemand` / `Spot`) | `spec.scheduling.capacityPolicy` (`Guaranteed` / `Preemptible`) | 消除计费语义，纯粹表达抢占容忍与 Surge-before-Evict 机制 |
| `InferenceService.spec.rollout.{action,canaryEngineOverrides}` | 删除；仅保留 `RollingUpdate` 参数，多版本灰度统一由 `ModelRoute.spec.backends` 权重编排 | 消除命令式动作字段与孤立 Canary Service |
| `InferenceService.spec.instanceTypeRef` + `modelRef.name` | `spec.flavorRef` (`TypedObjectRef`) + `spec.modelSource` (`pvc` / `ociImage` / `storageUri` / `externalRef`) | 零外部私有 CRD 耦合，独立集群开箱即用 |
| `ModelRoute.spec.{visibility,cors}` | `spec.routeAnnotations` / Gateway API 原生 `HTTPRouteFilter` 与 Policy Attachment | 剥离私有网关鉴权模型与重复封装的通用七层 Filter，使 `ModelRoute` 纯粹聚焦 1:N 模型分流与抢占容灾切流 |

#### `LoRABinding` 与 `RolloutChannel` 全链路清理及权限收缩清单（WS-7 执行项）

1. **删除越界 API、控制器与内部包**：
   - 删除 `api/v1alpha1/lorabinding_types.go`、`api/v1alpha1/rolloutchannel_types.go`。
   - 删除 `internal/controller/lorabinding_*.go`、`internal/controller/rolloutchannel_controller.go` 及对应测试文件。
   - 删除整个 `internal/rollout/` 包，以及 `internal/adapters/{builtin,modelhub}` 中的 `AdapterArtifactResolver` 代码。
   - 从 `cmd/main.go`（及 `charts/infersvc/values.yaml`、`templates/deployment.yaml`）移除 `LoRABindingReconciler`、`RolloutChannelReconciler`、对应 ValidatingWebhooks，以及 `--enable-rollout-http-control`、`--rollout-*`、`--default-traintask-*` 等全部启动参数。
2. **大幅收缩控制器 RBAC 权限与 Informer 内存缓存（安全与规模红利）**：
   - **移除 `ConfigMap` 写权限与 Informer**：`InferenceService` 与 `ModelRoute` 均不生成 `ConfigMap`；移除 `inferenceservice_controller.go` 与 `charts/infersvc/templates/rbac.yaml` 中的 `configmaps` RBAC 规则，移除 `internal/controller/pod_watch.go`（及 `pod_watch_test.go`）中的 `&corev1.ConfigMap{}` Informer 缓存与 `helpers.go` 中的 `applyConfigMapIfChanged` / `configMapChangedPredicate`。
   - **移除 `EndpointSlice` RBAC 与 Informer**：移除 `inferenceservice_controller.go` 与 `charts/infersvc/templates/rbac.yaml` 中的 `discovery.k8s.io/endpointslices` 权限，以及 `internal/controller/pod_watch.go`（及 `pod_watch_test.go`）中的 `&discoveryv1.EndpointSlice{}` Informer 缓存。
3. **更新 Helm Chart、Webhook、Samples 与一致性守护脚本**：
   - 运行 `make manifests generate` 重新生成 CRD 与 RBAC，删除 `config/crd/bases/infer.scclabs.dev_{lorabindings,rolloutchannels}.yaml`。
   - 从 `charts/infersvc/templates/webhook.yaml` 移除 `lorabindings` 与 `rolloutchannels` 的准入 Webhook 条目。
   - 删除 `config/samples/infer_v1alpha1_{lorabinding*,rolloutchannel}.yaml`，同步更新 `config/samples/kustomization.yaml` 与 `test/samples/samples_test.go`。
   - 更新 `hack/check-consistency.sh`：增加对已下线的 `LoRABinding`、`RolloutChannel`、`PoolMode`、`BillingMode` 符号防回流检查，并更新 `README.md`、`AGENTS.md` 与 `docs/*.md`。

---

## 4. 每个实施单元的标准化验收流程

每次提交任意 Workstream 代码后，按以下顺序执行本地验证，全部零错误方可提交 PR：

```bash
# 1. 重新生成 CRD、RBAC、Webhook 清单、DeepCopy 并自动同步 Helm Chart CRD
make manifests generate fmt vet

# 2. 校验 Webhook Fail-Closed 策略、Helm RBAC 完整性、Chart CRD 同步及遗留符号扫描
make check-consistency

# 3. 静态检查、竞态测试（含 envtest 全量控制器与 Samples 准入测试）及模糊测试
make lint
make test-race
make fuzz

# 4. 校验 Helm Chart 默认模式与全特性开启模式渲染
make helm-lint helm-template
```

---

## 5. 演进后目标架构总览与典型场景使用范式

全部工作流落地后，`infersvc` 将成为一个**零框架绑定、零商业策略耦合、可独立部署也可作为 Go SDK 嵌入**的纯粹云原生推理编排内核：

```text
                       ┌───────────────────────────────────────────────┐
                       │         Gateway API (Envoy / Istio 等)         │
                       │  HTTPRoute: isvc-route-* (1:1) / mroute-* (1:N)│
                       └───────────────────────┬───────────────────────┘
                                               │
                                               ▼
┌──────────────────────┐       ┌───────────────────────────────┐       ┌──────────────────────────┐
│     ModelRoute       │──────►│  GAIE InferencePool + EPP     │◄──────│ ClusterInferenceFlavor   │
│ (1:N 权重灰度与抢占切流)│       │  (KV Cache & LoRA 指标亲和选点) │       │ (集群级只读硬件与RDMA模板) │
└──────────────────────┘       └───────────────┬───────────────┘       └────────────┬─────────────┘
                                               │                                    │ (内存只读展开)
                                               ▼                                    ▼
                               ┌─────────────────────────────────────────────────────────┐
                               │                    InferenceService                     │
                               │  - 拓扑: SingleNode / MultiNode (LWS) / Disaggregated   │
                               │  - 引擎: EngineProfile (vllm/sglang/trtllm/custom...)   │
                               │  - 扩展: Sidecars + Volumes (原生 OCI ImageVolume/PVC)   │
                               │  - 协同: Headless Workers 直连发现 + Peer NetworkPolicy  │
                               │  - 韧性: Gang PodGroup + 坏卡秒级摘流驱逐 + 闲置自动关停   │
                               └─────────────────────────────────────────────────────────┘
```

### 场景 1：单模型极简开箱即用（单 YAML 直出网关）
无需外部私有 CRD、无需 `ModelRoute`，通过原生 OCI 模型镜像卷 + `spec.expose` 单文件完成部署与暴露：

```yaml
apiVersion: infer.scclabs.dev/v1alpha2
kind: InferenceService
metadata:
  name: qwen3-8b
  namespace: ai-serving
spec:
  flavorRef:
    name: gpu-l20-1x
  modelSource:
    ociImage: ghcr.io/models/qwen3-8b:fp8
  engine:
    type: vllm
    image: vllm/vllm-openai:v0.8.0
  expose:
    enabled: true
    modelNames: ["qwen3-8b"]
  lifecycle:
    idleStopSeconds: 1800
```

### 场景 2：单基座 + 多 LoRA 动态共享推理（对齐 veMLP / PAI-EAS / `llm-d`）
无需 `LoRABinding` CRD，通过共享卷或 `lora-syncer` Sidecar 动态挂载适配器，并将多个逻辑模型名路由至同一共享基座池，由 `llm-d` EPP 自动完成 LoRA 驻留亲和调度：

```yaml
apiVersion: infer.scclabs.dev/v1alpha2
kind: InferenceService
metadata:
  name: qwen3-32b-lora-base
  namespace: ai-serving
spec:
  flavorRef:
    name: gpu-h20-2x
  modelSource:
    pvc:
      claimName: shared-models-pvc
      subPath: base/qwen3-32b
  engine:
    type: vllm
    image: vllm/vllm-openai:v0.8.0
    extraArgs: ["--enable-lora", "--max-loras=16", "--max-lora-rank=64"]
  volumes:
    - name: lora-store
      claimName: shared-loras-pvc
      mountPath: /loras
      readOnly: true
  sidecars:
    - container:
        name: lora-syncer
        image: ghcr.io/llm-d/lora-sidecar:v0.2.0
        env:
          - name: LORA_WATCH_DIR
            value: /loras
          - name: ENGINE_BASE_URL
            value: http://127.0.0.1:8000
  expose:
    enabled: true
    modelNames: ["qwen3-32b", "finance-copilot-v1", "legal-assistant-v2"]
```

### 场景 3：异构引擎/拓扑金丝雀灰度与抢占式算力（Spot → Guaranteed）主动容灾
关闭单池 `expose`，使用独立 `ModelRoute` 编排多个异构 `InferenceService` 的灰度权重分流与抢占预警零泄漏切流：

```yaml
apiVersion: infer.scclabs.dev/v1alpha2
kind: ModelRoute
metadata:
  name: qwen3-72b-prod
  namespace: ai-serving
spec:
  modelNames: ["qwen3-72b"]
  backends:
    - serviceRef: { name: qwen3-72b-v1-spot }      # Preemptible 抢占式主池 (90%)
      weight: 90
    - serviceRef: { name: qwen3-72b-v2-sglang }    # 异构引擎金丝雀灰度池 (10%)
      weight: 10
  fallbackServiceRef:
    name: qwen3-72b-guaranteed-backup              # Guaranteed 保障型容灾备池（稳态权重 0 零泄漏）
  autoFailover: true                               # 主池 Preempting/Degraded 时秒级 100% 切流
```

### 场景 4：RL 后训练“训推分离”独立采样池（对接 `verl` / `ROLL` / `OpenRLHF`）
无需 `RolloutChannel` CRD：开启 `discovery.headlessService` 暴露全拓扑真实 GPU Worker 节点 IP，并通过 `InferNetworkPeerRule` 向训练集群安全放行高速控制与 Rendezvous 端口，由 RL 框架在数据面点对点完成张量重分片与高速广播：

```yaml
apiVersion: infer.scclabs.dev/v1alpha2
kind: InferenceService
metadata:
  name: qwen3-rl-rollout-pool
  namespace: rl-rollout
spec:
  flavorRef:
    name: gpu-h800-8x-rdma
  modelSource:
    pvc:
      claimName: rl-checkpoints-pvc
      subPath: policy/init
  engine:
    type: sglang
    image: lmsysorg/sglang:v0.4.5
  topology:
    mode: MultiNode
    replicas: 4
    tensorParallelSize: 8
    pipelineParallelSize: 2
  scheduling:
    gangScheduling:
      enabled: true
      provider: auto
  extraPorts:
    - name: rl-ctrl
      port: 19000
    - name: nixl-rdzv
      port: 29500
  discovery:
    headlessService: true
  networkPolicy:
    enabled: true
    extraIngressRules:
      - namespace: rl-trainer
        podSelector:
          matchLabels:
            app.kubernetes.io/part-of: verl-grpo-job
        allowExtraPorts: true
```

