> **归档说明**：本文档为历史里程碑执行方案（M0 ~ M4），部分历史适配细节已按 [`../implementation-plan.md`](../implementation-plan.md) 完成解耦与极简化；当前生效架构与接口请以 [`../architecture.md`](../architecture.md) 与 [`../crd.md`](../crd.md) 为准。

# 训推协同、MaaS 推理底座与类 veMLP 双态架构落地执行方案

本文档从**第一性原理**与**奥卡姆剃刀原则（如无必要，勿增实体）**出发，基于当前仓库（已完成 [WS-1 ~ WS-7 纯机制化演进](standalone-api-evolution.md) 且处于发版前的定型窗口期），结合**火山引擎机器学习平台（veMLP）在线服务**、**火山方舟（Ark）MaaS 底座**以及 `scclabs` 全栈兄弟项目（尤其是已定名为 **`training`** 的分布式训练底座）的对称架构，制定一套**可直接拆分为 5 个里程碑 PR（M0 ~ M4）落地执行**的工程规范。

本方案的核心目标：
1. **全栈对称重命名与零生态冲突（`infersvc` → `inference`）**：与兄弟项目 `training`（`training.scclabs.dev/v1alpha1`，`TrainTask`）严格对仗，将项目、Go Module、Helm Chart、默认命名空间与 API Group 统一收敛为 **`inference`（`inference.scclabs.dev/v1alpha1`）**，并将 3 个 CRD 统一正名为 **`InferenceDeployment`（`ideploy`）**、**`InferenceRoute`（`iroute`）**、**`ClusterInferenceFlavor`（`cif`）**；
2. **训推深度协同**：零 etcd 状态机写放大，原生支撑 `training`（`TrainTask`）产出的 Checkpoint 热切换、多 LoRA 动态同步及 RL 后训练（`verl` / `ROLL` / `OpenRLHF`）全拓扑 GPU Worker 直连采样与潮汐算力混部；
3. **生产级 MaaS 推理底座**：基于 Kubernetes 社区标准技术栈支撑单机、跨机与**角色异构的多机 P/D 分离**拓扑、KV Cache / LoRA 状态感知路由、潮汐缩零及 `Preemptible → Guaranteed` 零泄漏容灾；
4. **类 veMLP 平台零胶水调用 + 独立通用推理服务双态共存**：上层服务平台通过极薄的无状态 BFF 即可复刻 veMLP 在线服务体验；独立 K8s 用户单 YAML 开箱即用；与 `scclabs` 兄弟项目按标准契约可插拔组合。

---

## 1. 第一性原理推导、减法原则与工程红线

### 1.1 四个物理约束与架构推论

| 物理约束 | 物理事实 | 必然架构推论 |
| --- | --- | --- |
| **1. 权重 I/O 墙** | 百 GB~TB 级模型权重远大于容器镜像，跨网拉取与双倍拷贝主宰冷启动；训练 Checkpoint/LoRA 高频增量产出。 | 优先走**节点缓存直挂**（K8s 原生 OCI `ImageVolume`、分布式缓存 CSI / Shadow PVC），辅以 `checkpointSubPath` 与 `Sidecar` 动态同步。 |
| **2. 显存与 KV 状态墙** | 推理**有状态**：Prefill 计算密集、Decode 显存带宽密集；GPU 显存内驻留 Prefix KV Cache 与动态 LoRA 适配器。 | ① 流量层引入**引擎内部状态感知选点**（`GAIE / llm-d` `InferencePool` + `EPP`）；② 计算层统一支持单机、跨机 `LeaderWorkerSet` 及**角色异构的多机 P/D 分离**。 |
| **3. 拓扑原子性与硬件脆弱性** | 跨机 TP/EP 与 P/D 分离依赖 NVLink + RDMA 紧耦合通信，缺一不可；单卡 ECC/Xid/RDMA 掉线会拖死整组。 | 调度层强制 **Gang 成组调度**（Volcano / scheduler-plugins `PodGroup`）；运维层提供**节点硬件故障秒级摘流隔离与自动驱逐重建**。 |
| **4. 在线潮汐与离线吞吐矛盾** | 在线推理具潮汐性且要求严格 TTFT/TPOT SLO；训练与 RL 采样追求吞吐且可抢占。 | **计算实例组（`InferenceDeployment`）生命周期必须与对外逻辑路由（`InferenceRoute`）解耦**，支撑灰度、镜像压测、闲置停机与抢占零损切流。 |

### 1.2 奥卡姆剃刀减法决策（明确不做的冗余设计）

为保持底座纯粹与控制面高性能，明确**剔除**以下无需底座新增机制即可由现有原语组合满足的设计：
- **不在底座引入 RL `engine-sleeping` 注解高频写循环**：RL 采样池通过 `<name>-workers` Headless Service 对训练器直连，不挂接公网网关流量；引擎 `/sleep` 期间探针行为可直接由现有 `probes.liveness.enabled: false` 控制，避免每轮 RL Step 触发 APIServer / EndpointSlice 写风暴。
- **不在底座引入 `spec.debug` Shell 入口包装器**：使用 `sh -c` 包装容器入口会破坏 Distroless 无 Shell 镜像兼容性及 PID 1 `SIGTERM` 优雅排水信号。在线“保留现场 WebShell 调试”直接由上层平台 BFF（或独立用户）使用现有 `engine.command: ["sleep", "3600"]` + `probes.*.enabled: false` + 不挂入 `InferenceRoute`（或使用 `kubectl debug`）零侵入实现。
- **不在 `status` 中重复定义平行于 `Conditions` 的故障结构体**：复用 K8s 标准 `metav1.Condition` 的 `Reason`（CamelCase 机器可读枚举码）与 `Message`，不为同一错误信息维护多套嵌套结构。

### 1.3 工程红线（继承自 [`AGENTS.md`](../AGENTS.md)）

1. **只提供机制，不绑定策略（Mechanism, not Policy）**：严禁在核心 CRD 内耦合商业定价、Token 限流、API Key 鉴权、租户枚举、微调资产目录或 RL 框架内部通信协议。
2. **核心包零外部私有印记**：`api/` 与 `pkg/` 严禁出现 `workspace.scclabs.dev`、`modelhub.scclabs.dev`、`training.scclabs.dev`（及历史 `trainjob.scclabs.dev`）等外部组件域名。
3. **`flavorRef` 只读内存展开**：集群级规格仅在 Reconcile 内存中展开并回写 `status.flavor`，**严禁改写用户 `spec`**；缺失时置 `FlavorUnavailable` 且不渲染工作负载。
4. **禁止手工编辑生成物**：修改 `api/v1alpha1/*_types.go` 或标记后必须运行 `make manifests generate` 自动同步 CRD、RBAC 与 Helm Chart。

---

## 2. 全栈对称重命名规范（`infersvc` → `inference`）

### 2.1 对齐 `scclabs` 全家桶命名铁律

随着分布式训练项目定名为 **`training`**（`github.com/scclabs/training`，API Group `training.scclabs.dev/v1alpha1`，`training-system`），整个 `scclabs` 核心基础设施遵循 **`repo == go-module == binary == helm-chart == namespace-prefix == api-group-prefix == label-prefix`** 的领域名词统一规范（`workspace`、`modelhub`、`devbox`、`metering`、`nodehealth`、`observability`、`training`）。

将本项目同步重命名为 **`inference`**，彻底消除原 `infersvc`“缩写 + 已废弃 `svc` 后缀 + 仓库名与 `infer.scclabs.dev` 前缀分裂”的历史包袱，并与 `training` 形成精准的“训推一体”顶层对称：

| 命名维度 | 旧名称（迁移前） | 定型名称（`M0` 落地目标） | 设计收益 |
| --- | --- | --- | --- |
| **仓库 & Go Module** | `github.com/scclabs/infersvc` | **`github.com/scclabs/inference`** | 与 `github.com/scclabs/training` 严格对仗，涵盖在线 Serving 与离线/RL Inference |
| **Helm Chart & 系统空间** | `charts/infersvc` / `infersvc-system` | **`charts/inference`** / **`inference-system`** | 与 `charts/training` / `training-system` 完全一致 |
| **API GroupVersion** | `infer.scclabs.dev/v1alpha2` | **`inference.scclabs.dev/v1alpha1`** | 新 API Group 干净从 `v1alpha1` 起步，彻底清空废弃 CRD 历史包袱 |
| **标签与注解域名前缀** | `infer.scclabs.dev/*` | **`inference.scclabs.dev/*`** | 与 API Group 严格一致，`app.kubernetes.io/managed-by: inference` |
| **公开 Go SDK 包** | `pkg/{inferpack,spi,manager}` | **`pkg/{compiler,spi,manager}`** | `github.com/scclabs/inference/pkg/compiler` 职责一目了然 |

### 2.2 三大核心 CRD 正名矩阵

3 个 CRD 统一以 `Inference` 为领域词根，彻底将 `Model*` 词根让渡给兄弟项目 `modelhub`（`Model` / `ClusterModel`），并彻底避开 KServe `InferenceService`（`isvc`）与上游 GAIE `InferencePool` 冲突：

| 作用域 | 定型 CRD Kind | 简称 | 原 CRD | 核心职责与生态正交性 |
| --- | --- | --- | --- | --- |
| **Namespace** | **`InferenceDeployment`** | **`ideploy`** | `InferenceService` (`isvc`) | **版本化推理计算实例组**（对应 veMLP `ServiceDeployment`）：编译为 `Deployment` / `LeaderWorkerSet`、Gang `PodGroup`、`Service`（含可选 `<name>-workers`）、`InferencePool` + `InferenceObjective` + `EPP`、可选 1:1 `HTTPRoute`（`ideploy-route-<name>`）、KEDA `ScaledObject`、`PDB` 与 `NetworkPolicy`。 |
| **Namespace** | **`InferenceRoute`** | **`iroute`** | `ModelRoute` (`mroute`) | **1:N 逻辑推理路由**（对应 veMLP 在线服务 `Service` 入口）：通过 `deploymentRef` / `fallbackDeploymentRef` 编排多实例组权重灰度、影子镜像流量（`RequestMirror`）、多逻辑模型名汇聚及 `Preemptible → Guaranteed` 零泄漏 `autoFailover`（渲染 `iroute-<name>`）。 |
| **Cluster** | **`ClusterInferenceFlavor`** | **`cif`** | `ClusterInferenceFlavor` (`cif`) | **集群级只读硬件/加速器/高速网络规格模板**：内存只读展开，与 `modelhub` `ClusterModel`、`training` `TrainTask`、`workspace` `InstanceType` 构成零歧义的全栈资源体系。 |

---

## 3. 对标火山引擎 veMLP 的双态同构架构与公共契约

### 3.1 平台调用（形态 A）与独立使用（形态 B）双态映射表

| veMLP 在线服务概念 | `inference` + K8s 社区栈原语 | 类 veMLP 平台调用范式（无状态 BFF） | 通用 K8s 独立使用范式（CLI / GitOps） |
| --- | --- | --- | --- |
| **在线服务 (`Service`)** | `InferenceRoute` (`iroute`) | **必选创建**：1 个在线服务对应 1 个 `InferenceRoute`，承载稳定入口、灰度权重、流量镜像与主备容灾 | **按需使用**：单池直接开 `InferenceDeployment.spec.expose` 单文件直出；多池灰度时再建 `InferenceRoute` |
| **实例组 (`ServiceDeployment`)** | `InferenceDeployment` (`ideploy`) | **1:N 挂载**：每个版本/实例组创建 1 个 `InferenceDeployment`（固定 `expose.enabled: false`） | **唯一核心对象**：20 行 YAML 即可独立完成模型挂载、分布式拓扑与网关暴露 |
| **角色 (`Role`)** | `spec.topology`（内部统一编译为 `[]RolePlan`） | 支持单角色、主从跨机及 **P/D 异构角色**（每角色独立 `flavorRef`、引擎参数与多机 LWS），输出 `status.roles` | 默认 `mode: Auto`，按 `TP × PP` 自动推导单机 `Deployment` 或跨机 `LeaderWorkerSet` |
| **规格 & 资源组队列** | `ClusterInferenceFlavor` / 外部 `FlavorResolver` + `queueName` + `capacityPolicy` | BFF 调用 `compiler.CalculateResourceBill()` 做微秒级配额预检；预留卡映射 `Guaranteed`，闲时卡映射 `Preemptible` | 直接引用 `ClusterInferenceFlavor` 或内联填写 `accelerator` / `gpus` |
| **APIG 公私网网关与策略** | Gateway API `Gateway` Listener + 原生 Policy Attachment | 通过 `gatewayRef` + `gatewaySectionName` 选择公/私网入口；在 `iroute-<name>` 上旁路挂载鉴权与 Token 限流策略 | 对接任意标准 Gateway API 网关，或仅通过 `ClusterIP` 集群内访问 |
| **WebShell 在线保留现场调试** | `engine.command` + `probes.*.enabled: false` | BFF 下发调试实例组（`command: ["sleep","3600"]`、关探针、不挂入 `InferenceRoute`、设 `ttlSecondsAfterReady`） | 原生 `kubectl debug` 或临时覆写 `command` |

### 3.2 稳定公共标签与注解契约（Public Selector Contract）

| 类别 | 键名 | 取值与外部系统（MLP BFF / 兄弟项目）消费语义 |
| --- | --- | --- |
| **实例组归属** | `inference.scclabs.dev/deployment` | `<ideploy-name>`；MLP 平台按此标签 O(1) 查询某实例组下全部 Pod（实例列表、实时日志、WebTerminal）。 |
| **角色分层** | `inference.scclabs.dev/role` | `serving` \| `prefill` \| `decode` \| `pd-router` \| `epp`；用于 UI 角色分组与角色级监控聚合。 |
| **多机节点角色** | `inference.scclabs.dev/lws-node` | `leader` \| `worker`；区分 `LeaderWorkerSet` 主从节点（仅 `leader` 对外提供 OpenAI HTTP 接口）。 |
| **对外接流门控** | `inference.scclabs.dev/serving` | `"true"`；决定 Pod 是否进入主 `Service` 与 `InferencePool`（坏卡自愈隔离时毫秒级移除）。 |
| **真实引擎节点** | `inference.scclabs.dev/engine-worker` | `"true"`；精确选中全拓扑所有加速卡引擎 Pod（含 LWS `leader+worker`、P/D `prefill+decode`，排除 `pd-router` 与 `epp`），供 `<name>-workers` Headless Service 直连发现。 |
| **计费与规格归因** | `app.kubernetes.io/name`<br>`app.kubernetes.io/component`<br>`inference.scclabs.dev/flavor` | 分别记录 `<ideploy-name>`、角色名与解析后规格名，供 `metering` 无侵入采集算力卡时。 |
| **外部流量心跳** | `inference.scclabs.dev/last-active-at` | RFC3339 时间戳注解；由网关或 Activator 刷新，驱动 `idleStopSeconds` 真实闲置停机。 |

### 3.3 与 `scclabs` 兄弟项目协同边界清单

| 兄弟项目 | 协同职责 | 标准对接契约（单向弱耦合，默认可关闭） | 独立部署内置替代 |
| --- | --- | --- | --- |
| **`workspace`** | 租户空间、队列配额与 `InstanceType` | `--enable-workspace-adapter`：通过 `spi.FlavorResolver` 只读展开 `workspace.scclabs.dev/InstanceType`；`--propagate-label-prefixes=workspace.scclabs.dev/` | 内置 `ClusterInferenceFlavor` |
| **`modelhub` / `modeldock`** | 模型版本治理与 Shadow PVC 分发 | `--enable-modelhub-adapter`：通过 `spi.ModelSourceResolver` 解析 `ClusterModel`/`Model`，未就绪时驻留 `WarmingCache` | 原生 `ociImage`（`ImageVolume`）、`pvc` 或 `storageUri` |
| **`arcio` / `datadock` / `loop-csi`** | 分布式权重与跨实例 KV Cache 存储 | 通过 `volumes[].csi` / `claimName` 标准挂载，零控制器耦合 | 标准 K8s CSI / 本地 NVMe `emptyDir` |
| **`training` (`TrainTask`) / `trainpilot`** | 预训练、SFT 与分布式 RL 训练编排 | ① RL 直连：`TrainTask` 各角色通过 `<name>-workers.<ns>.svc` DNS 直连推理 GPU Worker，`extraIngressRules` 放行高速端口；② SFT 上线：产出新版本通过 `InferenceRoute` 灰度/镜像切流；③ 混部：共用 Kueue `queueName` | Kubeflow Training / JobSet / RayJob |
| **`nodehealth`** | GPU（Xid/ECC）、NVLink、RDMA 巡检 | 向故障 Node 写入 Condition/Taint → `inference` `NodeHealthIndex` 秒级摘除 `serving` 标签并自动驱逐 | K8s NFD / GPU Operator Node Conditions |
| **`metering` + `observability`** | 卡时计费账单与全栈指标日志 | `metering`（`ResourceMeter`）与 `training` 一致基于 Pod 标准标签独立采集卡时（Token 计费由网关上报）；`observability` Prometheus 同时驱动 KEDA 与 `PrometheusActivityProbe` | OpenCost + kube-prometheus-stack |
| **`devbox` + `imgbuild`** | 交互调优与引擎/OCI 模型镜像构建 | `imgbuild` 产物直填 `engine.image` / `modelSource.ociImage` | Docker / BuildKit |

---

## 4. 精简落地路线图（5 个高内聚里程碑 M0 ~ M4）

将全部重命名与能力演进收敛为 **5 个边界清晰、可按序独立合入的里程碑 PR**：

```text
M0: 全栈对称重命名与 API 定型（infersvc -> inference, inference.scclabs.dev/v1alpha1, 3 CRD 正名与去重）
  └─ 一次性完成仓库/Go Module/Chart/API Group/3 CRD 正名并清理历史重叠字段

M1: 编译器内部 RolePlan 归一化 + 多机异构 P/D 分离 + 零 I/O 算力账本 SDK
  └─ 重构瘦身 pkg/compiler/topology.go、支持角色级 flavorRef 与多机 P/D LWS、同源导出 CalculateResourceBill()

M2: 白盒分角色状态流（Queued + status.roles + 标准 Condition Reason）与混部抢占排水闭环
  └─ 区分排队与启动、输出分角色进度、Preempting 联动 InferenceRoute 零泄漏切流

M3: InferenceRoute 影子镜像流量（RequestMirror）
  └─ 纯函数编译 Gateway API 标准 HTTPRouteFilterRequestMirror

M4: scclabs 跨项目零依赖契约测试矩阵与生产组合配方样例
  └─ 5 组兄弟项目（含 training TrainTask 协同）envtest 契约守护测试 + 类 veMLP 双池/分布式 KV Cache 样例
```

---

### M0：项目与 CRD 全栈对称重命名及 Schema 净化（`inference.scclabs.dev/v1alpha1`）

#### 目标变更清单
1. **项目级标识统一迁移（`infersvc` → `inference`）**：
   - `go.mod`、`PROJECT`、全仓 import 路径：`github.com/scclabs/infersvc` → `github.com/scclabs/inference`；
   - `pkg/inferpack` → `pkg/compiler`（形成 `pkg/{compiler,spi,manager}` 公开 SDK 布局）；
   - `api/v1alpha2/` → `api/v1alpha1/`：`+groupName=inference.scclabs.dev`，`SchemeGroupVersion = {Group: "inference.scclabs.dev", Version: "v1alpha1"}`；
   - 所有内置标签、注解与 LeaderElection ID 前缀统一由 `infer.scclabs.dev` 切换为 `inference.scclabs.dev`，`ManagedBy` 常量切换为 `"inference"`；
   - `charts/infersvc/` → `charts/inference/`（Chart `name: inference`，默认命名空间 `inference-system`，共享 EPP 默认名 `inference-shared-epp`），同步 `Makefile`、`hack/sync-helm-crd.sh`、`.github/workflows/` 与 `config/` Kustomize 前缀。
2. **三大 CRD 与引用字段正名**：
   - `InferenceService` → **`InferenceDeployment`**（`api/v1alpha1/inferencedeployment_types.go`，plural: `inferencedeployments`，shortName: `ideploy`）：
     - 单池暴露确定性路由/重写名：`ideploy-route-<name>`、`ideploy-rewrite-<name>`；
     - 归属标签：`LabelDeployment = "inference.scclabs.dev/deployment"`；
   - `ModelRoute` → **`InferenceRoute`**（`api/v1alpha1/inferenceroute_types.go`，plural: `inferenceroutes`，shortName: `iroute`）：
     - 渲染确定性 `HTTPRoute` / `InferenceModelRewrite` 名：`iroute-<name>`、`iroute-rewrite-<name>`；
     - 后端引用字段正名：`RouteBackend.DeploymentRef`（JSON: `deploymentRef`）、`InferenceRouteSpec.FallbackDeploymentRef`（JSON: `fallbackDeploymentRef`）；
   - `ClusterInferenceFlavor`（`api/v1alpha1/clusterinferenceflavor_types.go`，plural: `clusterinferenceflavors`，shortName: `cif`）：默认 `TypedObjectRef.APIGroup` 更新为 `inference.scclabs.dev`；
   - Webhook 路径统一更新为 `/mutate-inference-scclabs-dev-v1alpha1-inferencedeployment`、`/validate-inference-scclabs-dev-v1alpha1-inferencedeployment`、`/validate-inference-scclabs-dev-v1alpha1-inferenceroute`。
3. **清理残留重叠字段**：
   - `WorkerResources`：删除与 `accelerator` / `networkDevice` 重叠的 `gpuModel`、`rdmaHCA`、`rdmaMode`、`rdmaAnnotations`（仅保留 `accelerator`、`networkDevice`、`gpus` 简写语法糖、`cpu`、`memory`、`shmRatio`）；
   - `InferenceRouteSpec`：删除单数 `modelName`，统一使用 `modelNames []string`（`+kubebuilder:validation:MinItems=1`）。
4. **强化 `hack/check-consistency.sh` 防回流**：
   - 拦截源码中残留的 `infersvc`、`infer.scclabs.dev`、`InferenceService`、`ModelRoute`、`training.scclabs.dev` / `trainjob.scclabs.dev`（`api/` 与 `pkg/` 核心包内）。

#### 验收标准
- `make manifests generate fmt vet && make check-consistency && make lint && make test-race && make fuzz && make helm-lint helm-template` 全绿通过；
- `kubectl get ideploy,iroute,cif` 在预装 KServe（`isvc`）的集群中零简称与资源名冲突。

---

### M1：编译器 `RolePlan` 归一化、多机异构 P/D 分离与零 I/O 算力账本 SDK

#### 现状问题
1. 现有 `topology.go`（1914 行）将 `SingleNode`、`MultiNode`、`Disaggregated` 写成多套平行分支，且 `Disaggregated` 仅支持单机 `Deployment` 与单一顶层规格，无法表达 veMLP“Prefill 与 Decode 选用异构卡型规格且各自跨多机 LWS 运行”的超大规模 MoE 推理拓扑。
2. 上层 MLP 平台缺少零 I/O 纯函数 SDK 在落库前试算精确卡数账单与自省引擎能力矩阵。

#### 目标设计
1. **扩展 `InferDisaggRoleSpec`（角色级异构规格与参数覆盖）**：
   ```go
   type InferDisaggRoleSpec struct {
   	// +kubebuilder:default=1
   	// +kubebuilder:validation:Minimum=1
   	// +optional
   	Replicas int32 `json:"replicas,omitempty"`
   	// +kubebuilder:default=1
   	// +kubebuilder:validation:Minimum=1
   	// +optional
   	TensorParallelSize int32 `json:"tensorParallelSize,omitempty"`
   	// +kubebuilder:default=1
   	// +kubebuilder:validation:Minimum=1
   	// +optional
   	PipelineParallelSize int32 `json:"pipelineParallelSize,omitempty"`
   	// FlavorRef optionally overrides spec.flavorRef for this role (expanded read-only in memory).
   	// +optional
   	FlavorRef *TypedObjectRef `json:"flavorRef,omitempty"`
   	// ExtraArgs appends role-specific engine CLI arguments.
   	// +optional
   	ExtraArgs []string `json:"extraArgs,omitempty"`
   	// Env merges role-specific environment variables (role entries win on key collision).
   	// +optional
   	Env []corev1.EnvVar `json:"env,omitempty"`
   	// +optional
   	ResourcesPerWorker WorkerResources `json:"resourcesPerWorker,omitempty"`
   	// +optional
   	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`
   }
   ```
2. **内部统一 `RolePlan` 编译管线（重构消重 `pkg/compiler`）**：
   - 新增 `BuildRolePlans(dep *v1.InferenceDeployment, flavors map[string]InstanceTypeShape) ([]RolePlan, error)`：
     - `SingleNode` / `MultiNode` → 归一化为 1 个 `serving` `RolePlan`；
     - `Disaggregated` → 归一化为 `prefill` `RolePlan` + `decode` `RolePlan`（+ 可选 `pd-router` `RolePlan`）；
   - 对每个引擎 `RolePlan` 执行统一规则：当 `TP × PP > 单节点加速卡数`（且 `Count > 0`）时，自动渲染为 `LeaderWorkerSet`（`serving` 为 `<name>-lws`，P/D 角色为 `<name>-prefill-lws` / `<name>-decode-lws`），否则渲染为 `Deployment`；`CompiledPlan.LeaderWorkerSets` 统一改为切片并自动回收拓扑切换后的孤儿 LWS/Deployment。
   - 保持流量隔离铁律：`<name>-prefill(-lws)` 永不携带 `inference.scclabs.dev/serving=true`；所有引擎角色（含 LWS `leader` + `worker`）统一携带 `inference.scclabs.dev/engine-worker=true`。
3. **同源导出平台预检 SDK（`pkg/compiler/resource_bill.go` & `engine_profile.go`）**：
   - 基于同一 `[]RolePlan` 直接导出零 K8s I/O 纯函数 `CalculateResourceBill(dep, flavors) (ResourceBill, error)`，精确返回各角色工作负载形态、Pod 数、按加速卡资源名分类的 `DesiredAccelerators` / `MaxAccelerators`、高速网络设备数与总 CPU/Memory（`Gang PodGroup` 的 `minResources` 直接复用该计算结果，确保平台配额预检与调度请求 100% 一致）；
   - 在 `EngineProfileRegistry` 导出 `ListDescriptors() []EngineProfileDescriptor` 供上层平台动态渲染引擎能力表单。

#### 逐文件实施清单
1. `api/v1alpha1/inferencedeployment_types.go`：扩展 `InferDisaggRoleSpec`；运行 `make manifests generate`。
2. `pkg/compiler/role_plan.go`（新增）、`pkg/compiler/resource_bill.go`（新增）、`pkg/compiler/topology.go`、`pkg/compiler/compile.go`、`pkg/compiler/gang.go`、`pkg/compiler/engine_profile.go`：基于 `RolePlan` 统一渲染与算卡账单，大幅缩减 `topology.go` 重复代码。
3. `internal/controller/instancetype.go`、`internal/controller/inferencedeployment_controller.go`：按需只读解析顶层及 `prefillPool`/`decodePool` 的 `flavorRef`（任一缺失均置 `FlavorUnavailable`），并汇总多角色 LWS 就绪状态。

#### 验收标准
- 单测验证：Prefill（单机 `Deployment` + Flavor A）+ Decode（跨 2 机 `LeaderWorkerSet` + Flavor B）混合编译时，`Deployments`、`LeaderWorkerSets`、`PodGroup.minResources`、`<name>-workers` Headless 选择器与 `CalculateResourceBill()` 账单完全一致，用户 `spec` 零突变。

---

### M2：白盒分角色状态流（`Queued` + `status.roles`）与混部抢占排水闭环

#### 目标设计
1. **细化状态机与分角色进度（零冗余故障结构体）**：
   - `DeploymentPhase` 新增 `DeploymentPhaseQueued = "Queued"`（位于 `WarmingCache` 之后、`Starting` 之前）：当 `readyReplicas == 0` 且无容器 Crash/ImagePull 错误，但 `PodGroup` 处于 `Pending/Inqueue` 或存在活跃 Pod `PodScheduled=False (Unschedulable)` 时置为 `Queued`。
   - `InferenceDeploymentStatus` 新增轻量切片 `roles []RoleStatus`（`{name, workloadKind, flavor, desiredReplicas, readyReplicas, updatedReplicas}`），使上层 MLP 平台仅 Watch `InferenceDeployment` 单一对象即可展示每个 Role 的实时进度。
   - 在 `api/v1alpha1` 导出标准机器可读 Condition `Reason` 常量（`ReasonQueuePending`、`ReasonUnschedulable`、`ReasonImagePullFailure`、`ReasonInitContainerFailed`、`ReasonOOMKilled`、`ReasonEngineCrash`、`ReasonHardwareFaultIsolated`），统一写入 `Ready` Condition。
2. **Kueue / Volcano 混部抢占预警排水闭环**：
   - 当 `capacityPolicy == Preemptible` 的实例组检测到任一活跃引擎 Pod 出现 `DisruptionTarget=True` Condition（K8s/Kueue 抢占驱逐预警）时，立即在当次调谐将 `status.phase` 置为 `Preempting`；
   - `InferenceRouteReconciler` 监听到主池 `Preempting` 后立即触发 `autoFailover` 将 `HTTPRoute` 100% 流量切往 `Guaranteed` 保底池，被抢占 Pod 依靠 `preStopSleepSeconds` + `terminationGracePeriodSeconds` 无损排空在途流式响应后退卡给 `training`（`TrainTask`）。

#### 逐文件实施清单
1. `api/v1alpha1/inferencedeployment_types.go`：新增 `Queued` Phase、`RoleStatus`、`status.roles` 及标准 `Reason*` 常量；运行 `make manifests generate`。
2. `internal/controller/pod_index.go`、`internal/controller/diagnosis.go`、`internal/controller/inferencedeployment_controller.go`：采集 `PodScheduled` 状态、填充 `status.roles` 并校验抢占切流链路。

#### 验收标准
- envtest 验证：① 资源不足时准确停留于 `Queued`（`Reason=Unschedulable`），扩容后经 `Starting` 进入 `Ready` 且 `status.roles` 精确反映各角色副本数；② 向 `Preemptible` 主池单个 Pod 注入 `DisruptionTarget=True` 时，1 次调谐内完成 `Preempting` 状态切换与 `InferenceRoute` 100% 零损切流。

---

### M3：`InferenceRoute` 影子镜像流量（`RequestMirror`）

#### 目标设计
在 `api/v1alpha1/inferenceroute_types.go` 新增：

```go
// RouteMirrorBackend mirrors a percentage of matched live traffic asynchronously
// to a target InferenceDeployment for shadow validation without affecting live responses.
type RouteMirrorBackend struct {
	DeploymentRef ObjectRef `json:"deploymentRef"`
	// BackendKind selects Service (default for RequestMirror compatibility) or InferencePool.
	// +optional
	BackendKind RouteBackendKind `json:"backendKind,omitempty"`
	// Percent specifies the percentage (1..100) of requests mirrored.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	Percent *int32 `json:"percent,omitempty"`
}
```
- `InferenceRouteSpec` 新增 `mirrors []RouteMirrorBackend`（`+optional`）；
- `pkg/compiler/gateway.go` 将活跃（非 `Stopped`）的镜像目标编译为 Gateway API v1 标准 `HTTPRouteFilterRequestMirror`，跨命名空间引用强制执行 fail-closed `AuthorizeCrossNamespace` 校验。

#### 验收标准
- 单测与 envtest 验证：主池 `v1 (weight: 100)` + 镜像池 `v2 (percent: 10)` 编译生成合法的 `RequestMirror` Filter；当 `v2` 置为 `Stopped` 时自动摘除该 Mirror Filter；未授权跨命名空间镜像被拒绝。

---

### M4：`scclabs` 全栈零依赖契约测试套件与生产配方样例

#### 目标实施项
1. **新增 `internal/controller/scclabs_contract_test.go`**（零外部 Go Module 依赖，基于 `testdata/crds/` YAML 快照在 envtest 中守护 5 大兄弟项目契约）：
   - `workspace`：`InstanceType` 只读内存展开、受控 `HostNetwork`/RDMA 继承与缺失时 `FlavorUnavailable` 阻断；
   - `modelhub`：`ClusterModel` / `Model` → `WarmingCache` → Shadow PVC 就绪挂载与跨空间鉴权；
   - `training`（`TrainTask`）：多机 LWS 与多机 P/D 分离下 `<name>-workers` Headless Service 端点纯净度（100% 覆盖 `engine-worker=true`，零 `pd-router`/`epp` 混入）及 `extraIngressRules` 对 `TrainTask` Pod 的高速端口放行；
   - `nodehealth`：`GPUProblem` / `RDMAUnhealthy` Node Condition 与故障污点触发秒级摘除 `serving` 标签与自动驱逐；
   - `metering`：全拓扑各角色 Pod 的 `app.kubernetes.io/{name,component}`、`inference.scclabs.dev/flavor` 与透传标签完整性。
2. **新增生产级组合样例（`config/samples/`，纳入 `test/samples` 自动准入测试）**：
   - 类 veMLP 完整在线服务样例（`1 InferenceRoute + 2 InferenceDeployment`：异构角色 Flavor 多机 P/D 分离主池 + 流量镜像灰度池 + `Preemptible → Guaranteed` 容灾）；
   - 跨实例分布式 KV Cache 共享挂载配方（`volumes` + `EngineProfile` + `PreciseEvents` 零 CRD 侵入对接 `arcio` / LMCache / Mooncake）。

---

## 5. 标准化开发与交付验收门禁

每个里程碑（M0 ~ M4）合入前，必须通过以下全量自动化校验门禁：

```bash
# 1. 重新生成 CRD、RBAC、Webhook 清单与 DeepCopy，自动同步 Helm Chart CRD
make manifests generate fmt vet

# 2. 校验 Webhook Fail-Closed、Helm RBAC 覆盖率、Chart CRD 同步及遗留/私有域名零泄漏
make check-consistency

# 3. 静态检查、全量竞态测试（含 envtest 与 config/samples 准入校验）及编译器 Fuzz 测试
make lint
make test-race
make fuzz

# 4. 校验 Helm Chart 在独立默认模式与全集成开启模式下的模板渲染
make helm-lint helm-template
```
