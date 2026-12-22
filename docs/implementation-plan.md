# 项目演进与简化实施方案

> **基线版本**：`v0.7.0`（commit `fd33cbf`，API `inference.scclabs.dev/v1alpha1`）  
> **分析范围**：全仓库 Go 源码（~27,020 行：业务 ~12.5k 行、测试 ~13.2k 行、生成物 ~1.3k 行）、外部依赖（`go.mod` / Helm Chart / Kustomize / CI）、公开接口（3 个 CRD、`pkg/{compiler,spi,manager}`、47 个 CLI Flag、Prometheus 指标）及现有全部文档。  
> **实施红线**：严格遵守 [`AGENTS.md`](../AGENTS.md) —— 维持 **3 个 CRD**（`InferenceDeployment`、`InferenceRoute`、`ClusterInferenceFlavor`）极简基线、坚守 *Mechanism, not Policy*、`flavorRef` 只读内存展开、禁止手工编辑生成物。

---

## 0. 执行摘要与现状诊断

`inference` 在 `v0.7.0` 完成了 WS-1~WS-7 纯机制化演进与 M0~M4 对称重命名，**零外部 CRD Go 依赖**（纯 `k8s.io/*` + `controller-runtime` + `unstructured`）是极佳的工程基础。但经过逐行代码、配置、基准测试与文档的交叉审计，暴露出四类必须在进入规模化生产前解决的系统性问题：

1. **安全与权限防线存在高危绕过**：`validateSecurityHostNetwork` 允许租户携带任意 `flavorRef` 直接绕过 `DenyTenantHostNetwork` 获得宿主机网络权限；Sidecar/InitContainer 未锁定 `SeccompProfile`/`ProcMount`/`RunAsUser`；`watchNamespaces` 的命名空间级最小权限 RBAC 仅停留在注释中未实现；`NetworkPolicy` 开启后误封 Dedicated EPP 9002 端口；PromQL 与 Secret 校验存在明确绕过路径。
2. **控制面高并发与大规模上限存在写风暴与锁瓶颈**：外部网关刷新 `inference.scclabs.dev/last-active-at` 心跳注解会击穿 `FingerprintCache` 并级联唤醒全部关联 `InferenceRoute`，引发 APIServer 写风暴；稳态 Reconcile 在指纹判重前穿透 `APIReader`；`PrometheusActivityProbe` 在 Reconcile Worker 内同步阻塞最长 5 秒；`StampSpecHash` 对全量对象做反射 JSON 编码；LWS `podTemplateToMap` 每次渲染产生 710 次堆分配；`EnableShardLabelFilter` 缺少 `InferenceRoute` Defaulter 导致分片过滤下全集群路由失活。
3. **外部耦合与历史冗余仍未彻底剥离**：`pkg/compiler` 公开包内仍驻留 180 行 Workspace `InstanceType` 解析器及 `InstanceTypeShape` 命名、`ModelHub` 保留字报错与私有 `model-fetcher` 镜像硬编码；`internal/controller` 直接硬编码依赖 `modelhub`/`workspace` 适配器与 RBAC；`pkg/compiler` 过度暴露 100+ 符号且 `topology.go`（2,041 行）与 `inferencedeployment_controller.go`（1,595 行）呈上帝文件形态。
4. **代码、接口与文档存在 25 项实质性不一致**：包括 KEDA 副本覆盖争抢、孤儿资源漏清理（EPP / KEDA / InferencePool）、Disaggregated 角色就绪误判、Shared EPP 上游契约不匹配、`hack/check-consistency.sh` CRD Schema 比对静默失效等。

```mermaid
flowchart LR
    P0["Phase 0: 安全止血与正确性闭环<br/>(HostNetwork/Seccomp/RBAC/NetPol/Prune/KEDA)"]
    P1["Phase 1: 彻底解耦与架构瘦身<br/>(剥离私有适配/收窄SDK/拆解上帝文件/修一致项)"]
    P2["Phase 2: 极限性能与100k规模重构<br/>(零心跳写风暴/无锁分片缓存/零反射哈希/批量Probe)"]
    P3["Phase 3: 高ROI核心能力补齐<br/>(动态CRD发现/CEL准入/原生Sleep/状态透传)"]
    P0 --> P1 --> P2 --> P3
```

---

## 1. 增删评估

### 1.1 建议补齐的常见核心功能（附理由与 ROI）

| 优先级 | 建议补齐功能 | 现状缺口与工程理由 | 改动量 | 预期收益 | ROI |
| --- | --- | --- | --- | --- | --- |
| **P0** | **全量孤儿资源回收闭环（EPP / InferencePool / InferenceObjective / KEDA）** | [`pkg/compiler/compile.go:154-208`](../pkg/compiler/compile.go#L154-L208) 中：切换 `EPPMode` 至 `Disabled`/`Shared` 不删除 `<name>-epp` 的 SA/Role/RoleBinding/Deployment/Service 及 `ipool-<name>`/`iobj-<name>`；Running 态移除 `spec.autoscaling` 不删除 `ScaledObject`/`HTTPScaledObject`，导致残留 RBAC 与 KEDA 持续抢占副本。 | 小（~150 行） | 彻底消除配置切换后的幽灵资源与权限残留 | **极高** |
| **P0** | **Autoscaling 副本所有权协作 + MultiNode/Disaggregated KEDA 修复** | 开启 KEDA 时每次指纹失效（重启/漂移/心跳）SSA `ForceOwnership` 会将副本强行重置回 `minReplicas` 造成高峰掉卡；且 [`compile.go:202`](../pkg/compiler/compile.go#L202) 顶层 `MultiNode` KEDA 错误指向不存在的 Deployment `svc.Name`（而非 `<name>-lws`），`Disaggregated` 若设顶层 `autoscaling` 也会产出无效 `ScaledObject`。 | 小（~120 行） | 生产弹性扩缩容真正可用，零副本抖动 | **极高** |
| **P0** | **分角色严格就绪状态机 + LWS 滚动进度观测** | [`inferencedeployment_controller.go:1326`](../internal/controller/inferencedeployment_controller.go#L1326) 用跨角色总和 `readyReplicas >= desiredPods` 判 `Ready`，导致 `Prefill=4, Decode=0` 误报 `Ready`；LWS 缺失 `updatedReplicas` 与 `Updating` 状态判定。 | 小（~80 行） | 消除 P/D 分离与多机发布期假就绪与流量黑洞 | **极高** |
| **P0** | **Helm `watchNamespaces` 最小权限命名空间 `Role` 渲染** | [`charts/inference/values.yaml:67-68`](../charts/inference/values.yaml#L67-L68) 承诺支持 per-namespace `Role`，但 [`rbac.yaml`](../charts/inference/templates/rbac.yaml) 始终创建全集群 `ClusterRole`。多租户集群极度依赖此能力收敛 `pods: delete/patch` 爆炸半径。 | 小（~100 行 Helm） | 满足企业级安全合规与多租户隔离门槛 | **极高** |
| **P1** | **CRD 原生 CEL 静态校验规则（`XValidation`）** | `webhook.enabled` 默认 `false`（强依赖 `cert-manager`），导致多数集群在无 Webhook 状态下将非法 `spec` 放进 etcd 直到 Reconcile 阶段变 `Degraded`。将互斥/范围/非空等结构校验下沉至 CRD OpenAPI CEL，实现零额外组件同步拦截。 | 中（~200 行标记） | 无需 `cert-manager` 即可在 APIServer 层阻断 80% 配置错误 | **高** |
| **P1** | **动态 CRD 发现与热挂载（解决 GitOps 安装乱序）** | [`inferencedeployment_controller.go:1463-1538`](../internal/controller/inferencedeployment_controller.go#L1463-L1538) 仅在进程启动时检查 `RESTMapper`，后装 LWS/Volcano/Gateway/KEDA CRD 永久无法触发 Watch 且 `DetectedGangProvider` 永久为空。改为按需懒加载或低频 CRD 存在性探测。 | 中（~250 行） | 消除 ArgoCD/Flux/Helm 安装顺序依赖与人工重启 | **高** |
| **P1** | **K8s 原生 `Lifecycle.Sleep` 优雅排水** | [`pkg/compiler/topology.go:1894`](../pkg/compiler/topology.go#L1894) 硬编码 `/bin/sh -c "sleep N"`，破坏 Distroless/无 Shell 引擎及 PD Router 镜像。`k8s.io/api` 已为 `v0.37.0`，改为默认支持原生 `corev1.SleepAction`（保留旧集群兼容开关）。 | 极小（~25 行） | 完整兼容 Distroless 镜像并避免退出期 exec 失败 | **高** |
| **P1** | **补齐安全与准入护栏（`InferenceRouteDefaulter` + 缺失校验 + EPP 资源/探针）** | 补齐 `InferenceRoute` 分片 Defaulter；增加 `AllowedEngineImagePrefixes` 覆盖主引擎、`disaggregatedRouter.image`、`ociImage`；校验 `extraPorts`、`sidecars[].targetRoles`、`InferenceRoute.hostnames`/`fallback*`；为 Dedicated EPP 与 `model-fetcher` 增加默认资源请求/限额与探针（脱离 `BestEffort` QoS）。 | 中（~250 行） | 补齐纵深防御与生产集群 ResourceQuota/LimitRange 兼容性 | **高** |
| **P2** | **Gateway API `HTTPRoute` 状态透传与多池 `InferenceModelRewrite`** | `InferenceRoute` 在所有后端 `NotFound` 时仍报 `Ready`；未读取 `HTTPRoute.status.parents[].conditions`（`Accepted`/`ResolvedRefs`）；[`reconcileModelRewrite`](../internal/controller/inferenceroute_controller.go#L462-L509) 多后端只取第 0 个池且忽略 `autoFailover`。补齐真实路由状态闭环。 | 中（~220 行） | 网关配置错误（如缺失 `ReferenceGrant`、Listener 不匹配）白盒可见 | **中高** |
| **P2** | **LWS 多副本组 Gang 调度对齐 + 可配置 `scheduler-plugins` 调度器名** | [`pkg/compiler/gang.go:84`](../pkg/compiler/gang.go#L84) 多副本 `MultiNode` LWS 共用单 `PodGroup` 且 `minMember=groupSize`，Volcano 可能跨组拼凑导致死锁；`scheduler-plugins` 未注入可配置 `schedulerName`。对齐 LWS 原生每组 PodGroup 能力或按组切分。 | 中（~180 行） | 消除多副本跨机推理集群资源紧张时的 Gang 死锁 | **中** |
| **P2** | **生产日志/指标标准化与可观测性收敛** | 修复 [`cmd/main.go:213`](../cmd/main.go#L213) 默认 `zap.Options{Development: true}` 为生产 JSON + Sampling；统一 Prometheus 指标前缀并与 `InferenceDeployment` 对齐；移除高基数故障原因字符串标签。 | 小（~100 行） | 大幅降低高并发日志 CPU 开销，避免 Prometheus 内存爆炸 | **高** |

> **明确坚持不新增的功能（严守 Mechanism, not Policy）**：商业定价/Token 账本、API Key/JWT 租户鉴权、微调 LoRA 资产目录、RL 训练数据面同步协议、内嵌七层反向代理。这些能力继续交由 Gateway API 策略挂载、独立 `metering` 及训练框架数据面承担。

---

### 1.2 建议移除的冗余功能、历史遗留设计与死代码

| 类别 | 目标对象与精确位置 | 冗余/遗留原因 | 移除/替代动作 | 预期收益 |
| --- | --- | --- | --- | --- |
| **纯死代码** | `EngineArgs()` ([`pkg/compiler/topology.go:791`](../pkg/compiler/topology.go#L791)) | 生产 0 调用、测试 0 调用。 | 直接删除 | 精简公开 API |
| **纯测试遗留包装** | `RenderDeployments()` (`topology.go:999`，吞 error)、`RenderLeaderWorkerSet()` (`topology.go:1174`)、`BuildWorkerPodTemplate()` (`topology.go:1259`，吞 error) | `Compile()`/`RenderWorkloadsFromPlans()` 上线前的旧入口，生产 0 调用，且吞掉渲染错误。 | 删除并将测试迁移至 `Compile()` / 内部 helper | 减少约 100 行误导性公开 API |
| **纯测试遗留包装** | `RenderScaledObject()`、`RenderDisaggregatedScaledObjects()` ([`autoscaling.go:60,114`](../pkg/compiler/autoscaling.go#L60))、`ValidateInferenceDeploymentWithPolicy()` ([`security.go:63`](../pkg/compiler/security.go#L63)) | 仅为 `*WithRegistry` / `*WithOptions` 的薄透传壳，生产 0 调用。 | 合并为单一签名（`reg` 可为 `nil`） | 消除双套命名 API |
| **遗留废弃字段/参数** | `CompiledPlan.LeaderWorkerSet` ([`compile.go:75`](../pkg/compiler/compile.go#L75))；`CompileInput.Now` (`compile.go:47`) 及 `autoscaling.go`/`controller` 中 6 处无用 `now time.Time` 参数 | M1 已引入 `LeaderWorkerSets` 切片；WS-6 KEDA 原生 Cron 改造后编译已完全时间无关。 | 删除单数字段与全部死参数 | 消除签名噪声与误解 |
| **冗余常量/助手/Fixture** | `nodeObjectName` (`node_index.go:194`)；`modelSourceUnavailableReason` (`helpers.go:56`)、`crossNamespaceDeniedReason` (`security.go:34`) 重复 `spi.Reason*`；重复 CRD fixture `testdata/crds/modelartifacts.modelhub.scclabs.dev.yaml` | 重复定义易漂移。 | 统一引用 `spi.Reason*`，删除重复文件与助手 | 消除多处重复定义 |
| **伪共享架构与异常分支** | **Shared EPP `ExternalName` 跨空间桥接模式**（[`llmd.go:387-420`](../pkg/compiler/llmd.go#L387-L420)、[`shared-epp.yaml`](../charts/inference/templates/shared-epp.yaml)、`SharedEPPBlockedByPolicy` 降级链路） | 上游 GAIE EPP v1.5 绑定单一 `--pool-name`，无法跨租户复用多 `InferencePool`；且 Gateway/Envoy 出于 CVE-2021-25740 普遍禁用无 EndpointSlice 的 `ExternalName` Service，该设计在真实集群中不可用且引入大量特殊降级分支。 | 废弃/移除 `ExternalName` 桥接与 `SharedEPPBlockedByPolicy` 特判；默认 `Dedicated` 或 `Disabled`（待上游 GAIE 原生多池 EPP 定型后再行对接） | 删除 ~250 行脆弱降级分支，消除架构幻觉 |
| **遗留私有模型中心 v0.2** | `resolveLegacyModelArtifact` 及 `ModelArtifact`/`ModelCache` 兼容层（[`internal/adapters/modelhub/modelhub.go:580-715`](../internal/adapters/modelhub/modelhub.go#L580-L715)） | ModelHub v0.3 已切至 `ClusterModel`/`Model` Shadow PVC；遗留路径每次 Reconcile 触发全命名空间 `List(ModelCache)` 造成性能黑洞。 | 移除 v0.2 分支并从 RBAC 移除 `modelartifacts`/`modelcaches`（并按 §2.1 整体剥离 `modelhub`/`workspace` 出主仓库） | 删除 ~300+ 行与 2 项遗留 RBAC |
| **双轨规格字段与启发式** | `InstanceTypeShape` 中的重复字段（`GPUs`/`GPUModel`/`RDMA`/`RDMAHCA`/`RDMAMode`/`RDMAAnnotations`）、`looksLikeGPUProductLabel()` 大小写猜测、`inheritsFlavor()` 硬编码默认比对（[`instancetype.go:37-50,284,456`](../pkg/compiler/instancetype.go#L37-L50)） | WS-4 已引入通用 `AcceleratorSpec`/`NetworkDeviceSpec`，旧字段导致双重合并且行为不可预测。 | 统一收敛为纯净 `FlavorSpec`，`WorkerResources.GPUs` 改为 `*int32` 区分未填与 `0` | 彻底消除隐式覆盖与 `gpus: 0` Bug |
| **重复内存索引层** | `NodeHealthIndex`（[`internal/controller/node_index.go`](../internal/controller/node_index.go)） | 与 controller-runtime Informer 缓存的 `transformCachedNode` 完全同构，徒增双倍内存与全局写锁争用。 | 移除 `NodeHealthIndex` 独立 Map，直接复用 Informer 裁剪缓存 `r.Get` | 减少 50% Node 缓存内存与 1 把全局大锁 |
| **私有默认镜像硬编码** | `DefaultModelFetcherImage = "ghcr.io/scclabs/model-fetcher:v0.1.0"`（[`topology.go:66`](../pkg/compiler/topology.go#L66)） | 指向未公开的私有镜像，违背独立开箱即用定位。 | 默认留空；使用 `storageUri` 且未配置镜像时在校验期明确报错提示 | 彻底零私有镜像耦合 |
| **CLI Flag 过度膨胀** | [`cmd/main.go`](../cmd/main.go) 中 47 个平铺 CLI Flag | 安全策略、适配器、探针、性能参数全部平铺在命令行，维护与文档同步成本高。 | 保留 ~12 个高频 Flag，安全策略/高级调优统一收口至 `--config` YAML 文件 | 极大简化运维与 Helm 模板 |
| **过时历史方案文档混放** | [`docs/standalone-api-evolution.md`](../docs/standalone-api-evolution.md)、[`docs/mlp-and-maas-foundation-plan.md`](../docs/mlp-and-maas-foundation-plan.md) | 文档中充斥已废弃的 `infersvc`、`InferenceService`、`ModelRoute`、`v1alpha2`，与现行 `docs/` 根目录文档混放易误导开发者。 | 迁至 `docs/archive/` 并在顶部加注历史归档声明 | 文档入口纯净无歧义 |

---

## 2. 解耦与简化

### 2.1 剥离外部项目耦合的具体改造路径

当前仓库虽在 `AGENTS.md` 中声明了零私有平台耦合，但源码仍存在 **5 处实质性耦合点**，需按以下路径彻底剥离：

1. **剥离 `pkg/compiler` 中的 Workspace `InstanceType` 解析与命名**
   - **现状**：[`pkg/compiler/instancetype.go:95-272`](../pkg/compiler/instancetype.go#L95-L272) 将 180 行解析 `workspace.scclabs.dev/v1alpha1 InstanceType` 的代码放在**公开包 `pkg/compiler`** 中；[`pkg/spi/spi.go:70`](../pkg/spi/spi.go#L70) 将核心接口返回类型命名为 `compiler.InstanceTypeShape`。
   - **改造路径**：
     - 将 `pkg/compiler/instancetype.go` 重构为 `pkg/compiler/flavor.go`，类型正名为 `FlavorSpec`（仅含 `CPU`、`Memory`、`ShmRatio`、`Accelerator`、`NetworkDevice`、`NodeSelector`、`Tolerations`）；
     - 将 `ParseInstanceType` 及其 6 个私有解析函数迁入 `internal/adapters/workspace/parser.go`；
     - 修正 `parseRDMAMode` 空值回退：从危险的 `HostNetwork` 改为安全的 `IB`。

2. **解除 `internal/controller` 对 `modelhub` / `workspace` 的编译期与 RBAC 强绑定**
   - **现状**：[`inferencedeployment_controller.go:46-48,160-161,383,473,1514`](../internal/controller/inferencedeployment_controller.go#L46-L48) 直接导入 `internal/adapters/modelhub` 和 `internal/adapters/workspace`，硬编码了 `workspace.LabelInstanceType`（即使 CR 使用内置 `ClusterInferenceFlavor` 也会被打上 `workspace.scclabs.dev/instance-type` 标签！），并通过 `+kubebuilder:rbac` 将 `modelhub.scclabs.dev` 与 `workspace.scclabs.dev` 永久写死在 [`config/rbac/role.yaml:161,223`](../config/rbac/role.yaml#L161)。
   - **改造路径**：
     - **Step A（短期解耦）**：在 `pkg/spi` 为 `FlavorResolver` 增加可选扩展接口 `WatchSourceProvider`（返回需 Watch 的 GVK）及 `FlavorLabelKey() string`（仅在命中该解析器时才打标）；将 `modelhub`、`workspace` 的构造与装配从 `internal/controller` 全部上移至 `cmd/main.go` / `pkg/manager`；`internal/controller` 彻底零导入 `internal/adapters/{modelhub,workspace}`。
     - **Step B（终态剥离）**：利用本项目已提供的公开 Go SDK（`pkg/spi` + `pkg/manager`），将 `modelhub`（733 行业务 + 655 行测试）与 `workspace` 适配器整体迁出至上层平台组装仓库（如 `scclabs/platform-inference`），主仓库仅保留 100% 厂商中立的内置实现（`ClusterInferenceFlavor` + `ociImage`/`pvc`/`storageUri` + `AnnotationHeartbeat`/`Prometheus`）与基于 mock SPI 的契约测试；同步清理 `config/rbac/role.yaml` 与 `charts/inference/templates/rbac.yaml` 中的私有 `apiGroups`。

3. **引入 `(APIGroup, Kind)` 显式分发路由器，修复外部适配器误路由**
   - **现状**：[`workspace.FlavorResolver`](../internal/adapters/workspace/workspace.go#L54) 与 [`modelhub.Resolver`](../internal/adapters/modelhub/modelhub.go#L121) 均忽略 `TypedObjectRef`/`ExternalModelRef` 的 `APIGroup` 与 `Kind`，导致传入 `kueue.x-k8s.io/ResourceFlavor` 或 `fluid.io/Dataset` 时被静默发往 `workspace`/`modelhub` 查询。
   - **改造路径**：在 `pkg/spi` 提供轻量 `DispatchFlavorResolver` / `DispatchModelResolver`（按 `GroupKind` 注册分发），未知 `GroupKind` 明确返回 `UnsupportedFlavorKind` / `UnsupportedModelKind`。

4. **清除 `pkg/compiler` 与 `activity` 中的外部平台与单一框架泄漏**
   - 移除 [`pkg/compiler/topology.go:737`](../pkg/compiler/topology.go#L737) 中 `"current" is reserved by ModelHub` 校验，交由外部 ModelHub 适配器自行处理；
   - 移除 [`pkg/compiler/topology.go:66`](../pkg/compiler/topology.go#L66) 中 `ghcr.io/scclabs/model-fetcher:v0.1.0`；
   - 将 [`internal/adapters/activity/prometheus.go:34`](../internal/adapters/activity/prometheus.go#L34) 硬编码的 `vllm:request_success_total` 下沉为 `EngineProfile.DefaultActivityPromQL`；修复 `tritonProfile()` 和 `customProfile()` 错误复用 `vllmKVCachePromQL` 的问题（改为 `nil`，未配置 `customMetricQueries` 时显式拒绝开启 KV Cache 指标触发器）。

5. **消除 `Compile()` 与 `reconcileGangScheduling()` 的控制反转割裂**
   - **现状**：`reconcileCompiledPlan` 先执行有 I/O 副作用的 `reconcileGangScheduling`，再传 `EnableGang: false` 调用 `Compile()`，造成 `Compile()` 内部 `if in.EnableGang` 逻辑在生产路径半废置。
   - **改造路径**：将“探测集群已安装的 Gang Provider”收口为只读输入 `CompileInput.GangProvider`（空串表示禁用或 CRD 未安装），由纯函数 `Compile()` 统一产出 `PodGroup` 与绑定了 Gang 的 `PodTemplate`，Controller 仅负责顺序 Apply（先 `PodGroup` 后 Workload）。

---

### 2.2 压缩架构层级与极简重构模块边界

#### 目标模块边界与依赖拓扑（彻底消除上帝文件与跨层反向依赖）

```mermaid
flowchart TB
    CMD["cmd/main.go (~120行)<br/>薄CLI/YAML配置解析 + 信号处理"]
    MGR["pkg/manager (~150行)<br/>ManagerConfig / CacheOptions / RegisterControllers"]
    SPI["pkg/spi (~90行)<br/>3个稳定SPI接口 + FlavorSpec + Reason常量"]
    API["api/v1alpha1<br/>3个CRD Schema + CEL校验 (零业务逻辑)"]

    subgraph COMP["pkg/compiler (仅暴露6个稳定SDK入口)"]
        C_API["compile.go (Compile统一管线)<br/>role_plan.go (唯一拓扑/资源账本源)"]
        C_MOD["validate.go | flavor.go | engine_profile.go<br/>workload.go | pod_builder.go | gateway.go<br/>llmd.go | gang.go | autoscaling.go | security.go"]
    end

    subgraph CTRL["internal/controller (薄状态机，零私有适配器导入)"]
        R_DEP["inferencedeployment_controller.go (~400行)"]
        R_RT["inferenceroute_controller.go (~350行)"]
        R_INFRA["applier.go | status.go | fault_healing.go<br/>pod_index.go (分片) | fingerprint.go (分片SIEVE)<br/>webhooks.go | sharding.go"]
    end

    ADAPT["internal/adapters/builtin & activity<br/>(仅内置零依赖实现；私有适配器外置)"]
    MET["internal/metrics<br/>(低基数无锁聚合指标)"]

    CMD --> MGR
    MGR --> CTRL
    MGR --> ADAPT
    MGR --> SPI
    CTRL --> COMP
    CTRL --> SPI
    CTRL --> MET
    ADAPT --> SPI
    COMP --> API
    SPI --> API
```

#### 具体压缩与重构动作

1. **收窄 `pkg/compiler` 公开 SDK 面积（从 ~100+ 导出符号压缩至 ~15 个核心符号）**
   - **稳定对外导出**：`Compile`、`CompileInput`、`CompiledPlan`、`RenderOptions`、`ModelMountSpec`、`FlavorSpec`、`SecurityPolicy`、`ValidateInferenceDeployment`、`ValidateInferenceRoute`、`RenderHTTPRoute`、`HTTPRouteOptions`、`CalculateResourceBill`、`ServiceResourceBill`、`EngineProfile`、`EngineProfileRegistry`。
   - **降级为包内私有**：所有细粒度 `RenderEPP*`、`RenderServingService`、`RenderDisaggregatedPoolServices`、`RenderPodGroup`、`ApplyGangSchedulingToPodTemplate`、`ApplyShapeToWorkerResources`、`SchedulingSelector` 等内部实现细节，消除外部误用与重构枷锁。
2. **拆解两大上帝文件**
   - [`pkg/compiler/topology.go`](../pkg/compiler/topology.go)（2,041 行）按单一职责拆分为：`validate.go`（~320 行）、`workload.go`（~350 行）、`pod_builder.go`（~400 行）、`volume.go`（~220 行）、`scheduling.go`（~180 行）、`flavor.go`（~220 行）。
   - [`internal/controller/inferencedeployment_controller.go`](../internal/controller/inferencedeployment_controller.go)（1,595 行）拆分为：核心编排 `inferencedeployment_controller.go`（~400 行）、通用资源应用与剪枝引擎 `applier.go`（~250 行）、状态机与就绪计算 `status.go`（~300 行）、Watch 与动态发现 `watches.go`（~200 行）。
3. **统一 `RolePlan` 为唯一事实源（Single Source of Truth）**
   - 当前 [`ComputeDesiredReplicas`](../pkg/compiler/topology.go#L242)、[`ComputeDesiredPods`](../pkg/compiler/topology.go#L277)、[`EffectiveGangMinResources`](../pkg/compiler/gang.go#L102) 与 [`CalculateResourceBill`](../pkg/compiler/resource_bill.go#L65) 四处各自重算拓扑与资源，已引发多处数据漂移。重构后全部派生自单次 `BuildRolePlans(dep, roleFlavors)` 结果（并把角色级 `NodeSelector`/`Tolerations` 直接挂在 `RolePlan` 上，彻底根除顶层 Flavor 污染 `svc.Spec.Scheduling` 的问题）。

---

### 2.3 代码实现、接口设计与文档不一致全量修正清单

| # | 分类 | 位置 | 现状不一致描述 | 修正方案 |
| --- | --- | --- | --- | --- |
| 1 | Chart vs 实现 | [`values.yaml:67-68`](../charts/inference/values.yaml#L67-L68) vs [`rbac.yaml`](../charts/inference/templates/rbac.yaml) | 注释承诺 `watchNamespaces` 非空时创建每命名空间 `Role`，实际永远只建集群级 `ClusterRole`。 | 在 `rbac.yaml` 中按 `watchNamespaces` 分支生成 per-namespace `Role`/`RoleBinding` 与最小集群 `ClusterRole`。 |
| 2 | CRD vs 文档 | [`docs/crd.md:117-121`](../docs/crd.md#L117-L121) vs [`inferencedeployment_types.go:88,685`](../api/v1alpha1/inferencedeployment_types.go#L88) | `docs/crd.md` 漏写 `Queued` Phase、`status.roles` 切片，且 `InferenceRoute` 示例漏写 `mirrors` 字段。 | 同步更新 `docs/crd.md` 字段表与样例。 |
| 3 | 设计 vs 实现 | [`docs/mlp-and-maas-foundation-plan.md`](../docs/mlp-and-maas-foundation-plan.md) (M1) vs [`gang.go:102-158`](../pkg/compiler/gang.go#L102-L158) | 方案要求 `PodGroup.minResources` 直接复用 `CalculateResourceBill()`，实际独立重写且 MultiNode 传 `forceRDMA=false` 导致漏算 RDMA。 | `EffectiveGangMinResources` 直接复用 `BuildRolePlans` 资源聚合逻辑。 |
| 4 | 脚本失效 | [`hack/check-consistency.sh:64-97`](../hack/check-consistency.sh#L64-L97) vs [`hack/sync-helm-crd.sh:21-22`](../hack/sync-helm-crd.sh#L21-L22) | `check-consistency.sh` 未输出 `labels:` 块导致 `diff` 必败，退化为仅比对 CRD 名称，Schema 内容漂移完全测不出。 | 改为提取各 CRD 的 `spec:` 段逐字节 `diff`，并纳入 CI 严格拦截。 |
| 5 | 注释 vs 安全实现 | [`pkg/compiler/security.go:52-55`](../pkg/compiler/security.go#L52-L55) vs [`security.go:187-203`](../pkg/compiler/security.go#L187-L203) | 注释承诺用户显式请求 `HostNetwork` 被拒，但实现 `if hasFlavor { return nil }` 直接放行。 | 在 `resolveFlavor` 之前执行策略校验，无条件拒绝用户显式 `HostNetwork`。 |
| 6 | 注释 vs 漂移自愈 | [`internal/controller/helpers.go:138`](../internal/controller/helpers.go#L138) vs [`helpers.go:105-115`](../internal/controller/helpers.go#L105-L115) | 注释承诺子资源外部变更时自愈漂移，但 `applyOwnedTyped` 仅比对 `AnnotationSpecHash` 直接跳过 SSA。 | 外部变更事件标记“强制漂移对齐”或比对核心 Spec/Generation，确保真实漂移触发 SSA。 |
| 7 | 状态语义错误 | [`inferencedeployment_controller.go:631,1397`](../internal/controller/inferencedeployment_controller.go#L631) | `EPPMode=Disabled` 时仍置 `InferencePoolReady=True (InferencePoolSynced)`。 | `EPPMode=Disabled` 时移除 `InferencePoolReady` Condition 或置为 `Reason=EPPDisabled`。 |
| 8 | 架构契约冲突 | [`shared-epp.yaml:77`](../charts/inference/templates/shared-epp.yaml#L77) vs [`docs/deployment.md`](../docs/deployment.md) | 共享 EPP 仅监听单一 `--pool-name` 且 `ExternalName` 无 EndpointSlice，与多租户 `InferencePool` 上游契约矛盾。 | 废弃伪共享 `ExternalName` 模式并同步更新文档与 Chart。 |
| 9 | Flag vs 指标名 | [`cmd/main.go:114`](../cmd/main.go#L114) vs [`internal/metrics/metrics.go:66-102`](../internal/metrics/metrics.go#L66-L102) | CLI/Helm 已正名为 `per-deployment-metrics`，但导出的 Prometheus 指标仍叫 `inference_service*`。 | 统一更名为 `inference_deployment_*`（或在过渡版本明确文档说明并计划移除旧名）。 |
| 10 | 构建版本漂移 | [`Dockerfile:2`](../Dockerfile#L2) vs [`go.mod:3`](../go.mod#L3) vs [`ci.yml`](../.github/workflows/ci.yml) | `go.mod` 与 CI 使用 Go `1.26.0`，`Dockerfile` 硬编码 `golang:1.27`。 | 统一 `Dockerfile` `BASE_IMAGE` 与 `go.mod` 主次版本一致（并在 CI 增加 `check-consistency` 校验）。 |
| 11 | Kustomize 缺口 | [`config/default/webhookcainjection_patch.yaml`](../config/default/webhookcainjection_patch.yaml) + `kustomization.yaml` | 仅向 `ValidatingWebhookConfiguration` 注入 CA，遗漏 `MutatingWebhookConfiguration`；`manager_webhook_patch.yaml` 覆盖清空了安全默认参数。 | 补齐 Mutating CA 注入，改用 JSON Patch 追加 `--enable-webhooks=true`。 |
| 12 | Kustomize vs Helm RBAC | [`config/rbac/role.yaml`](../config/rbac/role.yaml) vs [`charts/inference/templates/rbac.yaml`](../charts/inference/templates/rbac.yaml) | `config/rbac/role.yaml` 缺少 `secrets: get`、`tokenreviews`/`subjectaccessreviews` 规则。 | 为可选 RBAC 提供独立的 Kustomize overlay 或在文档明确 Kustomize 与 Helm 差异。 |
| 13 | 副本公式不一致 | [`topology.go:242`](../pkg/compiler/topology.go#L242) vs [`role_plan.go:206`](../pkg/compiler/role_plan.go#L206) | `ComputeDesiredReplicas` 忽略 `Disaggregated` 池的 `Autoscaling.MinReplicas`，而 `BuildRolePlans` 采纳。 | 统一由 `BuildRolePlans` 推导 `DesiredReplicas` 与 `DesiredPods`。 |
| 14 | 引擎指标错误 | [`engine_profile.go:383,397`](../pkg/compiler/engine_profile.go#L383) | `triton` 和 `custom` 引擎的 `DefaultKVCachePromQL` 错误指向 `vllm:kv_cache_usage_perc`。 | 置为 `nil`，非 vLLM/SGLang 引擎要求显式 `customMetricQueries["kvCache"]`。 |
| 15 | KEDA 目标错误 | [`compile.go:202`](../pkg/compiler/compile.go#L202) vs [`autoscaling.go:130-154`](../pkg/compiler/autoscaling.go#L130-L154) | 顶层 `MultiNode` LWS 的 `ScaledObject` 指向不存在的 Deployment `svc.Name`；`Disaggregated` 若配顶层 `autoscaling` 也产出无效对象。 | 按 `RolePlan.WorkloadKind` 与 `WorkloadName` 渲染 `scaleTargetRef`；`Disaggregated` 禁用顶层 `spec.autoscaling`（在校验期报错提示配置至池级）。 |
| 16 | CRD 类型缺陷 | [`api/v1alpha1/common_types.go:269`](../api/v1alpha1/common_types.go#L269) | `GPUs int32` 带 `omitempty` 和 `default=1`，导致 Go 客户端无法设置 `gpus: 0`（CPU 推理）。 | 改为 `*int32`（或在文档明确 CPU-only 需用 `accelerator.count: 0` 并于下一 API 版改指针）。 |
| 17 | CLI / Chart / 文档漂移 | [`cmd/main.go`](../cmd/main.go) vs [`values.yaml`](../charts/inference/values.yaml) vs [`docs/deployment.md`](../docs/deployment.md) | 4 个关键并发/QPS Flag 未暴露于 `values.yaml`；`docs/deployment.md` 漏记 8+ 个安全与分片参数。 | 在 `values.yaml` 暴露并发/QPS 档位参数并自动生成/补齐 `docs/deployment.md` 参数表。 |
| 18 | 遗留字段名残余 | [`spi.go:60`](../pkg/spi/spi.go#L60), [`topology.go:64,111,1692`](../pkg/compiler/topology.go#L64), [`llmd.go:153`](../pkg/compiler/llmd.go#L153), [`cmd/main.go:179`](../cmd/main.go#L179), [`helpers.go:52`](../internal/controller/helpers.go#L52), [`workspace.go:61`](../internal/adapters/workspace/workspace.go#L61), [`modelhub.go:387,425`](../internal/adapters/modelhub/modelhub.go#L387) | 注释与报错消息仍引用已删除的 `spec.modelRef`、`spec.instanceTypeRef`、`WorkerResources.RDMAMode`、`canary`。 | 全量替换为 `spec.modelSource`、`spec.flavorRef`、`networkDevice.mode`，并在 `check-consistency.sh` 增加拦截规则。 |
| 19 | 分片过滤断链 | [`pod_watch.go:104`](../internal/controller/pod_watch.go#L104) vs [`webhooks.go:35`](../internal/controller/webhooks.go#L35) | `EnableShardLabelFilter` 同时过滤 `InferenceRoute`，但仅 `InferenceDeployment` 有打标 Defaulter。 | 补齐 `InferenceRouteDefaulter` 并支持 `failurePolicy: Fail`。 |
| 20 | Distroless 承诺冲突 | [`docs/mlp-and-maas-foundation-plan.md`](../docs/mlp-and-maas-foundation-plan.md) §1.2 vs [`topology.go:1894`](../pkg/compiler/topology.go#L1894) | 文档强调保护 Distroless 兼容性，但 `PreStop` 仍使用 `/bin/sh -c sleep`。 | 改用 K8s 原生 `LifecycleHandler.Sleep`。 |
| 21 | 异构 P/D 调度覆盖 | [`topology.go:1953`](../pkg/compiler/topology.go#L1953) vs [`docs/architecture.md`](../docs/architecture.md) | 顶层 `flavorRef` 污染 `svc.Spec.Scheduling.NodeSelector`，反过来覆盖了角色级 `prefillPool/decodePool.flavorRef` 的 `NodeSelector`。 | 顶层 Flavor 仅写入 `RolePlan` 而不是原地改写 `svc.Spec.Scheduling`。 |
| 22 | `RevisionHash` 漏字段 | [`topology.go:291-360`](../pkg/compiler/topology.go#L291-L360) | 变更 `PipelineParallelSize`、`MaxModelLen`、`GPUMemoryUtilization`、`Engine.Env`、`Sidecars`、`Volumes`、`FlavorRef` 时 `status.currentRevision` 与标签不变。 | 将所有影响 Pod 模板的关键字段纳入 `RevisionHash` 计算。 |
| 23 | LeaderElection 分片错配 | [`cmd/main.go:241-246`](../cmd/main.go#L241-L246) vs [`deployment.yaml:80`](../charts/inference/templates/deployment.yaml#L80) | 多分片 Lease ID 拼装 `POD_NAME`，导致同分片多副本脑裂或无 `POD_NAME` 时多分片互锁。 | Lease ID 改为 `fmt.Sprintf("inference.scclabs.dev-shard-%d", resolvedShardID)`。 |
| 24 | 文档门槛与拓扑遗漏 | [`README.md:30`](../README.md#L30)、[`docs/quickstart.md:24`](../docs/quickstart.md#L24)、[`docs/architecture.md:27`](../docs/architecture.md#L27) | `quickstart.md` 开篇即用 `ociImage`（需 kubelet `ImageVolume`，K8s 1.31+ Beta/1.33+），与声明的 `1.28+` 未区分标注；`architecture.md` 表中漏写 `Disaggregated` 多机 LWS 产物。 | 明确区分基础要求（1.28+）与 `ImageVolume` / `SleepAction` 版本要求，并补齐架构表。 |
| 25 | `NetworkPolicy` 阻断 EPP | [`networkpolicy.go:47-63,158`](../pkg/compiler/networkpolicy.go#L47-L63) vs [`docs/architecture.md`](../docs/architecture.md) | `NetworkPolicy` 选中了含 Dedicated EPP 在内的所有 Pod 却未放行 `9002` gRPC 端口，且多机 P/D 漏放行 `6379`/`20000`。 | 将 `NetworkPolicy.PodSelector` 精准收敛至 `engine-worker`/`pd-router`（或单独为 EPP 放行 `9002`），并遍历 `RolePlans` 判断是否含多机角色以放行分布式通信端口。 |

---

## 3. 极限性能与规模设计

### 3.1 现状实测基线与 7 大根本瓶颈

在 Apple M1 Pro（Go 1.26）上执行现有基准 `go test -run=^$ -bench=. -benchmem ./pkg/compiler/... ./internal/controller/...` 测得基线：

| 基准项 | 当前耗时 | 当前内存分配 | 当前分配次数 | 瓶颈定性 |
| --- | --- | --- | --- | --- |
| `RenderFullServiceStack`（单次，不含 `StampSpecHash`） | `10.1 µs` | `23.3 KB` | `174 allocs` | 中等；叠加 `StampSpecHash` 后放大 **3~5×** |
| `RenderLeaderWorkerSet`（单次） | **`56.9 µs`** | **`61.9 KB`** | **`710 allocs`** | **严重**：`DefaultUnstructuredConverter.ToUnstructured` 双重反射 |
| `CacheTransformPods`（10,000 Pods） | `14.95 ms` | `269.6 B/pod`（原 `9.1 KB`） | `12 allocs/pod` | 裁剪率 97% 优秀，但 `PodHealthIndex` 造成二次驻留 |
| `PodHealthIndex.Summary`（10,000 Pods） | `128.1 ns` | `16 B` | `1 alloc` | 每次调用仍遍历 bucket + 分配/排序 `hostNodes` |
| `EqualServiceStatus` | `44.0 ns` | `0 B` | `0 allocs` | 优秀（`InferenceRoute` 未复用，仍用 `DeepEqual` 反射） |

**面向 10,000 → 100,000+ `InferenceDeployment` 规模上限的 7 大根本瓶颈**：

1. **【吞吐毁灭级】心跳注解击穿指纹缓存 + 级联唤醒 `InferenceRoute` 写风暴**
   - 链路：网关更新 `inference.scclabs.dev/last-active-at` → [`computeServiceFingerprint`](../internal/controller/fingerprint.go#L156) 哈希全量 `svc.Annotations` 导致指纹必 Miss → 全量 `Compile()` + 无条件 SSA Apply 所有非结构化子资源 → [`serviceHealthForRoutePredicate`](../internal/controller/inferenceroute_controller.go#L639) 检测到 `Annotations` 变化唤醒全部关联 `InferenceRoute` → 每个 Route 执行 `3 × APIReader.List(ReferenceGrant)` + 无条件 SSA Apply `HTTPRoute`。
   - 量化影响：10,000 活跃部署 × 60s 心跳周期 ≈ **1,500+ QPS 无效 APIServer 写放大**，瞬间打爆默认 `--kube-api-qps=100` 队列。
2. **【APIServer 读放大】稳态热路径在指纹判重前执行 `APIReader` 直接穿透**
   - [`Reconcile()`](../internal/controller/inferencedeployment_controller.go#L185-L240) 在命中 `FingerprintCache` 之前依次执行：`resolveFlavor`（1~3 次直连 `APIReader.Get`）、`validateReferencedSecretLabels`（K 次直连 `APIReader.Get`）、`ModelHub.ResolveModel`（2~4 次直连 `APIReader.Get` 或全空间 `List`）。
   - `InferenceRouteReconciler` 无 `FingerprintCache`，每次后端 Pod 就绪数变化均重复执行 `APIReader.List(ReferenceGrant)` 与 SSA Apply。
3. **【Worker 池饿死】`PrometheusActivityProbe` 在 Reconcile 热路径同步发起 HTTP 请求**
   - [`internal/adapters/activity/prometheus.go:104`](../internal/adapters/activity/prometheus.go#L104) 每次 Reconcile 新建 `http.Client` 并发起同步 `/api/v1/query`（超时 5s）。Prometheus 抖动时，8 个默认 Reconcile Worker 在毫秒内全部阻塞，整个 Operator 陷入假死。
4. **【多核锁竞争 & GC 停顿】全局粗粒度锁 + 100k 链表指针节点**
   - [`FingerprintCache`](../internal/controller/fingerprint.go#L35-L105) 用单把 `sync.Mutex`（因 `container/list.MoveToFront` 读操作也需写锁）维护 100,000 个 `*list.Element` + `*fpEntry` 指针，高并发读写完全串行化且 GC Mark 阶段遍历 200k+ 指针。
   - [`PodHealthIndex`](../internal/controller/pod_index.go#L49) 与 [`NodeHealthIndex`](../internal/controller/node_index.go#L36) 各持一把全局 `sync.RWMutex`；[`metrics.aggMu`](../internal/metrics/metrics.go#L51) 全局互斥且删除 CR 时 `ServicePhase.DeletePartialMatch` 持 Prometheus 全局锁执行 **$O(N)$ 全表扫描**。
5. **【CPU & 堆分配热点】反射 JSON 哈希、LWS 反射转换与 3× 重复规划**
   - [`StampSpecHash`](../pkg/compiler/compile.go#L338) 对每次 `Compile()` 产出的 7~12 个对象逐一执行 `json.NewEncoder(h).Encode(obj)` 反射序列化；
   - [`podTemplateToMap`](../pkg/compiler/topology.go#L1250) 用 `DefaultUnstructuredConverter.ToUnstructured` 对 LWS Leader/Worker 做 2 次深度反射（61.9 KB / 710 allocs per LWS）；
   - 单次 `Reconcile()` 重复调用 `BuildRolePlans()` 3 次、`RevisionHash()` 多次；`OwnsShard()` 每次在堆上分配 `fnv.New32a()` 与 `[]byte`。
6. **【内存基数失控】高基数指标默认开启 + 变更泄漏 + 生产开 Development 日志**
   - `perDeploymentMetrics=true` 默认每部署产出 11 条时间序列（100k 部署 = 110 万条序列，仅指标内存 >1.5 GB）；`engine`/`capacityPolicy` 变更时旧序列永久泄漏；`HardwareFaultIsolations` 将任意错误文本作为 Label；`zap.Options{Development: true}` 关闭日志采样。
7. **【超大规模水平分片断链】**
   - `EnableShardLabelFilter` 缺少 `InferenceRoute` 打标、`InferenceRoute` 跨分片查 `InferenceDeployment` 撞本地分片缓存 `NotFound`、`LeaderElectionID` 用 `POD_NAME` 无法 HA。

---

### 3.2 核心改造方案（降维 · 无锁/批处理 · 零冗余分配）

#### A. 算法复杂度降维与 APIServer 稳态零 I/O

1. **心跳隔离与精确指纹输入（消除 100% 心跳写风暴）**
   - `computeServiceFingerprint` 仅对**命中 `PropagateAnnotationPrefixes` 的注解**参与哈希（严格剔除 `inference.scclabs.dev/last-active-at` 及非透传注解）；
   - `serviceHealthForRoutePredicate` 仅比较与路由相关的 2 个跨命名空间授权注解（`AnnotationAllowCrossNamespace`、`AnnotationAllowedNamespaces`），彻底忽略心跳注解变更；
   - 为 `InferenceRouteReconciler` 引入同款 `FingerprintCache`，仅当路由输入（Generation、后端解析后的 `(port, kind, failoverActive, activeMirrors, duplicateExposures)`、Gateway 配置）变化时才执行 `RenderHTTPRoute` 与 SSA。
2. **全面缓存化与 $O(1)$ 倒排索引（消除热路径 `APIReader` 穿透）**
   - `ClusterInferenceFlavor`、`InstanceType`、`ReferenceGrant` 统一走 Informer Cache（`r.Client`）；
   - 为 `ReferenceGrant` 维护按 `targetNamespace` 分桶的内存索引（由 `ReferenceGrant` Watch 事件增量维护），跨命名空间鉴权从 `3 × APIReader.List`（$O(G)$ 网络 I/O）降维至 **$O(1)$ 纯内存查表**；
   - `Secret` 授权标签校验结果按 `(uid, generation, secretRV)` 记忆化（或通过 Secret 最小元数据 Watch 触发失效），稳态零 `APIReader.Get`。
3. **单次 Reconcile 复用 `ReconcileContext`**
   - 将 `BuildRolePlans()`、`RevisionHash()` 提升至 Reconcile 入口计算一次并透传，消除 3× 重复构建；
   - `InferenceDeploymentDefaulter` 改为直接调用 $O(1)$ `ShardFor(ns, name, totalShards)`，取代 $O(S)$ 遍历循环。

#### B. 并发无锁化与异步批处理

1. **将 `PrometheusActivityProbe` 改造为异步批量聚合器（$O(N)$ HTTP → $O(1)$ 批量查询）**
   ```text
   旧架构: N 个 Deployment Reconcile ──► N 次同步 HTTP /api/v1/query (阻塞 Worker 最长 5s)
   新架构: 1 个后台 Runnable (每 30s) ──► 1 条聚合 PromQL:
           sum by (namespace, service) (increase(<engine_metric>[5m])) > 0
           ──► 原子替换只读快照 map[NamespacedName]time.Time (atomic.Pointer)
           ──► Reconcile Worker 无锁 O(1) 读取 (< 50ns, 0 阻塞)
   ```
   - 同时保留共享长连接 `http.Transport` 单例与熔断器（Prometheus 连续失败时指数退避并输出指标，绝不拖垮控制面）。
2. **64-Shard 无指针 SIEVE 并发缓存取代全局锁 `container/list` (`FingerprintCache`)**
   - 按 `fnv64a(uid) & 63` 分 64 个分片，将锁竞争降低 64×；
   - 哈希值存定长 `[16]byte`（替代 32B hex `string`），使用扁平切片 + `atomic.Bool` visited bit 的 **SIEVE 淘汰算法**：读命中仅需 `RLock` + 原子写 bit（多核完全并行读，零链表指针，GC 零扫描开销）。
3. **Pod/Node 索引瘦身与增量聚合**
   - 删除 `NodeHealthIndex`，直接读取 Informer `transformCachedNode` 缓存；
   - `PodHealthIndex` 改为 64 分片（按 `svcKey` 哈希），在 `Upsert`/`Delete` 路径增量维护 `isolatedCount` / `preemptingCount` / `unschedulableCount` 计数器，`Summary()` 降至真正 **$O(1)$ 零排序分配**（仅在存在故障 Pod 时读取首条诊断信息）。
4. **低基数、$O(1)$ 回收的指标体系**
   - 默认 `perDeploymentMetrics = false`（仅暴露低基数聚合指标 `inference_deployments_by_phase`）；
   - 若用户显式开启明细指标：在 `servicePrevPhase` 中记录旧 `(capacityPolicy, engine)` 元组，变更或删除时精准调用 `DeleteLabelValues(...)`（**$O(1)$ 取代 $O(N)$ `DeletePartialMatch`**），并彻底修复变更泄漏；
   - `HardwareFaultIsolations` 的 `reason` 标签归一化为固定枚举（`NodeNotReady`/`GPUProblem`/`RDMAUnhealthy`/`NodeTaint`/`Other`），消除无限基数风险。

#### C. 内存零冗余分配（Zero-Alloc Hot Path）

1. **消灭 `StampSpecHash` 反射 JSON 编码**：
   - 将 `StampSpecHash` 从 `json.NewEncoder(h).Encode(obj)` 改为基于 `Compile()` 已算好的确定性输入指纹 + 对象角色名派生（`deriveChildSpecHash(planFP, kind, name)`，耗时从 **~15 µs / 数百 allocs** 降至 **< 80 ns / 0 allocs**）；外部漂移场景通过 `forceApply` 标志位跳过 `AnnotationSpecHash` 短路强制对齐（同步修复漂移不自愈 Bug）。
2. **消灭 LWS `podTemplateToMap` 的 710 次反射分配**：
   - 在 `pkg/compiler/lws_types.go` 定义 ~45 行最小 Typed Struct（`minimalLeaderWorkerSet`，仅包含 `TypeMeta`、`ObjectMeta`、`Spec.Replicas`、`Spec.LeaderWorkerTemplate.{Size,RestartPolicy,LeaderTemplate,WorkerTemplate}`）——**依然零外部 Go 依赖**，却可直接原生构造、跳过 `DefaultUnstructuredConverter.ToUnstructured`，单次 LWS 渲染内存分配从 **61.9 KB / 710 allocs** 降至 **< 15 KB / < 120 allocs**（提升 **5×+**）。
3. **热路径零分配微优化**：
   - `OwnsShard` / `ShardFor` 内联 6 行无堆分配 FNV-1a 32-bit 字符串循环（`0 allocs/op`）；
   - `InferenceRouteReconciler` 新增 `equalRouteStatus` 取代 `equality.Semantic.DeepEqual`（`0 allocs/op`）；
   - 状态回写优先使用 `r.Status().Patch(ctx, &obj, client.MergeFrom(orig))`；
   - 水平分片启用 `EnableShardLabelFilter` 时：为 `InferenceRoute` 补齐 `Defaulter` + `failurePolicy: Fail`，跨分片引用后端使用轻量 `APIReader` 单次按需读取 + 短 TTL 缓存或仅对 `InferenceDeployment` 启用分片标签过滤而 `InferenceRoute` 保持轻量化只读索引。

---

### 3.3 可量化的压测目标与验收标准

| 维度 | 压测指标 | 当前基线（实测/推算） | 改造目标（SLO） | 压测方法与环境 |
| --- | --- | --- | --- | --- |
| **编译器微基准** | `Compile()` 全栈（含 SpecHash）耗时 & 分配 | ~40–55 µs / ~450 allocs | **≤ 8 µs / ≤ 120 allocs / ≤ 16 KB** | `go test -bench=BenchmarkCompile -benchmem` |
| **编译器微基准** | `RenderLeaderWorkerSet` 单次耗时 & 分配 | `56.9 µs` / `61.9 KB` / `710 allocs` | **≤ 12 µs / ≤ 16 KB / ≤ 120 allocs** | `go test -bench=BenchmarkRenderLeaderWorkerSet` |
| **并发数据结构** | `FingerprintCache` 32 核并发读吞吐 | 单锁串行（~8M ops/s 退化至 <2M ops/s） | **≥ 60M ops/s，0 allocs/op** | `go test -bench=BenchmarkFingerprintCacheParallel -cpu=1,8,32` |
| **稳态心跳写放大** | 10,000 部署 × 每 60s 心跳的 APIServer 写 QPS | **> 1,500 write QPS**（缓存击穿 + Route 级联） | **0 write QPS（仅必要 Status Patch < 5 QPS）** | KWOK 仿真集群（10k CR + 心跳生成器） |
| **Prometheus 探针** | 10,000 部署开启 `idleStopSeconds` 的 Prom QPS & Reconcile P99 | ~167 QPS 串行阻塞，故障期 P99 > 5,000 ms | **0.033 QPS（1 次/30s 聚合），Reconcile P99 < 10 ms** | Mock Prometheus + 注入 2s 延迟故障演练 |
| **控制面规模上限** | 单分片稳态管理 10,000 `InferenceDeployment` + 30,000 Pods | ~1.2–1.8 GB RSS（含默认明细指标与双份索引） | **≤ 450 MB RSS，GC Pause P99 < 5 ms，CPU < 0.8 core** | KWOK 10k 部署 + `pprof` heap/trace 采样 |
| **超大规模线性扩展** | 8 分片 `StatefulSet` 管理 **100,000 部署 + 200,000 Pods** | 分片过滤下 `InferenceRoute` 失活，指标 OOM | **单分片 ≤ 600 MB RSS，吞吐线性扩展 ≥ 7×，零对象漏管** | 8× Shard StatefulSet + KWOK 100k 压测 |
| **故障自愈端到端 SLA** | 节点 `GPUProblem=True` → 摘除 `serving` 标签 + `InferenceRoute` 切流 | 未量化（受心跳队列阻塞影响） | **P99 < 500 ms**（含 Watch 通知与 Label Patch） | envtest / KWOK 故障注入压测 |
| **冷启动控制面开销** | 1,000 `InferenceDeployment` 并发创建至全量下发 Workload | 受 `QPS=100`、`Workers=8` 限制约 ~60s+ | **在 `QPS=300, Workers=32` 档位下 P99 < 15s** | KWOK 突发创建压测（burst 1,000 CR） |

---

## 4. 安全与健壮性审计清单

### 4.1 权限泄露与安全漏洞清单

| ID | 严重度 | 漏洞名称与精确位置 | 复现 / 利用路径与影响 | 修复方案与回归测试 |
| --- | --- | --- | --- | --- |
| **SEC-01** | **Critical** | **租户 `HostNetwork` 安全策略完全绕过**<br>[`pkg/compiler/security.go:187-203`](../pkg/compiler/security.go#L187-L203)<br>[`pkg/compiler/instancetype.go:346-352`](../pkg/compiler/instancetype.go#L346-L352)<br>[`inferencedeployment_controller.go:185-197`](../internal/controller/inferencedeployment_controller.go#L185-L197) | 1. 管理员开启 `--allow-tenant-host-network=false`（默认安全基线）。<br>2. 租户在 CR 中同时指定任意普通 `flavorRef: {name: "gpu-l20-1x"}`（即使该 Flavor 不含 `HostNetwork`）与 `networkDevice: {count: 1, mode: HostNetwork}`。<br>3. `validateSecurityHostNetwork` 见 `hasFlavor == true` 直接 `return nil`；`ApplyShapeToWorkerResources` 保留用户显式 `nd.Mode = HostNetwork`。<br>4. **结果**：租户 Pod 获得 `hostNetwork: true`，可嗅探宿主机流量、访问 kubelet/云元数据与绕过 CNI NetworkPolicy。 | 1. 调换 Reconcile 顺序：**先**在原始未展开的 `svc` 上执行 `validateServicePolicy`，**后**执行 `resolveFlavor`。<br>2. 删除 `if hasFlavor { return nil }`，无条件禁止用户在 `spec` 中显式设置 `mode=HostNetwork`（集群 Flavor 授予的 `HostNetwork` 仅在校验通过后的内存展开阶段生效）。<br>3. 增加 Webhook + Reconciler 双端攻击回归测试。 |
| **SEC-02** | **Critical** | **Sidecar / InitContainer `SecurityContext` 沙箱逃逸**<br>[`pkg/compiler/topology.go:1750-1775`](../pkg/compiler/topology.go#L1750-L1775) | `hardenAuxiliaryContainer` 仅覆写 `Privileged=false`、`AllowPrivilegeEscalation=false` 与 `Capabilities.Drop=["ALL"]`，未锁定 `SeccompProfile`、`ProcMount`、`RunAsUser`/`RunAsNonRoot`、`SELinuxOptions`。租户传入 `seccompProfile.type: Unconfined`、`procMount: Unmasked`、`runAsUser: 0` 即可覆盖 Pod 级 `RuntimeDefault` seccomp 并以 root 解除 `/proc` 掩码。 | 在 `hardenAuxiliaryContainer` 及校验阶段强制覆盖：`SeccompProfile=RuntimeDefault`、`ProcMount=Default`、`SELinuxOptions=nil`；禁止 `RunAsUser=0`（除非显式策略放行）并在校验期直接拒绝越权字段。 |
| **SEC-03** | **Critical** | **`watchNamespaces` 最小权限 RBAC 未实现（全集群权限泄露）**<br>[`charts/inference/templates/rbac.yaml:1-155`](../charts/inference/templates/rbac.yaml) | 管理员配置 `watchNamespaces: ["tenant-a"]` 预期限制操作范围，但 Chart 仍创建集群级 `ClusterRole`（含全集群 `pods: patch/delete`、`deployments: *`、`roles/rolebindings: *`、`secrets: get`）。一旦控制器被攻陷，攻击者可删除/篡改 `kube-system` 等任意命名空间工作负载。 | `watchNamespaces` 非空时：命名空间级资源改为循环渲染 per-namespace `Role` + `RoleBinding`；集群 `ClusterRole` 仅保留只读 `clusterinferenceflavors` 及（可选）`nodes`。在 `hack/check-consistency.sh` 增加模板断言。 |
| **SEC-04** | **High** | **`CSI.NodePublishSecretRef` 绕过 `RequireSecretMountLabel`**<br>[`pkg/compiler/security.go:298-335`](../pkg/compiler/security.go#L298-L335) | 开启 `--require-secret-mount-label=true` 时，`SecretNamesReferencedByService` 未收集 `spec.volumes[].csi.nodePublishSecretRef.name`，租户可借 CSI 卷挂载同命名空间任意未打 `allow-mount=true` 标签的敏感 Secret（如数据库/集群凭证）。 | 将 `vol.CSI.NodePublishSecretRef.Name` 纳入 `SecretNamesReferencedByService`（并按需评估 `imagePullSecrets` 策略）。 |
| **SEC-05** | **High** | **PromQL 自定义查询命名空间隔离可多路径绕过**<br>[`pkg/compiler/security.go:34,274-295`](../pkg/compiler/security.go#L274-L295) | 正则 `\bnamespace\s*(=~|=)\s*"([^"]+)"` 仅检查双引号 `=`/`=~`，租户可通过：① 省略 `namespace` matcher；② 使用 `namespace!="my-ns"` / `namespace!~"..."`；③ 使用单引号 `'kube-system'` 或反引号 `` `kube-system` ``；④ 使用 `exported_namespace` 等方式读取跨租户指标或触发 ReDoS/高开销 PromQL 打爆 Prometheus。 | 1. 生产环境默认建议 `--allow-custom-metric-queries=false`。<br>2. 若开启，改为**基于 PromQL 词法/语法级校验**（或强制仅允许模板参数化，要求所有向量选择器显式包含 `namespace="<svc.Namespace>"` 且禁止 `!=`/`!~`/单引号/反引号绕过）。 |
| **SEC-06** | **High** | **SSRF 防护盲区 + 镜像白名单前缀绕过 + 镜像字段覆盖遗漏**<br>[`pkg/compiler/security.go:96-119,229-269`](../pkg/compiler/security.go#L96-L119) | ① `allowCustomPrometheusAddress` 默认 `true` 且 `AllowedPrometheusHosts` 默认空，`ValidateHTTPURLNoSSRF` 未拦截阿里云元数据 `100.100.100.200`（CGNAT）、AWS IPv6 元数据 `fd00:ec2::254`、IPv6 ULA 及 DNS Rebinding；② `matchesAnyPrefix` 用纯 `strings.HasPrefix`，前缀 `"ghcr.io/org"` 可被 `"ghcr.io/org-evil/x"` 绕过；③ 未对 `engine.image`、`disaggregatedRouter.image`、`modelSource.ociImage` 实施白名单。 | ① 生产默认 `allowCustomPrometheusAddress=false`；完善 SSRF 封禁列表（含 `100.64.0.0/10`、`fc00::/7`、`fd00:ec2::254`）并在 `PrometheusActivityProbe` 的自定义 `DialContext` 中对解析后的真实 IP 二次校验防 DNS Rebinding；② 镜像前缀校验强制路径边界（`/` 或完整仓库名匹配）；③ 新增 `AllowedEngineImagePrefixes` 覆盖主引擎/Router/OCI 模型镜像。 |
| **SEC-07** | **High** | **`NetworkPolicy` 开启即阻断 Dedicated EPP 9002 端口**<br>[`pkg/compiler/networkpolicy.go:47-63,158`](../pkg/compiler/networkpolicy.go#L47-L63) | `NetworkPolicy` 选择 `inference.scclabs.dev/deployment=<name>`（包含 EPP Pod），但入站规则仅放行 `servingPort`（8000）与 `extraPorts`，未放行 EPP 的 `9002`（gRPC）与 `9090`（metrics），导致启用 `NetworkPolicy` 后所有经由 Gateway → EPP 的流量全部超时中断。 | 将 Worker `NetworkPolicy` 的 `PodSelector` 限定为引擎/Router 角色（排除 `role=epp`），并为 Dedicated EPP 放行来自网关命名空间的 `9002` 端口；同时对多机 P/D LWS 补充放行 `6379`/`20000`。 |
| **SEC-08** | **High** | **`InferenceRoute` 跨命名空间 `ReferenceGrant` 资源类型混淆越权**<br>[`inferenceroute_controller.go:385-406`](../internal/controller/inferenceroute_controller.go#L385-L406) | 校验对 `InferenceDeployment`、`Service`、`InferencePool` 三种 `ReferenceGrant` 做逻辑 OR 判断，未绑定该后端实际使用的 `BackendKind`。目标空间仅授权 `HTTPRoute -> Service` 时，攻击者仍可通过 `InferenceRoute` 越权引用目标空间的 `InferencePool`（或反向）。 | 按后端实际生效的 `BackendKind` 精确匹配对应目标 `Group/Kind` 的 `ReferenceGrant`（允许 `InferenceRoute -> InferenceDeployment` 或 `HTTPRoute -> <实际Kind>`）。 |
| **SEC-09** | **Medium** | **Workspace `InstanceType` 默认降级为 `HostNetwork`**<br>[`pkg/compiler/instancetype.go:196-198`](../pkg/compiler/instancetype.go#L196-L198) | `spec.rdma.mode` 为空时返回 `RDMAModeHostNetwork`，静默提升宿主机网络权限。 | 空值统一回退至安全默认 `RDMAModeIB`。 |
| **SEC-10** | **Medium** | **容器挂载路径黑名单不完备与卷名碰撞**<br>[`pkg/compiler/topology.go:686-722,765-785`](../pkg/compiler/topology.go#L765-L785) | 仅阻止 `/etc` 精确路径，未阻止 `/etc/ld.so.preload`、`/etc/ssl`、`/dev/shm`、`/var/run/model-credentials`、`/.kube` 等子路径覆盖；未检查 `volumes[].name` 重名及与内置卷 `dshm`/`model-weights`/`model-credentials` 冲突。 | 扩展路径前缀黑名单（含 `/etc/`、`/dev/`、`/bin`、`/usr`、`/lib` 及保留路径冲突检测），强制校验卷名唯一性且不得占用保留名。 |
| **SEC-11** | **Medium** | **Webhook Server 未关闭 HTTP/2 + Kustomize 漏注 Mutating CA + ServiceMonitor 关闭 TLS 校验**<br>[`cmd/main.go:222`](../cmd/main.go#L222)、[`webhookcainjection_patch.yaml`](../config/default/webhookcainjection_patch.yaml)、[`servicemonitor.yaml:35`](../charts/inference/templates/servicemonitor.yaml#L35) | `!enableHTTP2` 仅传给了 `metricsOpts` 未传给 `WebhookServer`（暴露 CVE-2023-44487 HTTP/2 Rapid Reset）；Kustomize 部署下 `MutatingWebhook` 缺 CA 证书；`ServiceMonitor` 写死 `insecureSkipVerify: true`。 | 在 `ctrl.Options.WebhookServer` 注入相同 `tlsOpts`；Kustomize 补全 Mutating CA 注入；`ServiceMonitor` 支持配置 CA / `serverName` 替代 `insecureSkipVerify`。 |
| **SEC-12** | **Medium** | **Dedicated EPP 与 `model-fetcher` 无资源限额/探针 + 集群级 RBAC 写面**<br>[`pkg/compiler/llmd.go:326`](../pkg/compiler/llmd.go#L326)、[`topology.go:1906`](../pkg/compiler/topology.go#L1906) | Dedicated EPP 与 `model-fetcher` 无 `resources.requests/limits`（落入 `BestEffort` QoS，在开启 `ResourceQuota` 集群中创建失败，且有节点内存耗尽风险），Dedicated EPP 缺少探针；同时 `Dedicated` 模式要求控制器具备集群级 `roles`/`rolebindings`/`serviceaccounts` 全量写权限。 | 为 Dedicated EPP 与 `model-fetcher` 注入合理默认 `requests/limits` 与探针（支持通过全局选项覆盖）；配合 SEC-03 收缩 RBAC 至命名空间级。 |
| **SEC-13** | **Low** | **PDB `parseIntOrPercent` 整数溢出**<br>[`pkg/compiler/pdb.go:142`](../pkg/compiler/pdb.go#L142) | `strconv.Atoi` 结果直接 `int32(n)` 强转未检查 `n <= math.MaxInt32`，输入 `"2147483648"` 溢出成负数。 | 使用 `strconv.ParseInt(s, 10, 32)` 并校验范围 `[0, math.MaxInt32]`。 |

---

### 4.2 并发竞态与分布式一致性清单

| ID | 严重度 | 竞态 / 一致性问题与位置 | 触发条件与后果 | 根治方案 |
| --- | --- | --- | --- | --- |
| **RACE-01** | **High** | **`LeaderElectionID` 绑定 `POD_NAME` 导致分片脑裂或互锁**<br>[`cmd/main.go:241-246`](../cmd/main.go#L241-L246) | 同分片部署 2 个 HA 副本时 `POD_NAME` 不同，各自持有不同 Lease 并发双写（脑裂）；非 StatefulSet 无 `POD_NAME` 部署多分片时共用 `inference.scclabs.dev-shard`，其余分片永久阻塞。 | Lease ID 改为按分片编号确定性生成：`inference.scclabs.dev-shard-<resolvedShardID>`。 |
| **RACE-02** | **High** | **子资源外部漂移无法自愈的假闭环**<br>[`helpers.go:105-115,138`](../internal/controller/helpers.go#L105-L115) | 外部手工修改 `Deployment`/`Service`/`NetworkPolicy`/`PDB` 的 `spec` 但未修改 `AnnotationSpecHash` 时：`invalidateFingerprintOnDrift` 虽清空了指纹缓存并触发重算，但 `applyOwnedTyped` 读到旧注解哈希仍相等即 `return nil`，漂移永久不修复。 | `invalidateFingerprintOnDrift` 记录需强制对齐的 `(ownerUID, childGVK, childName)` 脏集（或置 `forceReapply` 标记），命中脏集时跳过 `AnnotationSpecHash` 短路执行 SSA。 |
| **RACE-03** | **High** | **KEDA 与 Controller 争抢 `Deployment`/`LWS` 副本数**<br>[`topology.go:1141`](../pkg/compiler/topology.go#L1141)、[`helpers.go:88`](../internal/controller/helpers.go#L88) | 启用 KEDA 后发生任意指纹失效（重启、更新注解、Flavor RV 变更），Controller 用 `ForceOwnership` SSA 覆盖 `spec.replicas = minReplicas`，瞬间杀掉 KEDA 扩容的活跃 GPU 副本。 | 当目标角色启用 KEDA 且非 `Stopped` 且对象已存在时，SSA 载荷省略 `spec.replicas` 字段（`Replicas = nil`），彻底让渡副本控制权给 KEDA。 |
| **RACE-04** | **High** | **`PodHealthIndex` / `NodeHealthIndex` Cache 未同步即 `MarkInitialized()`**<br>[`inferencedeployment_controller.go:1475,1500`](../internal/controller/inferencedeployment_controller.go#L1475) | `SetupWithManager` 在 Informer 完成初始 `ListAndWatch` 同步前就调用 `MarkInitialized()`。在多 Pod 集群启动过渡期若索引尚未灌满，早期 Reconcile 会把 `IsInitialized()==true` 当作权威空集而跳过 `listServicePods` 回退，造成漏检故障节点与错误状态抖动。 | 通过 `mgr.GetCache().WaitForCacheSync(ctx)` 或 `controller.Runnable` 在 Cache Sync 完成后再原子置位 `initialized`（`atomic.Bool`），此前统一走 Cache `List`。 |
| **RACE-05** | **Medium** | **内存原地突变 `svc.Spec` + `Status().Update` 高并发冲突**<br>[`inferencedeployment_controller.go:185,214,326`](../internal/controller/inferencedeployment_controller.go#L185) | `resolveFlavor` 与 `autoStopped` 原地修改 `svc.Spec`（违背只读安全防线，在无 subresource 环境下极易写脏 Spec）；`Status().Update` 为全量乐观锁 PUT，在 Pod 频繁事件下易产生 409 Conflict 放大。 | 编译输入基于只读视图/独立 `RolePlan` 而非改写 `svc.Spec`；状态更新改用 `r.Status().Patch(ctx, &svc, client.MergeFrom(origObj))`。 |
| **RACE-06** | **Medium** | **`MutatingWebhook` `failurePolicy: Ignore` 在分片过滤下漏标致孤儿**<br>[`charts/inference/templates/webhook.yaml:95`](../charts/inference/templates/webhook.yaml#L95) | 启用 `enableShardLabelFilter: true` 后若滚动更新瞬间 MutatingWebhook 不可达，`failurePolicy: Ignore` 放行无 `inference.scclabs.dev/shard` 标签的对象，该对象从此对所有分片不可见。 | 当 `sharding.enableShardLabelFilter=true` 时，Helm 模板强制将 MutatingWebhook `failurePolicy` 切换为 `Fail`（并强制 `replicas >= 2` + `PDB`）。 |
| **RACE-07** | **Medium** | **已拥有非结构化子资源缺少 Watch 导致删除后永不重建**<br>[`inferencedeployment_controller.go:1478`](../internal/controller/inferencedeployment_controller.go#L1478)、[`inferenceroute_controller.go:658`](../internal/controller/inferenceroute_controller.go#L658) | `InferenceDeployment` 未 Watch 自己拥有的 `InferencePool`、`HTTPRoute`、`ScaledObject`、`ServiceAccount`、`Role`、`RoleBinding`；`InferenceRoute` 未 Watch `HTTPRoute`、`InferenceModelRewrite`。外部误删后直到主 CR 更新前永远不会自愈。 | 对已安装的核心附属 CRD（尤其是 `HTTPRoute`、`InferencePool`、`ScaledObject`）挂载带 `Owns` + `GenerationChanged/Delete` Predicate + 失效指纹钩子的轻量 Watch。 |

---

### 4.3 异常处理与边界条件盲区清单

| ID | 严重度 | 盲区描述与位置 | 失效场景 | 修正方案 |
| --- | --- | --- | --- | --- |
| **ERR-01** | **High** | **Disaggregated 就绪判定按副本总和而非按角色**<br>[`inferencedeployment_controller.go:1326`](../internal/controller/inferencedeployment_controller.go#L1326) | `Prefill` 扩容/Surge 到 4 副本而 `Decode` 为 0 副本时，总和 `4 >= 4` 误判 `Ready`。 | 要求 `roles` 中**每一个** `DesiredReplicas > 0` 的角色均满足 `ReadyReplicas >= DesiredReplicas` 方可置 `Ready`。 |
| **ERR-02** | **High** | **`isCRDNotInstalled` 吞掉真实 `NotFound` 错误**<br>[`internal/controller/helpers.go:213`](../internal/controller/helpers.go#L213) | 命名空间被删除或 API 异常返回 `404 NotFound` 时被误判为“CRD 未安装”，静默吞错继续执行后续逻辑。 | 对标 `inferencePoolApplyResult`，**仅**将 `meta.IsNoMatchError(err)` 判定为 CRD 未安装；`Delete` 场景单独显式忽略对象 `NotFound`。 |
| **ERR-03** | **High** | **异构 P/D 角色级 `FlavorRef` 的 `NodeSelector` 被顶层 Flavor 覆盖**<br>[`pkg/compiler/topology.go:1953`](../pkg/compiler/topology.go#L1953) | 顶层 `spec.flavorRef` 设为 `H20`，`decodePool.flavorRef` 设为 `L20`，最终 Decode Pod 的 `NodeSelector` 仍被 `H20` 覆盖，调度到错误机型或永久 Pending。 | `RolePlan` 显式携带该角色最终生效的 `NodeSelector` 与 `Tolerations`（优先级：`用户显式 Scheduling > 角色 Flavor > 顶层 Flavor`）。 |
| **ERR-04** | **High** | **`TTLSecondsAfterReady` 跨 `ScaledToZero` 唤醒后瞬间强制关停**<br>[`inferencedeployment_controller.go:1330`](../internal/controller/inferencedeployment_controller.go#L1330) | 服务缩零休眠 2 小时后有新流量唤醒，但 `status.readySince` 仍保留 2 小时前时间戳，瞬间触发 `AutoStoppedByTTL` 被打成 `Stopped`。 | 在进入 `ScaledToZero` 时重置 `ReadySince = nil`（并在文档清晰界定 `ttlSecondsAfterReady` 的连续运行语义 vs 绝对寿命语义）。 |
| **ERR-05** | **Medium** | **`InferenceRoute` 全部后端 `NotFound` 时仍报 `Phase=Ready`**<br>[`inferenceroute_controller.go:220,334`](../internal/controller/inferenceroute_controller.go#L220) | 用户拼错所有 `backends[].deploymentRef.name`，`observedPrimary == 0`，Controller 仍生成指向不存在池的 `HTTPRoute` 并报告 `Ready`。 | 当存在有效权重后端缺失时上报 `BackendsMissing` Condition；当所有主/备后端全部不存在时将 `InferenceRoute` 置为 `Degraded (Reason=NoAvailableBackends)`。 |
| **ERR-06** | **Medium** | **`Preempting` 阶段每次 Reconcile 重复记录 Warning Event**<br>[`inferencedeployment_controller.go:1309`](../internal/controller/inferencedeployment_controller.go#L1309) | 节点抢占窗口内频繁 Pod/Node 事件触发数十次 Reconcile，在 APIServer 制造大量重复 `SpotPreemptionDetected` Event。 | 仅在 `origStatus.Phase != v1.DeploymentPhasePreempting`（首次进入抢占态）时发射 Event。 |
| **ERR-07** | **Medium** | **Node 健康检测两处边界漏判**<br>[`internal/controller/node_index.go:142,180`](../internal/controller/node_index.go#L142) | ① `nodeHealthPredicate.CreateFunc` 传 `nil, nil`，启动时忽略自定义 `--unhealthy-node-taints`；② `nodeConditionsEqual` 按数组下标逐一比较，Kubelet 变更条件顺序触发虚假唤醒。 | 传入配置好的 `unhealthyNodeTaints`（重启时对已存在坏节点唤醒）；`nodeConditionsEqual` 改为按 Condition `Type` 查表/排序比对。 |
| **ERR-08** | **Medium** | **MultiNode / LWS 引擎参数与探针边界缺陷**<br>[`pkg/compiler/topology.go:825,863,1397`](../pkg/compiler/topology.go#L825) | ① `vllm` MultiNode 忽略用户显式 `spec.engine.args`；② `renderRoleLeaderWorkerSet` 清空了 Worker 模板中**所有容器**（含用户 `sidecars`）的探针；③ `rayLeaderScript` 死循环 `while` 永不超时且使用反引号；④ `ResolveNetworkDevice` 硬编码 `accCount >= 8` 才自动启 RDMA，导致 2×4 卡跨机未启 RDMA。 | ① MultiNode 允许显式 `args` 覆盖基础参数；② 仅清除 `name == "engine"` 容器的探针；③ Ray 等待脚本改用 `$(...)`（生成态内部脚本）并增加可观测日志输出；④ MultiNode 默认启用 RDMA 条件改为 `accCount > 0` 或仅依赖显式 `networkDevice`。 |
| **ERR-09** | **Medium** | **输入校验盲区汇总**<br>[`topology.go`](../pkg/compiler/topology.go)、[`gateway.go`](../pkg/compiler/gateway.go)、[`autoscaling.go`](../pkg/compiler/autoscaling.go) | 遗漏校验：`spec.extraPorts` 端口范围 `[1,65535]` 与重名、`sidecars[].targetRoles` 合法枚举、`InferenceRoute.spec.hostnames`、`FallbackDeploymentRef.Name`、`FallbackBackendKind`、`CronSchedules` 跨午夜（`startHourUTC > endHourUTC`）在 KEDA 中的越界行为。 | 补全上述字段校验与 Fuzz 语料，对跨午夜 Cron 拆分为两段 KEDA Cron Trigger 或在校验期明确约束。 |
| **ERR-10** | **Medium** | **`PrometheusActivityProbe` 故障静默无告警且无连接池复用**<br>[`activity/prometheus.go:104`](../internal/adapters/activity/prometheus.go#L104)、[`inferencedeployment_controller.go:365`](../internal/controller/inferencedeployment_controller.go#L365) | 查询失败仅打 `V(1)` debug 日志，运维无法察觉闲置关停失效；且每次请求新建 `http.Client`。 | 结合 §3.2 后台批量聚合器改造，暴露 `inference_activity_probe_errors_total` 指标与连接池复用。 |
| **ERR-11** | **Low** | **`PodGroup` 与 `Workload` 资源账单对 `pd-router` 口径不一致**<br>[`pkg/compiler/resource_bill.go:86-93`](../pkg/compiler/resource_bill.go#L86-L93) | `ServiceResourceBill.DesiredPods` 不计 `pd-router`，但 `DesiredCPU`/`DesiredMemory` 计入了 `pd-router`。 | 显式拆分 `DesiredEnginePods` 与 `DesiredTotalPods`（或在文档与注释清晰界定含控制面轻容器口径）。 |
| **ERR-12** | **Low** | **指标高基数 Label 风险与 Spec 变更时间序列泄漏**<br>[`fault_healing.go:274`](../internal/controller/fault_healing.go#L274)、[`metrics.go:176`](../internal/metrics/metrics.go#L176) | `HardwareFaultIsolations` 直接将动态 `faultReason` 拼进 Label；修改 `capacityPolicy`/`engine` 后旧 `ServicePhase` 序列永不删除。 | 固定枚举化 `reason` Label；在 `ObserveServiceStatus` 检测维度变更时先删旧标签序列。 |

---

## 5. 分阶段实施路线图与验收门禁

本方案拆分为 **4 个独立可验证的里程碑（Phase 0 ~ Phase 3）**，每个阶段合入前必须全绿通过 `make manifests generate fmt vet && make check-consistency && make lint && make test-race && make fuzz && make helm-lint helm-template`：

### Phase 0：高危安全止血与核心正确性修复（最高优先级，建议 1~2 周）
- **安全修复**：SEC-01（`HostNetwork` 校验前置 + 消除 `hasFlavor` 绕过）、SEC-02（Sidecar/InitContainer 强制锁定 `SeccompProfile`/`ProcMount`/非 root）、SEC-03（Helm `watchNamespaces` 命名空间级 `Role` 渲染）、SEC-04（`CSI.NodePublishSecretRef` 纳入校验）、SEC-06（SSRF 补齐 + 镜像前缀边界）、SEC-07（`NetworkPolicy` 排除 EPP 9002 阻断 + 多机 P/D 端口）、SEC-08（`ReferenceGrant` 类型精准匹配）、SEC-11（Webhook 禁 HTTP/2 + Kustomize Mutating CA）。
- **正确性闭环**：RACE-01（`LeaderElectionID` 按 `shardID` 命名）、RACE-02（外部漂移强制 SSA 自愈）、RACE-03（KEDA 启用时省略 `spec.replicas`）、RACE-04（Cache Sync 后再启用 Index）、ERR-01（分角色严格 `Ready`）、ERR-02（`isCRDNotInstalled` 仅认 `NoMatch`）、ERR-03（角色级 Flavor `NodeSelector` 优先级）、ERR-04（缩零重置 `ReadySince`）、全量孤儿资源 Pruning（EPP/KEDA/InferencePool）、MultiNode/Disaggregated KEDA `scaleTargetRef` 修正、修复 `hack/check-consistency.sh` CRD Schema 内容校验。

### Phase 1：外部解耦、架构瘦身与文档一致性收敛（建议 1~2 周）
- **剥离外部耦合**：将 `ParseInstanceType` 迁出 `pkg/compiler`，`InstanceTypeShape` 正名为 `FlavorSpec` 并移除双轨字段与启发式；`internal/controller` 彻底零导入 `modelhub`/`workspace`；引入 `(APIGroup, Kind)` SPI 分发器；废弃伪共享 `Shared EPP ExternalName` 模式与 ModelHub v0.2 遗留路径；清除私有 `model-fetcher` 镜像硬编码与 `ModelHub` 保留字报错。
- **代码简化与重构**：删除 §1.2 全部死代码、遗留包装函数与无用 `now` 参数；收窄 `pkg/compiler` 公开符号至 6 大核心入口；拆分 `topology.go`（2,041 行）与 `inferencedeployment_controller.go`（1,595 行）；统一 `RolePlan` 为唯一计算源；统一修复 §2.3 全部 25 项文档/Chart/代码不一致，归档历史计划文档至 `docs/archive/`。

### Phase 2：极限性能与 100k 规模重构（建议 2 周）
- **消除热路径写放大与读穿透**：指纹剔除 `AnnotationLastActiveAt` 等非透传注解；`InferenceRoute` 接入 `FingerprintCache` 与精确注解 Predicate；`ClusterInferenceFlavor`/`ReferenceGrant` 全走缓存 + $O(1)$ 倒排索引；`PrometheusActivityProbe` 改造为 30s 后台单条批量聚合器。
- **无锁化与零分配**：实现 64-shard SIEVE `FingerprintCache`；移除重复 `NodeHealthIndex` 并分片化增量计数 `PodHealthIndex`；用 `deriveChildSpecHash` 替换反射 JSON `StampSpecHash`；用最小 Typed `LeaderWorkerSet` Struct 替换 `podTemplateToMap` 反射转换；内联零分配 `OwnsShard`、`equalRouteStatus` 与 `Status().Patch`；指标默认低基数且 $O(1)$ 回收；生产默认 JSON + Sampling Zap 日志；补齐 `InferenceRouteDefaulter` 打通 `EnableShardLabelFilter`。
- **验收标准**：通过 §3.3 全部微基准与 KWOK 10k / 100k 压测门禁（含心跳零写放大与故障摘流 P99 < 500ms 验证）。

### Phase 3：高 ROI 核心能力补齐（建议 1~2 周）
- 下沉 CRD 原生 CEL `XValidation` 规则（零 Webhook 开箱强校验）；
- 实现可选 CRD 动态探测与懒加载 Watch（免重启感知后装 LWS/Volcano/Gateway/KEDA）；
- 切换 `PreStop` 为 K8s 原生 `Lifecycle.Sleep`；
- 补齐 `HTTPRoute.status` 透传、多池 `InferenceModelRewrite`、Dedicated EPP/`model-fetcher` 默认资源限额与探针、`AllowedEngineImagePrefixes`、CLI YAML `--config` 收敛与多副本 LWS 按组 Gang 调度对齐。
