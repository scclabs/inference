# infersvc 架构解耦、简化、一致性、万倍级性能规模优化与零缺陷安全实施方案（v2 · 基于 v0.5.0 全仓审计）

> **审计基线**：`v0.5.0`（commit `0541db8`），覆盖 `api/v1alpha1/`、`cmd/main.go`、`pkg/inferpack/`、`internal/controller/`、`internal/rollout/`、`internal/metrics/`、`charts/infersvc/`、`config/`、`hack/`、`.github/workflows/` 及 `docs/`。
>
> **演进说明**：PR `#87`、`#88`、`#92` 已完成第一轮精简（移除 `TokenRateLimitPolicy`、`companions.go`、`segments.go`、`kubeport` 兼容与 CPU HPA 兜底，并引入 Gang 调度、PD Router、硬件自愈、Pod 诊断与 TTL 关停）。本文档替换已过期的旧版规划，针对 **v0.5.0 代码现状中仍残留、未完整接线或新引入的 40+ 项真实问题**，给出可逐条落地的工程实施方案。

---

## 1. 总体目标与工程边界声明

围绕六大核心诉求，确立如下量化目标与架构红线：

1. **最大程度解耦外部项目**：核心控制器与编译器对私有外部平台（`modelhub.scclabs.dev`、`workspace.scclabs.dev`、`trainjob.scclabs.dev`、`scclabs.dev/*` 标签/污点）实现 **零硬编码依赖**；标准 Kubernetes 集群在零私有 CRD、零私有 RBAC 条件下开箱即用。
2. **设计与实现极致简化 + 彻底清理历史包袱**：清理未接线的死代码、历史旧项目命名、空转 CRD 字段/枚举与双套渲染签名，将分散在控制器中的 15 类子资源编排统一收口为声明式编译与差量调谐管线，控制器核心代码精简 **≥ 35%**。
3. **实现、文档、Chart 与接口严格一致**：以代码与 CRD Schema 为单一事实源（Single Source of Truth），修复全部已审计漂移项，升级自动化校验脚本并全部接入 CI 门禁。
4. **性能、资源消耗与支撑规模的“万倍级（10,000×）”系统级优化**：
   > **工程透明与物理边界声明**：在 Kubernetes 分布式控制面中，单次网络 RTT 与 etcd fsync 存在物理下限，任何单一局部微优化都不可能在所有维度无条件实现 10,000× 加速。本文档通过**消除热路径直连 APIServer（读延迟降 $10^4\times$）+ 落地指纹门控与 Typed Diff 消除稳态写放大（稳态写 QPS 降 $10^3\times \sim 10^4\times$）+ EPP 架构瘦身与指标降基数（控制面附带 CPU/内存/时间序列降 $10^3\times \sim 10^4\times$）+ 真全链路水平分片与 Informer 裁剪（规模从单活百级扩展至 $10^5 \sim 10^6$ 级逻辑服务）**的组合架构重构，在关键核心指标上实现可压测、可复现的 **万倍级数量级跃升**。
5. **零安全漏洞与零权限泄露**：修复已审计出的 10 项高/中危安全漏洞（含 `hostNetwork` 提权、SSRF 绕过、任意 Secret/CSI 挂载、Webhook Fail-Open、过宽 ClusterRole、明文无鉴权控制面/指标端点），建立 Webhook + Reconciler 双重强制防线与 CI 安全扫描门禁。
6. **零 Bug 工程保障体系**：逐项修复已审计出的 12 个真实功能/并发/状态机 Bug，补齐 `-race`、原生 Fuzzing、属性测试、大规模压测与升级混沌验证闭环。

---

## 2. 模块一：外部项目解耦方案

### 2.1 当前代码残留耦合精确审计

| 外部项目 / 耦合点 | 精确代码位置 | 当前问题 | 目标处置策略 |
| --- | --- | --- | --- |
| `modelhub.scclabs.dev/v1alpha1` | `internal/controller/inferenceservice_controller.go:884-994`<br>`internal/controller/lorabinding_controller.go:227-260, 323-337`<br>`internal/controller/lorabinding_webhook.go:100-132`<br>`internal/controller/helpers.go:48-49` | ① 直接在控制器主流程内联 `unstructured` 访问私有 Schema；② `DisableModelHubAdapter` **未传递**给 `LoRABindingReconciler` 和 `LoRABindingValidator`，关闭适配器和 RBAC 后全部 `LoRABinding` 因 `403 Forbidden` 失败；③ `LoRABinding` 缺少不依赖 `ModelHub` 的原生存储源 | 抽离至 `internal/ports.ModelSourceResolver` / `AdapterValidator` + 可选 `internal/adapters/modelhub`；`LoRABinding` 新增原生 PVC/URI 源；默认关闭该适配器 |
| `workspace.scclabs.dev/v1alpha1` | `pkg/inferpack/instancetype.go:37-39`<br>`internal/controller/instancetype.go:38-123`<br>`api/v1alpha1/common_types.go:21, 23`<br>`pkg/inferpack/topology.go:1298-1302, 1317` | ① `TenantCacheSalt` 硬编码读取 `workspace.scclabs.dev/name`；② `WorkloadLabels` 硬编码输出 `workspace.scclabs.dev/instance-type`；③ `InstanceType` 解析与主编译器耦合 | 抽离至 `internal/ports.FlavorResolver` + 可选 `internal/adapters/workspace`；租户标签键改为可配置 `--tenant-label-key`（默认回退 Namespace）；标签透传全走 `--propagate-label-prefixes` |
| `trainjob.scclabs.dev` | `internal/controller/security.go:38`<br>`internal/controller/rolloutchannel_controller.go:173-180` | `RolloutChannel` 默认硬编码上游训练框架为 `trainjob.scclabs.dev/TrainTask` | 泛化为通用 `TypedObjectReference`（支持 Kubeflow `PyTorchJob`、`TrainingOperator`、`Job`、RayJob 等），移除私有默认 Group 或改为 Manager 可配置默认值 |
| `kueue.x-k8s.io/*` | `api/v1alpha1/common_types.go:25`<br>`pkg/inferpack/topology.go:1303-1305, 1326` | `propagatedAnnotations` 硬编码仅透传 `kueue.x-k8s.io/`，无法扩展其他调度器/网格注解 | 新增 `--propagate-annotation-prefixes` 配置项，与 `--propagate-label-prefixes` 统一白名单透传 |
| 私有域污点与节点标签 | `pkg/inferpack/topology.go:1443` (`scclabs.dev/spot`)<br>`internal/controller/fault_healing.go:70` (`nodehealth.scclabs.dev/unhealthy`) | 硬编码厂商私有污点键，无法直接兼容 AWS EKS / GKE / AKS / 开源 Node Problem Detector 污点 | 改为 Manager 配置项 `--spot-toleration-keys` 与 `--unhealthy-node-taints`，默认兼容主流云厂商标准键并支持自定义覆盖 |
| Helm Chart 集成开关不一致 | `charts/infersvc/values.yaml:45-57`<br>`charts/infersvc/templates/rbac.yaml:61-99`<br>`charts/infersvc/templates/deployment.yaml:63-64` | ① `integrations.modelhub` / `integrations.workspace` 默认 `true`，独立集群安装会申请私有 CRD 权限；② `integrations.{gang,lws,gateway,keda}` 仅控制 RBAC 模板，**未传给 Manager**，关闭后运行时仍尝试读写对应资源导致 `403` | ① `modelhub`/`workspace` 默认改为 `false`；② 为全部外部集成补齐 `--enable-{gang,lws,gateway,keda}-integration` 参数并在 Helm `deployment.yaml` 联动，关闭即彻底跳过探测、Watch 与 Apply |

### 2.2 端口与适配器（Ports & Adapters）目标分层

```text
pkg/inferpack/                纯函数编译器：零外部私有平台依赖，仅消费标准结构体与通用选项
internal/ports/               稳定抽象接口：
  ├─ ModelSourceResolver      Resolve(ctx, svc) -> (ModelMountSpec, ReadyState, error)
  ├─ AdapterArtifactResolver  ValidateAdapter(ctx, binding, base) -> error
  └─ FlavorResolver           Resolve(ctx, name) -> (InstanceTypeShape, error)
internal/adapters/
  ├─ builtin/                 DirectPVCResolver、StorageURIResolver、NoopFlavorResolver（默认内置）
  ├─ modelhub/                可选插件（--enable-modelhub-adapter=true 时注册）
  └─ workspace/               可选插件（--enable-workspace-adapter=true 时注册）
internal/controller/          仅依赖 internal/ports 接口，不直接导入/硬编码外部私有 GVK
```

**解耦验收标准**：
- `grep -rn "modelhub\.scclabs\.dev\|workspace\.scclabs\.dev\|trainjob\.scclabs\.dev\|scclabs\.dev/spot\|nodehealth\.scclabs\.dev" pkg/ internal/controller/` 返回空（全部收敛至 `internal/adapters/` 与启动参数默认值）。
- 在仅安装原生 Kubernetes（无 ModelHub、无 Workspace、无 Volcano、无 KEDA、无 LWS、无 Gateway API）的裸集群上，使用默认 `helm install` 零报错启动并成功运行单机 `InferenceService`（`PVC` / `storageUri`）。

---

## 3. 模块二：设计与实现简化及历史遗留清理

### 3.1 历史遗留与死代码精确清理清单

| 编号 | 清理项 | 代码/文档位置 | 问题本质 | 清理方案 |
| --- | --- | --- | --- | --- |
| `CLN-01` | 未接线死代码 `FingerprintCache` | `internal/controller/fingerprint.go:30-102`<br>`cmd/main.go:156`<br>`internal/controller/inferenceservice_controller.go:73, 120` | 初始化并仅在 Delete 时调用 `Invalidate`，`Matches`/`Set`/`computeDesiredFingerprint` 在生产路径从未调用 | 按第 5 节 `P2` 改造为生产级有界指纹门控并正式接线 |
| `CLN-02` | 历史项目名残留 `INFERPILOT_*` 与 `modelDock*` | `pkg/inferpack/topology.go:1225, 1257` (`INFERPILOT_KV_TRANSFER_BACKEND`)<br>`internal/controller/helpers.go:48-49` (`modelDockAPIGroup`) | 遗留自历史名称 InferPilot / ModelDock，与 `INFERSVC_*` 环境变量规范冲突 | 环境变量迁移至 `INFERSVC_KV_TRANSFER_BACKEND`（过渡版本提供配置开关或双注入并标注弃用）；常量迁移至 `internal/adapters/modelhub` |
| `CLN-03` | 冗余字段 `spec.instanceType` | `api/v1alpha1/inferenceservice_types.go:513`<br>`pkg/inferpack/topology.go:1298-1302` | 与 `spec.instanceTypeRef` 共存造成语义歧义，且 `spec.instanceType` 仅写标签不生效资源 | 标注 `+deprecated`，文档明确仅保留 `instanceTypeRef` 或通用标签透传，规划于 `v1beta1` 删除 |
| `CLN-04` | 从未赋值的空转状态枚举 | `api/v1alpha1/inferenceservice_types.go:103` (`ServicePhaseUpdating`)<br>`internal/metrics/metrics.go:36`<br>`api/v1alpha1/lorabinding_types.go:28-32` (`Pending`/`WarmingCache`/`Loading`/`Unloading`) | 枚举声明在 API 中但控制器永不写入；`ServicePhaseUpdating` 还为每个服务多制造 1 条永久为 0 的 Prometheus 时间序列 | `ServicePhaseUpdating` 要么在滚动更新（`Deployment.Status.UpdatedReplicas < DesiredReplicas`）时真实赋值，要么与未用 `LoRAPhase` 统一精简/补齐真实状态机 |
| `CLN-05` | 未消费字段 `ModelRouteSpec.Visibility` | `api/v1alpha1/modelroute_types.go:24-30, 78` | 声明 `Public` / `TenantPrivate` 但渲染与控制器零引用，给用户制造“设置 `TenantPrivate` 即自动隔离”的错误安全预期 | 补齐真实语义（如 `TenantPrivate` 时自动限制绑定租户命名空间 Gateway 或强制拒绝跨命名空间暴露，或明确标注由外部网关消费并通过注解透传到 `HTTPRoute`） |
| `CLN-06` | 过期文档清理 | `docs/development.md:6-7`<br>`docs/recommended-features-plan.md` | 仍写“5 个控制器 / 5 个 CRD / 计费段”，并描述已删除的 `TokenRateLimitPolicy`、`companions.go`、`segments.go`、`RenderHPA` | 修正 `docs/development.md`；将 `docs/recommended-features-plan.md` 归档或删除（其 F1~F13 已全部落地） |

### 3.2 编译器与控制器核心架构简化

1. **统一编译入口 `inferpack.Compile(svc, opts) (*CompiledPlan, error)`**
   - **现状痛点**：`InferenceServiceReconciler` 在 `reconcileGangScheduling`、`reconcileWorkloads`、`reconcileEPPAndAutoscaling`、`reconcileDisaggregatedPoolServices`、`reconcileEPPResources`、`reconcileKEDAAutoscaling`、`reconcileAvailabilityAndNetwork`、`cleanupAutoscalingAndObjectiveOnStop` 等 8 个函数中分别手写 Apply 与手动逐个 Get+IsControlledBy+Delete 清理逻辑（逾 500 行重复代码）。
   - **简化设计**：
     - 在 `pkg/inferpack/compile.go` 中定义纯函数 `Compile(svc *v1.InferenceService, input CompileInput) (*CompiledPlan, error)`，一次返回：
       - `DesiredTyped []client.Object`（`Deployment`、`Service`、`PDB`、`NetworkPolicy`、`SA`/`Role`/`RoleBinding`）
       - `DesiredUnstructured []*unstructured.Unstructured`（`LWS`、`PodGroup`、`InferencePool`、`InferenceObjective`、`ScaledObject`、`HTTPScaledObject`）
       - `PruneCandidates []ObjectKeyWithGVK`（本次编译未包含但历史可能存在的受管对象，如 Canary、PD Router、旧 PodGroup、Stopped 时需清理的 KEDA/Objective）
     - 控制器层仅需一个 **80 行以内的通用 `ReconcilePlan(ctx, owner, plan)`**，统一执行：① 指纹比对跳过；② 差量 Apply；③ 受管孤儿清理；④ CRD 缺失状态收集。
2. **消除双套重复渲染 API**：
   - 将 `RenderDeployments` / `RenderDeploymentsWithOptions`、`RenderLeaderWorkerSet` / `RenderLeaderWorkerSetWithOptions`、`RenderInferencePool` / `RenderInferencePoolWithMode`、`RenderScaledObject` / `RenderScaledObjectWithOptions`、`RenderHTTPRoute` / `RenderHTTPRouteWithFailover` 收敛为单一 `Options` 参数入口，减少 40% 样板包装代码。
3. **补齐 Canary 真实灰度模型**：
   - 当前 `RolloutSpec` 无独立的 `CanarySpec`（镜像/参数覆盖），导致 `<name>-canary` 与主池运行完全相同的镜像和 Revision。简化并补齐为可选 `rollout.canaryEngineOverrides`（支持覆盖 `image`、`args`/`extraArgs`、`modelRef.checkpointSubPath`），让 Canary 成为真正可用的灰度发布机制。

---

## 4. 模块三：实现、文档、Chart 与接口设计一致性保障

### 4.1 审计发现的 9 项漂移清单

| 编号 | 漂移维度 | 具体差异位置 | 修复措施 |
| --- | --- | --- | --- |
| `CON-01` | 文档 vs 代码 CRD 数量 | `docs/development.md:6-7` 写“5 个控制器 / 5 个 CRD Schema / 计费段”，实际为 4 个 | 同步更新 `docs/development.md` |
| `CON-02` | Kustomize vs Helm Manager 参数 | `config/manager/manager.yaml:41-43` 仅传 `--leader-elect` 和探针端口，缺少 12 个新增 CLI 参数 | 对齐 `config/manager/manager.yaml` 关键默认参数并在注释中同步完整清单 |
| `CON-03` | Kustomize vs Helm Webhook 策略 | `internal/controller/lorabinding_webhook.go:34` 与 `config/webhook/manifests.yaml:60` 为 `failurePolicy: Ignore`，而 `charts/infersvc/templates/webhook.yaml:60` 默认 `Fail` | 将 `lorabinding_webhook.go:34` 改为 `failurePolicy=fail` 并 `make manifests` |
| `CON-04` | 可选 CRD 缺失的 Condition 语义冲突 | `InferencePoolReady` 在 CRD 缺失时为 `Status=True`（`inferenceservice_controller.go:833,843`），而 `GangSchedulingReady` 和 `AutoscalingReady` 在 CRD 缺失时均为 `Status=False` | 统一契约：可选 CRD 缺失且用户启用了对应能力时，对应 Condition 统一为 `Status=False, Reason=<Feature>CRDAbsent` |
| `CON-05` | Shared EPP Chart vs GAIE 语义漂移 | `charts/infersvc/templates/shared-epp.yaml:72-73` 固定 `--pool-name=infersvc-shared-epp --pool-namespace=infersvc-system`，无法 watch 租户命名空间内的 `ipool-<svcName>` | 按第 5 节 `P3` 与 `BUG-09` 修正 EPP 共享架构与 Chart 模板及 `docs/deployment.md` 说明 |
| `CON-06` | `hack/check-consistency.sh` 浅校验漏洞 | `hack/check-consistency.sh:6-21` 仅用 `grep -q` 检查 path 与 apiGroup 字符串是否出现，不校验 `resources`、`verbs`、`failurePolicy`、CRD YAML 一致性及文档同步 | 升级为结构化 YAML 对比校验脚本（见 4.2） |
| `CON-07` | CI 门禁遗漏一致性与并发安全检查 | `.github/workflows/ci.yml` 未运行 `make check-consistency`、`-race`、安全扫描与基准回归 | 全部加入 `.github/workflows/ci.yml` 必选 Job |
| `CON-08` | `config/samples/` 覆盖不全 | `config/samples/` 缺少 Canary、KEDA Scale-to-Zero、NetworkPolicy、PDB、StorageURI、SGLang MultiNode 样例 | 补全样例并在 `test/samples/` 中同时验证 OpenAPI Schema + ValidatingWebhook |
| `CON-09` | API 注释与文档手工维护易漂移 | `docs/crd.md` 与 `api/v1alpha1/*_types.go` 手工双写 | 引入 `crd-ref-docs` 自动生成 `docs/api-reference.md` 并纳入 CI diff 门禁 |

### 4.2 单一事实源（SSOT）自动化一致性门禁

升级 `hack/check-consistency.sh`（并在 `Makefile` 与 CI 强制执行）：
1. **CRD 强同步检查**：对比 `config/crd/bases/*.yaml` 拼接结果与 `charts/infersvc/templates/crd.yaml`（去除 Helm 模板包装后 SHA-256 完全一致）。
2. **RBAC 逐规则语义比对**：用 Go 小工具或 `yq` 解析 `config/rbac/role.yaml` 与 `helm template`（全集成开启模式）渲染出的 `ClusterRole`，逐条校验 `(apiGroup, resource, verbs)` 集合完全相等。
3. **Webhook 全字段比对**：校验 `config/webhook/manifests.yaml` 与 `helm template --set webhook.enabled=true` 的每一条 webhook 的 `path`、`apiGroups`、`apiVersions`、`resources`、`operations`、`failurePolicy` 完全一致。
4. **CLI Flags 一致性校验**：解析 `cmd/main.go` 中注册的全部 `flag.*Var`，验证它们在 `charts/infersvc/templates/deployment.yaml`（或 `extraArgs` 白名单）及 `docs/deployment.md` 中均有完整覆盖。
5. **API 参考文档防漂移**：`make docs` 生成 `docs/api-reference.md`，CI 运行 `git diff --exit-code docs/api-reference.md`。

---

## 5. 模块四：万倍级性能、资源消耗与支撑规模优化实施方案

### 5.1 v0.5.0 实测架构瓶颈剖析

对当前 v0.5.0 控制面热路径的逐行审计暴露出 **7 大核心瓶颈**：

| 编号 | 瓶颈定位 | 当前复杂度 / 实测开销 | 10,000 服务规模下后果 |
| --- | --- | --- | --- |
| `PERF-01` | `FingerprintCache` 未接线（`inferenceservice_controller.go:120` 仅 `Invalidate`）+ `helpers.go:78-94` 每次反射 `ToUnstructured` + `SSA` | 每次 Reconcile 执行 8~16 次反射转换 + APIServer 写（~30~80ms/次） | 稳态每秒数千次无意义 APIServer PATCH，直接打爆 etcd 写 IOPS |
| `PERF-02` | 热路径直连 APIServer：<br>① `fault_healing.go:170` `r.reader().Get(Node)`<br>② `lorabinding_controller.go:274-288` 循环 `APIReader.Get(LoRABinding)`（**N+1 风暴**）<br>③ `instancetype.go:50` `r.reader().Get(InstanceType)`<br>④ `inferenceservice_controller.go:901,969` `reader.Get(ModelArtifact)` + `reader.List(ModelCache)` | 单次 Reconcile 触发 2~100+ 次无缓存网络 RTT（5~500ms） | 单基座 100 LoRA 每次绑定触发 100 次直连 GET；10k 服务 Pod 波动触发数万次直连 Node GET |
| `PERF-03` | `inferenceservice_controller.go:268` `r.List(Pods, InNamespace, MatchingLabels)` | 无 Pod FieldIndex，每次按标签线性扫描同命名空间全部受管 Pod：$O(N_{\text{ns\_pods}})$ | 共享大命名空间（5,000 Pod）下单次 Reconcile 扫描复制 5,000 个对象，CPU/GC 飙升 |
| `PERF-04` | `epp.defaultMode` 默认 `Dedicated`（`values.yaml:25`）且 `shared-epp.yaml:72` 单池参数有误 | 每服务 1 个 EPP Deployment/Pod + SA/Role/RB/Service（6 个对象，~150m CPU / 150MiB RAM） | 10,000 服务额外消耗 **1,500 核 CPU、1.5 TiB 内存、60,000 etcd 对象** |
| `PERF-05` | 分片隔离缺失（`inferenceservice_controller.go:1104-1130`, `cmd/main.go:166-195`） | `Owns`/`Watches` 未校验 `OwnsShard`，另 3 个控制器无分片，且每片 Informer 仍全量缓存 100% 集群对象 | 多片部署发生写风暴脑裂，且内存随分片数线性浪费而非均摊 |
| `PERF-06` | 高基数 Prometheus 指标（`internal/metrics/metrics.go:140-149`） | 每 `InferenceService` 输出 8 个 `phase` Gauge + 3 个副本/LoRA Gauge = **11 条时间序列** | 100,000 服务产生 **110 万条时间序列**，导致 `/metrics` 抓取超时与 Prometheus OOM |
| `PERF-07` | `HTTPCoordinator` 连接池缺失与无界并发（`internal/rollout/coordinator.go:72-82, 152-165`） | 每次调用新建 `&http.Client{}` 且按 Pod 数无界起 goroutine | 500 副本 RL 池同步瞬间建 500 条无复用 TCP 连接，造成端口耗尽与尾延迟飙升 |

### 5.2 “万倍级”量化优化矩阵

| 核心维度 | v0.5.0 基线 | 目标态（优化后） | 数量级跃升 | 关键技术组合 |
| --- | --- | --- | --- | --- |
| **热路径数据读取延迟** | `5ms ~ 500ms`（直连 APIServer Get/List + N+1） | **`< 500ns`**（内存索引 / 原子投影读取） | **`10,000× ~ 1,000,000×`** | `P1` 全缓存 + Pod/Node/ModelCache 内存增量投影 + 消除 LoRA N+1 |
| **稳态 APIServer 写放大与吞吐** | 8~16 次 `SSA` / Reconcile（~50ms） | **0 次写 / 稳态 Reconcile**（`< 50µs`） | **`1,000× ~ 10,000×`**（写 QPS 降 99.99%） | `P2` 指纹门控 + 本地缓存 SpecHash Diff + 零反射 Typed Apply |
| **每服务附带控制面资源（CPU/RAM/对象）** | ~150m CPU / 150MiB RAM / 6 个 EPP 对象 / 11 条指标 | **~0.015m CPU / 15KiB RAM / 0~1 对象 / 聚合指标** | **`1,000× ~ 10,000×`** | `P3` EPP 轻量化/真多池共享 + 按需子对象 + 聚合低基数指标 |
| **单集群最大支撑规模** | 单活稳态 ~500~1,000 服务（受限单片内存、EPP 膨胀与写放大） | **100,000+ ~ 1,000,000 逻辑推理服务**（按分片线性扩展） | **`100× ~ 10,000×`**（较朴素单机无分片架构） | `P4` 全链路真分片 + 分片级 Informer 过滤 + StatefulSet 动态均衡 |

### 5.3 五大核心工程落地方案

#### P1. 全缓存零直连 + 内存 O(1) 增量索引（读延迟降 10,000×+）
1. **建立内存增量投影表 `PodHealthIndex`（`internal/controller/pod_index.go`）**：
   - 在 Pod Informer 的 `Add/Update/Delete` 回调中，按 `namespace/service` 维护紧凑的内存聚合结构：`{readyCount, isolatedCount, preempting, failureCategory, failureMessage, hostNodes map[string]int}`（每个服务 < 200 字节）。
   - `reconcilePodHealthAndFaults` 从 $O(N_{\text{ns\_pods}})$ 缓存扫描直接变为 **$O(1)$ 内存指针读取**（零拷贝、零分配、耗时 < 300ns）。
   - 同时为 `Pod` 注册 `FieldIndexer`（键 `infer.scclabs.dev/service`），仅在确实需要 Patch/Evict 故障 Pod 时按索引精确拉取该服务的少量 Pod。
2. **建立精简 `NodeHealthIndex` 与轻量 Node Watch（`internal/controller/node_index.go`）**：
   - 仅当开启硬件故障自愈或 Spot 抢占感知时启用 Node Informer，并通过 `Transform` 丢弃 `Node.Status.Images`、`Allocatable`、`Addresses`、`ManagedFields` 等全部大字段，**每节点仅保留 `Name`、`Spec.Unschedulable`、故障相关的 `Taints` 和 `Conditions`**（单节点内存 < 500 字节，10,000 节点仅占 ~5MiB！）。
   - 彻底删除 `fault_healing.go:170` 的直连 `r.reader().Get(Node)`，改为 $O(1)$ 查表；同时当 Node 健康状态翻转时，通过 `hostNodes` 反向索引精准唤醒受影响的 `InferenceService`（同步修复 `BUG-07`）。
3. **彻底消除 `LoRABinding` N+1 直连读取**：
   - 删除 `lorabinding_controller.go:274-288` 中循环调用 `r.APIReader.Get()` 的逻辑。
   - 在按 `baseKey` 加锁的 `LoRABindingReconciler` 内维护每个基座的内存状态快照缓存（`baseBindingState`），写入 `Status` 后同步更新本地状态表并结合 `ResourceVersion` 校验，完全走 Informer + `loRABindingBaseIndex`（$O(k)$ 内存查询，0 次 APIServer GET）。
4. **`ModelCache` / `InstanceType` 走缓存索引**：
   - 当对应适配器开启时，为 `ModelCache` 建立 `spec.artifactRef.name` `FieldIndexer` 并应用 `stripCacheMetadata` 裁剪，消除 `resolveModelMount` 中全命名空间 `APIReader.List(ModelCache)`。

#### P2. 落地有界 Fingerprint Gate + 零反射 Typed Diff（稳态写 QPS 降 99.99%）
1. **升级并正式接线 `FingerprintCache`**：
   - 将 `FingerprintCache` 改为有界分片 LRU（防止极端异常场景内存增长），哈希算法改用零分配 `xxhash64` / `fnv128a`，将**全部影响渲染结果的输入**纳入指纹：
     - `svc.Generation` + 透传标签/注解哈希
     - 解析后的 `InstanceType` ResourceVersion（或内容哈希）
     - 解析后的 `ModelMount`（`PVCName`, `SubPath`, `CheckpointSubPath`, `ActiveDigest`）
     - 有效 `EPPMode` + `SharedEPPServiceRef` + `GangProvider` + `AutoStopped` 标志 + 有效 `Cron` 上下限
   - **Drift 自愈机制**：任何 `Owns` 对象（`Deployment`、`Service`、`LWS`、`PDB`、`NetworkPolicy`）收到外部修改或删除事件时，Predicate 立即调用 `r.Fingerprints.Invalidate(ownerUID)`，保证外部漂移 **100% 立即修复**，同时稳态 Pod/Status 事件 **100% 命中指纹零写跳过**。
2. **淘汰热路径 `ToUnstructured` 反射**：
   - 对所有编译出的 Typed 对象（`Deployment`、`Service`、`PDB`、`NetworkPolicy`、`ConfigMap`），在 `metadata.annotations["infer.scclabs.dev/spec-hash"]` 写入 64-bit 确定性 Spec 哈希。
   - Apply 前先从本地 Informer 缓存读取现存对象：若 `OwnerReference` 正确且 `spec-hash` 一致，直接跳过写入（无需反射、无需序列化、无需网络请求）；仅在新增或 Spec 变化时使用强类型 `client.Apply`（Go `applyconfigurations`）或最小化 `StrategicMergePatch`，将每次写操作的堆分配减少 **80%+**。

#### P3. 控制面附带资源瘦身 1,000×~10,000×（EPP 架构修正 + 低基数指标）
1. **修正并重新分层 EPP 部署模式**：
   - **审计真相**：上游 GAIE EPP v1.5 通过 `--pool-name` 启动时是单池模型，当前 `charts/infersvc/templates/shared-epp.yaml:72-73` 固定 `--pool-name=infersvc-shared-epp` 与每服务创建的 `ipool-<svcName>` 不匹配。
   - **三模式清晰定型**：
     - **`Disabled`（极致密度/大规模默认可选模式）**：直接复用标准 Kubernetes `Service` + Gateway API `HTTPRoute`（`backendKind: Service`），**每服务 0 个 EPP Pod、0 个 EPP SA/Role/RoleBinding/Service**，每服务控制面附带资源降至 **0**。
     - **`Shared`（多租户智能路由模式）**：明确两种合规实现路径——① **多池共享模式**：按上游 GAIE 多池 EPP 规范（或命名空间级单 `InferencePool` + 按 `InferenceObjective` / 模型路由区分，避免创建 10,000 个独立 `InferencePool`）；② 若上游当前版本仅支持单池 EPP，Chart 明确标注 `Shared` 适用于“多模型共享同一 `InferencePool`（如 `SharedMultiLoRA` / 统一模型池）”场景，移除误导性的跨命名空间 `ExternalName` 假共享，防止生产故障。
     - **`Dedicated`（强隔离大池模式）**：仅面向高并发大规格推理池按需开启（自动附带独立 EPP Deployment + RBAC + NetworkPolicy）。
2. **Prometheus 指标降基数（时间序列数降 10,000×）**：
   - 将默认开启的 per-service 指标改为 **命名空间/模式级聚合指标**（`infersvc_services_total{namespace,pool_mode,engine,phase}`、`infersvc_replicas_total{namespace,type=ready|desired}`），通过内存增量计数器维护（删除服务时自动扣减，零泄露）。
   - 单服务明细指标（`infersvc_service_ready_replicas{namespace,name}` 等）改为通过 `--enable-per-service-metrics=false` 按需开启，防止 10 万服务打爆 Prometheus。

#### P4. 真全链路水平分片 + 分片级 Informer 过滤（规模推向 100,000+ ~ 1,000,000）
1. **全链路三重分片门控（修复 `BUG-02`）**：
   - **一致性分片键设计**：
     - `InferenceService`：`key = namespace + "/" + name`
     - `LoRABinding`：**按 `targetBaseServiceRef`（`targetNS + "/" + targetName`）分片**，确保同一个基座及其全部 `LoRABinding` 落在同一分片，彻底消除跨片锁竞争与重复 ConfigMap 写入！
     - `ModelRoute` & `RolloutChannel`：按 `namespace + "/" + name` 分片。
   - **三重门控**：① `For(...)` Predicate 过滤；② 所有 `Owns(...)` / `Watches(...)` 的 `MapFunc` 返回前过滤 `OwnsShard(...)`；③ 每个 `Reconcile()` 入口首行二次防御性检查 `if !OwnsShard(...) { return ctrl.Result{}, nil }`。
2. **消除多片 Informer 全量内存冗余**：
   - Helm Chart 在 `sharding.totalShards > 1` 时自动切换为 **`StatefulSet`**（`replicas: totalShards`），Manager 自动从 `POD_NAME` 后缀提取 `SHARD_ID`（无需运维手动维护 N 套 Deployment），支持结合 `Lease` 的分片健康探测与自动 Leader 备份（每片 2 副本 Active-Standby）。
   - 支持 **Namespace / Label 级分片缓存隔离**（如按 `infer.scclabs.dev/shard: "<id>"` 由 MutatingWebhook 在创建时自动打标，各分片 Informer 通过 `cache.ByObject{Label: shardSelector}` 仅 Watch 本分片对象），使单分片内存严格为全集群的 $\frac{1}{S}$，100 个分片即可线性支撑 **500,000 ~ 1,000,000** 级推理服务且单片 RSS < 256MiB！
3. **`HTTPCoordinator` 连接池与有界并发**：
   - 在 `HTTPCoordinator` 初始化时创建并复用单一 `http.Client`（自定义 `http.Transport`：`MaxIdleConnsPerHost: 64`、`IdleConnTimeout: 30s`、`TLSHandshakeTimeout: 5s`、`ResponseHeaderTimeout: 10s`）。
   - `broadcastJSON` 使用有界并发信号量（默认并发上限 `32`，可配置），防止大副本池同步瞬间打爆协程与文件描述符。

#### P5. 性能与规模 CI 基准红线
扩展 `pkg/inferpack/scale_bench_test.go` 与 `internal/controller/scale_bench_test.go`，设定可观测红线：
- `inferpack.Compile()` 单次执行 `< 15µs`，堆分配 `< 16 KiB`（零 `ToUnstructured` 反射）。
- 稳态 `InferenceServiceReconciler.Reconcile()`（命中指纹）：`< 50µs`，**APIServer 写次数 = 0，直连 `APIReader` 调用次数 = 0**。
- `PodHealthIndex` / `NodeHealthIndex` 10,000 对象内存占用 `< 10 MiB`，单次查询 `< 500ns`。
- `LoRABinding` 100 并发绑定同基座：总 `APIReader.Get` 次数 = **0**，无竞态无丢失。

---

## 6. 模块五：零安全漏洞与零权限泄露纵深加固方案

### 6.1 审计发现的 10 项安全漏洞与修复方案

| 编号 | 风险等级 | 漏洞 / 泄露点 | 精确代码位置 | 攻击向量与影响 | 纵深修复方案 |
| --- | --- | --- | --- | --- | --- |
| `SEC-01` | **高危** | 租户可直接提权获取 `hostNetwork: true` | `pkg/inferpack/topology.go:999-1003, 1134-1137` | 任意命名空间用户只需设置 `rdmaHCA: 1`（或 `MultiNode` + `gpus: 8`），因默认 `RDMAModeHostNetwork`，算子直接渲染 `hostNetwork: true`，租户 Pod 可访问宿主机 loopback 服务、窃取元数据并 **完全绕过 `NetworkPolicy`** | ① 将默认 `RDMAMode` 改为更安全的 `RDMAModeIB`（仅注入 `rdma/hca` 扩展资源，不开启 `hostNetwork`）；② 新增 Manager 策略 `--allow-tenant-host-network=false`，默认禁止租户 CR 直接指定 `HostNetwork`（仅允许来自管理员维护的集群级 `InstanceType` 或白名单命名空间）；③ 开启 `NetworkPolicy` 且使用 `HostNetwork` 时在 Webhook 给出明确警告或拒绝 |
| `SEC-02` | **高危** | `PrometheusAddress` SSRF 绕过 + 校验仅在可选 Webhook 生效 + `customMetricQueries` 跨租户泄露 | `pkg/inferpack/topology.go:449-470`<br>`cmd/main.go:206-210`<br>`internal/controller/webhooks.go:126-150`<br>`pkg/inferpack/autoscaling.go:259, 276` | ① 默认 `webhook.enabled=false`，`AllowedPrometheusHosts` 在 Reconciler 中 **完全未执行**；② `ValidatePrometheusAddress` 未拦截内网 ClusterIP（如 `kubernetes.default.svc`、etcd、内部管理面）或 DNS Rebinding；③ `customMetricQueries` 允许租户构造任意 PromQL 探测其他命名空间业务指标 | ① 抽离统一的 `SecurityPolicy` 同时注入 **Webhook + Reconciler** 双重强制执行；② 生产推荐通过 `--allow-custom-prometheus-address=false` 彻底禁止租户填任意 URL（仅使用集群默认 Prometheus 或管理员预定义 `prometheusProfile` 映射），开启时强制要求 `--allowed-prometheus-hosts` 白名单非空；③ `customMetricQueries` 默认需显式开关 `--allow-custom-metric-queries=false`，开启时强制校验查询包含当前 `namespace="<svc.Namespace>"` 且限制最大长度 |
| `SEC-03` | **高危** | `storageUri` 缺失 SSRF 校验 + 任意同命名空间 Secret 窃取 | `pkg/inferpack/topology.go:421-435, 1058-1071, 1190-1198`<br>`cmd/main.go:206-208` | ① `storageUri` 允许 `http://169.254.169.254/...` / `http://127.0.0.1/...`；② `AllowedFetcherImagePrefixes`/`AllowedEPPImagePrefixes` 仅在 Webhook 生效，默认未拦截；③ 租户可通过 `credentialsSecretRef` 或 `volumes[].secretName` 挂载同命名空间任意 Secret（如 Helm release secret、TLS 私钥）并用恶意镜像外泄 | ① `http://`/`https://` 的 `storageUri` 强制复用 SSRF 与 Host 白名单校验；② `AllowedFetcherImagePrefixes`、`AllowedEPPImagePrefixes` 在 Webhook + Reconciler 双端生效；③ 新增 `--require-secret-mount-label`（推荐生产开启），要求被挂载的 Secret 必须带显式授权标签 `infer.scclabs.dev/allow-mount: "true"` |
| `SEC-04` | **高危** | `spec.volumes[].csi` 允许任意 CSI Inline Volume 挂载 | `pkg/inferpack/topology.go:406-411, 1199-1203` | 租户可指定任意 `csi.driver` 和任意 `volumeAttributes`，在装有对象存储/并行文件系统/Secrets Store CSI 的集群中可能跨租户越权挂载底层存储 | 新增 `--allowed-csi-drivers` 管理员白名单（默认空即禁用 Inline CSI），并在 Webhook + Reconciler 双端强制拦截 |
| `SEC-05` | **高危** | `RolloutChannel` 明文 HTTP 控制面无鉴权 & 目标端点校验不足 | `internal/rollout/coordinator.go:67-82, 180-198`<br>`cmd/main.go:138-140`<br>`internal/controller/rolloutchannel_controller.go:240-280` | ① `HTTPCoordinator` 使用明文 `http://` 且 `BearerToken` 从未在 `cmd/main.go` 接线；② `resolveRolloutEndpoints` 未过滤 `AddressType`（可能为 FQDN）且未核验 Endpoint 对应的 Pod 确实属于该受管 `RLRollout` `InferenceService`；③ 未限制 HTTP 响应体读取大小 | ① 校验目标 `Service` 与 `EndpointSlice` 携带 `LabelManagedBy=infersvc`、`LabelService=<target>` 且仅接受 `AddressType: IPv4/IPv6` + `TargetRef.Kind == Pod`；② 为 Manager 增配 `--rollout-tls-ca-file`、`--rollout-client-cert-file`、`--rollout-bearer-token-file`（支持热加载轮转与 HTTPS/mTLS）；③ 禁止回退至未验证的外部域名；④ 响应体读取包裹 `io.LimitReader(..., 64<<10)` |
| `SEC-06` | **中危** | Kustomize 中 `LoRABinding` Webhook 为 `failurePolicy: Ignore` | `internal/controller/lorabinding_webhook.go:34`<br>`config/webhook/manifests.yaml:60` | Kustomize 部署时若 Webhook 短暂不可用，跨命名空间越权或非法 Rank 的 `LoRABinding` 将被放行（Fail-Open） | 将注解改为 `failurePolicy=fail` 并重新生成 `config/webhook/manifests.yaml`，与 Helm Chart 保持一致 |
| `SEC-07` | **中危** | ClusterRole 权限过宽（`roles`/`rolebindings`/`pods`/`nodes`） | `charts/infersvc/templates/rbac.yaml:27, 41-45, 52-57` | ① `epp.defaultMode=Disabled` 时仍授予全集群 `roles`/`rolebindings`/`serviceaccounts` 读写权限（RBAC 提权高敏感权限）；② 不使用硬件自愈时仍持有全集群 `pods` `patch`/`delete` 与 `nodes` 读取权限 | ① `roles`/`rolebindings`/`serviceaccounts` 仅在 `eq .Values.epp.defaultMode "Dedicated"` 时授予；② `pods` `patch`/`delete` 与 `nodes` `get/list/watch` 受 `features.hardwareFaultHealing.enabled` 开关控制；③ 新增 `--watch-namespaces` 模式支持命名空间级 `Role` 最小权限部署 |
| `SEC-08` | **中危** | Metrics 端点与 EPP 指标端点明文无鉴权 | `charts/infersvc/templates/deployment.yaml:44`<br>`charts/infersvc/templates/shared-epp.yaml:77`<br>`pkg/inferpack/llmd.go:396` | 集群内任意 Pod 可读取 Manager 与 EPP 的 `/metrics`，泄露所有租户命名空间、模型名、LoRA 绑定数与请求排队情况 | ① Manager 指标服务启用 `metricsserver.Options{SecureServing: true, FilterProvider: filters.WithAuthenticationAndAuthorization}`（可选开关，生产默认开启）并同步更新 `ServiceMonitor`；② 为 EPP 指标端口增加 `--metrics-endpoint-auth` 开关与配套 `NetworkPolicy` |
| `SEC-09` | **中危** | `spec.engine.command` 漏检 `$(...)` 变量替换 | `pkg/inferpack/topology.go:276-280` | Kubernetes kubelet 会对 `Container.Command` 执行 `$(ENV)` 展开，当前仅对 `args`/`extraArgs` 拦截 `$(`，`command` 漏检 | 在 `validateEngineSpec` 中对 `eng.Command` 同步拦截 `$(` |
| `SEC-10` | **中危** | Manager `Deployment` 使用 `strategy: Recreate` | `charts/infersvc/templates/deployment.yaml:15` | 开启 `webhook.enabled=true`（`failurePolicy: Fail`）时，升级或重启期间会先杀旧 Pod 再建新 Pod，造成全集群 CR 创建/更新中断 | 改为可配置策略：当 `replicas > 1` 或 `webhook.enabled=true` 时自动使用 `RollingUpdate`（`maxUnavailable: 0, maxSurge: 1`）并默认配合 `leaderElection: true` 与可选 Manager `PodDisruptionBudget` |

### 6.2 纵深安全基线与 CI 门禁
- **CI 必选安全扫描**：在 `.github/workflows/ci.yml` 中增加 `govulncheck ./...`、`gosec ./...` 及镜像/Helm Chart `trivy` 扫描，存在 High/Critical CVE 直接阻断合入。
- **Pod Security Standards（PSS）合规**：验证所有控制器 Pod 及（非 `HostNetwork`/非特权 RDMA 的）工作负载 Pod 通过 Kubernetes `restricted` / `baseline` PSS 校验；明确禁止 `privileged`、`hostPID`、`hostIPC`、`hostPath`。
- **跨命名空间最小暴露**：统一复用 `authorizeCrossNamespace`，并补充单测覆盖所有跨命名空间引用路径（含 `InferenceService.modelRef`、`LoRABinding.targetBaseServiceRef`/`adapterArtifactRef`、`ModelRoute.backends`/`fallbackServiceRef`、`RolloutChannel.trainTaskRef`/`rolloutServiceRef`）。

---

## 7. 模块六：零 Bug 修复清单与质量保障体系

### 7.1 已审计出的 12 个真实 Bug 逐项修复方案

| 编号 | 严重度 | 代码位置 | Bug 描述与触发场景 | 修复方案 |
| --- | --- | --- | --- | --- |
| `BUG-01` | **高** | `internal/controller/inferenceservice_controller.go:120`, `fingerprint.go` | `FingerprintCache` 初始化但从未在 Reconcile 中调用 `Matches`/`Set`，稳态写放大未生效 | 按 `P2` 正式接线并在 `Owns` 漂移/出错时 `Invalidate` |
| `BUG-02` | **极高** | `internal/controller/inferenceservice_controller.go:1104-1130`, `cmd/main.go:166-195` | `totalShards > 1` 时，`Owns`/`Watches` 映射事件及 `LoRABinding`/`ModelRoute`/`RolloutChannel` 无分片门控，导致多片并发脑裂写与重复 RL `/sleep` `/update_weights` 广播 | 按 `P4` 实现 4 个控制器的三重分片门控（Predicate + MapFunc + Reconcile 入口） |
| `BUG-03` | **极高** | `cmd/main.go:166, 199`, `internal/controller/lorabinding_controller.go:323`, `lorabinding_webhook.go:101` | 关闭 `--enable-modelhub-adapter=false` 且关闭 ModelHub RBAC 后，`LoRABindingReconciler` 与 `LoRABindingValidator` 仍调用 `lookupAdapterArtifact` 访问 `ModelArtifact`，因收到 `403 Forbidden`（非 `NoMatchError`）导致所有 `LoRABinding` 永久失败 | 将 `DisableModelHubAdapter`（或 `AdapterArtifactResolver`）统一注入 `LoRABindingReconciler` 与 `LoRABindingValidator`，关闭时跳过 `ModelArtifact` 查询 |
| `BUG-04` | **高** | `internal/controller/inferenceservice_controller.go:453-456`, `pkg/inferpack/topology.go:676-680` | `reconcileWorkloads` 将 Canary `ReadyReplicas` 累加进主 `readyReplicas`，而 `ComputeDesiredPods` 不含 Canary；当主池 0 就绪、Canary 2 就绪时，主 Service 0 端点却误报 `Phase=Ready`；且 Canary 与主池共享同镜像无法真实灰度 | ① `readyReplicas` 仅统计主流量角色，单独上报 `CanaryReadyReplicas`；② `RolloutSpec` 增加 `canaryEngineOverrides` 支持差异化镜像/参数/Revision |
| `BUG-05` | **高** | `internal/controller/inferenceservice_controller.go:434-452, 797` | `Disaggregated` 开启 `disaggregatedRouter` 后，主 Service 100% 指向 `pd-router`；但 `updateServiceStatus` 仅判断 `readyReplicas >= desiredPods`（Prefill+Decode），未校验 `pd-router` 就绪，导致 `pd-router` 全挂（全量 503）时服务仍报告 `Phase=Ready` | 启用 `pd-router` 时将 `pdRouterReady` 作为进入 `ServicePhaseReady` 的必要前提；未就绪时保持 `Starting`（若 `pd-router` 容器 Crash 则进入 `Degraded` 并诊断） |
| `BUG-06` | **高** | `pkg/inferpack/gateway.go:110, 205, 214` | ① `ModelRoute` 渲染的 `HTTPRoute` 将后端端口硬编码为 `8000`，任何自定义 `spec.engine.servingPort`（如 `8080`）的推理服务通过网关访问全部失败；② 非故障切换态给 `fallbackServiceRef` 设 `weight: 1`，导致健康期间始终向兜底服务泄漏约 1% 流量 | ① `ModelRouteReconciler` 解析目标 `InferenceService` 的 `EffectiveServingPort`（找不到时回退 `8000`）并传入 `RenderHTTPRoute`；② 正常态 `fallbackServiceRef` 设为 `weight: 0`（Gateway API v1 标准支持），仅在 `failoverActive=true` 时切换为 `100` |
| `BUG-07` | **高** | `internal/controller/inferenceservice_controller.go:1103-1134` | `InferenceServiceReconciler` 未 Watch `corev1.Node`，宿主机出现 GPU/RDMA 故障 Condition、坏卡污点或 Spot `Unschedulable` 时，硬件故障自愈与 Spot 抢占切流不会及时触发 | 按 `P1` 接入裁剪后的 `Node` Informer + `NodeHealthIndex` 反向索引，节点健康/抢占信号变化时秒级唤醒受影响 `InferenceService` |
| `BUG-08` | **高** | `internal/controller/rolloutchannel_controller.go:312, 373-381, 429-437`, `internal/rollout/coordinator.go:151-165` | ① `started := time.Now()` 在每个状态机阶段重置，`LastSyncDurationMilliseconds` 仅统计 `FlushingCache` 一步耗时；② 未 Watch `EndpointSlice`，Pool 扩缩容或重启后通道元数据滞后且 `Faulted` 无法自愈；③ `faultChannel` 遇瞬态错误直接删除 `<name>-rollout` ConfigMap 干扰训练端读取 | ① 在 `status`（或内存态）记录 `SyncStartedAt` 计算全流程真实耗时；② 补充 `EndpointSlice`（按受管标签过滤）Watch；③ 区分永久非法配置（删除 ConfigMap）与瞬态传输/就绪故障（保留 ConfigMap 并按退避 `RequeueAfter` 重试） |
| `BUG-09` | **高** | `charts/infersvc/templates/shared-epp.yaml:72-73`, `pkg/inferpack/llmd.go:436-465` | `shared-epp.yaml` 传入单池参数 `--pool-name=infersvc-shared-epp`，与租户命名空间独立 `ipool-<svcName>` 不兼容；且 `ExternalName` Service 对部分 Gateway 实现（如 Envoy Gateway / Istio）的 `InferencePool.endpointPickerRef` 不可路由 | 参照上游 GAIE v1.5 规范完成真多池架构验证，明确 `Shared` 模式适用拓扑并在 envtest/集成测试中验证完整路由链路；同时将默认轻量模式支持 `Disabled` 无缝切换 |
| `BUG-10` | **中** | `internal/controller/inferenceservice_controller.go:875-882` | 当用户仅配置 `modelRef.pvcName` 且指定了跨命名空间 `modelRef.namespace != svc.Namespace` 时，被静默忽略并错挂 `svc.Namespace` 的同名 PVC | 在 `ValidateInferenceService` 中明确拦截：`pvcName != "" && name == "" && namespace != "" && namespace != svc.Namespace` 返回清晰校验错误（Kubernetes PVC 不支持跨命名空间挂载） |
| `BUG-11` | **中** | `charts/infersvc/templates/deployment.yaml:15` | Manager `Deployment` 硬编码 `strategy: type: Recreate`，启用 `webhook.enabled=true` 时升级必然断服 | 按 `SEC-10` 切换为条件 `RollingUpdate` + PDB |
| `BUG-12` | **中** | `internal/controller/inferenceservice_controller.go:831-846`, `lorabinding_controller.go:274-288` | ① `InferencePoolReady` 在 CRD 缺失时报告 `Status: True`；② `listBindingsForBase` N+1 读放大且在并发删除窗口可能引发误判 | ① 统一 `InferencePoolCRDAbsent` 为 `Status: False`；② 按 `P1` 移除 N+1 读并加锁内原子状态表 |

### 7.2 零 Bug 工程保障闭环

1. **全量竞态检测**：`Makefile` 的 `test` 目标与 `.github/workflows/ci.yml` 强制启用 `go test -race ./...`，新增并发测试覆盖：
   - 100 并发 `LoRABinding` 同基座创建/更新/删除/改目标竞争；
   - 4 分片并行运行下的跨控制器隔离测试；
   - `PodHealthIndex` / `NodeHealthIndex` / `FingerprintCache` 高并发读写竞态测试。
2. **原生模糊测试（Go Fuzzing）**：扩展 `pkg/inferpack/fuzz_test.go`，新增对 `ValidateModelRoute`、`validateRolloutChannelTransport`、`ParseInstanceType`、`NextCronTransition`、`shellQuote`、`rayLeaderScript`、`ValidatePrometheusAddress`（含 IPv6/十进制/八进制/URL 编码绕过）、`validateCustomMetricQuery` 的 `Fuzz*` 用例，CI 每次 PR 自动运行 `-fuzztime=10s`。
3. **属性与不变量测试（Property-Based Tests）**：
   - `Compile()` 纯函数确定性：任意合法输入连续编译 100 次序列化输出字节级一致，且绝不修改入参 `svc`（保证 `instanceTypeRef` 与 `lifecycle` 自动关停只读内存展开红线）。
   - 分片完备互斥性：对任意 100,000 个 `(ns, name)`，在任意 `totalShards ∈ [1, 128]` 下恰被 **1** 个分片命中。
   - 流量标签不变量：Canary、LWS Worker、Disaggregated Prefill、EPP、Isolated Pod 永远不带 `infer.scclabs.dev/serving=true`。
4. **环境矩阵与升级回归测试**：
   - 可选 CRD 组合矩阵测试（无 CRD / 仅 Gateway / 仅 Volcano / 仅 KEDA / 全量安装），验证零 Crash、零 `403`、Condition 语义一致。
   - 新增 `v0.5.0 -> v0.6.0` CRD/CR 存量兼容回归测试，确保升级不中断在途推理流量。

---

## 8. 模块七：分阶段实施路线图与验收标准

### 8.1 分阶段里程碑

| 阶段 | 周期 | 核心实施内容 | 阻断式验收标准 |
| --- | --- | --- | --- |
| **Phase 1：安全止血、关键 Bug 清零与 CI 门禁** | 第 1~2 周 | ① 修复 `SEC-01`~`SEC-10`（默认 `RDMAModeIB`、`SecurityPolicy` 双端强制、CSI/Secret/storageUri 校验、RolloutChannel TLS/Token 鉴权、Webhook `Fail`、最小权限 RBAC、RollingUpdate 升级）；<br>② 修复 `BUG-02`~`BUG-12`（全链路分片、`LoRABinding` 关闭 ModelHub 403、Canary/PD Router 就绪判定、ModelRoute 动态端口与 `weight: 0`、Node Watch、RolloutChannel 耗时与 EndpointSlice Watch）；<br>③ 升级 `hack/check-consistency.sh` 与 `.github/workflows/ci.yml`（接入 `-race`、`check-consistency`、`govulncheck`、`gosec`、`trivy`） | • `govulncheck` / `gosec` / `trivy` 0 高危；<br>• `go test -race ./...` 100% 通过；<br>• 12 个 Bug 全部配套回归用例并转绿；<br>• `make check-consistency helm-lint` 接入 CI 必选 |
| **Phase 2：彻底解耦外部项目、架构简化与 SSOT 一致性** | 第 3~4 周 | ① 落地 `internal/ports/` + `internal/adapters/{builtin,modelhub,workspace}/`，剥离核心包所有私有域硬编码；<br>② `LoRABinding` 支持无 ModelHub 原生存储源；Helm `integrations.{modelhub,workspace}.enabled` 默认 `false` 并联动全部集成 Manager 开关；<br>③ 清理 `CLN-01`~`CLN-06`，落地 `inferpack.Compile()` 统一编译与通用 `ReconcilePlan` 管线，合并双套渲染签名；<br>④ 接入 `crd-ref-docs` 自动生成 API 文档，修正 `docs/development.md` 并清理过期规划文档 | • 核心代码零私有平台硬编码；<br>• 裸 K8s 集群默认 Helm 安装零报错跑通全流程；<br>• 控制器核心编排代码行数下降 ≥ 35%；<br>• CRD/RBAC/Webhook/CLI/Docs 自动化一致性校验 100% 通过 |
| **Phase 3：万倍级性能、资源与规模架构重构** | 第 5~7 周 | ① 落地 `P1`（`PodHealthIndex`、`NodeHealthIndex`、ModelCache FieldIndex、消除 LoRA N+1，清零热路径直连 APIServer）；<br>② 落地 `P2`（有界 `FingerprintCache` 正式接线 + `spec-hash` Typed Diff + 消除热路径 `ToUnstructured` 反射）；<br>③ 落地 `P3`（EPP 三模式重构与 `shared-epp.yaml` 修正、低基数聚合指标）；<br>④ 落地 `P4`（`StatefulSet` 动态水平分片 + 分片级 Informer 裁剪 + `HTTPCoordinator` 连接池与并发限流）；<br>⑤ 运行大规模仿真压测与 Fuzz/属性测试门禁 | • 热路径读延迟 `< 1µs`（相对基线 `10~500ms` 提升 **> 10,000×**）；<br>• 稳态 Reconcile `< 50µs` 且 APIServer 写次数 = **0**；<br>• 10,000 服务控制面附带 CPU/内存/指标基数降低 **1,000× ~ 10,000×**；<br>• 仿真集群 16~32 分片压测稳定支撑 **100,000+** 推理服务，单片 RSS `< 256MiB` |

### 8.2 兼容性与平滑迁移策略

- **API 兼容红线**：`v1alpha1` 内所有已有字段保持向后兼容，弃用字段（如 `spec.instanceType`）先标注 `+deprecated` 并保持只读兼容至少两个 minor 版本，待 `v1beta1` 配合 Conversion Webhook 移除。
- **Helm 升级兼容**：
  - `integrations.modelhub.enabled` 与 `integrations.workspace.enabled` 切换默认值 `false` 时，在 Release Notes 与 `NOTES.txt` 醒目提示依赖内部平台的老用户显式传 `--set integrations.modelhub.enabled=true --set integrations.workspace.enabled=true`；
  - `RDMAMode` 默认值由 `HostNetwork` 调整为 `IB` 时，提供过渡参数 `--default-rdma-mode=HostNetwork` 供旧环境平滑过渡；
  - 环境变量 `INFERPILOT_KV_TRANSFER_BACKEND` 在过渡版本同时注入新旧键名（`INFERSVC_KV_TRANSFER_BACKEND` + `INFERPILOT_KV_TRANSFER_BACKEND`），下个大版本移除旧键。
- **标准本地校验流水线**（每个 PR 合并前必须全绿）：
  ```bash
  make manifests generate fmt vet
  make check-consistency
  make lint
  go test -race ./...
  make test
  make helm-lint helm-template
  govulncheck ./...
  ```
