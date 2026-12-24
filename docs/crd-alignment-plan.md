# CRD 接口风格对齐实施方案（借鉴 `training` 设计）

> **目标版本**：`v0.8.0`（API 组 `inference.scclabs.dev/v1alpha1`）  
> **设计基线**：保持 3 个 CRD（`ClusterInferenceFlavor`、`InferenceDeployment`、`InferenceRoute`）、坚守 *Mechanism, not Policy*、严禁任何私有平台域名泄漏至 Go 源码、`flavorRef` 保持内存只读展开且不改写用户 `spec`。

---

## 1. 背景与目标

本方案系统性地吸收同套件 `training` 项目成熟、克制、高度贴近 Kubernetes 原生语义的 CRD 接口设计，消除 `inference` 当前 CRD 中的字段重复与深层包装，同时完整保留在线推理领域的核心机制（`ModelSource`、`EngineProfile`、P/D 异构分离、`InferencePool`/EPP、`InferenceRoute` 权重灰度/镜像/抢占切流、KEDA 防冲突弹性、坏卡秒级摘流与 TTL/闲置回收）。

核心落地目标：
1. **统一 `spec.roles[]` 角色拓扑**：用 1–8 项的 `spec.roles[]` 替代硬编码的 `topology.mode` + `prefillPool` / `decodePool` / `disaggregatedRouter`，天然支持单机、多机、异构 P/D、多模态 E/P/D、投机解码等任意多角色拓扑。
2. **原生 `corev1.ResourceList`**：用 Kubernetes 原生 `resources`（`map[ResourceName]Quantity`，对称渲染 Requests == Limits）替代自定义 `WorkerResources` / `AcceleratorSpec` / `NetworkDeviceSpec` 嵌套结构体，同步精简 `ClusterInferenceFlavor`。
3. **透明兼容外部 Mutating Webhook + 实时资源回读**：新增顶层与角色级 `podLabels` / `podAnnotations`（CEL 禁止保留前缀）与可选无默认资源填充（`defaultWorkerCPU`/`defaultWorkerMemory` 可留空），并在 Informer 缓存裁剪保留最小容器资源与 GPU 节点选择器的前提下，从落盘的 `Deployment`/`LeaderWorkerSet` 实时回读有效 `resources`、`gpus`、`gpuType` 至 `status.roles[]` 与 `status.resolvedTotalGPUs`。
4. **受控辅助容器与原生 Sidecar**：用精简受控的 `InitContainerSpec` / `SidecarSpec` 替代裸 `corev1.Container`（支持 `command`/`args`/`script`、`resources: ResourceList`、`env`/`envFrom`、`roles[]`/`leaderOnly`），`SidecarSpec` 渲染为 Kubernetes 原生 Sidecar（`initContainers` + `restartPolicy: Always`）并支持 `readyCheck`（`startupProbe`）。
5. **对齐 K8s 标准语义**：
   - `spec.suspend`（布尔）替代 `spec.desiredState: Running|Stopped`；
   - 标准标签 `metadata.labels["kueue.x-k8s.io/queue-name"]`（值 `"none"` 跳过队列）替代 `spec.queueName`；
   - `spec.volumes[]` 统一采用 K8s 标准子对象（`persistentVolumeClaim`、`secret`、`configMap`、`emptyDir`、`csi`）并支持 `roles[]` 定向挂载；
   - `spec.ports[]` / `roles[].ports[]` / `sidecars[].ports[]` 统一端口声明（支持 `expose`、`exposeTarget: Leader|All`、`appProtocol`）并回填 `status.endpoints[]`；
   - 新增受控 Pod 级 `spec.securityContext`（`runAsUser`、`runAsGroup`、`fsGroup`、`runAsNonRoot`）与容器执行 `script`（与 `command`/`args` 互斥）。
6. **重度 CRD CEL 静态校验与集合边界**：补齐 `+listType=map`、`+listMapKey`、`MaxItems`、`MaxProperties`、保留前缀/环境变量/路径穿越校验，即使未启用 Webhook 也在 APIServer 层拦截大部分非法配置。
7. **可观测性对齐**：新增 `status.startingStep`、`status.workerSummary`、`status.resolvedTotalGPUs`、`status.endpoints[]`、`status.roles[].{kind,workloadName,resources,gpus,gpuType}`；宿主机硬件故障时额外发射带 `Related: Node` 的标准 Kubernetes Warning Event **`SuspectedNodeFault`**。

---

## 2. CRD Schema 变更明细

### 2.1 `ClusterInferenceFlavor`（`api/v1alpha1/clusterinferenceflavor_types.go`）
| 旧字段 | 新字段 | 说明 |
| --- | --- | --- |
| `cpu`, `memory`, `accelerator`, `networkDevice.{resourceName,count}` | `resources` (`corev1.ResourceList`, MaxProperties=12) | 原生 K8s 资源表（如 `cpu`, `memory`, `nvidia.com/gpu`, `amd.com/gpu`, `rdma/hca`, `vpc.amazonaws.com/efa`），CEL 校验正值且禁 `hugepages-*` |
| `accelerator.resourceClaimTemplateName` | `resourceClaimTemplateName` (`string`) | 可选 Kubernetes DRA 声明模板 |
| `accelerator.productLabelKey/Value` | 合并至 `nodeSelector` | 直接写 `nvidia.com/gpu.product: NVIDIA-L20` |
| `networkDevice.mode` | `rdmaMode` (`IB\|Multus\|HostNetwork`) | 集群级管理员模板仍可安全授予 `HostNetwork` |
| `networkDevice.annotations` | `podAnnotations` (`map[string]string`) | 如 Multus CNI 注解 |
| `networkDevice.envOverrides` | `envOverrides` (`map[string]string`) | 如 `NCCL_IB_DISABLE`、`FI_PROVIDER` |
| `shmRatio`, `nodeSelector`, `tolerations` | 保持 | 增加 `MaxProperties=32` / `MaxItems=32` 约束 |

### 2.2 `InferenceDeployment`（拆分为 `inferencedeployment_types.go` / `inferencedeployment_spec.go` / `inferencedeployment_status.go`）

| 能力域 | 旧字段 | 新字段 |
| --- | --- | --- |
| 启停控制 | `spec.desiredState: Running\|Stopped` | `spec.suspend: bool`（默认 `false`） |
| 队列绑定 | `spec.queueName` | 标准标签 `metadata.labels["kueue.x-k8s.io/queue-name"]`（值 `"none"` 显式跳过；Volcano Gang 自动继承） |
| 拓扑与角色 | `spec.topology.{mode,replicas,tensorParallelSize,pipelineParallelSize,expertParallel,kvTransferBackend,resourcesPerWorker,prefillPool,decodePool,disaggregatedRouter}` | `spec.roles[]`（1–8 项，每项含 `name`, `kind: Serving\|Prefill\|Decode\|Router\|Worker`, `workloadMode: Auto\|SingleNode\|MultiNode`, `replicas`, `parallelism: {tp,pp,expertParallel,groupSize}`, `flavorRef`, `image`, `command`/`args`/`script`, `extraArgs`, `workingDir`, `resources`, `resourceClaimTemplateName`, `shmRatio`, `rdma`, `rdmaMode`, `ports`, `env`, `envFrom`, `podLabels`, `podAnnotations`, `nodeSelector`, `tolerations`, `autoscaling`）+ 顶层默认 `resources`/`resourceClaimTemplateName`/`shmRatio`/`rdma`/`rdmaMode`/`kvTransferBackend`/`podLabels`/`podAnnotations` |
| 引擎配置 | `spec.engine.{type,image,command,args,workingDir,servingPort,maxModelLen,gpuMemoryUtilization,extraArgs,env,imagePullSecrets,probes}` | 新增 `imagePullPolicy`、`script`（与 `command`/`args` 互斥）、`envFrom`；`image` 在所有角色均指定 `roles[].image` 时可省 |
| 端口暴露 | `spec.extraPorts[]` | `spec.ports[]` + `roles[].ports[]` + `sidecars[].ports[]`（`ContainerPortSpec`: `name`, `containerPort`, `protocol`, `appProtocol`, `expose`, `exposeTarget: Leader\|All`） |
| 卷挂载 | `spec.volumes[]`（扁平 `claimName`/`configMapName`/`secretName` + `emptyDir`/`csi`） | `spec.volumes[]`（标准 K8s 子对象 `persistentVolumeClaim`/`secret`/`configMap`/`emptyDir`/`csi` + `roles[]` 定向挂载 + 严格 CEL 路径安全校验） |
| 辅助容器 | `spec.initContainers`（裸 `corev1.Container`）、`spec.sidecars[].container`（裸 `corev1.Container` + `targetRoles`） | 受控 `InitContainerSpec` / `SidecarSpec`（`name`, `image`, `command`/`args`/`script`, `ports`, `env`, `envFrom`, `resources: ResourceList`, `readyCheck`, `roles[]`, `leaderOnly`, `shareModelVolume`）；`SidecarSpec` 编译为 K8s 原生 Sidecar |
| 安全上下文 | 无 | `spec.securityContext`（`PodSecurityContextSpec`: `runAsUser`, `runAsGroup`, `fsGroup`, `runAsNonRoot`） |
| 状态回显 | `phase`, `roles[]`, `readyReplicas`, `desiredReplicas` 等 | 新增 `startingStep`, `resolvedTotalGPUs`, `workerSummary`, `endpoints[]`, `roles[].{kind,workloadName,resources,gpus,gpuType}` |

### 2.3 `InferenceRoute`（`api/v1alpha1/inferenceroute_types.go`）
保持核心路由结构不变，补齐集合上限、CEL 规则（`modelNames` 非空且去重、权重/镜像百分比范围、超时约束、`listType=map` on `conditions`），并适配后端 `InferenceDeployment.Spec.Suspend`。

---

## 3. 编译器与控制器实施细节

### 3.1 `pkg/compiler`
1. **`flavor.go`**：`FlavorSpec` 改用原生 `corev1.ResourceList` + `ResourceClaimTemplateName` + `RDMAMode` + `PodAnnotations` + `EnvOverrides`；`mergeRoleResourcesWithFlavor` 保持集群 Flavor 权威基线语义且不改写用户 `spec`。
2. **`role_plan.go`**：直接遍历 `svc.Spec.Roles` 构造 `[]RolePlan`：
   - `IsEngineWorker`：`kind != Router`；
   - `ServesTraffic`：`Serving`、`Router`，或无 `Router` 时的 `Decode`（`Prefill` 与 `Worker` 永不挂 `serving=true`）；
   - `EffectiveTopology` / `WorkloadKind`：按角色 `workloadMode`（`Auto`/`SingleNode`/`MultiNode`）与 `tp*pp > acc` 自动推导 `Deployment` 或 `LeaderWorkerSet`；
   - 确定性命名：仅单个 `Serving` 角色时沿用 `<svcName>` / `<svcName>-lws` / `<svcName>-keda` / `<svcName>-pdb`；多角色或非 `Serving` 角色使用 `<svcName>-<roleName>` / `<svcName>-<roleName>-lws` / `<svcName>-<roleName>-keda` / `<svcName>-<roleName>-pdb`；
   - `CompiledPlan` 额外导出 `KeepDeployments`、`KeepLWS`、`KeepServices`、`KeepPDBs`、`KeepScaledObjects` 集合，使控制器基于缓存标签索引动态清理任意已删除/重命名角色的孤儿对象。
3. **`pod_builder.go` & `workload.go`**：
   - `buildWorkerResources` 对称渲染 `ResourceList`（Requests == Limits），支持通过 `RenderOptions.DefaultWorkerCPU` / `DefaultWorkerMemory`（默认 `"8"` / `"32Gi"`，设 `""` 关闭）兼容外部 Mutating Webhook；
   - 支持 `command`/`args`/`script` 互斥执行语义；
   - 渲染受控 `InitContainerSpec` 与 K8s 原生 Sidecar（`initContainers` + `RestartPolicy: Always` + 可选 `readyCheck` `startupProbe`）；
   - 合并 `spec.podLabels`/`roles[].podLabels` 与 `spec.podAnnotations`/`roles[].podAnnotations`（保留前缀在 CEL 与 Go 双端禁止）；
   - 应用受控 `spec.securityContext`；
   - `Router` 角色自动发现所有 `Prefill` / `Decode` 角色 Service 并注入 `PREFILL_SERVICE_URL` / `DECODE_SERVICE_URL` / `KV_TRANSFER_BACKEND`。
4. **`llmd.go`**：
   - 除主 `<name>` Service 与可选 `<name>-workers` Headless Service 外，为所有多角色/非单 Serving 角色自动渲染内部 ClusterIP Service `<name>-<roleName>`（多机 LWS 仅选择 Leader），并为声明 `expose: true` 的 `ports[]`（角色端口与 Sidecar 端口）渲染受控暴露 Service `<name>-<roleName>-<portName>`（支持 `Leader`/`All`）。
5. **`resource_bill.go` / `gang.go` / `autoscaling.go` / `pdb.go` / `networkpolicy.go`**：全部基于新 `RolePlan` 统一计算，消除所有 `prefillPool`/`decodePool` 硬编码分支。
6. **`validate.go` & `security.go`**：
   - 校验与 CEL 对齐并在 Webhook + Reconciler 双端执行；
   - SEC-01 保持在展开 `flavorRef` 前检查原始 `spec.rdmaMode` / `roles[].rdmaMode` 禁止租户直接请求 `HostNetwork`；
   - `AllowedEngineImagePrefixes` 覆盖 `engine.image`、`roles[].image`、`modelSource.ociImage`；`AllowedSidecarImagePrefixes` 覆盖 `initContainers[].image`、`sidecars[].image`；
   - `SecretNamesReferencedByService` 覆盖 `volumes[].secret.secretName`、`volumes[].csi.nodePublishSecretRef`、`engine.env`/`envFrom`、`roles[].env`/`envFrom`、`initContainers[].env`/`envFrom`、`sidecars[].env`/`envFrom`。

### 3.2 `internal/controller`、`pkg/manager`、`cmd/`、`charts/inference`
1. **缓存裁剪升级（`pod_watch.go`）**：`transformCachedDeployment` 保留主容器的 `Resources`（Requests/Limits）与 `NodeSelector`（<150B 增量），使 `observeDeploymentRoleReadiness` 能在 O(1) 零 APIServer GET 下回读外部 Mutating Webhook 注入的真实资源与 GPU 型号；`PodHealthIndex` 增加轻量 Pod 阶段统计与启动步骤推导（`StartingStep`、`WorkerSummary`）。
2. **动态孤儿清理（`applier.go`）**：基于 `CompiledPlan` 的 `Keep*` 集合与缓存标签 `inference.scclabs.dev/deployment=<name>` 清理已移除/重命名角色的 `Deployment`、`LeaderWorkerSet`、`Service`、`PDB`、`ScaledObject`。
3. **标准 `SuspectedNodeFault` 事件（`fault_healing.go`）**：在保留在线摘流（移除 `serving`/`pd-role` 标签）与可选驱逐的同时，发射标准 Kubernetes Warning Event `SuspectedNodeFault`（携带 `Related: &corev1.Node{Name: nodeName}`），与 `training` / 外部节点健康消费端对齐。
4. **Manager 配置与 Helm Chart**：新增 `--default-worker-cpu` / `--default-worker-memory` / `--default-shm-size`（默认 `"8"` / `"32Gi"` / `"8Gi"`），并提供中立的外部 Webhook 叠加配置 `charts/inference/values-external-webhook.yaml` 与生产高可用配置 `charts/inference/values-production.yaml`。Chart 版本升级为 `0.8.0`。

---

## 4. 验证与交付步骤

1. **生成与本地全量校验**：
   - `make manifests generate fmt vet`
   - `make check-consistency`
   - `make lint`
   - `make test-race`
   - `make fuzz`
   - `make test-e2e`
   - `make helm-lint helm-template`
2. **开发集群 `bz1-dev1` 实测**：
   - 构建并推送 `ghcr.io/scclabs/inference:0.8.0-dev-<sha>`（`linux/amd64`）；
   - `helm upgrade` 更新 `inference-system/inference`（同步 CRD 与 Webhook）；
   - 在临时测试命名空间端到端验证：
     - CEL 与 Webhook 拒绝非法 CR（无角色、保留标签前缀、路径穿越、租户 `HostNetwork` 等）；
     - `ClusterInferenceFlavor` + 单角色 `InferenceDeployment`（含 `expose`、`ports`、`volumes`、原生 Sidecar、`status.resolvedTotalGPUs`/`endpoints`/`startingStep`/`workerSummary`、`suspend` 启停）；
     - 多角色异构 P/D 分离（`Prefill` + `Decode` + `Router` + Volcano `PodGroup` + 内部 Service 与流量标签隔离）；
     - `podLabels` 透明透传与真实资源回读验证；
     - `InferenceRoute` 权重路由与 `autoFailover` 切换验证；
   - 清理全部临时测试资源。
3. **提交与合并 PR**：推送分支、创建 PR、等待 GitHub Actions 全绿后合并。
