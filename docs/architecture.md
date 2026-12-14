# 架构与编排机制

## 控制器总览

```text
InferenceService ──► InferenceServiceReconciler
                       ├─ 成组调度: Volcano / scheduler-plugins PodGroup（spec.scheduling.gangScheduling）
                       ├─ 工作负载: Deployment（单机 / Canary / Prefill+Decode+PDRouter）或 LeaderWorkerSet（多机）
                       ├─ 服务与路由: ClusterIP Service + Prefill/Decode 内部 Service + InferencePool + InferenceObjective + EPP
                       ├─ 弹性与隔离: KEDA ScaledObject / HTTPScaledObject + PDB + NetworkPolicy
                       └─ 运维自愈: GPU/RDMA 节点故障自动摘流与驱逐 + Pod 失败根因诊断 + TTL/闲置自动关停

LoRABinding ───────► LoRABindingReconciler ──► Base LoRA ConfigMap + EPP 适配器注册
RolloutChannel ────► RolloutChannelReconciler ──► 解析 EndpointSlice 对全部 Ready Pod 并发广播 Sleep/UpdateWeights/Flush/WakeUp
ModelRoute ────────► ModelRouteReconciler ──► Gateway API HTTPRoute（支持多后端权重与自动故障转移 autoFailover）
```

`pkg/inferpack` 为纯函数无 I/O 编译器，负责把 CRD 规格编译为上述 Kubernetes 对象；`internal/controller` 负责资源读取、跨命名空间策略校验、OwnerReference 管理、节点故障与诊断巡检及状态回写。商业定价、租户级 Token 限流与计费账本由上层网关与独立 `metering` 承担，本算子仅在工作负载 Pod 上输出标准 `app.kubernetes.io/{name,component}` 及可配置透传标签。

## 拓扑与自定义引擎

| `topology.mode` | 编译产物 | 说明 |
| --- | --- | --- |
| `SingleNode` | `Deployment`（支持 Canary 与 Spot 先扩后缩策略） | 适用于单机可容纳的模型 |
| `MultiNode` | `LeaderWorkerSet`（`<name>-lws`） | Leader 与 Worker 成组调度，支持 vLLM Ray 与 SGLang 原生分布式 |
| `Disaggregated` | `<name>-prefill` + `<name>-decode` + 可选 `<name>-pd-router` Deployment 及对应内部 Service | Prefill 池不挂接外部流量标签 `infer.scclabs.dev/serving`，启用 `disaggregatedRouter` 时主 Service 流量 100% 经由 PD Router 编排 |
| `Auto` | 自动推导 | 当 `tensorParallelSize × pipelineParallelSize > resourcesPerWorker.gpus` 时自动选择 `MultiNode` |

引擎支持 `vllm`、`sglang`、`triton` 与 `custom`：
- `engine.type: custom` 或显式设置 `command`/`args`/`workingDir`/`servingPort` 支持任意自定义镜像与推理框架（如 TensorRT-LLM、VLA/具身模型服务、自定义 HTTP Wrapper）。
- 所有引擎容器自动注入标准上下文环境变量（`INFERSVC_NAME`、`INFERSVC_NAMESPACE`、`INFERSVC_ROLE`、`INFERSVC_MODEL_PATH`、`INFERSVC_SERVING_PORT`，开启 RDMA 时注入 `NCCL_IB_DISABLE=0`、`NCCL_DEBUG=WARN`），用户显式配置优先（受保护的 `VLLM_CACHE_SALT` 与 `INFERPILOT_KV_TRANSFER_BACKEND` 除外）。
- 引擎端口由 `engine.servingPort`（缺省 `8000`）统一驱动至容器端口、Service、探针、InferencePool、NetworkPolicy 与 RolloutChannel。

## 成组调度（Gang Scheduling）与 Spot 抢占容错

- 配置 `spec.scheduling.gangScheduling.enabled: true` 时，算子自动探测集群安装的 Volcano（`scheduling.volcano.sh/v1beta1`）或 scheduler-plugins（`scheduling.x-k8s.io/v1alpha1`）`PodGroup` CRD，按 `MultiNode` 组大小或 `Disaggregated` 最小池规模计算 `minMember` 与 `minResources`，并在 Pod 模板中注入 `schedulerName: volcano` 与 `scheduling.k8s.io/group-name`。CRD 未安装时优雅降级并写入 `GangSchedulingReady=False / GangCRDAbsent`。
- `billingMode: Spot` 的服务默认启用 `MaxSurge=1, MaxUnavailable=0` 的先扩后缩滚动策略；当检测到 Pod `DisruptionTarget=True` 或宿主机出现抢占污点/不可调度时，服务状态置为 `Preempting`；若关联的 `ModelRoute` 配置了 `fallbackServiceRef` 且开启 `autoFailover`（默认开启），控制器会自动将 `HTTPRoute` 权重切换至健康的兜底服务并在主池恢复后切回。

## 硬件故障自愈、根因诊断与生命周期自动关停

- **硬件故障自愈（`spec.availability.hardwareFaultHealing`）**：监控业务 Pod 所在节点的硬件健康 Condition（`GPUProblem`、`RDMAUnhealthy`、`NVLinkUnhealthy`、`NetworkUnavailable`、`NodeHealthUnhealthy`、`DCGMHealthError`、`Ready!=True`）与坏卡污点（`nvidia.com/gpu=unhealthy`、`nodehealth.scclabs.dev/unhealthy`），自动移除故障 Pod 的 `infer.scclabs.dev/serving` 标签并打上 `infer.scclabs.dev/isolated=true` 立即摘流，可选自动驱逐重建。
- **结构化根因诊断（`status.failureDiagnosis`）**：自动解析容器及 InitContainer 的 `Waiting`/`Terminated`/`LastTerminationState`，分类识别 `OOMKilled`、`ImagePullFailure`、`InitContainerFailed` 与 `EngineCrash`，同步写入 `WorkloadDiagnosis` Condition、Warning Event 与 Prometheus 指标。
- **TTL 与闲置自动关停（`spec.lifecycle`）**：支持 `ttlSecondsAfterReady`（就绪后定时关停）与 `idleStopSeconds`（闲置超时自动停机），到期后无须改写用户 `spec` 即可自动停止工作负载释放 GPU 并写入 `LifecycleAutoStopped` Condition。

## RL 训推协同（RolloutChannel）

`RolloutChannel` 通过 `EndpointSlice` 解析目标 `RLRollout` 推理池内**全部 Ready Pod IP**，并发向所有副本执行原子同步屏障：
1. `Drain`：`POST /sleep`（支持 `sleepLevel: 1` 卸载权重至 CPU RAM，或 `sleepLevel: 2` 彻底清空权重与 KV 显存供同节点训练 Actor 共卡复用）；
2. `SyncWeights`：`POST /update_weights`（携带 `protocol`、`policy_version`、可选 `checkpoint_path` 及 `rendezvous` 进程组坐标）；
3. `FlushCache`：`POST /reset_prefix_cache`（可选）与 `POST /wake_up`。

全部副本均成功才推进 `status.activePolicyVersion` 与 `status.syncedEndpoints`，任一副本失败即进入 `Faulted` 并指明失败端点。

## 可插拔外部集成与安全加固

- 通过 `--enable-modelhub-adapter`、`--enable-workspace-adapter` 与 `--propagate-label-prefixes` 可将 `ModelHub` 与 `Workspace` `InstanceType` 完全按需插拔；`InstanceType` 统一采用标准 Schema（`cpu`、`memory`、`gpu`、`gpuModel`、对象形态 `rdma`、列表形态 `tolerations`），仅在内存中展开。
- `spec.autoscaling` 依赖 KEDA `ScaledObject` 按队列深度与 KV Cache 利用率伸缩；若集群未安装 KEDA，上报 `AutoscalingReady=False / KEDACRDAbsent`，不回退至对 GPU 推理无效的 CPU HPA。
- 跨命名空间引用默认拒绝（Fail-closed）；Pod 默认禁用 `automountServiceAccountToken`、启用 `RuntimeDefault` seccomp 与 `capabilities.drop: ["ALL"]`；支持 `emptyDir`/`configMap`/`secret`/`csi` 安全卷挂载校验与镜像/Prometheus 白名单。
