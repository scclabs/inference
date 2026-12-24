# 多模型 × 多部署模式详细测试方案与验证记录

## 1. 测试目标与原则

本测试方案面向 `inference.scclabs.dev/v1alpha1`（`ClusterInferenceFlavor`、`InferenceDeployment`、`InferenceRoute`），通过**在真实开发集群 `bz1-dev1` 上部署多种不同架构/模态的真实开源模型，并组合覆盖全部核心部署模式与运维生命周期**，验证从 CRD 准入 → 编译器渲染 → 工作负载调度 → 真实推理请求（含直连 Service 与 Gateway HTTPS 入口）→ 动态扩缩/滚动升级/停启/故障切流/孤儿清理的全链路正确性。

执行原则：
- **真模型、真算力、真推理**：不仅检查 Pod `Ready`，每个运行态场景均须发送真实的 OpenAI 兼容 HTTP/HTTPS 推理请求（`/v1/models`、`/v1/chat/completions`、`/v1/embeddings`、`/metrics`），校验返回内容、token 生成与向量维度。
- **问题驱动闭环**：测试中发现任何算子/编译器/Chart/镜像适配缺陷，立即定位根因、修复源码、补充回归单测与 E2E、重编镜像升级 `bz1-dev1` 后复测；若发现测试设计本身不合理（如硬件约束、探针/超时设置或拓扑前提偏差），同步修订本方案并记录原因。
- **零侵入与完全清理**：所有集群实机测试限定在独立命名空间 `inference-matrix-test`（及跨命名空间测试的 `inference-matrix-peer`）与专用前缀的 `ClusterInferenceFlavor` 内，不触碰现有业务工作负载，测试结束后完整清理。

---

## 2. 测试环境基线（`bz1-dev1`）

| 维度 | 基线状态 |
| --- | --- |
| Kubernetes 版本 | `v1.32.5`（原生 Sidecar `initContainers[].restartPolicy=Always` 可用；`ImageVolume` Alpha 门控关闭） |
| 算力节点 | `gn-10-243-145-106`（8× NVIDIA GeForce RTX 5090 32GB，`rdma/hca=100`，当前空闲 **6 卡**）；`gn-10-243-145-103`（8× RTX 5090 + 32 vGPU，含 `scclabs.dev/vgpu=NoSchedule` 污点）；`gn-10-243-145-105`（8/8 业务占用，测试隔离不干扰） |
| 共享存储 | `shared-vast-cs`（RWX）、`shared-juice`（RWX）；使用独立 `models-pvc`（50Gi RWX）预置真实权重 |
| 推理引擎镜像 | `vllm` GPU（`cr.dev1.bz1.paratera.com:7443/infra-llm/vllm-qwen4:v0.1.0@...`）、`sglang` GPU（`cr.dev1.bz1.paratera.com:7443/llm-private/sglang:v0.5.17-runtime`）、`vllm` CPU（`vllm/vllm-openai-cpu:v0.21.0`）、`llm-d-inference-sim`（`cr.dev1.bz1.paratera.com:7443/maas/llm-d-inference-sim:v0.11.2-fbf`） |
| 已安装生态组件 | Gateway API `shared`（`agentgateway`，`10.243.147.247:2233` HTTPS，`*.dev1.bz1.paratera.com`）、GAIE `InferencePool`（v1）、Volcano `PodGroup`（`default` 队列）、`scheduler-plugins` `PodGroup`、Kueue（`training-cpu` ClusterQueue）、Prometheus（`mrm-prom-server.mon.svc:80`）、cert-manager |
| 未安装 CRD（实机测优雅降级 + envtest 测全链路） | `LeaderWorkerSet`（`leaderworkerset.x-k8s.io/v1`）、`KEDA`（`keda.sh/v1alpha1`）、`InferenceObjective` / `InferenceModelRewrite` |

---

## 3. 测试模型组合（5 类不同架构/模态）

在 `inference-matrix-test/models-pvc` 统一预拉取 4 个真实开源模型权重，并搭配 1 个高性能推理模拟器覆盖多池灰度与边界场景：

| 代号 | 模型 | 架构 / 模态 | 权重规模 | 典型推理验证接口 |
| --- | --- | --- | --- | --- |
| **M-Qwen2.5-0.5B** | `Qwen/Qwen2.5-0.5B-Instruct` | Dense Causal LLM（Qwen2） | ~1.0 GB | `/v1/chat/completions`、`/v1/models`、`/metrics` |
| **M-Qwen3-0.6B** | `Qwen/Qwen3-0.6B` | Reasoning Causal LLM（Qwen3） | ~1.2 GB | `/v1/chat/completions`（含思考/回答）、`/v1/models` |
| **M-Qwen2.5-1.5B** | `Qwen/Qwen2.5-1.5B-Instruct` | Medium Dense Causal LLM（Qwen2） | ~3.1 GB | TP=2 多卡 `/v1/chat/completions` |
| **M-BGE-Small** | `BAAI/bge-small-en-v1.5` | BERT Encoder Embedding | ~130 MB | CPU-only `/v1/embeddings`（384 维向量校验） |
| **M-Sim** | `llm-d-inference-sim` | OpenAI 兼容轻量推理模拟器 | 无权重 | `/v1/chat/completions`（Kueue/Spot/多池灰度/Fallback） |

---

## 4. 实机端到端测试矩阵（`bz1-dev1`，`T01`–`T12`）

为避免 6 卡并发耗尽，实机测试按资源分组串行/小批量执行并在每组完成后释放 GPU：

| 编号 | 模型 | 引擎 | 部署模式与编排能力 | GPU 需求 | 核心验收标准 |
| --- | --- | --- | --- | --- | --- |
| **T01** | `Qwen2.5-0.5B-Instruct` | `vllm` | 单机单卡 + `ClusterInferenceFlavor` + 1:1 `spec.expose`（Gateway HTTPS） | 1× RTX 5090 | `Phase=Ready`；`flavorRef` 只读不改写 `spec`；`status.roles[0]` 回读 `gpuType`/`gpus=1` 与 `resolvedTotalGPUs=1`；集群内直连 Service 及经 `shared` Gateway HTTPS (`*.dev1.bz1.paratera.com:2233`) 调用 `/v1/chat/completions` 返回有效文本；`/metrics` 返回 `vllm:` 指标 |
| **T02** | `Qwen2.5-1.5B-Instruct` | `vllm` | 单机多卡张量并行（`TP=2`）+ Volcano Gang 调度 + PDB + NetworkPolicy | 2× RTX 5090 | `Phase=Ready`；`resolvedTotalGPUs=2`；Volcano `PodGroup`（`minMember=1`、`nvidia.com/gpu=2`）、`PDB`、`NetworkPolicy` 均就绪；日志确认 TP=2 初始化；`/v1/chat/completions` 返回真实回答 |
| **T03** | `Qwen3-0.6B` | `sglang` | SGLang 原生引擎单机单卡 + `podLabels`/`podAnnotations` + 角色级卷挂载 + `ports[].expose` | 1× RTX 5090 | 验证 `sglangProfile()` 生成的命令、参数（`--host`、`--port`、`--model-path`、`--tp`、`--pp`）与 `/health` 探针直接可用；`/v1/chat/completions` 返回真实 Qwen3 生成内容；`podLabels`/`podAnnotations` 与暴露端口 Service 生效 |
| **T04** | `BAAI/bge-small-en-v1.5` | `vllm`（CPU） | 纯 CPU 推理（0 GPU）+ 非 root `securityContext` + Embedding 模态 | 0 GPU | 0 GPU 调度运行，`status.resolvedTotalGPUs == 0`；容器以非 root UID 运行；调用 `/v1/embeddings` 返回有效 384 维浮点向量 |
| **T05** | `Qwen2.5-0.5B` → `Qwen3-0.6B` | `vllm` | 滚动热切换模型（变更 `modelSource.pvc.subPath` + `Rollout: maxSurge=1, maxUnavailable=0`） | 1→2→1× RTX 5090 | 初始推理成功 → 变更 `subPath` 切换至 `Qwen3-0.6B` → 观察 `currentRevision` 变化、`Phase=Updating` → `Ready` → 升级后推理确认已切换为新模型权重且旧 Pod 优雅退出 |
| **T06** | `Qwen2.5-0.5B-Instruct` | `vllm` | `lifecycle.ttlSecondsAfterReady` 自动停机 + `spec.suspend` 手动暂停与恢复 | 1× RTX 5090 | 就绪后触发 TTL 自动进入 `Phase=Stopped`、`LifecycleAutoStopped=True`、`endpoints` 清空、GPU 归零释放；恢复后重新进入 `Ready` 并可正常推理；再验证手动 `suspend: true → Stopped → false → Ready` |
| **T07** | `Qwen2.5-0.5B` (Prefill + Decode) + HTTP Router | `vllm` + `Router` | P/D 分离三角色（`Prefill` + `Decode` + `Router`）+ `scheduler-plugins` Gang + `discovery.headlessService` + `volumes[roles=[router]]` + 动态移除角色回收 | 2× RTX 5090 | 3 角色全 `Ready`（`resolvedTotalGPUs=2`）；`Router` 挂载角色专属配置卷并接收 `PREFILL_SERVICE_URL` / `DECODE_SERVICE_URL`；仅 `Router` 携带 `serving=true`；真实 `/v1/chat/completions` 经主 Service → Router → GPU 后端返回成功；`scheduler-plugins` `PodGroup` 与 `<name>-workers` Headless Service 就绪；移除 `router` 后孤儿 Deployment/Service 自动回收且 `decode` 接管 `serving=true` |
| **T08** | `Qwen2.5-0.5B-Instruct` + Native Sidecar + InitContainer | `vllm` + Native Sidecar | Kubernetes 原生 Sidecar（`readyCheck` 阻塞引擎启动）+ `initContainers` + `shareModelVolume` + Sidecar 端口暴露 | 1× RTX 5090 | Sidecar 渲染在 `initContainers` 且 `restartPolicy=Always`、`startupProbe` 生效；`initContainer` 写入共享卷标记；主引擎等待 Sidecar 就绪后启动并 `Ready`；`/v1/chat/completions` 与 Sidecar 暴露端口 Service 均返回 200 |
| **T09** | `Qwen2.5-0.5B` (vLLM) + `Qwen3-0.6B` (SGLang) + `llm-d-sim` (Shadow/Fallback) | 混合引擎（`vllm` + `sglang` + `custom`） | `InferenceRoute` 1:N 多池权重灰度（70/30）+ 影子镜像（`mirrors`）+ 多逻辑模型名（`modelNames`）+ `autoFailover` 故障切流 + `ExposureConflict` 冲突检测 | 2× RTX 5090 | 经 `shared` Gateway HTTPS 发送批量真实请求，验证流量按权重分发到 vLLM 与 SGLang 两个真实 GPU 池且返回真实生成文本；验证多 `modelNames` 均路由生效；将主池 `suspend=true` 后验证 `autoFailover` 100% 切流至 `fallback` 且零 5xx；开启后端重叠 `spec.expose` 验证 `ExposureConflict=True` 告警 |
| **T10** | `llm-d-inference-sim` + Custom Worker | `custom` | Kueue `LocalQueue` 队列准入（标准 `kueue.x-k8s.io/queue-name` 标签）+ `Preemptible` 抢占容忍 + `Worker` 辅助角色 + `script` 启动 | 0 GPU | 创建绑定 `training-cpu` 的 `LocalQueue`；验证 Kueue 准入放行并达到 `Ready`；验证 `Worker` 角色独立运行、`Spot` 容忍与 `RollingUpdate(maxSurge=1,maxUnavailable=0)` 策略；调用 `/v1/chat/completions` 返回模拟推理结果 |
| **T11** | `Qwen2.5-0.5B-Instruct` | `vllm` | `modelSource.storageUri`（内置 `model-fetcher` InitContainer 动态拉取模型到 EmptyDir） | 1× RTX 5090 | 使用 `storageUri` + `fetcherImage` 由 `model-fetcher` InitContainer 下载模型至 `/models`；主引擎只读挂载 `/models` 并启动 `vllm` 达到 `Ready`，完成真实 `/v1/chat/completions` 推理 |
| **T12** | 负向、跨命名空间授权与缺失 CRD 优雅降级 | 全引擎 | 缺失 Flavor 降级、跨命名空间 `ReferenceGrant` 拒绝→放行、缺失 LWS/KEDA CRD 优雅降级、安全策略拦截 | 0 GPU | 1) 缺失 `flavorRef` → `Phase=Degraded / FlavorUnavailable` 且零工作负载；2) 跨命名空间 `InferenceRoute` 先拒（`CrossNamespaceDenied`），创建匹配 `ReferenceGrant` 后立即 `Ready`；3) 创建 `workloadMode: MultiNode` 与 `autoscaling` 部署，在无 LWS/KEDA CRD 集群上上报清晰降级 Condition 且控制器零报错崩溃 |

---

## 5. 自动化 Envtest E2E 补充矩阵（[`test/e2e/model_matrix_test.go`](../test/e2e/model_matrix_test.go)）

针对 `bz1-dev1` 未安装 `LeaderWorkerSet`、`KEDA`、`InferenceObjective`/`InferenceModelRewrite` 或默认关闭 Dedicated EPP 的场景，在 envtest E2E 中新增 `model_matrix_test.go` 进行全流程闭环校验：

| 编号 | 覆盖场景 | 核心断言 |
| --- | --- | --- |
| **M01** | 多机 `vllm`（Ray）& `vllm-mp`（原生 MP）`LeaderWorkerSet` | `workloadMode: Auto`（`TP=4, PP=2, 4 GPU/node`）自动推导 2 节点 LWS；Leader/Worker 命令、探针分离、`--headless`、`/dev/shm`、Headless Discovery、`resolvedTotalGPUs` |
| **M02** | 多机 `sglang`（`dist-init-addr`）+ `triton`（`/v2/health/ready`）+ CPU-only Embedding | 校验 SGLang 默认命令与 `--host=0.0.0.0`、多机参数、Triton 专属健康路径与 `--model-repository`、CPU-only `gpus=0` |
| **M03** | 异构多机 P/D 分离（单机 Prefill + 多机 LWS Decode + 带 ConfigMap 卷的 Router） | 校验 Router 角色专属 `volumes[]` / `initContainers[]` / `sidecars[]` 挂载、异构 Flavor 合并、每角色独立 `status.roles[]` 与动态孤儿回收 |
| **M04** | Dedicated EPP（`InferencePool` + `InferenceObjective` + `InferenceModelRewrite` + EPP RBAC）+ KEDA（跨午夜 Cron + 缩零 + 外部 Webhook 资源回读） | 校验全套 GAIE 对象、`ScaledObject` 跨午夜双触发器、SSA 副本不覆盖、以及缺 LWS CRD 时的明确降级 Condition |

---

## 6. 问题发现、修复与测试改进记录

### 6.1 实机测试发现并修复的代码缺陷与增强（共 9 项）

| 编号 | 触发用例 | 根因分析 | 修复内容与回归测试 |
| --- | --- | --- | --- |
| **#1** | `T12c` | 在未安装 `LeaderWorkerSet` CRD 的集群上创建 `MultiNode` 部署时，`applyOwnedLWS` 返回 `(false, nil)` 被忽略，导致对象永久停留在 `Phase=Starting / AllocatingResources` | [`internal/controller/applier.go`](../internal/controller/applier.go) 与 [`internal/controller/status.go`](../internal/controller/status.go) 补齐 `LeaderWorkerSetReady=False / LeaderWorkerSetCRDAbsent` Condition、Warning Event 并降级 `Phase=Degraded`（指纹命中时亦保留状态）；新增 `TestAbsentLeaderWorkerSetCRDDegradesCleanly` |
| **#2** | `T04` | `spec.securityContext.runAsNonRoot=true` + 自定义非 root UID 运行 PyTorch/vLLM 镜像时，`/etc/passwd` 无该 UID 导致 `torch._inductor` 调用 `getpass.getuser()` 抛出 `KeyError: 'getpwuid(): uid not found'` | [`pkg/compiler/pod_builder.go`](../pkg/compiler/pod_builder.go) 与 [`pkg/compiler/workload.go`](../pkg/compiler/workload.go) 在非 root 安全上下文下自动注入默认 `USER=inference` 与 `HOME=/tmp`（不覆盖用户自定义值）；新增 `TestLiveClusterFixRegressions` 与 `M02` |
| **#3** | 代码走查 / `M03` | `auxMatchesRole` 在 `leaderOnly: true` 时提前返回 `mn != MultiNodeRoleWorker`，短路跳过 `roles[]` 过滤 | [`pkg/compiler/pod_builder.go`](../pkg/compiler/pod_builder.go) 修正为仅在 `leaderOnly && mn == MultiNodeRoleWorker` 时返回 `false`，再校验 `roles[]`；新增单测覆盖 |
| **#4** | `T07` | `renderRouterDeployment` 未挂载指向 `Router` 角色的 `spec.volumes[]`、`initContainers[]` 与原生 `sidecars[]`，导致无法向 Router 注入路由配置卷 | [`pkg/compiler/workload.go`](../pkg/compiler/workload.go) 新增 `buildRouterVolumesAndAux` 挂载角色定向卷与辅助容器（不混入引擎全局卷）；通过 `T07` 实机与 `M03` E2E 验证 |
| **#5** | `T03` | `sglangProfile()` 缺失 `DefaultCommand`（NGC `/opt/nvidia/nvidia_entrypoint.sh` 报 `exec: --: invalid option`）、缺失 `--host=0.0.0.0` 与 `--served-model-name`，且使用已被 SGLang v0.5 报歧义的 `--pp=`；`tritonProfile()` 亦缺失 `DefaultCommand` | [`pkg/compiler/engine_profile.go`](../pkg/compiler/engine_profile.go) 为 `sglang` 补全 `["python3", "-m", "sglang.launch_server"]`、`--host=0.0.0.0`、`--served-model-name` 与规范 `--tp-size`/`--pp-size`；为 `triton` 补全 `["tritonserver"]`；`T03`/`T09` 实机 SGLang v0.5.17 零覆写通过 |
| **#6** | `T01`/`T03` | `bz1-dev1` 等多运行时 GPU 集群要求 GPU Pod 指定 `runtimeClassName: nvidia`，若仅支持顶层 `spec.scheduling.runtimeClassName` 则租户需反复手写且会误作用于 CPU `Router` 角色 | [`api/v1alpha1/clusterinferenceflavor_types.go`](../api/v1alpha1/clusterinferenceflavor_types.go)、[`pkg/compiler/flavor.go`](../pkg/compiler/flavor.go)、[`pkg/compiler/role_plan.go`](../pkg/compiler/role_plan.go) 与 [`pkg/compiler/pod_builder.go`](../pkg/compiler/pod_builder.go) 新增 `ClusterInferenceFlavor.spec.runtimeClassName`，仅透传至引用该 Flavor 的引擎角色而不影响 CPU Router；通过 `T01`/`T07`/`M01`/`M03` 验证 |
| **#7** | `T08` | `hardenedAuxSecurityContext()` 与 `model-fetcher` 强制 `RunAsNonRoot: true`，但当 GPU 引擎 Pod 未设 `runAsUser` 时未给辅助容器分配非 root UID，导致 `busybox`/`python` 等 root 默认镜像触发 `CreateContainerConfigError` | [`pkg/compiler/pod_builder.go`](../pkg/compiler/pod_builder.go) 在 Pod 未指定非零 `runAsUser` 时为辅助容器自动分配标准非 root UID/GID `65532`（若 Pod 已指定非零 UID 则继承 Pod UID）；通过 `T08`/`T11` 实机与 `M03` E2E 验证 |
| **#8** | `T08` | `diagnosePodContainers` 仅在普通 `ContainerStatuses` 上识别 `CreateContainerConfigError` / `CreateContainerError`，漏诊了 `InitContainerStatuses`（涵盖 `initContainers`、`model-fetcher` 与 K8s 1.29+ 原生 Sidecar） | [`internal/controller/diagnosis.go`](../internal/controller/diagnosis.go) 补全 `InitContainerStatuses` 的 `CreateContainerConfigError`/`CreateContainerError` 诊断并上报 `Degraded / InitContainerFailed`；新增单测与 `M04` E2E |
| **#9** | `T11b` | `buildVLLMCommonArgs`/`sglangProfile`/`tritonProfile` 无条件前置 `--model=/models` 与 `--served-model-name=<svc.Name>`，当用户通过 `extraArgs` 显式覆盖模型路径或共享服务名时，vLLM v0.34+ 因重复 `--model` 标志报错 | [`pkg/compiler/engine_profile.go`](../pkg/compiler/engine_profile.go) 与 [`pkg/compiler/pod_builder.go`](../pkg/compiler/pod_builder.go) 透传 `ExtraArgs` 并自动去重已被覆盖的 `--model`、`--model-path`、`--model-repository`、`--served-model-name`；通过 `T11b`/`T09` 实机验证 |

### 6.2 测试设计改进记录

1. **模型拉取镜像源优化**：`hf-mirror.com` 存在出口限速（~450 KB/s），改为 ModelScope 并发 8MB 分片重试下载，4 套真实开源模型权重（合计 ~5.6GB）完整稳定落盘至 RWX `models-pvc`。
2. **Gateway HTTPS 测试补充 TLS SNI**：`agentgateway` `shared` 监听 `*.dev1.bz1.paratera.com:2233` 需匹配 TLS SNI，在探测脚本中通过自定义 `SNIHTTPSConnection` 显式传递 SNI 与 `X-Gateway-Model-Name`，成功打通真实 HTTPS 推理链路。
3. **`T11` 拆分为 `T11a` + `T11b`**：由于集群未预置解析 `--source`/`--target` 的第三方 storage-initializer 镜像，将 `T11` 细化为 `T11a`（验证 `modelSource.storageUri` + `credentialsSecretRef` + `model-fetcher` 安全契约与 SSRF 拦截）与 `T11b`（经 `initContainers` 动态 HTTP 拉取模型至 `emptyDir` 后启动真实 GPU vLLM 推理）。
4. **遵循安全挂载路径与真实 GPU 滚动超时**：遵循 CRD CEL 系统路径保护将 `T07`/`M03` Router 配置卷挂载点从 `/etc/router` 调整为 `/app/router`；将 `T07` 动态移除 `Router` 后 `Decode` GPU Pod 零中断滚动的等待超时由 `60s` 放宽至 `240s`（实测 108s 收敛）。

### 6.3 最终验收结果汇总

| 编号 | 场景 | 结果 | 关键实测证据 |
| --- | --- | --- | --- |
| **T01** | `Qwen2.5-0.5B` + `vllm` 1-GPU + Flavor `runtimeClassName` + Gateway HTTPS | **PASS** | Service 返回 `'PONG!'`，Gateway HTTPS 返回 `'4'`，`/metrics` 57KB，`gpuType=NVIDIA-GeForce-RTX-5090` / `gpus=1`，`spec` 未改写 |
| **T02** | `Qwen2.5-1.5B` + `vllm` **TP=2** + Volcano Gang + PDB + NetPol | **PASS** | 真实 2 卡 TP=2 推理返回 `'Paris'`，`resolvedTotalGPUs=2`，Volcano `PodGroup`/`PDB`/`NetworkPolicy` 就绪 |
| **T03** | `Qwen3-0.6B` + **`sglang` 原生零覆写** + `podLabels` + 端口暴露 | **PASS** | 零手工 `command`/`--host`/`--tp`/`--pp` 覆写直接就绪，返回 Qwen3 `<think>` 推理输出，暴露 `metrics` Service |
| **T04** | `BAAI/bge-small-en-v1.5` + `vllm` 纯 CPU + **非 root（零手工 `USER/HOME`）** | **PASS** | `resolvedTotalGPUs=0`，`/v1/embeddings` 返回真实 384 维归一化向量（`norm=1.0000`） |
| **T05** | `Qwen2.5-0.5B` → `Qwen3-0.6B` 滚动热切换模型（`maxSurge=1, maxUnavailable=0`） | **PASS** | `currentRevision` `f5f1c087 → 0b79e3be` 无中断滚动，推理输出从 Qwen2.5 切换为 Qwen3 思考输出 |
| **T06** | `ttlSecondsAfterReady` 自动停机 + 恢复 + 手动 `suspend` 启停 | **PASS** | `LifecycleAutoStopped=True` / `Stopped` / `endpoints` 清空释放 GPU；清除 TTL 与手动 `suspend` 恢复后均正常推理 |
| **T07** | P/D 分离（Prefill + Decode + ConfigMap Router）+ `scheduler-plugins` Gang + 动态孤儿回收 | **PASS** | 经主 Service → Router → Prefill+Decode 返回 `'The result of adding 5 and 7 is 12.'`（`X-PD-Router: prefill+decode`）；移除 Router 后孤儿自动清理且 Decode 接管 `serving=true` |
| **T08** | `Qwen2.5-0.5B` + K8s 原生 Sidecar（`readyCheck` + UID `65532`）+ `InitContainer` + 暴露端口 | **PASS** | Sidecar `restartPolicy=Always` + `startupProbe`，暴露端口返回 `init-done \| model-visible`，GPU vLLM 正常推理 |
| **T09** | `InferenceRoute` 1:N 多引擎（vLLM 70% + SGLang 30% + Sim Mirror/Failover）via Gateway HTTPS | **PASS** | 10/10 HTTPS 200 跨双 `modelNames` 同时命中 vLLM（`chatcmpl-*`）与 SGLang（UUID）真实 GPU 池；检出 `DuplicateSingleServiceExposure`；双主池停机后 100% 自动切流至 Fallback |
| **T10** | `llm-d-inference-sim` + Kueue `LocalQueue` + `Preemptible` + `Worker` + `script` | **PASS** | Kueue 准入放行，`Preemptible` `1/0` 策略与自定义 `Worker` 角色就绪，推理返回 `hello-t10` |
| **T11** | `storageUri` 安全契约/SSRF 拦截（`T11a`）+ 动态 HTTP 拉取权重 GPU vLLM 推理（`T11b`） | **PASS** | Metadata SSRF 被 Webhook 拦截，`model-fetcher` 渲染 `RunAsUser=65532` / `0400` Secret；`T11b` 动态拉取并完成 GPU vLLM 推理 |
| **T12** | 缺失 Flavor 降级 + 跨命名空间 `ReferenceGrant` 拒绝→放行 + 缺失 LWS/KEDA CRD 降级 | **PASS** | `FlavorUnavailable`（0 工作负载）、`CrossNamespaceDenied → Ready`、`LeaderWorkerSetCRDAbsent`（`Degraded`）、`KEDACRDAbsent` 全部精确命中 |
| **M01–M04** | Envtest 全流程自动化矩阵（MultiNode Ray/vLLM-MP/SGLang、Triton、异构多机 P/D、InitContainer 诊断） | **PASS** | [`test/e2e/model_matrix_test.go`](../test/e2e/model_matrix_test.go) 4/4 `-race` 通过，`golangci-lint` 0 问题 |

