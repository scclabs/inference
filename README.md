# infersvc

`infersvc` 是面向 Kubernetes 集群的分布式大模型推理与训推协同编排 Operator（API 组 `infer.scclabs.dev/v1alpha1`）。它基于 Gateway API / `llm-d`（Gateway API Inference Extension）、`LeaderWorkerSet` 与 Volcano / scheduler-plugins `PodGroup` 编排异构推理工作负载，向上可选对接 `ModelHub` 与 `Workspace` `InstanceType`。

## 核心能力与 CRD

`infersvc` 由无 I/O 纯函数编译器 `pkg/inferpack` 与 `internal/controller` 组成，采用职责纯粹的分层设计（算力工作负载编排与商业计费/网关限流解耦）：

| CRD | 简称 | 作用域 | 说明 |
| --- | --- | --- | --- |
| `InferenceService` | `isvc` | Namespace | 推理模型池：编译为 `Deployment` / `LeaderWorkerSet`、Gang `PodGroup`、`Service`、`InferencePool` + `InferenceObjective` + `EPP`、`KEDA ScaledObject`、`PDB` 与 `NetworkPolicy` |
| `LoRABinding` | `lora` | Namespace | 将 LoRA 适配器热挂载到 `SharedMultiLoRA` 基座 `InferenceService`，更新 Base LoRA ConfigMap 并注册 EPP |
| `RolloutChannel` | `rchan` | Namespace | 协调 RL 在线采样（`TrainTask` 与 `RLRollout` `InferenceService`）的逐 Pod 并发排空、Sleep Level 1/2 显存卸载、NCCL/NIXL Rendezvous 权重广播与 KV 刷新 |
| `ModelRoute` | `mroute` | Namespace | 暴露逻辑模型名，编译为 Gateway API `HTTPRoute`（支持多后端权重、Fallback 与 Spot/故障自动切流 `autoFailover`） |

关键特性：
- **多拓扑与自定义引擎**：支持 `SingleNode`、`MultiNode`（vLLM Ray / SGLang + `LeaderWorkerSet`）、`Disaggregated`（Prefill + Decode 独立池与可选 `pd-router` 数据面协调器）、`Auto` 自动推导，以及 `vllm`/`sglang`/`triton`/`custom`（自定义 `command`/`args`/`workingDir`/`servingPort` 与标准 `INFERSVC_*`/RDMA 环境变量自动注入）。
- **大规模调度与韧性自愈**：原生支持 Volcano / scheduler-plugins Gang Scheduling `PodGroup`、Spot 抢占感知与先扩后缩（Surge-before-Evict）及 `ModelRoute` 自动故障转移、GPU/RDMA 节点故障检测自动摘流与驱逐自愈（`hardwareFaultHealing`）、结构化 Pod 失败根因诊断（`status.failureDiagnosis`），以及 `ttlSecondsAfterReady`/`idleStopSeconds` 自动关停。
- **零外部私有 CRD 强依赖与灵活模型源**：开箱即用原生支持直挂 `PVC`（含 `checkpointSubPath` 训练检查点热切换）、`storageUri` 远端拉取、独立 `LoRABinding.spec.adapterSource`（无需 ModelHub）以及 `emptyDir`（编译缓存盘）/`configMap`/`secret`/`csi` 多样化卷挂载；`ModelHub` 与 `Workspace InstanceType` 以端口/适配器（`internal/ports` + `internal/adapters`）按需开启（默认关闭）。
- **默认零信任安全与万级规模控制面**：Webhook 与 Reconciler 共用 `pkg/inferpack.SecurityPolicy`（SSRF/PromQL 跨租户防注入、镜像与 CSI 白名单、默认 RDMA `IB` 禁用隐式 `HostNetwork`、Rollout 仅允许 IP Pod Endpoint 与可选 mTLS/Bearer Token）；内置 `FingerprintCache` + `SpecHash` 稳态零写、`PodHealthIndex`/`NodeHealthIndex` O(1) 索引与四控制器统一三层分片（StatefulSet 自动序号感知）。
- **llm-d InferencePool、InferenceObjective 与 KEDA**：支持 Dedicated/Shared/Disabled EPP 模式与 GAIE `InferenceObjective` 优先级/SLO 映射；KEDA 缺失时清晰上报 `KEDACRDAbsent`，绝不错误回退至 CPU HPA。

## 快速开始

使用 Helm 安装 `infersvc`（要求 Kubernetes 1.28+）：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace
```

如需启用全部 4 个 CRD 的准入 Webhook（需已安装 `cert-manager`）及共享 EPP 模式：

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace \
  --set webhook.enabled=true \
  --set epp.defaultMode=Shared --set epp.shared.enabled=true
```

验证安装并创建推理服务样例（详见 [`config/samples/`](config/samples/)）：

```bash
kubectl -n infersvc-system get deploy,pod
kubectl get crd | grep infer.scclabs.dev
kubectl apply -f config/samples/infer_v1alpha1_inferenceservice.yaml
kubectl get isvc,lora,rchan,mroute -A
```

本地校验：

```bash
make manifests generate fmt vet && make check-consistency && make test-race && make fuzz && make lint && make helm-lint
```

## 文档索引

| 文档 | 内容 |
| --- | --- |
| [`docs/quickstart.md`](docs/quickstart.md) | 从安装到调用模型的快速入门（集群管理员与用户通用） |
| [`docs/architecture.md`](docs/architecture.md) | 控制器架构、拓扑编译（MultiNode / Disaggregated PD Router）、Gang 调度、硬件自愈、诊断与 RL 逐节点同步 |
| [`docs/crd.md`](docs/crd.md) | 4 个 CRD YAML 示例、关键 `status` 字段与跨命名空间策略 |
| [`docs/deployment.md`](docs/deployment.md) | 前置条件、Helm 安装与升级、Chart/Manager 参数与本地开发部署 |
| [`docs/operations.md`](docs/operations.md) | 观测命令与常见状态排查 |
| [`docs/development.md`](docs/development.md) | 目录结构、开发红线、本地校验命令与 CI/CD 发布 |
| [`docs/standalone-api-evolution.md`](docs/standalone-api-evolution.md) | 独立运行与纯机制化接口演进实施规范（分阶段 Workstream 落地手册） |

## 许可

Apache License 2.0，详见 [LICENSE](LICENSE)。
