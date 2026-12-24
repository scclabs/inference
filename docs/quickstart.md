# 快速入门

面向**集群管理员**与**推理服务用户**。按顺序执行即可完成「安装 → 定义规格 → 单文件直出网关 → 多池灰度路由」的演练。

## 1. 安装算子

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system
```

验证：

```bash
kubectl -n inference-system get deploy,pod
kubectl get crd | grep inference.scclabs.dev
```

预期输出 3 个 CRD：`clusterinferenceflavors`、`inferencedeployments`、`inferenceroutes`。

## 2. 创建硬件规格与单文件直出推理服务

使用内置 `ClusterInferenceFlavor`（原生 `resources` map）+ 原生 OCI `ImageVolume`（需 Kubernetes 1.33+ 或启用 `ImageVolume` 特性门控；旧版本集群可改用 `modelSource.pvc`）+ 统一 `spec.roles[]` 与 `spec.expose`，零外部依赖即可开箱部署并暴露网关：

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: ClusterInferenceFlavor
metadata:
  name: gpu-l20-1x
spec:
  resources:
    cpu: "16"
    memory: 64Gi
    nvidia.com/gpu: "1"
  nodeSelector:
    nvidia.com/gpu.product: NVIDIA-L20
---
apiVersion: inference.scclabs.dev/v1alpha1
kind: InferenceDeployment
metadata:
  name: qwen3-8b
  namespace: default
spec:
  flavorRef:
    name: gpu-l20-1x
  modelSource:
    ociImage: ghcr.io/models/qwen3-8b:fp8
  engine:
    type: vllm
    image: vllm/vllm-openai:v0.9.2
  roles:
    - name: serving
      kind: Serving
      replicas: 1
  expose:
    enabled: true
    modelNames: ["qwen3-8b"]
```

```bash
kubectl apply -f qwen3-8b.yaml
kubectl get cif gpu-l20-1x && kubectl get ideploy qwen3-8b -w
```

暂停与恢复（使用原生 `spec.suspend`）：

```bash
kubectl patch ideploy qwen3-8b --type=merge -p '{"spec":{"suspend":true}}'
kubectl patch ideploy qwen3-8b --type=merge -p '{"spec":{"suspend":false}}'
```

## 3. 调用模型与多池灰度发布

集群内直连：

```bash
kubectl port-forward svc/qwen3-8b 8000:8000
curl -s localhost:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen3-8b","messages":[{"role":"user","content":"你好"}],"max_tokens":64}'
```

需要跨池权重灰度、影子镜像流量（`mirrors`）、多逻辑模型名汇聚或 Spot→Guaranteed `autoFailover` 时，关闭各池 `spec.expose` 并创建独立的 `InferenceRoute`：

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: InferenceRoute
metadata:
  name: qwen3-32b-route
  namespace: default
spec:
  modelNames: ["Qwen/Qwen3-32B", "finance-lora"]
  gatewayRef:
    name: ai-gateway
    namespace: gateway-system
  autoFailover: true
  backends:
    - deploymentRef:
        name: qwen3-32b-spot
      weight: 90
    - deploymentRef:
        name: qwen3-32b-canary
      weight: 10
  mirrors:
    - deploymentRef:
        name: qwen3-32b-shadow
      percent: 5
  fallbackDeploymentRef:
    name: qwen3-32b-guaranteed-backup
```

## 4. 常用高阶样例

完整样例位于 [`config/samples/`](../config/samples/)：
- 内置规格 + OCI 原生镜像卷 + 单池快捷暴露：`inference_v1alpha1_clusterinferenceflavor.yaml`、`inference_v1alpha1_inferencedeployment_oci_flavor.yaml`
- 单基座多 LoRA 原生 Sidecar 注入（含 `readyCheck`）：`inference_v1alpha1_inferencedeployment_multilora_sidecar.yaml`
- RL 后训练 Headless Worker 发现 + `ports[].expose` 端口暴露与对端放行：`inference_v1alpha1_inferencedeployment_rl_headless.yaml`
- 自定义引擎 + `script` 启动脚本 + Preemptible + Gang 调度 + 编译缓存卷 + 硬件自愈 + TTL 关停：`inference_v1alpha1_inferencedeployment_custom.yaml`
- 生产加固（RollingUpdate + `securityContext` + PDB + NetworkPolicy + 缩零）：`inference_v1alpha1_inferencedeployment_hardened.yaml`
- 多机分布式（LWS + Ray / SGLang）：`inference_v1alpha1_inferencedeployment_multinode.yaml`、`inference_v1alpha1_inferencedeployment_sglang_multinode.yaml`
- Prefill/Decode 分离 + 异构多机 LWS + Router 角色：`inference_v1alpha1_inferencedeployment_disaggregated.yaml`、`inference_v1alpha1_inferencedeployment_vemlp_hetero_pd.yaml`
- 多池灰度 + 影子镜像 + 自动切流路由：`inference_v1alpha1_inferenceroute.yaml`、`inference_v1alpha1_inferenceroute_mirror_failover.yaml`
