# 快速入门

面向**集群管理员**与**推理服务用户**。按顺序执行即可完成「安装 → 定义规格 → 单文件直出网关 → 多池灰度路由」的演练。

## 1. 安装算子

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system
```

验证：

```bash
kubectl -n infersvc-system get deploy,pod
kubectl get crd | grep infer.scclabs.dev
```

预期输出 3 个 CRD：`clusterinferenceflavors`、`inferenceservices`、`modelroutes`。

## 2. 创建硬件规格与单文件直出推理服务

使用内置 `ClusterInferenceFlavor` + 原生 OCI `ImageVolume` + `spec.expose` 即可零外部依赖开箱部署并暴露网关：

```yaml
apiVersion: infer.scclabs.dev/v1alpha2
kind: ClusterInferenceFlavor
metadata:
  name: gpu-l20-1x
spec:
  cpu: "16"
  memory: 64Gi
  accelerator:
    resourceName: nvidia.com/gpu
    count: 1
---
apiVersion: infer.scclabs.dev/v1alpha2
kind: InferenceService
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
  expose:
    enabled: true
    modelNames: ["qwen3-8b"]
```

```bash
kubectl apply -f qwen3-8b.yaml
kubectl get cif,isvc qwen3-8b -w
```

## 3. 调用模型与多池灰度发布

集群内直连：

```bash
kubectl port-forward svc/qwen3-8b 8000:8000
curl -s localhost:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen3-8b","messages":[{"role":"user","content":"你好"}],"max_tokens":64}'
```

需要跨池权重灰度、多逻辑模型名汇聚或 Spot→Guaranteed `autoFailover` 时，关闭各池 `spec.expose` 并创建独立的 `ModelRoute`：

```yaml
apiVersion: infer.scclabs.dev/v1alpha2
kind: ModelRoute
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
    - serviceRef:
        name: qwen3-32b-spot
      weight: 90
    - serviceRef:
        name: qwen3-32b-canary
      weight: 10
  fallbackServiceRef:
    name: qwen3-32b-guaranteed-backup
```

## 4. 常用高阶样例

完整样例位于 [`config/samples/`](../config/samples/)：
- 内置规格 + OCI 原生镜像卷 + 单池快捷暴露：`infer_v1alpha2_clusterinferenceflavor.yaml`、`infer_v1alpha2_inferenceservice_oci_flavor.yaml`
- 单基座多 LoRA Sidecar 注入：`infer_v1alpha2_inferenceservice_multilora_sidecar.yaml`
- RL 后训练 Headless Worker 发现 + 对端端口放行：`infer_v1alpha2_inferenceservice_rl_headless.yaml`
- 自定义引擎 + Preemptible + Gang 调度 + 编译缓存卷 + 硬件自愈 + TTL 关停：`infer_v1alpha2_inferenceservice_custom.yaml`
- 生产加固（RollingUpdate + PDB + NetworkPolicy + 缩零）：`infer_v1alpha2_inferenceservice_hardened.yaml`
- 多机分布式（LWS + Ray / SGLang）：`infer_v1alpha2_inferenceservice_multinode.yaml`、`infer_v1alpha2_inferenceservice_sglang_multinode.yaml`
- Prefill/Decode 分离 + PD Router：`infer_v1alpha2_inferenceservice_disaggregated.yaml`
