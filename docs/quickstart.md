# 快速入门

面向**集群管理员**与**推理服务用户**。按顺序执行即可完成「安装 → 单文件直出推理服务 → 多版本网关灰度」的演练。

## 1. 安装算子

```bash
helm upgrade --install inference oci://ghcr.io/scclabs/charts/inference \
  --namespace inference-system --create-namespace \
  --set gateway.defaultName=ai-gateway --set gateway.defaultNamespace=gateway-system
```

验证：

```bash
kubectl -n inference-system get deploy,pod
kubectl get crd inferencedeployments.inference.scclabs.dev
```

## 2. 创建单文件直出推理服务

使用原生 OCI `ImageVolume`（或 `persistentVolumeClaim`）+ `spec.roles[]` + `spec.expose`，零外部依赖一键创建推理工作负载、`InferencePool`、EPP 与 Gateway `HTTPRoute`：

```yaml
apiVersion: inference.scclabs.dev/v1alpha1
kind: InferenceDeployment
metadata:
  name: qwen3-8b
  namespace: default
spec:
  volumes:
    - name: model
      mountPath: /models
      readOnly: true
      image:
        reference: ghcr.io/models/qwen3-8b:fp8
        pullPolicy: IfNotPresent
  roles:
    - name: serving
      replicas: 1
      image: vllm/vllm-openai:v0.9.2
      args:
        - --model=/models
        - --served-model-name=qwen3-8b
      resources:
        cpu: "16"
        memory: 64Gi
        nvidia.com/gpu: "1"
      nodeSelector:
        nvidia.com/gpu.product: NVIDIA-L20
  expose:
    modelNames: ["qwen3-8b"]
```

```bash
kubectl apply -f qwen3-8b.yaml
kubectl get ideploy qwen3-8b -w
```

挂起与恢复（`spec.suspend`）：

```bash
kubectl patch ideploy qwen3-8b --type=merge -p '{"spec":{"suspend":true}}'
kubectl patch ideploy qwen3-8b --type=merge -p '{"spec":{"suspend":false}}'
```

## 3. 调用模型与多池金丝雀灰度

集群内直连：

```bash
kubectl port-forward svc/qwen3-8b 8000:8000
curl -s localhost:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen3-8b","messages":[{"role":"user","content":"你好"}],"max_tokens":64}'
```

需要跨多个版本化 `InferenceDeployment` 做权重灰度或影子镜像时，直接使用上游标准 Gateway API `HTTPRoute` 绑定各池的 `ipool-<name>`：

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: qwen3-32b-route
  namespace: default
spec:
  parentRefs:
    - name: ai-gateway
      namespace: gateway-system
  rules:
    - matches:
        - path:
            type: PathPrefix
            value: /v1
          headers:
            - name: X-Gateway-Model-Name
              value: Qwen/Qwen3-32B
      backendRefs:
        - group: inference.networking.k8s.io
          kind: InferencePool
          name: ipool-qwen3-32b-v1
          port: 8000
          weight: 90
        - group: inference.networking.k8s.io
          kind: InferencePool
          name: ipool-qwen3-32b-v2
          port: 8000
          weight: 10
```

## 4. 常用高阶样例

完整样例位于 [`config/samples/`](../config/samples/)：
- 单机极简 PVC 部署：`inference_v1alpha1_inferencedeployment.yaml`
- OCI 原生镜像卷 + KEDA（Prometheus + 本地时区 Cron + 缩容防抖）+ HA EPP + 1:1 网关暴露：`inference_v1alpha1_inferencedeployment_oci_keda.yaml`
- 多机 `LeaderWorkerSet`（`groupSize: 2` + `worker` Ray 异构命令 + `rollout`）：`inference_v1alpha1_inferencedeployment_multinode.yaml`
- 异构多机 P/D 分离（独立 `sglang-router` 协调器模式 + Volcano Gang 调度）：`inference_v1alpha1_inferencedeployment_pd_router.yaml`
- 异构多机 P/D 分离（`llm-d` 官方无 Router 模式：EPP `configMapRef` + `leaderOnly` 原生 Routing Sidecar）：`inference_v1alpha1_inferencedeployment_pd_llmd_sidecar.yaml`
- RL 训推协同 Headless Worker 发现 + `ports[].expose` 全节点同步端口：`inference_v1alpha1_inferencedeployment_rl_headless.yaml`
