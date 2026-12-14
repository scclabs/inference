# 快速入门

面向**集群管理员**与**推理服务用户**。按顺序执行即可完成「安装 → 创建服务 → 调用模型 → 进阶配置」的演练。

## 1. 安装算子

```bash
helm upgrade --install infersvc oci://ghcr.io/scclabs/charts/infersvc \
  --namespace infersvc-system --create-namespace
```

验证：

```bash
kubectl -n infersvc-system get deploy,pod
kubectl get crd | grep infer.scclabs.dev
```

预期输出 4 个 CRD：`inferenceservices`、`lorabindings`、`rolloutchannels`、`modelroutes`。

## 2. 创建第一个推理服务

支持 `vllm`、`sglang`、`triton` 与 `custom` 自定义镜像引擎；模型源支持 `pvcName`（含 `checkpointSubPath`）、`storageUri` 或 `ModelHub` `name`：

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: InferenceService
metadata:
  name: qwen3-32b
  namespace: default
spec:
  engine:
    type: vllm
    image: vllm/vllm-openai:latest
  modelRef:
    pvcName: models-pvc
    subPath: Qwen3-32B
  topology:
    replicas: 1
    tensorParallelSize: 2
    resourcesPerWorker:
      gpus: 2
```

```bash
kubectl apply -f qwen3-32b.yaml
kubectl get isvc qwen3-32b -w
```

## 3. 调用模型与对外发布

集群内直连：

```bash
kubectl port-forward svc/qwen3-32b 8000:8000
curl -s localhost:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"qwen3-32b","messages":[{"role":"user","content":"你好"}],"max_tokens":64}'
```

对外发布通过独立的 `ModelRoute`（支持多后端权重灰度与 `fallbackServiceRef` + `autoFailover`）：

```yaml
apiVersion: infer.scclabs.dev/v1alpha1
kind: ModelRoute
metadata:
  name: qwen3-32b-route
  namespace: default
spec:
  modelName: Qwen/Qwen3-32B
  gatewayRef:
    name: shared
    namespace: gateway-system
  backends:
    - serviceRef:
        name: qwen3-32b
      weight: 100
```

## 4. 常用高阶样例

完整样例位于 [`config/samples/`](../config/samples/)：
- 自定义引擎 + Gang 调度 + 编译缓存卷 + 硬件自愈 + TTL 关停：`infer_v1alpha1_inferenceservice_custom.yaml`
- 集群标准机型引用：`infer_v1alpha1_inferenceservice_instancetyperef.yaml`
- 多机分布式（LWS + Ray）：`infer_v1alpha1_inferenceservice_multinode.yaml`
- Prefill/Decode 分离 + PD Router：`infer_v1alpha1_inferenceservice_disaggregated.yaml`
- RL 逐 Pod 权重同步 + Sleep Level 2 + Rendezvous：`infer_v1alpha1_rolloutchannel.yaml`
- 多租户 LoRA 热挂载：`infer_v1alpha1_lorabinding.yaml`
