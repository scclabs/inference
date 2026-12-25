# 开发与发布

## 目录结构

```text
cmd/main.go, config.go         独立运行 Manager CLI 入口（支持 --config YAML + 生产 JSON 日志，薄封装 pkg/manager）
api/v1alpha1/                  单一核心 CRD Schema（InferenceDeployment 按 types/spec/status 拆分，内置 CEL XValidation）与 common_types.go
pkg/manager/                   公开可嵌入 Manager 装配助手（RegisterControllers、CacheOptions、Options）
pkg/compiler/                  无 I/O 纯函数编译器（compile、validate、pod_builder、resources、volumes、scheduling、workload、lws_types、role_plan、llmd、gang、gateway、autoscaling、pdb、probes、lifecycle、security）
internal/controller/           InferenceDeploymentReconciler、轻量指纹缓存、原生 FieldIndexer Pod/Node 索引、LWS 整组故障摘流、统一 applier/status 与单一 Validating Webhook
internal/metrics/              默认低基数聚合 Prometheus 指标（inference_deployments_by_phase）与可选单实例明细指标
config/                        Kustomize CRD、RBAC、Validating Webhook 与 samples/ 清单
charts/inference/              Helm Chart（ConfigMap --config 配置化，CRD 通过 hack/sync-helm-crd.sh 自动同步，含 values-production.yaml / values-external-webhook.yaml 预设与 watchNamespaces 最小权限 RBAC）
test/samples/                  envtest 样例与 CEL Schema 校验测试
test/e2e/                      envtest 端到端功能、安全负向与自愈回收测试套件
```

## 规则

- 严禁手工编辑生成物：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`config/webhook/manifests.yaml`、`api/v1alpha1/zz_generated.*.go`、`charts/inference/templates/crd.yaml`。
- 修改 `*_types.go` / `*_spec.go` / `*_status.go` 或 RBAC/Webhook 注解后，运行 `make manifests generate`（会自动同步 Chart CRD）。
- 全仓 Go 源码（`api/`、`cmd/`、`internal/`、`pkg/`）严禁出现外部私有平台域名（由 `hack/check-consistency.sh` 守护）。
- 遵循 Kubernetes 日志规范：首字母大写、结尾不加句号、指明对象类型、键值对成对平衡。

更多约束见 [`AGENTS.md`](../AGENTS.md)。

## 本地校验

```bash
make manifests generate fmt vet
make check-consistency
make lint
govulncheck ./...
make test-race                 # 含竞态检测的单元测试与 envtest
make fuzz                      # 原生模糊测试冒烟校验
make test-e2e                  # envtest 端到端集成测试
make helm-lint helm-template
```

## 发布

推送 `v<major>.<minor>.<patch>` tag（或在 `main` 分支手动触发并传入 `version`）将运行 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，构建并推送：

- 多架构镜像：`ghcr.io/scclabs/inference:<version>`（`linux/amd64`、`linux/arm64`）与 `:latest`
- OCI Helm Chart：`oci://ghcr.io/scclabs/charts/inference:<version>`
