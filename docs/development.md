# 开发与发布

## 目录结构

```text
cmd/main.go, config.go         独立运行 Manager CLI 入口（支持 --config YAML + 生产 JSON 日志，薄封装 pkg/manager）
api/v1alpha1/                  3 个 CRD Schema（InferenceDeployment 按 types/spec/status 拆分、InferenceRoute、ClusterInferenceFlavor，内置 CEL XValidation）与 common_types.go
pkg/spi/                       公开可插拔 SPI 接口（ModelSourceResolver、FlavorResolver、FlavorWatchProvider、FlavorLabelProvider、ActivityProbe）
pkg/manager/                   公开可嵌入 Manager 装配助手（RegisterControllers、CacheOptions、Options）
pkg/compiler/                  无 I/O 纯函数编译器（compile、validate、pod_builder、resources、volumes、scheduling、workload、lws_types、flavor、role_plan、engine_profile、llmd、gang、gateway、autoscaling、networkpolicy、pdb、probes、lifecycle、security）
internal/adapters/             内置零外部依赖实现（builtin、activity 后台批量探针）
internal/controller/           2 个控制器调谐器、轻量指纹缓存、原生 FieldIndexer Pod/Node 索引、O(1) ReferenceGrantIndex、统一 applier/status 与准入 Webhook
internal/metrics/              默认低基数聚合 Prometheus 指标（inference_deployments_by_phase）与可选单实例明细指标
config/                        Kustomize CRD、RBAC、Webhook（Validating + Mutating CA 注入）与 samples/ 清单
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

推送 tag 时还会创建对应的 GitHub Release：变更说明按 PR 自动生成（与上一个 tag 比较），并附上 `dist/inference-<version>.tgz`。Release 只在 tag 触发时创建；在 `main` 上手动触发只发布镜像与 Chart，不生成 Release。已有同名 Release 时该步骤跳过，不覆盖手工补充的内容。
