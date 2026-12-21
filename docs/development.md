# 开发与发布

## 目录结构

```text
cmd/main.go                    独立运行 Manager CLI 入口（薄封装 pkg/manager）
api/v1alpha1/*_types.go        3 个 CRD Schema（InferenceDeployment、InferenceRoute、ClusterInferenceFlavor）与 common_types.go
pkg/spi/                       公开可插拔 SPI 接口（ModelSourceResolver、FlavorResolver、ActivityProbe）
pkg/manager/                   公开可嵌入 Manager 装配助手（RegisterControllers、CacheOptions、Options）
pkg/compiler/                 无 I/O 纯函数编译器（Compile 管线、EngineProfile 注册表、拓扑、llm-d/EPP、Gang、探针、Gateway、KEDA 原生 Cron、安全策略）
internal/adapters/             内置零依赖实现（builtin、activity）与可选外部适配器（modelhub、workspace）
internal/controller/           2 个控制器调谐器、O(1) Pod/Node 内存索引、有界指纹缓存、水平分片与准入 Webhook
internal/metrics/              低基数聚合 Prometheus 指标与可选单服务明细指标
config/                        Kustomize CRD、RBAC、Webhook 与 samples/ 清单
charts/inference/               Helm Chart（CRD 通过 hack/sync-helm-crd.sh 自动同步）
test/samples/                  envtest 样例校验测试
```

## 规则

- 严禁手工编辑生成物：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`api/v1alpha1/zz_generated.*.go`、`charts/inference/templates/crd.yaml`。
- 修改 `*_types.go` 或 RBAC/Webhook 注解后，运行 `make manifests generate`（会自动同步 Chart CRD）。
- 核心包 `api/` 与 `pkg/` 严禁出现外部私有平台域名（由 `hack/check-consistency.sh` 守护）。
- 遵循 Kubernetes 日志规范：首字母大写、结尾不加句号、指明对象类型、键值对成对平衡。

更多约束见 [`AGENTS.md`](../AGENTS.md)。

## 本地校验

```bash
make manifests generate fmt vet
make check-consistency
make lint
make test-race                 # 含竞态检测的单元测试与 envtest
make fuzz                      # 原生模糊测试冒烟校验
make helm-lint helm-template
```

## 发布

推送 `v<major>.<minor>.<patch>` tag（或在 `main` 分支手动触发并传入 `version`）将运行 [`.github/workflows/release.yml`](../.github/workflows/release.yml)，构建并推送：

- 多架构镜像：`ghcr.io/scclabs/inference:<version>`（`linux/amd64`、`linux/arm64`）与 `:latest`
- OCI Helm Chart：`oci://ghcr.io/scclabs/charts/inference:<version>`

推送 tag 时还会创建对应的 GitHub Release：变更说明按 PR 自动生成（与上一个 tag 比较），并附上 `dist/inference-<version>.tgz`。Release 只在 tag 触发时创建；在 `main` 上手动触发只发布镜像与 Chart，不生成 Release。已有同名 Release 时该步骤跳过，不覆盖手工补充的内容。
