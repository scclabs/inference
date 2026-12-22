# AGENTS.md — inference 开发红线

完整架构、CRD 字段、部署与开发指南见 [README.md](./README.md) 与 [docs/](./docs/)。

## 硬性规则

- **禁止手工编辑生成物**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`config/webhook/manifests.yaml`、`api/v1alpha1/zz_generated.*.go`、`charts/inference/templates/crd.yaml`。修改 `*_types.go` 或标记后执行 `make manifests generate`（自动同步 Chart CRD）。
- **保持与上游协议契约一致**：多机拓扑对齐 `LeaderWorkerSet`（`leaderworkerset.x-k8s.io`），成组调度对齐 Volcano / scheduler-plugins `PodGroup`，路由与推理扩展对齐 Gateway API / `llm-d` `InferencePool` + `InferenceObjective` + `InferenceModelRewrite` + EPP。
- **职责边界纯粹（Mechanism, not Policy）**：算子仅负责推理工作负载编排、调度、故障自愈与通用网络/发现机制，不在核心 CRD 内维护商业定价、租户形态枚举、Token 限流、微调资产目录或 RL 高频同步协议；全仓 Go 源码（`api/`、`cmd/`、`internal/`、`pkg/`）严禁出现外部私有平台域名；Pod 上仅保留标准 `app.kubernetes.io/{name,component}` 与可配置透传标签供外部计费/监控消费。
- **`flavorRef` 只读集群级规格**：无论指向内置 `ClusterInferenceFlavor` 还是下游 Go 宿主注入的外部 `spi.FlavorResolver`，均仅在内存中展开并回写 `status.flavor`，严禁改写用户 `spec`；缺失、未注册外部解析器或 API 未安装时以 `FlavorUnavailable` 降级且不渲染工作负载。
- **日志规范**：首字母大写、结尾不加句号、指明对象类型、键值对成对平衡。

## 校验命令

```bash
make manifests generate fmt vet
make check-consistency
make lint
make test-race                 # 或离线运行 go test ./...
make fuzz
make helm-lint helm-template
```
