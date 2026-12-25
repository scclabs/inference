# AGENTS.md — inference 开发红线

完整架构、CRD 字段、部署与开发指南见 [README.md](./README.md) 与 [docs/](./docs/)。

## 硬性规则

- **禁止手工编辑生成物**：`config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`config/webhook/manifests.yaml`、`api/v1alpha1/zz_generated.*.go`、`charts/inference/templates/crd.yaml`。修改 `*_types.go` / `*_spec.go` / `*_status.go` 或标记后执行 `make manifests generate`（自动同步 Chart CRD）。
- **单一 CRD 与零黑盒推导**：全仓仅维护唯一核心 CRD `InferenceDeployment`（`inference.scclabs.dev/v1alpha1`）。禁止引入 `TP/PP` 参数代拼、硬编码角色 `kind` 枚举或重复包装原生 K8s 资源/网关路由的派生 CRD；`groupSize=1` 编译为 `Deployment`，`groupSize>=2` 编译为 `LeaderWorkerSet`，多版本灰度直接使用上游标准 Gateway API `HTTPRoute`。
- **保持与上游协议契约一致**：多机拓扑对齐 `LeaderWorkerSet`（`leaderworkerset.x-k8s.io`），成组调度对齐 Volcano / scheduler-plugins `PodGroup`，路由与推理扩展对齐 Gateway API / `llm-d` `InferencePool` + `InferenceObjective` + `InferenceModelRewrite` + EPP，弹性对齐 KEDA `ScaledObject`。
- **职责边界纯粹（Mechanism, not Policy）**：算子仅负责推理工作负载编排、调度、故障自愈与通用网络/发现机制，不在 CRD 内维护商业定价、租户形态枚举、Token 限流或微调资产目录；全仓 Go 源码（`api/`、`cmd/`、`internal/`、`pkg/`）严禁出现外部私有平台域名；Pod 上仅保留标准 `app.kubernetes.io/{name,component,managed-by}`、算子机制标签与可配置透传标签。
- **日志规范**：首字母大写、结尾不加句号、指明对象类型、键值对成对平衡。

## 校验命令

```bash
make manifests generate fmt vet
make check-consistency
make lint
make test-race                 # 或离线运行 go test ./...
make fuzz
make test-e2e
make helm-lint helm-template
```
