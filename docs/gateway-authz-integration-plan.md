# `inference` × `gateway-authz` OpenAI API Key 认证与访问控制落地方案

## 1. 背景与目标

在多租户 Kubernetes 集群（如 `bz1-dev1` 的 `team-a` 项目命名空间）中，`InferenceDeployment` 通过标准 Gateway API `HTTPRoute` 对外提供 OpenAI 兼容推理接口（`/v1/models`、`/v1/chat/completions` 等）。为在不破坏 `inference`「纯机制不绑策略（Mechanism, not Policy）」与最小权限 RBAC 的前提下，向项目租户提供生产级 API Key 鉴权与源 IP 管控，决定复用同生态的网关无关 `ext_authz` 组件 **`scclabs/gateway-authz`**，形成如下端到端架构：

```text
Client (Authorization: Bearer sk-... / X-Api-Key: sk-...)
  │
  ▼ HTTPS (TLS Terminate)
Gateway (gateway-system/shared, agentgateway)
  │  └─ AgentgatewayPolicy (gRPC ext_authz v3 -> gateway-authz:9001, FailClosed)
  │       ├─ 1. HTTPAccessPolicy IP CIDR 校验（支持 Service / Route / InferencePool）
  │       ├─ 2. Bearer / Basic 凭证校验（常量时间 SHA-256，支持明文与 sha256: 哈希 + 单 Key expires）
  │       ├─ 3. 默认剥离 Authorization / X-Api-Key，注入可信 X-Auth-Key-Id / X-Auth-Namespace / X-Auth-Route
  │       └─ 4. 失败返回 OpenAI 兼容 JSON 401/403
  ▼
HTTPRoute (team-a/ideploy-route-<name>, 携带 auth.scclabs.dev/{mode,secret,strip-authorization})
  ▼
ClusterIP Service (<name>) 或 GAIE InferencePool (ipool-<name>) ──► Serving Pods
```

## 2. 架构边界与设计原则

1. **职责边界清晰**：
   - `inference` 仅提供轻量声明式路由鉴权契约（`spec.expose.auth`）与安全双端校验，**不托管 Secret 生命周期**，不新增 `secrets` 写权限（RBAC 维持 `secrets: [get]` 最小只读权限）。
   - `gateway-authz` 统一承担 `HTTPRoute` / `GRPCRoute` 的 `ext_authz` 认证（`Basic` / `Bearer` + `X-Api-Key`）与 `HTTPAccessPolicy` 源 IP 访问控制。
   - **拓扑约定**：因 `gateway-authz` 按 `Host`（`:authority`）索引路由，单个独立鉴权的 `InferenceDeployment` 应使用独立子域名（如 `<svc>.<namespace>.<domain>`，与 `workspace-httproute-policy` 天然一致）。
2. **纵深零信任（Fail-Closed）**：
   - 凭据 Secret 必须为同命名空间 `Opaque` 类型且显式携带 `auth.scclabs.dev/credentials=true` 标签，严格与 Pod 挂载授权标签 `inference.scclabs.dev/allow-mount=true` 隔离，杜绝借 `HTTPRoute` 探测 `service-account-token`、TLS 证书或其他非授权 Secret。
   - `spec.expose.auth` 变更仅更新 `HTTPRoute`，不纳入 `RevisionHash`，绝不触发 GPU 工作负载 Pod 滚动重启。

## 3. 详细改动清单

### 3.1 `scclabs/gateway-authz` 增强

1. **支持 GAIE `InferencePool` 后端匹配**：
   - 在 `internal/authz/authz.go` 的 `RoutePolicy` 新增 `BackendInferencePools []string` 及 `extractBackendInferencePools()`，识别同命名空间 `group: inference.networking.k8s.io, kind: InferencePool` 的 `backendRefs`。
   - 在 `HTTPAccessPolicy` CRD（同步更新 `deploy/crds/auth.scclabs.dev_httpaccesspolicies.yaml` 与 `charts/gateway-authz/templates/crds/auth.scclabs.dev_httpaccesspolicies.yaml`）新增 `spec.targetInferencePoolNames []string`。
   - 更新 `AccessPolicy.matchesRoute()`：仅当 `targetRouteNames`、`targetServiceNames`、`targetInferencePoolNames` 均为空时才作为命名空间级全局策略；任意字段存在非法空项时保持 Fail-Closed（`DenyAll`）。
2. **支持 `bearer` 模式 SHA-256 哈希存储与单 Key 过期时间**：
   - 保持 100% 向下兼容既有 `token` 与 `key-id:token` 明文格式。
   - `data["tokens"]` 每行扩展支持：
     - `<key-id>:sha256:<64-hex>` / `sha256:<64-hex>`（预哈希 SHA-256 摘要，避免明文 API Key 落盘，零 bcrypt 延迟）；
     - 可选空白分隔属性 `expires=<RFC3339>` 或 `expiresAt=<RFC3339>`（过期自动拒绝；属性语法或哈希非法时 Fail-Closed 跳过该行并告警，绝不回退为字面量明文匹配）。
   - `bearerEntry` 内存仅保留 `[32]byte` SHA-256 摘要与可选 `*time.Time`，校验时全量常量时间比对，避免暴露密钥存在性与位置。
3. **测试与文档**：
   - 在 `internal/authz/authz_test.go` 补充哈希 Token、非法哈希拦截、单 Key 过期/未过期、非法过期时间 Fail-Closed、`targetInferencePoolNames` 匹配与跨命名空间忽略单测。
   - 在 `test/e2e/cluster_e2e_test.go` 补充 `bz1-dev1` 实机哈希 Bearer Token、过期 Key 拒绝与 `InferencePool` `HTTPAccessPolicy` 验证用例。
   - 更新 `README.md`。

### 3.2 `scclabs/inference` 增强

1. **CRD Schema（`api/v1alpha1/`）**：
   - 在 `api/v1alpha1/common_types.go` 新增常量：`LabelAuthCredentials`（`auth.scclabs.dev/credentials`）、`AnnotationAuthMode`、`AnnotationAuthSecret`、`AnnotationAuthStripAuthorization` 与枚举 `ExposeAuthMode`（`Bearer` / `Basic`）。
   - 在 `api/v1alpha1/inferencedeployment_spec.go` 新增 `ExposeAuthSpec`（`mode`、`secretRef`、`stripAuthorization`）并挂载到 `ExposeSpec.Auth`。
   - 添加 Kubernetes CEL `XValidation` 规则：
     - `spec.expose.auth.secretRef.name` 必填非空；
     - 当 `spec.expose.auth` 存在时，禁止在 `spec.expose.routeAnnotations` 中重复设置 `auth.scclabs.dev/{mode,secret,strip-authorization}`。
   - 通过 `make manifests generate` 重新生成 CRD、DeepCopy 与 Helm Chart CRD。
2. **无 I/O 纯函数编译器（`pkg/compiler/`）**：
   - `pkg/compiler/gateway.go`：
     - `validateServiceExposeSpec()` 校验 `expose.Auth` 模式合法性、Secret 名称格式与注解冲突；
     - `renderServiceHTTPRoute()` 自动将 `ExposeAuthSpec` 编译为 `auth.scclabs.dev/mode`（`bearer`/`basic`）、`auth.scclabs.dev/secret` 与 `auth.scclabs.dev/strip-authorization`（`Bearer` 默认 `"true"`，`Basic` 默认 `"false"`）；
     - 新增辅助函数 `ExposeAuthSecretName(svc)` 同时覆盖结构化 `spec.expose.auth.secretRef.name` 与手工 `routeAnnotations["auth.scclabs.dev/secret"]`。
   - `pkg/compiler/compile.go`：`hashNonTemplateSpec()` 纳入 `spec.expose`（含 `auth`）以确保独立 SDK `Compile()` 生成的 `AnnotationSpecHash` 准确反映变更，同时不触碰 `RevisionHash`（不重启推理 Pod）。
3. **双端安全校验（`internal/controller/webhooks.go` & `inferencedeployment_controller.go`）**：
   - 保持 `inference` RBAC 最小只读（`secrets: [get]`），并在 Helm Chart（`charts/inference/templates/_helpers.tpl`）中于开启 `integrations.gateway.enabled` 或 `security.requireSecretMountLabel` 时同步授予 `secrets: [get]`，避免默认集群关闭 `requireSecretMountLabel` 时准入校验触发 `403 Forbidden`。
   - 在 Validating Webhook 与 Reconciler 同步新增 `validateExposeAuthSecret()`：
     - 若 `ExposeAuthSecretName(svc)` 非空且目标 Secret 存在：**强制要求** `sec.Type == Opaque` 且带标签 `auth.scclabs.dev/credentials=true`，否则直接拒绝（防跨类型/未授权 Secret 探测）；
     - 若目标 Secret 暂不存在（`NotFound`）：开启 `RequireSecretMountLabel` 时 Fail-Closed 拒绝；未开启时允许创建（兼容 GitOps 并发应用顺序），Webhook 返回提示性 Warning，同时 `gateway-authz` 在 Secret 就绪前保持 Fail-Closed `401`。
4. **测试、样例与文档**：
   - 补充 `pkg/compiler/compiler_test.go`、`internal/controller/controller_test.go`、`test/e2e/security_and_webhook_test.go`、`test/samples/samples_test.go`。
   - 更新 `docs/crd.md`、`docs/architecture.md`、`docs/operations.md`、`README.md`。

## 4. 集群部署、实机验证与 PR 合并计划

1. 本地全量校验：
   - `gateway-authz`：`go test -v -race ./...`、`go vet ./...`、`helm lint`、`helm template`。
   - `inference`：`make manifests generate fmt vet`、`make check-consistency`、`make lint`、`make test-race`、`make fuzz`、`make test-e2e`、`make helm-lint helm-template`。
2. 镜像构建与集群升级（`bz1-dev1`）：
   - 构建并推送多架构（`linux/amd64,linux/arm64`）测试镜像至 `ghcr.io/scclabs/gateway-authz` 与 `ghcr.io/scclabs/inference`。
   - 在 `bz1-dev1` 更新 `HTTPAccessPolicy` CRD 与 `gateway-system/gateway-authz` Deployment，升级 `inference-system` 的 `inference` Helm Release（保留现网全部 values）。
3. 实机端到端验证（`bz1-dev1`）：
   - 运行 `gateway-authz` 全量实机集群 E2E：`go test -v -tags=e2e_cluster -run '^TestClusterE2E_' -count=1 -timeout 10m ./test/e2e/...`。
   - 在 `team-a/team-a-llm` 启用 `spec.expose.auth`（`mode: Bearer`，使用 SHA-256 哈希 Token + 过期 Key）：
     - 验证无效/缺失/过期 Key 返回 OpenAI JSON `401`；
     - 验证 `Authorization: Bearer <key>` 与 `X-Api-Key: <key>` 返回 `200` 正常推理；
     - 验证非法 Secret（缺少 `auth.scclabs.dev/credentials=true` 或非 `Opaque`）被 `inference` Validating Webhook 拦截；
     - 验证 `spec.expose.auth` 变更不触发推理 Pod 重启；
     - 验证 `HTTPAccessPolicy` IP 管控生效。
4. PR 提交流程：
   - 分别提交 `scclabs/gateway-authz` 与 `scclabs/inference` PR，关联到当前会话，等待全部 GitHub Actions CI 变绿后合并。
