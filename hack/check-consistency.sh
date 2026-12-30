#!/usr/bin/env bash
set -euo pipefail

# 1. Verify webhook paths match bidirectionally between config/webhook/manifests.yaml and
#    charts/inference/templates/webhook.yaml, no MutatingWebhookConfiguration remains, and
#    validating webhooks fail closed.
WEBHOOK_PATHS=$(grep -E "^[[:space:]]+path:[[:space:]]+/" config/webhook/manifests.yaml | awk '{print $2}' | sort -u)
CHART_WEBHOOK_PATHS=$(grep -E "^[[:space:]]+path:[[:space:]]+/" charts/inference/templates/webhook.yaml | awk '{print $2}' | sort -u)
if [ "$WEBHOOK_PATHS" != "$CHART_WEBHOOK_PATHS" ]; then
  echo "ERROR: webhook paths differ between config/webhook/manifests.yaml and charts/inference/templates/webhook.yaml" >&2
  diff -u <(printf '%s\n' "$WEBHOOK_PATHS") <(printf '%s\n' "$CHART_WEBHOOK_PATHS") >&2 || true
  exit 1
fi

if grep -q "MutatingWebhookConfiguration" config/webhook/manifests.yaml config/default/kustomization.yaml config/default/webhookcainjection_patch.yaml charts/inference/templates/webhook.yaml; then
  echo "ERROR: obsolete MutatingWebhookConfiguration found in webhook manifests" >&2
  exit 1
fi

if grep -q -- "--default-rdma-mode" config/manager/manager.yaml config/default/manager_webhook_patch.yaml; then
  echo "ERROR: obsolete --default-rdma-mode flag found in kustomize manager manifests" >&2
  exit 1
fi

if [ -x bin/kustomize ]; then
  bin/kustomize build config/default >/dev/null
elif command -v kustomize >/dev/null 2>&1; then
  kustomize build config/default >/dev/null
fi

if awk '
  /kind: ValidatingWebhookConfiguration/ { in_v=1; next }
  in_v && /failurePolicy: Ignore/ { found=1 }
  END { exit !found }
' config/webhook/manifests.yaml; then
  echo "ERROR: ValidatingWebhookConfiguration in config/webhook/manifests.yaml contains fail-open failurePolicy: Ignore" >&2
  exit 1
fi

# 2. Verify every API group and resource in config/rbac/role.yaml appears in the
#    fully-enabled Helm ClusterRole template, and verify watchNamespaces scoping.
RBAC_GROUPS=$(grep -E "^[[:space:]]+- " config/rbac/role.yaml | grep -E "\.io|\.dev|\.sh" | awk '{print $2}' | tr -d '"' | sort -u)
for g in $RBAC_GROUPS; do
  if ! grep -q "$g" charts/inference/templates/rbac.yaml charts/inference/templates/_helpers.tpl; then
    echo "ERROR: RBAC apiGroup $g is missing from Helm RBAC templates" >&2
    exit 1
  fi
done

if command -v helm >/dev/null 2>&1; then
  RENDERED_RBAC=$(helm template inference charts/inference --namespace inference-system \
    --set integrations.keda.enabled=true \
    --set integrations.lws.enabled=true \
    --set integrations.gateway.enabled=true \
    --set integrations.gang.enabled=true \
    --set epp.defaultEnabled=true \
    --set security.requireSecretMountLabel=true \
    --set features.hardwareFaultHealing.enabled=true \
    -s templates/rbac.yaml)
  ROLE_RESOURCES=$(awk '
    /^[[:space:]]+resources:/ { in_res=1; next }
    /^[[:space:]]+(verbs|apiGroups):/ || /^-/ { in_res=0 }
    in_res && /^[[:space:]]+- / { gsub(/"/, "", $2); print $2 }
  ' config/rbac/role.yaml | sort -u)
  if [ -z "$ROLE_RESOURCES" ]; then
    echo "ERROR: failed to parse any RBAC resources from config/rbac/role.yaml" >&2
    exit 1
  fi
  for res in $ROLE_RESOURCES; do
    if ! grep -Eq "(\"$res\"|^[[:space:]]+-[[:space:]]+${res}$)" <<<"$RENDERED_RBAC"; then
      echo "ERROR: RBAC resource $res from config/rbac/role.yaml is missing from rendered Helm ClusterRole" >&2
      exit 1
    fi
  done

  # Verify watchNamespaces produces per-namespace Roles and keeps ClusterRole minimal.
  SCOPED_RBAC=$(helm template inference charts/inference --namespace inference-system \
    --set watchNamespaces='{ns-a,ns-b}' \
    -s templates/rbac.yaml)
  if ! grep -q "namespace: ns-a" <<<"$SCOPED_RBAC" || ! grep -q "namespace: ns-b" <<<"$SCOPED_RBAC"; then
    echo "ERROR: watchNamespaces did not render per-namespace Roles for ns-a and ns-b" >&2
    exit 1
  fi
  CLUSTER_ROLE_PART=$(awk '/^kind: ClusterRole$/{in_cr=1} /^---$/{if (in_cr) exit} in_cr{print}' <<<"$SCOPED_RBAC")
  if grep -q "inferencedeployments" <<<"$CLUSTER_ROLE_PART"; then
    echo "ERROR: ClusterRole still grants namespaced inferencedeployments when watchNamespaces is set" >&2
    exit 1
  fi

  # Verify epp.serviceAccountName omits EPP serviceaccounts/roles/rolebindings RBAC and passes CLI flag.
  EXT_EPP_RBAC=$(helm template inference charts/inference --namespace inference-system \
    --set epp.serviceAccountName=custom-epp-viewer \
    -s templates/rbac.yaml)
  if grep -Eq '"(serviceaccounts|roles|rolebindings)"' <<<"$EXT_EPP_RBAC"; then
    echo "ERROR: Helm RBAC still grants serviceaccounts/roles/rolebindings when epp.serviceAccountName is set" >&2
    exit 1
  fi
  EXT_EPP_DEPLOY=$(helm template inference charts/inference --namespace inference-system \
    --set epp.serviceAccountName=custom-epp-viewer \
    -s templates/deployment.yaml)
  if ! grep -q -- "--epp-service-account=custom-epp-viewer" <<<"$EXT_EPP_DEPLOY"; then
    echo "ERROR: Helm Deployment missing --epp-service-account flag when epp.serviceAccountName is set" >&2
    exit 1
  fi
fi

# 3. Verify Helm CRD template is byte-for-byte synced with hack/sync-helm-crd.sh output.
TMP_CRD=$(mktemp)
trap 'rm -f "$TMP_CRD"' EXIT
{
  echo '{{- if .Values.crds.install }}'
  first=1
  for src in config/crd/bases/inference.scclabs.dev_*.yaml; do
    crd_name="$(sed -n 's/^  name: //p' "$src" | head -n1)"
    ver="$(sed -n 's/^    controller-gen\.kubebuilder\.io\/version: //p' "$src" | head -n1)"
    ver="${ver:-v0.22.0}"
    if [ "$first" -eq 0 ]; then
      echo '---'
    fi
    first=0
    cat <<EOF
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: ${crd_name}
  labels:
    {{- include "inference.labels" . | nindent 4 }}
  annotations:
    controller-gen.kubebuilder.io/version: ${ver}
    {{- if .Values.crds.keep }}
    helm.sh/resource-policy: keep
    {{- end }}
EOF
    sed -n '/^spec:/,$p' "$src"
  done
  echo '{{- end }}'
} > "$TMP_CRD"
if ! diff -u "$TMP_CRD" charts/inference/templates/crd.yaml; then
  echo "ERROR: charts/inference/templates/crd.yaml is out of sync with config/crd/bases/*.yaml; run make manifests" >&2
  exit 1
fi

# 4. Verify legacy names, removed CRDs/types, and private platform domains do not leak back.
if grep -rn -iE "modelDockAPI|inferpilot|infersvc|infer\.scclabs\.dev|InferenceService|ModelRoute|TokenRateLimitPolicy|LoRABinding|RolloutChannel|PoolMode|BillingMode|RouteVisibility|RouteCORSSpec|CanaryEngineOverrides|RolloutCanary|ClusterInferenceFlavor|InferenceRoute" api/ cmd/ internal/ pkg/ >/dev/null 2>&1; then
  echo "ERROR: legacy project/CRD symbol or removed CRD type found in Go source" >&2
  exit 1
fi
if grep -rn -E "EPPModeShared|SharedEPPServiceRef|InstanceTypeShape|ParseInstanceType|RenderSharedEPPExternalNameService|EngineArgs\(|EngineProfile|ModelSource|FlavorSpec|FlavorResolver|ActivityProbe" api/ cmd/ internal/ pkg/ >/dev/null 2>&1; then
  echo "ERROR: removed legacy symbol found in Go source" >&2
  exit 1
fi
if grep -rn -E "workspace\.scclabs\.dev|modelhub\.scclabs\.dev|modeldock\.scclabs\.dev|training\.scclabs\.dev|trainjob\.scclabs\.dev" api/ cmd/ internal/ pkg/ >/dev/null 2>&1; then
  echo "ERROR: external private platform domain leaked into Go source" >&2
  exit 1
fi

# 5. Verify Dockerfile Go base image major.minor matches go.mod.
GOMOD_GO_MINOR=$(awk '/^go /{split($2,a,"."); print a[1]"."a[2]; exit}' go.mod)
DOCKER_GO_MINOR=$(sed -n 's/^ARG BASE_IMAGE=golang:\([0-9]*\.[0-9]*\).*/\1/p' Dockerfile | head -n1)
if [ -n "$GOMOD_GO_MINOR" ] && [ -n "$DOCKER_GO_MINOR" ] && [ "$GOMOD_GO_MINOR" != "$DOCKER_GO_MINOR" ]; then
  echo "ERROR: Dockerfile BASE_IMAGE golang:$DOCKER_GO_MINOR does not match go.mod go $GOMOD_GO_MINOR" >&2
  exit 1
fi

echo "Consistency check passed: single CRD, validating webhook, fail-closed policy, RBAC rules, and chart are in sync."
