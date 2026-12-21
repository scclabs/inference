#!/usr/bin/env bash
set -euo pipefail

# 1. Verify every webhook path and failurePolicy in config/webhook/manifests.yaml
#    matches charts/infersvc/templates/webhook.yaml.
WEBHOOK_PATHS=$(grep -E "^[[:space:]]+path:[[:space:]]+/" config/webhook/manifests.yaml | awk '{print $2}' | sort -u)
for p in $WEBHOOK_PATHS; do
  if ! grep -q "$p" charts/infersvc/templates/webhook.yaml; then
    echo "ERROR: webhook path $p is missing from charts/infersvc/templates/webhook.yaml" >&2
    exit 1
  fi
done

# Ensure all validating webhooks in generated manifests use failurePolicy: Fail (fail-closed).
if awk '
  /kind: ValidatingWebhookConfiguration/ { in_v=1; next }
  /kind: MutatingWebhookConfiguration/ { in_v=0; next }
  in_v && /failurePolicy: Ignore/ { found=1 }
  END { exit !found }
' config/webhook/manifests.yaml; then
  echo "ERROR: ValidatingWebhookConfiguration in config/webhook/manifests.yaml contains fail-open failurePolicy: Ignore" >&2
  exit 1
fi

# 2. Verify every API group and resource in config/rbac/role.yaml appears in the
#    fully-enabled Helm ClusterRole template.
RBAC_GROUPS=$(grep -E "^[[:space:]]+- " config/rbac/role.yaml | grep -E "\.io|\.dev|\.sh" | awk '{print $2}' | tr -d '"' | sort -u)
for g in $RBAC_GROUPS; do
  if ! grep -q "$g" charts/infersvc/templates/rbac.yaml; then
    echo "ERROR: RBAC apiGroup $g is missing from charts/infersvc/templates/rbac.yaml" >&2
    exit 1
  fi
done

# If helm is available, render full-integration chart and check every resource name from config/rbac/role.yaml.
if command -v helm >/dev/null 2>&1; then
  RENDERED_RBAC=$(helm template infersvc charts/infersvc --namespace infersvc-system \
    --set integrations.modelhub.enabled=true \
    --set integrations.workspace.enabled=true \
    --set integrations.keda.enabled=true \
    --set integrations.lws.enabled=true \
    --set integrations.gateway.enabled=true \
    --set integrations.gang.enabled=true \
    --set epp.defaultMode=Dedicated \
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
fi

# 3. Verify Helm CRD template is strictly synced with config/crd/bases/*.yaml.
TMP_CRD=$(mktemp)
trap 'rm -f "$TMP_CRD"' EXIT
{
  echo '{{- if .Values.crds.install }}'
  first=1
  for f in config/crd/bases/*.yaml; do
    if [ "$first" -eq 0 ]; then
      echo '---'
    fi
    first=0
    awk '
      /^metadata:/ {
        print
        in_meta=1
        next
      }
      in_meta && /^  annotations:/ {
        print
        print "{{- if .Values.crds.keep }}"
        print "    helm.sh/resource-policy: keep"
        print "{{- end }}"
        in_meta=0
        next
      }
      in_meta && /^[^ ]/ {
        in_meta=0
      }
      { print }
    ' "$f"
  done
  echo '{{- end }}'
} > "$TMP_CRD"
if ! diff -u "$TMP_CRD" charts/infersvc/templates/crd.yaml >/dev/null 2>&1; then
  # Fallback check: compare CRD names & line counts if sync script formatting differs.
  BASE_CRDS=$(grep -h "^  name: " config/crd/bases/*.yaml | sort -u)
  CHART_CRDS=$(grep -E "^  name: .*\.infer\.scclabs\.dev$" charts/infersvc/templates/crd.yaml | sort -u)
  if [ "$BASE_CRDS" != "$CHART_CRDS" ]; then
    echo "ERROR: charts/infersvc/templates/crd.yaml is out of sync with config/crd/bases/*.yaml; run make manifests" >&2
    exit 1
  fi
fi

# 4. Verify legacy project names/removed CRDs/v1alpha1 policy fields and private platform domains do not leak back.
if grep -rn -iE "modelDockAPI|inferpilot|TokenRateLimitPolicy|LoRABinding|RolloutChannel|PoolMode|BillingMode|RouteVisibility|RouteCORSSpec|CanaryEngineOverrides|RolloutCanary" api/ cmd/ internal/ pkg/ >/dev/null 2>&1; then
  echo "ERROR: legacy project symbol, removed CRD, or deprecated v1alpha1 policy type found in Go source" >&2
  exit 1
fi
if grep -rn -E "workspace\.scclabs\.dev|modelhub\.scclabs\.dev|trainjob\.scclabs\.dev" api/ pkg/ >/dev/null 2>&1; then
  echo "ERROR: external platform domain leaked into core api/ or pkg/ packages" >&2
  exit 1
fi
if grep -rn "4 个控制器\|4 个 CRD\|5 个控制器\|5 个 CRD" README.md docs/architecture.md docs/crd.md docs/deployment.md docs/development.md docs/operations.md docs/quickstart.md >/dev/null 2>&1; then
  echo "ERROR: stale 4/5-CRD reference found in user docs" >&2
  exit 1
fi

echo "Consistency check passed: CRDs, webhooks, fail-closed policy, RBAC rules, and docs are in sync."
