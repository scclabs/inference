{{/* Expand the name of the chart. */}}
{{- define "inference.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Fully qualified app name, unique per release. */}}
{{- define "inference.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "inference.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "inference.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "inference.selectorLabels" -}}
app.kubernetes.io/name: {{ include "inference.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
control-plane: controller-manager
{{- end }}

{{- define "inference.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "inference.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "inference.webhookServiceName" -}}
{{- printf "%s-webhook-service" (include "inference.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "inference.metricsServiceName" -}}
{{- printf "%s-metrics" (include "inference.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "inference.headlessServiceName" -}}
{{- printf "%s-headless" (include "inference.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "inference.dedicatedEPPEnabled" -}}
{{- if and (eq .Values.epp.defaultMode "Dedicated") (eq (include "inference.integrationEnabled" (dict "root" . "name" "gateway" "default" "true")) "true") }}true{{- else }}false{{- end }}
{{- end }}

{{/* Safely read .Values.integrations.<name>.enabled with an explicit default ("true" or "false"). */}}
{{- define "inference.integrationEnabled" -}}
{{- $integrations := .root.Values.integrations | default dict -}}
{{- $entry := index $integrations .name | default dict -}}
{{- if hasKey $entry "enabled" -}}
{{- $entry.enabled -}}
{{- else -}}
{{- default "false" .default -}}
{{- end -}}
{{- end }}

{{/* Namespaced RBAC rules shared between cluster-wide ClusterRole and per-namespace Role when watchNamespaces is set. */}}
{{- define "inference.namespacedRBACRules" -}}
- apiGroups: ["inference.scclabs.dev"]
  resources:
    - inferencedeployments
    - inferenceroutes
  verbs: ["get", "list", "watch"]
- apiGroups: ["inference.scclabs.dev"]
  resources:
    - inferencedeployments/status
    - inferenceroutes/status
  verbs: ["get", "patch", "update"]
- apiGroups: ["apps"]
  resources: ["deployments"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
- apiGroups: [""]
  resources: ["services"{{ if eq (include "inference.dedicatedEPPEnabled" .) "true" }}, "serviceaccounts"{{ end }}]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
- apiGroups: [""]
  resources: ["events"]
  verbs: ["create", "patch"]
- apiGroups: ["events.k8s.io"]
  resources: ["events"]
  verbs: ["create", "patch"]
- apiGroups: ["policy"]
  resources: ["poddisruptionbudgets"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
- apiGroups: ["networking.k8s.io"]
  resources: ["networkpolicies"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
{{- if eq (include "inference.dedicatedEPPEnabled" .) "true" }}
- apiGroups: ["rbac.authorization.k8s.io"]
  resources: ["roles", "rolebindings"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
{{- end }}
- apiGroups: [""]
  resources: ["pods"]
  verbs: ["get", "list", "watch"{{ if .Values.features.hardwareFaultHealing.enabled }}, "patch", "delete"{{ end }}]
{{- if .Values.security.requireSecretMountLabel }}
- apiGroups: [""]
  resources: ["secrets"]
  verbs: ["get"]
{{- end }}
{{- if eq (include "inference.integrationEnabled" (dict "root" . "name" "gang" "default" "true")) "true" }}
- apiGroups: ["scheduling.volcano.sh", "scheduling.x-k8s.io"]
  resources: ["podgroups"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
{{- end }}
{{- if eq (include "inference.integrationEnabled" (dict "root" . "name" "lws" "default" "true")) "true" }}
- apiGroups: ["leaderworkerset.x-k8s.io"]
  resources: ["leaderworkersets"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
{{- end }}
{{- if eq (include "inference.integrationEnabled" (dict "root" . "name" "gateway" "default" "true")) "true" }}
- apiGroups: ["inference.networking.k8s.io"]
  resources: ["inferencepools"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
- apiGroups: ["inference.networking.x-k8s.io"]
  resources: ["inferenceobjectives", "inferencemodelrewrites"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
- apiGroups: ["gateway.networking.k8s.io"]
  resources: ["httproutes"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
- apiGroups: ["gateway.networking.k8s.io"]
  resources: ["gateways", "referencegrants"]
  verbs: ["get", "list", "watch"]
{{- end }}
{{- if eq (include "inference.integrationEnabled" (dict "root" . "name" "keda" "default" "true")) "true" }}
- apiGroups: ["keda.sh"]
  resources: ["scaledobjects"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
- apiGroups: ["http.keda.sh"]
  resources: ["httpscaledobjects"]
  verbs: ["create", "delete", "get", "list", "patch", "update", "watch"]
{{- end }}
{{- end }}
