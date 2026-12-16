{{/* Expand the name of the chart. */}}
{{- define "infersvc.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Fully qualified app name, unique per release. */}}
{{- define "infersvc.fullname" -}}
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

{{- define "infersvc.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ include "infersvc.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "infersvc.selectorLabels" -}}
app.kubernetes.io/name: {{ include "infersvc.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
control-plane: controller-manager
{{- end }}

{{- define "infersvc.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "infersvc.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/* Safely read .Values.integrations.<name>.enabled with an explicit default ("true" or "false"). */}}
{{- define "infersvc.integrationEnabled" -}}
{{- $integrations := .root.Values.integrations | default dict -}}
{{- $entry := index $integrations .name | default dict -}}
{{- if hasKey $entry "enabled" -}}
{{- $entry.enabled -}}
{{- else -}}
{{- default "false" .default -}}
{{- end -}}
{{- end }}
