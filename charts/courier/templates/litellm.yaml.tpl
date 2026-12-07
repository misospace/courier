{{- /*
  LiteLLM operator discovery RBAC (#958). One namespaced Role and
  RoleBinding per litellm.operatorNamespaces entry, granting the operator's
  main ServiceAccount read-only access to the LiteLLM operator's CRDs in
  exactly those namespaces. Nothing cluster-scoped, and nothing renders at
  all unless litellm.enabled is set.
*/}}
{{- if .Values.litellm.enabled }}
{{- /* Initialize the merged common-library values so the serviceAccount helper resolves. */}}
{{- include "bjw-s.common.loader.init" . }}
{{- $name := printf "%s-litellm-discovery" .Release.Name }}
{{- $operatorSA := (include "bjw-s.common.lib.serviceAccount.getByIdentifier" (dict "rootContext" . "id" "main") | fromYaml) }}
{{- range $ns := .Values.litellm.operatorNamespaces }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ $name }}
  namespace: {{ $ns }}
  labels:
    {{- include "bjw-s.common.lib.metadata.allLabels" $ | trim | nindent 4 }}
rules:
  - apiGroups: ["litellm.home-operations.com"]
    resources: ["litellmproxies", "litellmmodels"]
    verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ $name }}
  namespace: {{ $ns }}
  labels:
    {{- include "bjw-s.common.lib.metadata.allLabels" $ | trim | nindent 4 }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ $name }}
subjects:
  - kind: ServiceAccount
    name: {{ $operatorSA.name }}
    namespace: {{ $.Release.Namespace }}
{{- end }}
{{- end }}
