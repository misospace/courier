{{- /*
  Semantic operator-action API Service (issue #827). Frontends POST
  authenticated retry and soft-stop actions for one named CoderRun to this
  ClusterIP Service, which routes to the operator's operator-api port. Each
  action records the existing annotation ingress; the controller stays the sole
  authority. Restricting its ingress to trusted consumers with a NetworkPolicy
  or an ingress allowlist is a deployment concern. The Service selector uses the
  common library's shared selector labels so it tracks the controller pods.
*/}}
{{- if .Values.operatorAPI.enabled }}
{{- /* Initialize the merged common-library values so its label helpers work. */}}
{{- include "bjw-s.common.loader.init" . }}
{{- $name := printf "%s-operator-api" .Release.Name }}
---
apiVersion: v1
kind: Service
metadata:
  name: {{ $name }}
  namespace: {{ .Release.Namespace }}
  labels:
    app.kubernetes.io/service: {{ $name }}
    {{- include "bjw-s.common.lib.metadata.allLabels" . | trim | nindent 4 }}
spec:
  type: ClusterIP
  ports:
    - name: operator-api
      port: 80
      targetPort: {{ .Values.operatorAPI.port }}
      protocol: TCP
  selector:
    {{- include "bjw-s.common.lib.metadata.selectorLabels" . | nindent 4 }}
    app.kubernetes.io/controller: main
{{- end }}
