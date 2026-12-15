{{/* 모든 Application이 같이 쓰는 부분. 자동 동기화, 정리, 자기 복구를 켠다(INFRA-R10). */}}
{{- define "local-apps.common" -}}
project: default
syncPolicy:
  automated:
    prune: true
    selfHeal: true
  syncOptions:
    - CreateNamespace=true
    - ServerSideApply=true
{{- end -}}

{{/* 이 레포를 values 파일의 출처로 가리키는 소스. */}}
{{- define "local-apps.valuesRef" -}}
- repoURL: {{ .Values.repoURL }}
  targetRevision: {{ required "revision을 지정한다" .Values.revision | quote }}
  ref: values
{{- end -}}
