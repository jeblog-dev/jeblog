{{- define "jeblog.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "jeblog.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "jeblog.selectorLabels" -}}
app.kubernetes.io/name: {{ include "jeblog.name" . | quote }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "jeblog.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" | quote }}
{{ include "jeblog.selectorLabels" . }}
app.kubernetes.io/version: {{ include "jeblog.imageTag" . | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
{{- end -}}

{{- define "jeblog.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "jeblog.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/* The Secret whose keys become environment variables; empty when there is none. */}}
{{- define "jeblog.secretName" -}}
{{- if .Values.secret.existingSecret -}}
{{- .Values.secret.existingSecret -}}
{{- else if .Values.secret.values -}}
{{- printf "%s-env-vars" (include "jeblog.fullname" .) -}}
{{- end -}}
{{- end -}}

{{/* The configuration file. The listen address follows metrics.port, so that the probes and the Service always agree with it. A config section with nothing in it is null, and leaves everything to the defaults of jeblog. */}}
{{- define "jeblog.config" -}}
{{- $config := deepCopy (.Values.config | default dict) -}}
{{- $_ := set $config "listen" (printf ":%d" (int .Values.metrics.port)) -}}
{{- toYaml $config -}}
{{- end -}}

{{/*
A value that has to arrive exactly as it was written: an image tag, an
environment variable. A string does, and so does a whole number given with
--set. A number or a boolean in a values file does not: by the time a
template sees it, 1.10 is 1.1, 12345678 is 1.2345678e+07 and 0777 is 511. So
those are refused rather than guessed at, without repeating the value: it
may be a secret.
Takes a dict with "name", the path of the value, and "value".
*/}}
{{- define "jeblog.string" -}}
{{- if kindIs "string" .value -}}
{{- .value -}}
{{- else if or (kindIs "int" .value) (kindIs "int64" .value) -}}
{{- printf "%d" .value -}}
{{- else -}}
{{- fail (printf "%s has to be a string: put it in quotes in the values file, or pass it with --set-string. A number, a boolean or an empty value does not arrive the way it was written." .name) -}}
{{- end -}}
{{- end -}}

{{- define "jeblog.imageTag" -}}
{{- $tag := .Values.image.tag -}}
{{- if or (kindIs "invalid" $tag) (and (kindIs "string" $tag) (not $tag)) -}}
{{- .Chart.AppVersion -}}
{{- else -}}
{{- include "jeblog.string" (dict "name" "image.tag" "value" $tag) -}}
{{- end -}}
{{- end -}}

{{/* Only a full version, such as 1.2.3 or 1.3.0-rc.1, names one image for good. Any other tag moves (dev, latest, 1, 1.2) and has to be pulled every time, or a node keeps running whatever it pulled first. */}}
{{- define "jeblog.imagePullPolicy" -}}
{{- if .Values.image.pullPolicy -}}
{{- .Values.image.pullPolicy -}}
{{- else if regexMatch "^[0-9]+\\.[0-9]+\\.[0-9]+" (include "jeblog.imageTag" .) -}}
IfNotPresent
{{- else -}}
Always
{{- end -}}
{{- end -}}
