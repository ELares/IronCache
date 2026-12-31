{{- /* SPDX-License-Identifier: MIT OR Apache-2.0 */ -}}

{{/* Chart name (overridable). */}}
{{- define "ironcache.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Fully-qualified release name (the StatefulSet / Service base name). */}}
{{- define "ironcache.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name (include "ironcache.name" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* The headless Service name (stable per-pod DNS). */}}
{{- define "ironcache.headlessService" -}}
{{- printf "%s-headless" (include "ironcache.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
The labels of the objects themselves. They name the version of the chart, so they are not for the pods (these would all be
restarted by each new version), and not for the volumes (Kubernetes would refuse each new version).
*/}}
{{- define "ironcache.labels" -}}
app.kubernetes.io/name: {{ include "ironcache.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{/* Selector labels (stable across upgrades; do NOT add version here). */}}
{{- define "ironcache.selectorLabels" -}}
app.kubernetes.io/name: {{ include "ironcache.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* The image of the nodes. */}}
{{- define "ironcache.image" -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) -}}
{{- end -}}

{{/* Not empty if this image is 0.1.0. */}}
{{- define "ironcache.isFirstRelease" -}}
{{- if regexMatch ":v?0\\.1\\.0(@|$)" . -}}yes{{- end -}}
{{- end -}}

{{/*
0.1.0 has to stop before it gets a later version. Its nodes do not talk to later ones, so a rolling update of a cluster would
never get further than its first pod. And what 0.1.0 saves when it is stopped can be incomplete, so somebody has to save before.
The chart can only see whether there are pods.
Usage: include "ironcache.checkUpgrade" (dict "ctx" . "running" $running), with the StatefulSet that is there already
*/}}
{{- define "ironcache.checkUpgrade" -}}
{{- $image := include "ironcache.image" .ctx -}}
{{- $chart := dig "metadata" "labels" "helm.sh/chart" "" .running -}}
{{- if and (int (dig "spec" "replicas" 0 .running)) (not (include "ironcache.isFirstRelease" $image)) -}}
{{- range dig "spec" "template" "spec" "containers" (list) .running -}}
{{- /* The chart of 0.1.0 installs it as "latest". */ -}}
{{- $isFirst := or (include "ironcache.isFirstRelease" .image) (and (eq $chart "ironcache-0.2.0") (hasSuffix ":latest" .image)) -}}
{{- if and $isFirst (ne .image $image) -}}
{{- fail (printf "IronCache 0.1.0 is running here. It has to stop before it gets a later version: its nodes do not talk to later ones, and what it saves when it is stopped can be incomplete. The steps are in docs/UPGRADE.md, \"From 0.1.0\". The last ones are \"kubectl -n %s scale statefulset %s --replicas=0\" and then this command again. Nothing has been changed yet" $.ctx.Release.Namespace (include "ironcache.fullname" $.ctx)) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
A stable 40-lowercase-hex cluster_announce_id for the pod at a given ordinal.
The id must be 40 hex chars (the node-id contract) and STABLE across reboots, so
we derive it deterministically from the fullname + ordinal via sha256 (hex) and
take the first 40 chars. The init container computes the SAME value at runtime
(it has the ordinal from its hostname), so the topology entry and the pod agree.
Usage: include "ironcache.nodeId" (dict "ctx" . "ordinal" 0)
*/}}
{{- define "ironcache.nodeId" -}}
{{- $seed := printf "%s-%d" (include "ironcache.fullname" .ctx) (int .ordinal) -}}
{{- substr 0 40 (sha256sum $seed) -}}
{{- end -}}

{{/*
How many nodes have slots: all of them, unless cluster.replicasPerPrimary is set. Then the nodes with the
lowest ordinals have them, and the others are their replicas. Values that can't work are refused here.
*/}}
{{- define "ironcache.primaries" -}}
{{- $nodes := int .Values.replicas -}}
{{- $each := int .Values.cluster.replicasPerPrimary -}}
{{- if gt $each 0 -}}
{{- $group := add 1 $each -}}
{{- if not .Values.cluster.enabled -}}
{{- fail "cluster.replicasPerPrimary needs cluster.enabled=true: nodes on their own have no replicas" -}}
{{- end -}}
{{- if mod $nodes $group -}}
{{- fail (printf "replicas=%d has to be a multiple of %d: it counts all nodes, and cluster.replicasPerPrimary=%d makes groups of %d, a node with slots and its replicas" $nodes $group $each $group) -}}
{{- end -}}
{{- if lt $nodes 3 -}}
{{- fail (printf "cluster.replicasPerPrimary needs replicas=3 or more, not %d: a replica only takes over if more than half of all nodes are left" $nodes) -}}
{{- end -}}
{{- if gt (int .Values.cluster.minReplicasToWrite) $each -}}
{{- fail (printf "cluster.minReplicasToWrite=%d would refuse every write, because cluster.replicasPerPrimary=%d" (int .Values.cluster.minReplicasToWrite) $each) -}}
{{- end -}}
{{- if include "ironcache.isFirstRelease" (include "ironcache.image" .) -}}
{{- fail "cluster.replicasPerPrimary needs a newer image than 0.1.0, which would start without the replicas: set image.tag" -}}
{{- end -}}
{{- end -}}
{{- div $nodes (add 1 $each) -}}
{{- end -}}

{{/* The console workload / Service base name (a distinct resource from the StatefulSet). */}}
{{- define "ironcache.console.fullname" -}}
{{- printf "%s-console" (include "ironcache.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Console selector labels. CRITICAL: the console uses a DISTINCT
`app.kubernetes.io/name` (`<name>-console`), not the cache's `<name>`, so the
console pod labels are NOT a superset of the cache selector labels. If the console
reused the cache name, the cache PDB/Services/StatefulSet selectors (which are just
{name, instance}) would ALSO select the console pods -- a cross-controller PDB that
can block a cache node drain. A distinct name avoids that WITHOUT touching (and
breaking) the cache's immutable StatefulSet selector. Version is omitted (stable
across upgrades), matching ironcache.selectorLabels.
*/}}
{{- define "ironcache.console.selectorLabels" -}}
app.kubernetes.io/name: {{ include "ironcache.name" . }}-console
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: console
{{- end -}}

{{/* The labels of the console's objects, but not of its pods: the selector labels and the version of the chart. */}}
{{- define "ironcache.console.labels" -}}
{{ include "ironcache.console.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{/* The nodes that the console polls: console.seeds, or else every pod of this release. */}}
{{- define "ironcache.console.seeds" -}}
{{- $seeds := .Values.console.seeds -}}
{{- if not $seeds -}}
{{- $seeds = list -}}
{{- range $i := until (int .Values.replicas) -}}
{{- $seeds = append $seeds (printf "%s-%d.%s.%s.svc.cluster.local:%d" (include "ironcache.fullname" $) $i (include "ironcache.headlessService" $) $.Release.Namespace (int $.Values.service.clientPort)) -}}
{{- end -}}
{{- end -}}
{{- join "," $seeds -}}
{{- end -}}

{{/*
The AUTO-GENERATED cluster_secret, made STABLE across `helm upgrade`: reuse the value already
stored in THIS release's Secret (via `lookup`) instead of minting a fresh random on every render,
so a bare `helm upgrade` does NOT rotate the peer secret and split the cluster. A fresh random is
minted only on the FIRST install (no prior Secret). IMPORTANT: `lookup` returns empty under
`helm template` / `--dry-run` / a GitOps templater without live cluster access, so THOSE paths
regenerate every time -- for GitOps (Argo/Flux) or any reproducible pipeline you MUST set an
explicit clusterSecret.value or clusterSecret.existingSecret (source-controlled, never rotates).
*/}}
{{- define "ironcache.clusterSecretAuto" -}}
{{- $name := printf "%s-secret" (include "ironcache.fullname" .) -}}
{{- $prior := lookup "v1" "Secret" .Release.Namespace $name -}}
{{- $existing := "" -}}
{{- /* Guard `.data`: an externally pre-created Secret at this name (a GitOps / external-secrets
       placeholder) can be a truthy object with a NIL `data`, and `index nil ...` PANICS the whole
       render -- `| default` does not rescue it (index fails first). `and $prior $prior.data` renders
       a fresh random for a data-less prior instead of exploding. */ -}}
{{- if and $prior $prior.data -}}
{{- $existing = (index $prior.data "cluster_secret" | default "") -}}
{{- end -}}
{{- if $existing -}}
{{- $existing | b64dec -}}
{{- else -}}
{{- randAlphaNum 40 -}}
{{- end -}}
{{- end -}}
