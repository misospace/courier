---
{{- include "bjw-s.common.loader.init" . }}

{{- /*
  The common library rejects an empty image tag with no digest. The chart
  keeps tag "" in values.yaml (consumers pin the release they want), so
  default the tag to the chart appVersion at render time when neither tag
  nor digest is set.
*/}}
{{- $container := .Values.controllers.main.containers.main }}
{{- $img := $container.image }}
{{- if and (not $img.tag) (not $img.digest) }}
{{- $_ := set $img "tag" .Chart.AppVersion }}
{{- end }}
{{- $args := concat (list) ($container.args | default (list)) }}
{{- $hasExecutorImage := false }}
{{- $hasOpenCodeAgent := false }}
{{- $hasGithubMCPURL := false }}
{{- $hasContext7MCPURL := false }}
{{- $hasMetricsMCPURL := false }}
{{- $hasDispatchEnabled := false }}
{{- $hasDispatchBaseURL := false }}
{{- $hasDispatchAgentName := false }}
{{- $hasDispatchQueueLane := false }}
{{- $hasDispatchLane := false }}
{{- $hasDispatchLaneBinding := false }}
{{- $hasDispatchRebaseExecutor := false }}
{{- $hasDispatchRebaseCapable := false }}
{{- $hasDispatchRebaseLane := false }}
{{- $hasDispatchPollInterval := false }}
{{- $hasDispatchHTTPTimeout := false }}
{{- $hasLabelSourceEnabled := false }}
{{- $hasLabelSourceRepos := false }}
{{- $hasLabelSourceTriggerLabel := false }}
{{- $hasLabelSourceFixLabel := false }}
{{- $hasLabelSourceLane := false }}
{{- $hasLabelSourcePollInterval := false }}
{{- range $arg := $args }}
{{- if hasPrefix "--executor-image=" $arg }}
{{- $hasExecutorImage = true }}
{{- end }}
{{- if hasPrefix "--opencode-agent=" $arg }}
{{- $hasOpenCodeAgent = true }}
{{- end }}
{{- if hasPrefix "--github-mcp-url=" $arg }}
{{- $hasGithubMCPURL = true }}
{{- end }}
{{- if hasPrefix "--context7-mcp-url=" $arg }}
{{- $hasContext7MCPURL = true }}
{{- end }}
{{- if hasPrefix "--metrics-mcp-url=" $arg }}
{{- $hasMetricsMCPURL = true }}
{{- end }}
{{- if or (eq $arg "--dispatch-enabled") (hasPrefix "--dispatch-enabled=" $arg) }}
{{- $hasDispatchEnabled = true }}
{{- end }}
{{- if hasPrefix "--dispatch-base-url=" $arg }}
{{- $hasDispatchBaseURL = true }}
{{- end }}
{{- if hasPrefix "--dispatch-agent-name=" $arg }}
{{- $hasDispatchAgentName = true }}
{{- end }}
{{- if hasPrefix "--dispatch-queue-lane=" $arg }}
{{- $hasDispatchQueueLane = true }}
{{- end }}
{{- if hasPrefix "--dispatch-lane=" $arg }}
{{- $hasDispatchLane = true }}
{{- end }}
{{- if hasPrefix "--dispatch-lane-binding=" $arg }}
{{- $hasDispatchLaneBinding = true }}
{{- end }}
{{- if hasPrefix "--dispatch-rebase-executor=" $arg }}
{{- $hasDispatchRebaseExecutor = true }}
{{- end }}
{{- if hasPrefix "--dispatch-rebase-capable=" $arg }}
{{- $hasDispatchRebaseCapable = true }}
{{- end }}
{{- if hasPrefix "--dispatch-rebase-lane=" $arg }}
{{- $hasDispatchRebaseLane = true }}
{{- end }}
{{- if hasPrefix "--dispatch-poll-interval=" $arg }}
{{- $hasDispatchPollInterval = true }}
{{- end }}
{{- if hasPrefix "--dispatch-http-timeout=" $arg }}
{{- $hasDispatchHTTPTimeout = true }}
{{- end }}
{{- if or (eq $arg "--label-source-enabled") (hasPrefix "--label-source-enabled=" $arg) }}
{{- $hasLabelSourceEnabled = true }}
{{- end }}
{{- if hasPrefix "--label-source-repos=" $arg }}
{{- $hasLabelSourceRepos = true }}
{{- end }}
{{- if hasPrefix "--label-source-trigger-label=" $arg }}
{{- $hasLabelSourceTriggerLabel = true }}
{{- end }}
{{- if hasPrefix "--label-source-fix-label=" $arg }}
{{- $hasLabelSourceFixLabel = true }}
{{- end }}
{{- if hasPrefix "--label-source-lane=" $arg }}
{{- $hasLabelSourceLane = true }}
{{- end }}
{{- if hasPrefix "--label-source-poll-interval=" $arg }}
{{- $hasLabelSourcePollInterval = true }}
{{- end }}
{{- end }}
{{- if not $hasExecutorImage }}
{{- $args = append $args (printf "--executor-image=ghcr.io/misospace/courier-opencode:%s" .Chart.AppVersion) }}
{{- end }}
{{- $agent := .Values.executor.openCode.agent }}
{{- if and (not $hasOpenCodeAgent) $agent }}
{{- $args = append $args (printf "--opencode-agent=%s" $agent) }}
{{- end }}
{{- $mcp := .Values.executor.mcp }}
{{- if and (not $hasGithubMCPURL) $mcp.githubURL }}
{{- $args = append $args (printf "--github-mcp-url=%s" $mcp.githubURL) }}
{{- end }}
{{- if and (not $hasContext7MCPURL) $mcp.context7URL }}
{{- $args = append $args (printf "--context7-mcp-url=%s" $mcp.context7URL) }}
{{- end }}
{{- if and (not $hasMetricsMCPURL) $mcp.metricsURL }}
{{- $args = append $args (printf "--metrics-mcp-url=%s" $mcp.metricsURL) }}
{{- end }}
{{- $dispatch := .Values.dispatch }}
{{- $lanes := $dispatch.lanes | default (list) }}
{{- $rebaseExecutorLanes := 0 }}
{{- $rebaseCapableLanes := 0 }}
{{- range $binding := $lanes }}
{{- if $binding.rebaseExecutor }}{{- $rebaseExecutorLanes = add $rebaseExecutorLanes 1 }}{{- end }}
{{- if $binding.rebaseCapable }}{{- $rebaseCapableLanes = add $rebaseCapableLanes 1 }}{{- end }}
{{- end }}
{{- if and (not $dispatch.enabled) (gt $rebaseExecutorLanes 0) }}
{{- fail "dispatch.lanes[].rebaseExecutor requires dispatch.enabled" }}
{{- end }}
{{- if and (not $dispatch.enabled) (gt $rebaseCapableLanes 0) }}
{{- fail "dispatch.lanes[].rebaseCapable requires dispatch.enabled" }}
{{- end }}
{{- if $dispatch.enabled }}
{{- if or (not $dispatch.baseURL) (not $dispatch.agentName) (not $dispatch.tokenSecret.name) (not $dispatch.tokenSecret.key) }}
{{- fail "dispatch.enabled requires baseURL, agentName, tokenSecret.name, and tokenSecret.key" }}
{{- end }}
{{- if $lanes }}
{{- if or $dispatch.queueLane $dispatch.laneProfile }}
{{- fail "dispatch.lanes cannot be combined with dispatch.queueLane or dispatch.laneProfile" }}
{{- end }}
{{- $seenAgents := dict }}
{{- $multiple := gt (len $lanes) 1 }}
{{- $queueCounts := dict }}
{{- range $binding := $lanes }}
{{- if not $binding.queueLane }}{{- fail "each dispatch.lanes entry requires queueLane and laneProfile" }}{{- end }}
{{- $_ := set $queueCounts $binding.queueLane (add (index $queueCounts $binding.queueLane | default 0) 1) }}
{{- end }}
{{- range $binding := $lanes }}
{{- if or (not $binding.queueLane) (not $binding.laneProfile) }}
{{- fail "each dispatch.lanes entry requires queueLane and laneProfile" }}
{{- end }}
{{- if or (contains ":" $binding.queueLane) (contains ":" $binding.laneProfile) }}
{{- fail "queueLane and laneProfile must not contain a colon" }}
{{- end }}
{{- $agent := $binding.agentName | default (ternary (printf "%s-%s" $dispatch.agentName $binding.queueLane) $dispatch.agentName $multiple) }}
{{- if or (contains ":" $agent) (regexMatch `[^A-Za-z0-9._-]` $agent) }}
{{- fail (printf "invalid dispatch agentName %q" $agent) }}
{{- end }}
{{- if hasKey $seenAgents $agent }}
{{- fail (printf "duplicate agentName %q in dispatch.lanes" $agent) }}
{{- end }}
{{- $_ := set $seenAgents $agent true }}
{{- if and (gt (index $queueCounts $binding.queueLane) 1) (not $binding.agentName) }}
{{- fail (printf "repeated queueLane %q requires explicit distinct agentName values" $binding.queueLane) }}
{{- end }}
{{- if and $binding.rebaseExecutor $binding.rebaseCapable }}
{{- fail "dispatch.lanes entry cannot set both rebaseExecutor and rebaseCapable" }}
{{- end }}
{{- if and $binding.rebaseExecutor (not $binding.agentName) }}
{{- fail (printf "dispatch.lanes entry with rebaseExecutor true requires an explicit agentName (queueLane %q)" $binding.queueLane) }}
{{- end }}
{{- if and $binding.rebaseCapable (not $binding.agentName) }}
{{- fail (printf "dispatch.lanes entry with rebaseCapable true requires an explicit agentName (queueLane %q)" $binding.queueLane) }}
{{- end }}
{{- end }}
{{- if and $hasDispatchLaneBinding (gt $rebaseExecutorLanes 0) }}
{{- fail "dispatch.lanes[].rebaseExecutor cannot be combined with operator-supplied --dispatch-lane-binding args; declare the rebase executor with an operator-supplied --dispatch-rebase-executor arg" }}
{{- end }}
{{- if and $hasDispatchLaneBinding (gt $rebaseCapableLanes 0) }}
{{- fail "dispatch.lanes[].rebaseCapable cannot be combined with operator-supplied --dispatch-lane-binding args; declare the rebase-capable binding with an operator-supplied --dispatch-rebase-capable arg" }}
{{- end }}
{{- else if or (not $dispatch.queueLane) (not $dispatch.laneProfile) }}
{{- fail "dispatch.enabled requires dispatch.lanes or both dispatch.queueLane and dispatch.laneProfile" }}
{{- end }}
{{- if not $hasDispatchEnabled }}{{- $args = append $args "--dispatch-enabled=true" }}{{- end }}
{{- if $dispatch.prFixExclusions }}{{- $args = append $args "--dispatch-pr-fix-exclusions=true" }}{{- end }}
{{- if not $hasDispatchBaseURL }}{{- $args = append $args (printf "--dispatch-base-url=%s" $dispatch.baseURL) }}{{- end }}
{{- if not $hasDispatchAgentName }}{{- $args = append $args (printf "--dispatch-agent-name=%s" $dispatch.agentName) }}{{- end }}
{{- if $lanes }}
{{- if not $hasDispatchLaneBinding }}
{{- range $binding := $lanes }}
{{- $bindingArg := printf "%s:%s" $binding.queueLane $binding.laneProfile }}
{{- if $binding.agentName }}{{- $bindingArg = printf "%s:%s" $bindingArg $binding.agentName }}{{- end }}
{{- $args = append $args (printf "--dispatch-lane-binding=%s" $bindingArg) }}
{{- if and $binding.rebaseExecutor (not $hasDispatchRebaseExecutor) (not $hasDispatchRebaseLane) }}
{{- $args = append $args (printf "--dispatch-rebase-executor=%s" $binding.agentName) }}
{{- end }}
{{- if and $binding.rebaseCapable (not $hasDispatchRebaseCapable) }}
{{- $args = append $args (printf "--dispatch-rebase-capable=%s" $binding.agentName) }}
{{- end }}
{{- end }}
{{- end }}
{{- else }}
{{- if not $hasDispatchQueueLane }}{{- $args = append $args (printf "--dispatch-queue-lane=%s" $dispatch.queueLane) }}{{- end }}
{{- if not $hasDispatchLane }}{{- $args = append $args (printf "--dispatch-lane=%s" $dispatch.laneProfile) }}{{- end }}
{{- end }}
{{- if not $hasDispatchPollInterval }}{{- $args = append $args (printf "--dispatch-poll-interval=%s" $dispatch.pollInterval) }}{{- end }}
{{- if not $hasDispatchHTTPTimeout }}{{- $args = append $args (printf "--dispatch-http-timeout=%s" $dispatch.httpTimeout) }}{{- end }}
{{- $env := deepCopy ($container.env | default (dict)) }}
{{- $_ := set $env "DISPATCH_AGENT_TOKEN" (dict "valueFrom" (dict "secretKeyRef" (dict "name" $dispatch.tokenSecret.name "key" $dispatch.tokenSecret.key))) }}
{{- $_ := set $container "env" $env }}
{{- end }}
{{- $labelSource := .Values.labelSource }}
{{- if $labelSource.enabled }}
{{- if or (not $labelSource.repos) (not $labelSource.lane) }}
{{- fail "labelSource.enabled requires labelSource.repos and labelSource.lane" }}
{{- end }}
{{- $hasCredential := false }}
{{- range $arg := $args }}
{{- if hasPrefix "--git-credential-secret=" $arg }}
{{- if ne (trimPrefix "--git-credential-secret=" $arg) "" }}{{- $hasCredential = true }}{{- end }}
{{- end }}
{{- if hasPrefix "--github-credential-secret=" $arg }}
{{- if ne (trimPrefix "--github-credential-secret=" $arg) "" }}{{- $hasCredential = true }}{{- end }}
{{- end }}
{{- if hasPrefix "--observer-credential-secret=" $arg }}
{{- if ne (trimPrefix "--observer-credential-secret=" $arg) "" }}{{- $hasCredential = true }}{{- end }}
{{- end }}
{{- end }}
{{- if not $hasCredential }}
{{- fail "labelSource.enabled requires a non-empty --observer-credential-secret, --github-credential-secret, or --git-credential-secret arg: the label source reuses the operator's own forge credential and fails fast without one" }}
{{- end }}
{{- if not $hasLabelSourceEnabled }}{{- $args = append $args "--label-source-enabled=true" }}{{- end }}
{{- if not $hasLabelSourceRepos }}{{- $args = append $args (printf "--label-source-repos=%s" (join "," $labelSource.repos)) }}{{- end }}
{{- if and (not $hasLabelSourceTriggerLabel) $labelSource.triggerLabel }}{{- $args = append $args (printf "--label-source-trigger-label=%s" $labelSource.triggerLabel) }}{{- end }}
{{- if and (not $hasLabelSourceFixLabel) $labelSource.fixLabel }}{{- $args = append $args (printf "--label-source-fix-label=%s" $labelSource.fixLabel) }}{{- end }}
{{- if not $hasLabelSourceLane }}{{- $args = append $args (printf "--label-source-lane=%s" $labelSource.lane) }}{{- end }}
{{- if and (not $hasLabelSourcePollInterval) $labelSource.pollInterval }}{{- $args = append $args (printf "--label-source-poll-interval=%s" $labelSource.pollInterval) }}{{- end }}
{{- end }}
{{- $secure := .Values.secure }}
{{- if $secure.enabled }}
{{- if not $secure.runNamespace }}
{{- fail "secure.enabled requires secure.runNamespace" }}
{{- end }}
{{- if not $secure.providers }}
{{- fail "secure.enabled requires at least one entry in secure.providers" }}
{{- end }}
{{- $seenProviders := dict }}
{{- range $registration := $secure.providers }}
{{- if or (not $registration.name) (not $registration.type) (not $registration.endpoint) }}
{{- fail "each secure.providers entry requires name, type, and endpoint" }}
{{- end }}
{{- if hasKey $seenProviders $registration.name }}
{{- fail (printf "duplicate provider name %q in secure.providers" $registration.name) }}
{{- end }}
{{- $_ := set $seenProviders $registration.name true }}
{{- if not $registration.serves }}
{{- fail (printf "provider %q requires at least one serves pattern" $registration.name) }}
{{- end }}
{{- if or (not $registration.credentials) (not (index $registration.credentials "forge-api")) }}
{{- fail (printf "provider %q requires credentials.forge-api with secretName and key" $registration.name) }}
{{- end }}
{{- end }}
{{- $hasSecureMode := false }}
{{- $hasProvidersFile := false }}
{{- $hasRunNamespace := false }}
{{- $hasHarnessImage := false }}
{{- $hasLaneRuntimeImage := false }}
{{- $hasProbeImage := false }}
{{- $hasCacheService := false }}
{{- $hasCachePort := false }}
{{- $hasBrokerTokenReviewRole := false }}
{{- $explicitBrokerTokenReviewRole := "" }}
{{- range $i, $arg := $args }}
{{- if hasPrefix "--secure-mode=" $arg }}{{- $hasSecureMode = true }}{{- end }}
{{- if hasPrefix "--forge-providers-file=" $arg }}{{- $hasProvidersFile = true }}{{- end }}
{{- if hasPrefix "--run-namespace=" $arg }}{{- $hasRunNamespace = true }}{{- end }}
{{- if hasPrefix "--harness-image=" $arg }}{{- $hasHarnessImage = true }}{{- end }}
{{- if hasPrefix "--lane-runtime-image=" $arg }}{{- $hasLaneRuntimeImage = true }}{{- end }}
{{- if hasPrefix "--probe-image=" $arg }}{{- $hasProbeImage = true }}{{- end }}
{{- if hasPrefix "--dependency-cache-service=" $arg }}{{- $hasCacheService = true }}{{- end }}
{{- if hasPrefix "--dependency-cache-port=" $arg }}{{- $hasCachePort = true }}{{- end }}
{{- if hasPrefix "--broker-tokenreview-cluster-role=" $arg }}{{- $hasBrokerTokenReviewRole = true }}{{- $explicitBrokerTokenReviewRole = $arg }}
{{- else if hasPrefix "-broker-tokenreview-cluster-role=" $arg }}{{- $hasBrokerTokenReviewRole = true }}{{- $explicitBrokerTokenReviewRole = printf "--%s" (trimPrefix "-" $arg) }}
{{- else if or (eq $arg "--broker-tokenreview-cluster-role") (eq $arg "-broker-tokenreview-cluster-role") }}
{{- $hasBrokerTokenReviewRole = true }}
{{- if and (lt (add1 $i) (len $args)) (not (hasPrefix "-" (index $args (add1 $i)))) }}
{{- $explicitBrokerTokenReviewRole = printf "--broker-tokenreview-cluster-role=%s" (index $args (add1 $i)) }}
{{- else }}
{{- fail "a bare --broker-tokenreview-cluster-role argument has no value at render time: the operator's flag parser consumes the next argument, so pass --broker-tokenreview-cluster-role=<name> or a value that does not start with '-'" }}
{{- end }}
{{- end }}
{{- end }}
{{- if not $hasSecureMode }}{{- $args = append $args "--secure-mode=true" }}{{- end }}
{{- if not $hasProvidersFile }}{{- $args = append $args "--forge-providers-file=/etc/courier/forge-providers.json" }}{{- end }}
{{- if not $hasRunNamespace }}{{- $args = append $args (printf "--run-namespace=%s" $secure.runNamespace) }}{{- end }}
{{- $harnessRepository := $secure.harnessImage.repository }}
{{- $harnessTag := $secure.harnessImage.tag }}
{{- if not $harnessTag }}{{- $harnessTag = .Chart.AppVersion }}{{- end }}
{{- if not $hasHarnessImage }}{{- $args = append $args (printf "--harness-image=%s:%s" $harnessRepository $harnessTag) }}{{- end }}
{{- $laneRuntimeRepository := $secure.laneRuntimeImage.repository }}
{{- $laneRuntimeTag := $secure.laneRuntimeImage.tag }}
{{- if not $laneRuntimeTag }}{{- $laneRuntimeTag = .Chart.AppVersion }}{{- end }}
{{- if not $hasLaneRuntimeImage }}{{- $args = append $args (printf "--lane-runtime-image=%s:%s" $laneRuntimeRepository $laneRuntimeTag) }}{{- end }}
{{- if not $hasProbeImage }}{{- $args = append $args (printf "--probe-image=%s" $secure.probeImage) }}{{- end }}
{{- if $secure.dependencyCacheService }}
{{- if not $hasCacheService }}{{- $args = append $args (printf "--dependency-cache-service=%s" $secure.dependencyCacheService) }}{{- end }}
{{- if $secure.dependencyCachePort }}
{{- if not $hasCachePort }}{{- $args = append $args (printf "--dependency-cache-port=%d" (int $secure.dependencyCachePort)) }}{{- end }}
{{- end }}
{{- end }}
{{- if $secure.dependencyCache.enabled }}
{{- /* The chart owns the dependency cache Service when it renders one (#136):
  an external dependencyCacheService would point the operator at a second,
  silent source of approved modules, so the two are mutually exclusive. The
  port flag must agree with the rendered Service's port or the operator pins
  a worker GOPROXY address the cache never serves. */}}
{{- if or $secure.dependencyCacheService $hasCacheService }}
{{- fail "secure.dependencyCache.enabled and secure.dependencyCacheService are mutually exclusive: the chart renders its own dependency cache Service; clear one of them" }}
{{- end }}
{{- if and $secure.dependencyCachePort (ne (int $secure.dependencyCachePort) (int $secure.dependencyCache.port)) }}
{{- fail (printf "secure.dependencyCachePort %d contradicts the rendered dependency cache port %d: the operator would pin a worker GOPROXY address the cache never serves" (int $secure.dependencyCachePort) (int $secure.dependencyCache.port)) }}
{{- end }}
{{- $args = append $args (printf "--dependency-cache-service=%s/%s-dependency-cache" .Release.Namespace .Release.Name) }}
{{- end }}
{{- $effectiveBrokerTokenReviewRole := $secure.brokerTokenReviewClusterRole | default "courier-broker-tokenreview" }}
{{- if $hasBrokerTokenReviewRole }}
{{- if ne $explicitBrokerTokenReviewRole (printf "--broker-tokenreview-cluster-role=%s" $effectiveBrokerTokenReviewRole) }}
{{- fail (printf "explicit arg %s contradicts the rendered broker TokenReview ClusterRole %q (secure.brokerTokenReviewClusterRole=%q): the chart renders the ClusterRole under a name the operator never binds" $explicitBrokerTokenReviewRole $effectiveBrokerTokenReviewRole $secure.brokerTokenReviewClusterRole) }}
{{- end }}
{{- else if $secure.brokerTokenReviewClusterRole }}
{{- $args = append $args (printf "--broker-tokenreview-cluster-role=%s" $effectiveBrokerTokenReviewRole) }}
{{- end }}
{{- if $secure.modelGateway }}
{{- if $secure.modelGateway.url }}
{{- $args = append $args (printf "--model-gateway-url=%s" $secure.modelGateway.url) }}
{{- if $secure.modelGateway.keySecret }}
{{- $args = append $args (printf "--model-gateway-key-secret=%s" $secure.modelGateway.keySecret) }}
{{- if $secure.modelGateway.keySecretKey }}
{{- $args = append $args (printf "--model-gateway-key-name=%s" $secure.modelGateway.keySecretKey) }}
{{- end }}
{{- end }}
{{- end }}
{{- if $secure.modelGateway.cidr }}
{{- $args = append $args (printf "--model-gateway-cidr=%s" $secure.modelGateway.cidr) }}
{{- if $secure.modelGateway.port }}
{{- $args = append $args (printf "--model-gateway-port=%d" (int $secure.modelGateway.port)) }}
{{- end }}
{{- end }}
{{- end }}
{{- $advisory := $secure.completionAdvisory | default dict }}
{{- $advisoryMode := $advisory.mode | default "" | toString | trim | lower }}
{{- $advisoryModel := $advisory.model | default "" | toString | trim }}
{{- if $advisoryMode }}
{{- if not (has $advisoryMode (list "off" "observe" "act")) }}
{{- fail (printf "secure.completionAdvisory.mode %q is not a valid completion-advisory mode (want off, observe, or act)" $advisoryMode) }}
{{- end }}
{{- if eq $advisoryMode "off" }}
{{- if $advisoryModel }}
{{- fail "secure.completionAdvisory.mode is off but secure.completionAdvisory.model is set: the disabled baseline carries no decision model" }}
{{- end }}
{{- else }}
{{- if not $advisoryModel }}
{{- fail (printf "secure.completionAdvisory.mode %q requires secure.completionAdvisory.model: the judge needs a decision model" $advisoryMode) }}
{{- end }}
{{- if not $secure.modelGateway.url }}
{{- fail (printf "secure.completionAdvisory.mode %q requires secure.modelGateway.url: the judge rides the deployment's model gateway" $advisoryMode) }}
{{- end }}
{{- $args = append $args (printf "--completion-advisory-mode=%s" $advisoryMode) }}
{{- $args = append $args (printf "--completion-advisory-model=%s" $advisoryModel) }}
{{- end }}
{{- end }}
{{- end }}
{{- if $secure.enabled }}
{{- $persistence := deepCopy (.Values.persistence | default dict) }}
{{- $_ := set $persistence "forge-providers" (dict
  "type" "configMap"
  "name" (printf "%s-forge-providers" .Release.Name)
  "globalMounts" (list (dict "path" "/etc/courier" "readOnly" true))) }}
{{- $_ := set .Values "persistence" $persistence }}
{{- end }}
{{- /* Bootstrap laneProfiles serialize into a chart ConfigMap mounted into
  the manager and passed through the source-neutral
  --bootstrap-lane-profiles-file seam. The library's built-in configMaps
  checksum annotates the pod template, so a values change rolls the manager
  on a normal upgrade. Helm never renders LaneProfile resources, so the
  CRD-ordering race stays structurally closed. */}}
{{- $laneProfiles := .Values.laneProfiles | default (dict) }}
{{- if $laneProfiles }}
{{- $hasBootstrapLaneFile := false }}
{{- range $arg := $args }}
{{- if or (eq $arg "--bootstrap-lane-profiles-file") (hasPrefix "--bootstrap-lane-profiles-file=" $arg) }}{{- $hasBootstrapLaneFile = true }}{{- end }}
{{- end }}
{{- if not $hasBootstrapLaneFile }}
{{- $profiles := list }}
{{- range $name, $spec := $laneProfiles }}
{{- if not (kindIs "map" $spec) }}
{{- fail (printf "laneProfiles entry %q must be a mapping of lane spec fields" $name) }}
{{- end }}
{{- if or (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $name)) (gt (len $name) 63) }}
{{- fail (printf "laneProfiles name %q must be a valid DNS-1123 label (lowercase alphanumeric or '-', at most 63 characters, starting and ending with an alphanumeric)" $name) }}
{{- end }}
{{- if not (index $spec "roles") }}
{{- fail (printf "laneProfiles entry %q requires at least one entry under roles" $name) }}
{{- end }}
{{- if hasKey $spec "suspended" }}{{- if not (kindIs "bool" (index $spec "suspended")) }}
{{- fail (printf "laneProfiles entry %q suspended must be a boolean" $name) }}
{{- end }}{{- end }}
{{- $entry := deepCopy $spec }}
{{- $_ := set $entry "name" $name }}
{{- $profiles = append $profiles $entry }}
{{- end }}
{{- $laneConfig := toYaml (dict "profiles" $profiles) }}
{{- $configMaps := deepCopy (.Values.configMaps | default dict) }}
{{- $_ := set $configMaps "bootstrap-lane-profiles" (dict
  "suffix" "bootstrap-lane-profiles"
  "data" (dict "profiles.yaml" $laneConfig)) }}
{{- $_ := set .Values "configMaps" $configMaps }}
{{- $persistence := deepCopy (.Values.persistence | default dict) }}
{{- $_ := set $persistence "bootstrap-lane-profiles" (dict
  "type" "configMap"
  "identifier" "bootstrap-lane-profiles"
  "globalMounts" (list (dict "path" "/etc/courier/lane-profiles" "readOnly" true))) }}
{{- $_ := set .Values "persistence" $persistence }}
{{- $args = append $args "--bootstrap-lane-profiles-file=/etc/courier/lane-profiles/profiles.yaml" }}
{{- end }}
{{- end }}
{{- /* Cron schedules serialize into a chart ConfigMap mounted into the
  manager and passed through the --cron-schedules-file seam, mirroring the
  bootstrap-lane-profiles transport: the library's built-in configMaps
  checksum rolls the manager on a values change, and an explicit
  --cron-schedules-file arg takes precedence. */}}
{{- $cronSchedules := dig "cron" "schedules" (dict) .Values }}
{{- if $cronSchedules }}
{{- $hasCronFile := false }}
{{- range $arg := $args }}
{{- if or (eq $arg "--cron-schedules-file") (hasPrefix "--cron-schedules-file=" $arg) }}{{- $hasCronFile = true }}{{- end }}
{{- end }}
{{- if not $hasCronFile }}
{{- $entries := list }}
{{- range $name, $spec := $cronSchedules }}
{{- if not (kindIs "map" $spec) }}
{{- fail (printf "cron.schedules entry %q must be a mapping of job fields" $name) }}
{{- end }}
{{- if or (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $name)) (gt (len $name) 63) }}
{{- fail (printf "cron.schedules name %q must be a valid DNS-1123 label (lowercase alphanumeric or '-', at most 63 characters, starting and ending with an alphanumeric)" $name) }}
{{- end }}
{{- if or (not $spec.repo) (not (regexMatch "^[^/]+/[^/]+$" $spec.repo)) }}
{{- fail (printf "cron.schedules entry %q requires repo in owner/name form" $name) }}
{{- end }}
{{- if kindIs "string" $spec.issue }}
{{- fail (printf "cron.schedules entry %q requires issue as a number" $name) }}
{{- end }}
{{- if or (not $spec.issue) (lt (float64 $spec.issue) 1.0) (ne (float64 $spec.issue) (floor (float64 $spec.issue))) }}
{{- fail (printf "cron.schedules entry %q requires a positive integer issue number" $name) }}
{{- end }}
{{- if not $spec.lane }}
{{- fail (printf "cron.schedules entry %q requires lane" $name) }}
{{- end }}
{{- if not $spec.schedule }}
{{- fail (printf "cron.schedules entry %q requires schedule" $name) }}
{{- end }}
{{- if and $spec.mode (not (or (eq $spec.mode "resolve-issue") (eq $spec.mode "fix-pr"))) }}
{{- fail (printf "cron.schedules entry %q mode must be resolve-issue or fix-pr" $name) }}
{{- end }}
{{- $entry := deepCopy $spec }}
{{- $_ := set $entry "name" $name }}
{{- $entries = append $entries $entry }}
{{- end }}
{{- $cronConfig := toYaml (dict "schedules" $entries) }}
{{- $configMaps := deepCopy (.Values.configMaps | default dict) }}
{{- $_ := set $configMaps "cron-schedules" (dict
  "suffix" "cron-schedules"
  "data" (dict "schedules.yaml" $cronConfig)) }}
{{- $_ := set .Values "configMaps" $configMaps }}
{{- $persistence := deepCopy (.Values.persistence | default dict) }}
{{- $_ := set $persistence "cron-schedules" (dict
  "type" "configMap"
  "identifier" "cron-schedules"
  "globalMounts" (list (dict "path" "/etc/courier/cron-schedules" "readOnly" true))) }}
{{- $_ := set .Values "persistence" $persistence }}
{{- $args = append $args "--cron-schedules-file=/etc/courier/cron-schedules/schedules.yaml" }}
{{- end }}
{{- $cronPollInterval := dig "cron" "pollInterval" "" .Values }}
{{- if $cronPollInterval }}
{{- $args = append $args (printf "--cron-poll-interval=%s" $cronPollInterval) }}
{{- end }}
{{- end }}
{{- /* Deployment-approved skill bundles serialize into a chart ConfigMap
  mounted into the manager and passed through the --skill-bundles-file
  seam, mirroring the bootstrap-lane-profiles transport: the library's
  built-in configMaps checksum annotates the pod template, so a values
  change rolls the manager on a normal upgrade, and an explicit
  --skill-bundles-file arg takes precedence. Each entry's source must be a
  plain directory tree mounted by the deployment; a bundle's interior must
  not contain symlinks. */}}
{{- $skillBundles := .Values.skillBundles | default (dict) }}
{{- if $skillBundles }}
{{- $hasSkillBundlesFile := false }}
{{- range $arg := $args }}
{{- if or (eq $arg "--skill-bundles-file") (hasPrefix "--skill-bundles-file=" $arg) }}{{- $hasSkillBundlesFile = true }}{{- end }}
{{- end }}
{{- if not $hasSkillBundlesFile }}
{{- $bundles := list }}
{{- range $name, $spec := $skillBundles }}
{{- if not (kindIs "map" $spec) }}
{{- fail (printf "skillBundles entry %q must be a mapping of bundle fields" $name) }}
{{- end }}
{{- if or (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $name)) (gt (len $name) 63) }}
{{- fail (printf "skillBundles name %q must be a valid DNS-1123 label (lowercase alphanumeric or '-', at most 63 characters, starting and ending with an alphanumeric)" $name) }}
{{- end }}
{{- if hasKey $spec "source" }}
{{- if or (not (kindIs "string" (index $spec "source"))) (not (index $spec "source")) }}
{{- fail (printf "skillBundles entry %q source must be a non-empty string" $name) }}
{{- end }}
{{- end }}
{{- $source := index $spec "source" | default (printf "/etc/courier/skill-bundles/%s" $name) }}
{{- if not (hasPrefix "/" $source) }}
{{- fail (printf "skillBundles entry %q source %q must be an absolute path starting with '/'" $name $source) }}
{{- end }}
{{- $bundles = append $bundles (dict "name" $name "source" $source) }}
{{- end }}
{{- $skillConfig := toYaml (dict "bundles" $bundles) }}
{{- $configMaps := deepCopy (.Values.configMaps | default dict) }}
{{- $_ := set $configMaps "bootstrap-skill-bundles" (dict
  "suffix" "bootstrap-skill-bundles"
  "data" (dict "bundles.yaml" $skillConfig)) }}
{{- $_ := set .Values "configMaps" $configMaps }}
{{- $persistence := deepCopy (.Values.persistence | default dict) }}
{{- $_ := set $persistence "bootstrap-skill-bundles" (dict
  "type" "configMap"
  "identifier" "bootstrap-skill-bundles"
  "globalMounts" (list (dict "path" "/etc/courier/skill-bundles-config" "readOnly" true))) }}
{{- $_ := set .Values "persistence" $persistence }}
{{- $args = append $args "--skill-bundles-file=/etc/courier/skill-bundles-config/bundles.yaml" }}
{{- end }}
{{- end }}
{{- $externalCapacity := .Values.externalCapacity | default (dict) }}
{{- if $externalCapacity.enabled }}
{{- $hasExternalCapacityFile := false }}
{{- range $arg := $args }}
{{- if or (eq $arg "--external-capacity-checks-file") (hasPrefix "--external-capacity-checks-file=" $arg) }}{{- $hasExternalCapacityFile = true }}{{- end }}
{{- end }}
{{- if not $hasExternalCapacityFile }}
{{- $checks := $externalCapacity.checks | default (list) }}
{{- if not $checks }}
{{- fail "externalCapacity.enabled requires at least one entry in externalCapacity.checks" }}
{{- end }}
{{- $entries := list }}
{{- $checkIndex := 0 }}
{{- range $check := $checks }}
{{- $checkIndex = add1 $checkIndex }}
{{- if not (kindIs "map" $check) }}
{{- fail (printf "externalCapacity.checks entry %d must be a mapping of check fields" $checkIndex) }}
{{- end }}
{{- if or (not $check.capacityID) (not $check.provider) }}
{{- fail (printf "externalCapacity.enabled requires each check to set capacityID and provider (check %d)" $checkIndex) }}
{{- end }}
{{- $entry := dict "capacityID" $check.capacityID "provider" $check.provider }}
{{- if $check.modelName }}{{- $_ := set $entry "modelName" $check.modelName }}{{- end }}
{{- if $check.credentialSecretName }}{{- $_ := set $entry "credentialSecretName" $check.credentialSecretName }}{{- end }}
{{- if $check.credentialSecretKey }}{{- $_ := set $entry "credentialSecretKey" $check.credentialSecretKey }}{{- end }}
{{- if $check.query }}{{- $_ := set $entry "query" $check.query }}{{- end }}
{{- if hasKey $check "maxSampleAgeSeconds" }}{{- $_ := set $entry "maxSampleAgeSeconds" $check.maxSampleAgeSeconds }}{{- end }}
{{- if hasKey $check "blockAtPercent" }}{{- $_ := set $entry "blockAtPercent" $check.blockAtPercent }}{{- end }}
{{- if hasKey $check "resumeAtPercent" }}{{- $_ := set $entry "resumeAtPercent" $check.resumeAtPercent }}{{- end }}
{{- if hasKey $check "pollIntervalSeconds" }}{{- $_ := set $entry "pollIntervalSeconds" $check.pollIntervalSeconds }}{{- end }}
{{- if hasKey $check "timeoutSeconds" }}{{- $_ := set $entry "timeoutSeconds" $check.timeoutSeconds }}{{- end }}
{{- if $check.maxAgeSeconds }}{{- $_ := set $entry "maxAgeSeconds" $check.maxAgeSeconds }}{{- end }}
{{- if $check.baseURL }}{{- $_ := set $entry "baseURL" $check.baseURL }}{{- end }}
{{- $entries = append $entries $entry }}
{{- end }}
{{- $checksConfig := toYaml (dict "checks" $entries) }}
{{- $configMaps := deepCopy (.Values.configMaps | default dict) }}
{{- $_ := set $configMaps "external-capacity-checks" (dict
  "suffix" "external-capacity-checks"
  "data" (dict "checks.yaml" $checksConfig)) }}
{{- $_ := set .Values "configMaps" $configMaps }}
{{- $persistence := deepCopy (.Values.persistence | default dict) }}
{{- $_ := set $persistence "external-capacity-checks" (dict
  "type" "configMap"
  "identifier" "external-capacity-checks"
  "globalMounts" (list (dict "path" "/etc/courier/external-capacity" "readOnly" true))) }}
{{- $_ := set .Values "persistence" $persistence }}
{{- $args = append $args "--external-capacity-checks-file=/etc/courier/external-capacity/checks.yaml" }}
{{- end }}
{{- end }}
{{- $evidence := .Values.evidence }}
{{- if $evidence.enabled }}
{{- if not $evidence.keySecret }}
{{- fail "evidence.enabled requires evidence.keySecret" }}
{{- end }}
{{- $hasEvidenceKeySecret := false }}
{{- $hasEvidenceBind := false }}
{{- $hasEvidenceService := false }}
{{- range $arg := $args }}
{{- if hasPrefix "--evidence-intake-key-secret=" $arg }}{{- $hasEvidenceKeySecret = true }}{{- end }}
{{- if hasPrefix "--evidence-intake-bind=" $arg }}{{- $hasEvidenceBind = true }}{{- end }}
{{- if hasPrefix "--evidence-intake-service=" $arg }}{{- $hasEvidenceService = true }}{{- end }}
{{- end }}
{{- if not $hasEvidenceKeySecret }}{{- $args = append $args (printf "--evidence-intake-key-secret=%s" $evidence.keySecret) }}{{- end }}
{{- if not $hasEvidenceBind }}{{- $args = append $args (printf "--evidence-intake-bind=:%d" (int $evidence.port)) }}{{- end }}
{{- if not $hasEvidenceService }}{{- $args = append $args (printf "--evidence-intake-service=http://%s-evidence.%s.svc" .Release.Name .Release.Namespace) }}{{- end }}
{{- end }}
{{- /* The boolean flag names courier.scanGoFlags needs from the manager:
  cmd/main.go's plus zap-devel from zap.Options.BindFlags.
  TestGoFlagRegistriesMatchBinaries pins this list to that source; the
  console's registries live in courier.scanConsoleArgs. */}}
{{- $managerBoolFlags := (list "dispatch-enabled" "dispatch-pr-fix-exclusions" "label-source-enabled" "leader-elect" "rebase-model-assist" "secure-mode" "zap-devel") }}
{{- /* Every flag the manager registers, so courier.scanGoFlags can refuse a
  flag the binary does not define the way flag.Parse does: cmd/main.go's
  registrations plus the five zap.Options.BindFlags flags and the kubeconfig
  flag controller-runtime's client/config init registers.
  TestGoFlagRegistriesMatchBinaries pins this list to that source. */}}
{{- $managerKnownFlags := (list "bootstrap-lane-profiles-file" "broker-tokenreview-cluster-role" "completion-advisory-mode" "completion-advisory-model" "context7-mcp-url" "contribute-admission-bind" "contribute-admission-key" "contribute-admission-key-secret" "contribute-read-key" "contribute-read-key-secret" "cron-poll-interval" "cron-schedules-file" "dependency-cache-port" "dependency-cache-service" "dispatch-agent-name" "dispatch-base-url" "dispatch-enabled" "dispatch-http-timeout" "dispatch-lane" "dispatch-lane-binding" "dispatch-poll-interval" "dispatch-pr-fix-exclusions" "dispatch-queue-lane" "dispatch-rebase-capable" "dispatch-rebase-executor" "dispatch-rebase-lane" "done-retention" "evidence-intake-bind" "evidence-intake-key-secret" "evidence-intake-service" "executor-environment-secret" "executor-image" "external-capacity-checks-file" "failed-retention" "forge-providers-file" "git-author-email" "git-author-name" "git-committer-email" "git-committer-name" "git-credential-secret" "git-guard-forge-cidrs" "git-remote-template" "git-token-key" "github-app-endpoint" "github-app-id" "github-app-installation-id" "github-app-owner" "github-app-private-key-name" "github-app-private-key-secret" "github-credential-secret" "github-mcp-url" "github-token-key" "harness-image" "health-probe-bind-address" "kubeconfig" "label-source-enabled" "label-source-fix-label" "label-source-lane" "label-source-poll-interval" "label-source-repos" "label-source-trigger-label" "lane-runtime-image" "leader-elect" "leader-election-id" "legacy-git-guard-egress-cidrs" "litellm-operator-namespace" "litellm-proxy-selector" "metrics-bind-address" "metrics-mcp-url" "model-gateway-cidr" "model-gateway-key-name" "model-gateway-key-secret" "model-gateway-port" "model-gateway-url" "needs-human-retention" "observer-credential-key" "observer-credential-secret" "opencode-agent" "operator-api-bind" "operator-api-token-key" "operator-api-token-secret" "owned-namespace" "pr-reviewer-identity" "probe-image" "provisioning-collision-grace" "readapi-bind" "readapi-token-key" "readapi-token-secret" "rebase-model-assist" "rebase-model-gateway-key-name" "rebase-model-gateway-key-secret" "rebase-model-gateway-url" "run-namespace" "secure-mode" "skill-bundles-file" "terminal-audit-keep" "work-item-comment-credential-key" "work-item-comment-credential-secret" "zap-devel" "zap-encoder" "zap-log-level" "zap-stacktrace-level" "zap-time-encoding") }}
{{- $litellm := .Values.litellm }}
{{- if $litellm.enabled }}
{{- if not $litellm.operatorNamespaces }}
{{- fail "litellm.enabled requires litellm.operatorNamespaces" }}
{{- end }}
{{- /* Explicit args win, resolved with Go flag-package semantics so any
  form (--flag, -flag, --flag value, --flag=value) counts and the manager's
  own last-occurrence rule decides between it and the rendered value. The
  repeatable namespace flag accumulates instead of replacing: the chart
  renders RBAC from litellm.operatorNamespaces, so an explicit namespace
  adds a flag whose RBAC the operator must provide. A scan the manager
  would exit on, or a bare watched flag that swallows a following chart
  flag as its value, fails the render instead. */}}
{{- $litellmScan := dict }}
{{- $_ := include "courier.scanGoFlags" (dict "args" $args "boolFlags" $managerBoolFlags "knownFlags" $managerKnownFlags "watch" (list "litellm-proxy-selector" "litellm-operator-namespace") "out" $litellmScan) }}
{{- if get $litellmScan "broken" }}
{{- fail "controllers.main.containers.main.args end on a bare flag, carry a malformed flag or -h/--help, or name a flag the manager does not define: the manager exits at startup, so litellm discovery cannot render usable flags" }}
{{- end }}
{{- if or (hasPrefix "-" (default "" (get $litellmScan "litellm-operator-namespace"))) (hasPrefix "-" (default "" (get $litellmScan "litellm-proxy-selector"))) }}
{{- fail "a bare --litellm-operator-namespace or --litellm-proxy-selector in controllers.main.containers.main.args takes the next argument as its value, and that argument is a chart-injected flag the manager validates as an invalid namespace or selector: the manager exits at startup" }}
{{- end }}
{{- range $ns := $litellm.operatorNamespaces }}
{{- $flag := printf "--litellm-operator-namespace=%s" $ns }}
{{- if and (not (has $flag $args)) (ne $ns (get $litellmScan "litellm-operator-namespace")) }}{{- $args = append $args $flag }}{{- end }}
{{- end }}
{{- if and $litellm.proxySelector (not (get $litellmScan "litellm-proxy-selector.seen")) }}{{- $args = append $args (printf "--litellm-proxy-selector=%s" $litellm.proxySelector) }}{{- end }}
{{- end }}
{{- $contributeAPI := .Values.contributeAPI }}
{{- if $contributeAPI.enabled }}
{{- if not $contributeAPI.keySecret }}
{{- fail "contributeAPI.enabled requires contributeAPI.keySecret" }}
{{- end }}
{{- $hasAdmissionKeySecret := false }}
{{- $hasAdmissionBind := false }}
{{- $hasReadKeySecret := false }}
{{- range $arg := $args }}
{{- if hasPrefix "--contribute-admission-key-secret=" $arg }}{{- $hasAdmissionKeySecret = true }}{{- end }}
{{- if hasPrefix "--contribute-admission-bind=" $arg }}{{- $hasAdmissionBind = true }}{{- end }}
{{- if hasPrefix "--contribute-read-key-secret=" $arg }}{{- $hasReadKeySecret = true }}{{- end }}
{{- end }}
{{- if not $hasAdmissionKeySecret }}{{- $args = append $args (printf "--contribute-admission-key-secret=%s" $contributeAPI.keySecret) }}{{- end }}
{{- if not $hasAdmissionBind }}{{- $args = append $args (printf "--contribute-admission-bind=:%d" (int $contributeAPI.port)) }}{{- end }}
{{- if and $contributeAPI.readKeySecret (not $hasReadKeySecret) }}{{- $args = append $args (printf "--contribute-read-key-secret=%s" $contributeAPI.readKeySecret) }}{{- end }}
{{- end }}
{{- $readAPI := .Values.readAPI }}
{{- if $readAPI.enabled }}
{{- if not $readAPI.keySecret }}
{{- fail "readAPI.enabled requires readAPI.keySecret" }}
{{- end }}
{{- $hasReadAPITokenSecret := false }}
{{- $hasReadAPIBind := false }}
{{- range $arg := $args }}
{{- if hasPrefix "--readapi-token-secret=" $arg }}{{- $hasReadAPITokenSecret = true }}{{- end }}
{{- if hasPrefix "--readapi-bind=" $arg }}{{- $hasReadAPIBind = true }}{{- end }}
{{- end }}
{{- if not $hasReadAPITokenSecret }}{{- $args = append $args (printf "--readapi-token-secret=%s" $readAPI.keySecret) }}{{- end }}
{{- if not $hasReadAPIBind }}{{- $args = append $args (printf "--readapi-bind=:%d" (int $readAPI.port)) }}{{- end }}
{{- end }}
{{- $operatorAPI := .Values.operatorAPI }}
{{- if $operatorAPI.enabled }}
{{- if not $operatorAPI.keySecret }}
{{- fail "operatorAPI.enabled requires operatorAPI.keySecret" }}
{{- end }}
{{- $hasOperatorAPITokenSecret := false }}
{{- $hasOperatorAPIBind := false }}
{{- range $arg := $args }}
{{- if hasPrefix "--operator-api-token-secret=" $arg }}{{- $hasOperatorAPITokenSecret = true }}{{- end }}
{{- if hasPrefix "--operator-api-bind=" $arg }}{{- $hasOperatorAPIBind = true }}{{- end }}
{{- end }}
{{- if not $hasOperatorAPITokenSecret }}{{- $args = append $args (printf "--operator-api-token-secret=%s" $operatorAPI.keySecret) }}{{- end }}
{{- if not $hasOperatorAPIBind }}{{- $args = append $args (printf "--operator-api-bind=:%d" (int $operatorAPI.port)) }}{{- end }}
{{- end }}
{{- $operatorConsole := .Values.operatorConsole }}
{{- /* The console's contribution attempt state is per-process, so every live
  console must render as exactly one non-autoscaled, recreated pod. The
  guard derives liveness the same way console-networkpolicy.yaml.tpl does —
  operatorConsole.enabled or a raw controllers.console.enabled=true both
  start console pods, and the raw args path is a documented way to configure
  the contribution form — so neither path can bypass the invariant. */}}
{{- $consoleController := index .Values.controllers "console" }}
{{- $consoleLive := $operatorConsole.enabled }}
{{- if $consoleController }}
{{- $consoleEnabledRaw := index $consoleController "enabled" }}
{{- if eq (toString $consoleEnabledRaw) "true" }}{{- $consoleLive = true }}{{- end }}
{{- end }}
{{- if and $consoleLive $consoleController (hasKey $consoleController "replicas") }}
{{- $consoleReplicas := index $consoleController "replicas" }}
{{- if or (ne (int $consoleReplicas) 1) (ne (printf "%v" $consoleReplicas) "1") }}
{{- fail (printf "controllers.console.replicas %v must be 1: the console supports exactly one replica because contribution attempt state is per-process" $consoleReplicas) }}
{{- end }}
{{- end }}
{{- if and $consoleLive $consoleController (index $consoleController "horizontalPodAutoscaler") }}
{{- fail "controllers.console.horizontalPodAutoscaler must not be set: the console supports exactly one replica because contribution attempt state is per-process" }}
{{- end }}
{{- if and $consoleLive $consoleController }}
{{- $consoleStrategy := index $consoleController "strategy" }}
{{- if and $consoleStrategy (ne $consoleStrategy "Recreate") }}
{{- fail "controllers.console.strategy must be Recreate: a rolling update would run two consoles at once and contribution attempt state is per-process" }}
{{- end }}
{{- end }}
{{- /* The status listener answers GET /v1/contributions/<run> only when the
  manager starts its admission listener: the binary exits when a bind has no
  admission key (validateContributeAdmissionFlags, cmd/main.go), and it serves
  reads only with a read key on top, so all three of bind, admission key, and
  read key must resolve or the console can only fail its status reads. main.go
  reads those values with strings.TrimSpace, so the scan trims every value it
  resolves: a whitespace-only secret is empty to the manager and to the guard.
   The manager args already carry the injected values-derived flags plus raw
   overrides, so one scan of them resolves what the manager actually runs,
   whether or not contributeAPI.enabled settled the flags above, so a raw
   arg cannot bypass it.
   The scan also tracks the two credential entry names, which default to
   token: with the read Secret naming the same entry as the admission
   Secret, validateContributeReadFlags (cmd/main.go) exits the manager at
   startup, so that pairing crash-loops a manager-only release too. The
   shared-entry guard below therefore runs on every render. The scan's
   broken outcome — a bare trailing flag, a malformed flag, -h/--help, or a
   flag the manager does not define — makes flag.Parse (cmd/main.go) exit
   the manager at startup the same way, so the parser-exit guard below runs
   on every render too. The read-surface guard is console-only: without a
   live console nothing consumes status reads, and it stays derived for
   every live console so it covers both the
   operatorConsole.enabled convenience path and a console started only by
   raw controllers.console.enabled=true. */}}
{{- $statusRead := dict }}
{{- $_ := include "courier.scanGoFlags" (dict "args" $args "boolFlags" $managerBoolFlags "knownFlags" $managerKnownFlags "watch" (list "contribute-read-key-secret" "contribute-admission-bind" "contribute-admission-key-secret" "contribute-read-key" "contribute-admission-key") "out" $statusRead) }}
{{- if get $statusRead "broken" }}
{{- fail "controllers.main.containers.main.args end on a bare flag, carry a malformed flag or -h/--help, or name a flag the manager does not define: the manager exits at startup, so the release cannot render a manager that runs" }}
{{- end }}
{{- $effectiveReadKeySecret := trim (default "" (get $statusRead "contribute-read-key-secret")) }}
{{- $effectiveAdmissionKeySecret := trim (default "" (get $statusRead "contribute-admission-key-secret")) }}
{{- $effectiveAdmissionKey := "token" }}
{{- if hasKey $statusRead "contribute-admission-key" }}{{- $effectiveAdmissionKey = trim (get $statusRead "contribute-admission-key") }}{{- end }}
{{- $effectiveReadKey := "token" }}
{{- if hasKey $statusRead "contribute-read-key" }}{{- $effectiveReadKey = trim (get $statusRead "contribute-read-key") }}{{- end }}
{{- if and (not (empty $effectiveReadKeySecret)) (eq $effectiveReadKeySecret $effectiveAdmissionKeySecret) (eq $effectiveReadKey $effectiveAdmissionKey) }}
{{- fail "contributeAPI.readKeySecret (or raw --contribute-read-key-secret) must not name the same Secret entry as the admission credential (--contribute-admission-key-secret with --contribute-admission-key, both key token by default): the manager exits at startup when one entry authenticates both admissions and status reads" }}
{{- end }}
{{- $managerServesStatusReads := true }}
{{- if $consoleLive }}
{{- $effectiveAdmissionBind := trim (default "" (get $statusRead "contribute-admission-bind")) }}
{{- $managerServesStatusReads = not (or (empty $effectiveReadKeySecret) (empty $effectiveAdmissionBind) (empty $effectiveAdmissionKeySecret)) }}
{{- if not $operatorConsole.enabled }}
{{- /* A raw-enabled console takes its status URL only from raw args, and
  courier-console parses them the same way, so the effective URL is the last
  value parsed, an empty one clears it, and nothing past the end of the flags
  counts. A scan courier-console would exit on fails the render: a live
  console could never serve its status page. */}}
{{- $rawConsoleContainers := dig "containers" "console" (dict) $consoleController }}
{{- $rawConsoleArgs := default (list) (get $rawConsoleContainers "args") }}
{{- $rawStatusRead := dict }}
{{- $_ := include "courier.scanConsoleArgs" (dict "args" $rawConsoleArgs "watch" (list "contribute-status-url") "out" $rawStatusRead) }}
{{- if get $rawStatusRead "broken" }}
{{- fail "controllers.console.containers.console.args end on a bare flag, carry a malformed flag or -h/--help, or name a flag courier-console does not define: courier-console exits at startup, so a live console cannot serve the contribution status page" }}
{{- end }}
{{- $rawContributeStatusURL := default "" (get $rawStatusRead "contribute-status-url") }}
{{- if and (not (empty $rawContributeStatusURL)) (not $managerServesStatusReads) }}
{{- fail "operatorConsole.contributeStatus.url requires the manager to serve status reads (contributeAPI.enabled with contributeAPI.readKeySecret, or raw --contribute-read-key-secret, --contribute-admission-bind, and --contribute-admission-key-secret manager args): the contribution listener answers status reads only with a read key on an admission listener started with its key" }}
{{- end }}
{{- end }}
{{- end }}
{{- if $operatorConsole.enabled }}
{{- /* The console is the chart's second controller. Its image and its
  operator-supplied args follow the same has* guard pattern as the manager
  blocks above; the secret files are single-file subPath mounts so the two
  Secret volumes never share a mount path. With two controllers the library
  appends every controller identifier to its object names, so both are
  force-renamed to the names a one-controller release already rendered —
  the manager Deployment keeps its name across the flip. */}}
{{- $fullname := include "bjw-s.common.lib.chart.names.fullname" . }}
{{- $console := index .Values.controllers "console" }}
{{- if not (hasKey $console "forceRename") }}{{- $_ := set $console "forceRename" (printf "%s-console" $fullname) }}{{- end }}
{{- $mainController := index .Values.controllers "main" }}
{{- if not (hasKey $mainController "forceRename") }}{{- $_ := set $mainController "forceRename" $fullname }}{{- end }}
{{- $consoleContainer := $console.containers.console }}
{{- $consoleImage := $consoleContainer.image }}
{{- if and (not $consoleImage.tag) (not $consoleImage.digest) }}
{{- $_ := set $consoleImage "tag" .Chart.AppVersion }}
{{- end }}
{{- $consoleArgs := concat (list) ($consoleContainer.args | default (list)) }}
{{- /* The mode-dependent guards, flag injection, and Secret mounts follow
the mode the binary will actually run, not only operatorConsole.auth.mode: a
raw -auth-mode/--auth-mode override in controllers.console args wins through
courier.scanConsoleArgs, and console-networkpolicy.yaml.tpl derives the
effective mode for its peers guards with the same scan. Settling it before
those mode-dependent steps keeps the chart from rendering an unstartable
console: values header mode overridden to token requires and mounts the
token Secrets, and a token-to-header override without a trusted header fails
the render instead of booting a binary that exits on its missing
--trusted-header. */}}
{{- $hasConsoleAuthMode := false }}
{{- $hasConsoleSessionKeyFile := false }}
{{- $hasConsoleTokensFile := false }}
{{- $hasConsoleTrustedHeader := false }}
{{- $hasConsoleBackendURL := false }}
{{- $hasConsoleForgeURL := false }}
{{- $hasConsoleContributeURL := false }}
{{- /* default dict keeps a values override that omits the contribute
block an empty map instead of nil, so field access fails closed through
the pair guards below rather than an opaque template error. */}}
{{- $consoleContributeValues := $operatorConsole.contribute | default (dict) }}
{{- $effectiveContributeURL := $consoleContributeValues.url }}
{{- $hasConsoleContributeTokenFile := false }}
{{- $effectiveContributeToken := not (empty $consoleContributeValues.tokenSecret) }}
{{- $hasConsoleContributeStatusURL := false }}
{{- /* default dict keeps a values override that omits the contributeStatus
block an empty map instead of nil, so field access fails closed through
the pair guard below rather than an opaque template error. */}}
{{- $consoleContributeStatusValues := $operatorConsole.contributeStatus | default (dict) }}
{{- $effectiveContributeStatusURL := $consoleContributeStatusValues.url }}
{{- $hasConsoleContributeStatusTokenFile := false }}
{{- $effectiveContributeStatusTokenFilePath := "" }}
{{- $effectiveContributeStatusToken := not (empty $consoleContributeStatusValues.tokenSecret) }}
{{- $hasConsoleReadAPITokenFile := false }}
{{- $hasConsoleBind := false }}
{{- $hasConsoleCookieSecure := false }}
{{- $effectiveMode := $operatorConsole.auth.mode }}
{{- $effectiveTrustedHeader := $operatorConsole.auth.trustedHeader }}
{{- /* default dict keeps a values override that omits the oidc block an
empty map instead of nil, so field access fails closed through the oidc
guards below rather than an opaque template error. */}}
{{- $consoleOIDCValues := $operatorConsole.auth.oidc | default (dict) }}
{{- $effectiveOIDCIssuer := $consoleOIDCValues.issuer }}
{{- $effectiveOIDCClientID := $consoleOIDCValues.clientID }}
{{- $effectiveOIDCClientSecret := $consoleOIDCValues.clientSecret }}
{{- $effectiveOIDCCallbackURL := $consoleOIDCValues.callbackURL }}
{{- $effectiveOIDCAllowedSubjects := $consoleOIDCValues.allowedSubjects | default (list) }}
{{- $effectiveOIDCGroupClaim := $consoleOIDCValues.groupClaim }}
{{- $effectiveOIDCAllowedGroups := $consoleOIDCValues.allowedGroups | default (list) }}
{{- $effectiveOIDCScopes := $consoleOIDCValues.scopes | default (list) }}
{{- $hasConsoleOIDCIssuer := false }}
{{- $hasConsoleOIDCClientID := false }}
{{- $hasConsoleOIDCClientSecretFile := false }}
{{- $hasConsoleOIDCCallbackURL := false }}
{{- $hasConsoleOIDCAllowedSubjects := false }}
{{- $hasConsoleOIDCGroupClaim := false }}
{{- $hasConsoleOIDCAllowedGroups := false }}
{{- $hasConsoleOIDCScopes := false }}
{{- $oidcClientSecretPath := "/etc/courier/console/oidc-client-secret" }}
{{- /* Every raw flag whose guards, injections, and Secret mounts follow the
  console binary is resolved with the same courier.scanGoFlags model as the
  manager and raw-console scans: both -flag and --flag spellings, a bare flag
  consuming the following argument whatever it looks like (a registered
  boolean never does), last occurrence winning, and nothing past the end of
  the flags counting. A scan courier-console would exit on fails the render
  rather than booting a console that exits. */}}
{{- $consoleArgScan := dict }}
{{- $_ := include "courier.scanConsoleArgs" (dict "args" $consoleArgs "watch" (list "auth-mode" "trusted-header" "session-key-file" "operator-tokens-file" "backend-url" "forge-base-url" "readapi-token-file" "bind" "cookie-secure" "contribute-status-url" "contribute-status-token-file" "contribute-url" "contribute-token-file" "oidc-issuer" "oidc-client-id" "oidc-client-secret-file" "oidc-callback-url" "oidc-allowed-subjects" "oidc-group-claim" "oidc-allowed-groups" "oidc-scopes") "out" $consoleArgScan) }}
{{- if get $consoleArgScan "broken" }}
{{- fail "controllers.console.containers.console.args end on a bare flag, carry a malformed flag or -h/--help, or name a flag courier-console does not define: courier-console exits at startup, so a live console cannot serve the contribution status page" }}
{{- end }}
{{- if hasKey $consoleArgScan "contribute-status-url" }}{{- $hasConsoleContributeStatusURL = true }}{{- $effectiveContributeStatusURL = get $consoleArgScan "contribute-status-url" }}{{- end }}
{{- if hasKey $consoleArgScan "contribute-status-token-file" }}
{{- $hasConsoleContributeStatusTokenFile = true }}
{{- $effectiveContributeStatusToken = true }}
{{- $effectiveContributeStatusTokenFilePath = get $consoleArgScan "contribute-status-token-file" }}
{{- end }}
{{- if hasKey $consoleArgScan "auth-mode" }}{{- $hasConsoleAuthMode = true }}{{- $effectiveMode = get $consoleArgScan "auth-mode" }}{{- end }}
{{- if hasKey $consoleArgScan "trusted-header" }}{{- $hasConsoleTrustedHeader = true }}{{- $effectiveTrustedHeader = get $consoleArgScan "trusted-header" }}{{- end }}

{{- if hasKey $consoleArgScan "oidc-issuer" }}{{- $hasConsoleOIDCIssuer = true }}{{- $effectiveOIDCIssuer = get $consoleArgScan "oidc-issuer" }}{{- end }}
{{- if hasKey $consoleArgScan "oidc-client-id" }}{{- $hasConsoleOIDCClientID = true }}{{- $effectiveOIDCClientID = get $consoleArgScan "oidc-client-id" }}{{- end }}
{{- if hasKey $consoleArgScan "oidc-client-secret-file" }}{{- $hasConsoleOIDCClientSecretFile = true }}{{- end }}
{{- if hasKey $consoleArgScan "oidc-callback-url" }}{{- $hasConsoleOIDCCallbackURL = true }}{{- $effectiveOIDCCallbackURL = get $consoleArgScan "oidc-callback-url" }}{{- end }}
{{- /* A raw list flag replaces the values list with its own text: the guards below only ever test emptiness, and injection is skipped for a flag the raw args already carry, so the values list never reaches join. An empty raw value clears the source, mirroring the binary's last-wins parse. */}}
{{- if hasKey $consoleArgScan "oidc-allowed-subjects" }}{{- $hasConsoleOIDCAllowedSubjects = true }}{{- $effectiveOIDCAllowedSubjects = get $consoleArgScan "oidc-allowed-subjects" }}{{- end }}
{{- if hasKey $consoleArgScan "oidc-group-claim" }}{{- $hasConsoleOIDCGroupClaim = true }}{{- $effectiveOIDCGroupClaim = get $consoleArgScan "oidc-group-claim" }}{{- end }}
{{- if hasKey $consoleArgScan "oidc-allowed-groups" }}{{- $hasConsoleOIDCAllowedGroups = true }}{{- $effectiveOIDCAllowedGroups = get $consoleArgScan "oidc-allowed-groups" }}{{- end }}
{{- if hasKey $consoleArgScan "oidc-scopes" }}{{- $hasConsoleOIDCScopes = true }}{{- $effectiveOIDCScopes = get $consoleArgScan "oidc-scopes" }}{{- end }}
{{- if hasKey $consoleArgScan "session-key-file" }}{{- $hasConsoleSessionKeyFile = true }}{{- end }}
{{- if hasKey $consoleArgScan "operator-tokens-file" }}{{- $hasConsoleTokensFile = true }}{{- end }}
{{- if hasKey $consoleArgScan "backend-url" }}{{- $hasConsoleBackendURL = true }}{{- end }}
{{- if hasKey $consoleArgScan "forge-base-url" }}{{- $hasConsoleForgeURL = true }}{{- end }}
{{- if hasKey $consoleArgScan "readapi-token-file" }}{{- $hasConsoleReadAPITokenFile = true }}{{- end }}
{{- if hasKey $consoleArgScan "bind" }}{{- $hasConsoleBind = true }}{{- end }}
{{- if hasKey $consoleArgScan "cookie-secure" }}{{- $hasConsoleCookieSecure = true }}{{- end }}
{{- if hasKey $consoleArgScan "contribute-url" }}{{- $hasConsoleContributeURL = true }}{{- $effectiveContributeURL = get $consoleArgScan "contribute-url" }}{{- end }}
{{- if hasKey $consoleArgScan "contribute-token-file" }}
{{- $hasConsoleContributeTokenFile = true }}
{{- /* a raw token-file flag suppresses the values-derived append, so its
last-wins parsed value — empty included — is the effective one */}}
{{- $effectiveContributeToken = not (empty (get $consoleArgScan "contribute-token-file")) }}
{{- end }}
{{- $contributeStatusTokenPath := "/etc/courier/console/contribute-status-token" }}
{{- /* The values-derived status flags are appended after the raw args, so
  resolve them against the final argv with the same scan: a positional or --
  in the raw args leaves an injected flag past where courier-console stops
  parsing. Fail the render rather than let the pair and read-surface guards
  below claim a status view the binary never parses. Other values-derived
  flags sit between here and there but every one is an inline --flag=value,
  transparent to the parser, so this scan sees what the appended flags will
  see at the end of the real argv. */}}
{{- $pendingStatusArgs := list }}
{{- if and $consoleContributeStatusValues.url (not $hasConsoleContributeStatusURL) }}{{- $pendingStatusArgs = append $pendingStatusArgs (printf "--contribute-status-url=%s" $consoleContributeStatusValues.url) }}{{- end }}
{{- if and $consoleContributeStatusValues.tokenSecret (not $hasConsoleContributeStatusTokenFile) }}{{- $pendingStatusArgs = append $pendingStatusArgs (printf "--contribute-status-token-file=%s" $contributeStatusTokenPath) }}{{- end }}
{{- if $pendingStatusArgs }}
{{- $renderedStatusScan := dict }}
{{- $_ := include "courier.scanConsoleArgs" (dict "args" (concat $consoleArgs $pendingStatusArgs) "watch" (list "contribute-status-url" "contribute-status-token-file") "out" $renderedStatusScan) }}
{{- if and $consoleContributeStatusValues.url (not (hasKey $renderedStatusScan "contribute-status-url")) }}
{{- fail "operatorConsole.contributeStatus.url cannot reach courier-console: the injected --contribute-status-url rides behind a positional argument or -- in controllers.console.containers.console.args, where Go stops flag parsing, so the console never parses it" }}
{{- end }}
{{- if and $consoleContributeStatusValues.tokenSecret (not (hasKey $renderedStatusScan "contribute-status-token-file")) }}
{{- fail "operatorConsole.contributeStatus.tokenSecret cannot reach courier-console: the injected --contribute-status-token-file rides behind a positional argument or -- in controllers.console.containers.console.args, where Go stops flag parsing, so the console never parses it" }}
{{- end }}
{{- end }}
{{- /* The values-derived POST pair flags take the same appended-after-raw-args
  path, so the same final-argv reachability scan guards them: a positional
  argument or -- leaves them where Go stops parsing. */}}
{{- $pendingContributeArgs := list }}
{{- if and $consoleContributeValues.url (not $hasConsoleContributeURL) }}{{- $pendingContributeArgs = append $pendingContributeArgs (printf "--contribute-url=%s" $consoleContributeValues.url) }}{{- end }}
{{- if and $consoleContributeValues.tokenSecret (not $hasConsoleContributeTokenFile) }}{{- $pendingContributeArgs = append $pendingContributeArgs "--contribute-token-file=/etc/courier/console/contribute-token" }}{{- end }}
{{- if $pendingContributeArgs }}
{{- $renderedContributeScan := dict }}
{{- $_ := include "courier.scanConsoleArgs" (dict "args" (concat $consoleArgs $pendingContributeArgs) "watch" (list "contribute-url" "contribute-token-file") "out" $renderedContributeScan) }}
{{- if and $consoleContributeValues.url (not (hasKey $renderedContributeScan "contribute-url")) }}
{{- fail "operatorConsole.contribute.url cannot reach courier-console: the injected --contribute-url rides behind a positional argument or -- in controllers.console.containers.console.args, where Go stops flag parsing, so the console never parses it" }}
{{- end }}
{{- if and $consoleContributeValues.tokenSecret (not (hasKey $renderedContributeScan "contribute-token-file")) }}
{{- fail "operatorConsole.contribute.tokenSecret cannot reach courier-console: the injected --contribute-token-file rides behind a positional argument or -- in controllers.console.containers.console.args, where Go stops flag parsing, so the console never parses it" }}
{{- end }}
{{- end }}
{{- if and (ne $effectiveMode "token") (ne $effectiveMode "header") (ne $effectiveMode "oidc") }}
{{- fail (printf "operator console auth mode %q must be token, header, or oidc (operatorConsole.auth.mode or a raw --auth-mode override)" $effectiveMode) }}
{{- end }}
{{- if eq $effectiveMode "token" }}
{{- if not $operatorConsole.auth.sessionKeySecret }}
{{- fail "operatorConsole.enabled requires operatorConsole.auth.sessionKeySecret" }}
{{- end }}
{{- if not $operatorConsole.auth.operatorTokensSecret }}
{{- fail "operatorConsole.enabled requires operatorConsole.auth.operatorTokensSecret" }}
{{- end }}
{{- else if eq $effectiveMode "oidc" }}
{{- /* The oidc guards mirror the binary's own startup rules: the session
key signs the session cookie the flow reuses, every provider field must
resolve or courier-console exits at startup, the client secret reaches the
console only from the Secret the chart mounts, and authentication alone is
never authorization — an explicit subject allowlist or a group claim with
allowed groups must be configured. */}}
{{- if not $operatorConsole.auth.sessionKeySecret }}
{{- fail "operatorConsole.enabled in oidc mode requires operatorConsole.auth.sessionKeySecret" }}
{{- end }}
{{- if empty $effectiveOIDCIssuer }}
{{- fail "operatorConsole.enabled in oidc mode requires operatorConsole.auth.oidc.issuer" }}
{{- end }}
{{- if not (regexMatch "^https?://[^/?#@]+(/[^?#@]*)?$" (toString $effectiveOIDCIssuer)) }}
{{- fail "operatorConsole.auth.oidc.issuer must be an absolute http(s) URL without userinfo, query, or fragment" }}
{{- end }}
{{- if empty $effectiveOIDCClientID }}
{{- fail "operatorConsole.enabled in oidc mode requires operatorConsole.auth.oidc.clientID" }}
{{- end }}
{{- if empty $effectiveOIDCClientSecret }}
{{- fail "operatorConsole.enabled in oidc mode requires operatorConsole.auth.oidc.clientSecret: the chart mounts the client secret only from that Secret" }}
{{- end }}
{{- if empty $effectiveOIDCCallbackURL }}
{{- fail "operatorConsole.enabled in oidc mode requires operatorConsole.auth.oidc.callbackURL" }}
{{- end }}
{{- if not (regexMatch "^https?://[^/?#@]+/auth/oidc/callback$" (toString $effectiveOIDCCallbackURL)) }}
{{- fail "operatorConsole.auth.oidc.callbackURL must be an absolute http(s) URL without userinfo, query, or fragment whose path is exactly /auth/oidc/callback" }}
{{- end }}
{{- /* The chart mounts the client secret at exactly one path, so a raw
secret-file arg is only usable when it names that path: any other value
completes the binary's flag but points it at a file that is never mounted,
and the console would exit at startup. */}}
{{- if and $hasConsoleOIDCClientSecretFile (ne (get $consoleArgScan "oidc-client-secret-file") $oidcClientSecretPath) }}
{{- fail (printf "operatorConsole.auth.oidc: a raw --oidc-client-secret-file arg must name the canonical path %s, the only path the chart mounts the client secret Secret at" $oidcClientSecretPath) }}
{{- end }}
{{- if and $effectiveOIDCGroupClaim (empty $effectiveOIDCAllowedGroups) }}
{{- fail "operatorConsole.auth.oidc.groupClaim requires operatorConsole.auth.oidc.allowedGroups" }}
{{- end }}
{{- if and (empty $effectiveOIDCAllowedSubjects) (or (empty $effectiveOIDCGroupClaim) (empty $effectiveOIDCAllowedGroups)) }}
{{- fail "operatorConsole.enabled in oidc mode requires an authorization source: operatorConsole.auth.oidc.allowedSubjects, or oidc.groupClaim with oidc.allowedGroups (authenticated is not automatically authorized)" }}
{{- end }}
{{- else if not $effectiveTrustedHeader }}
{{- fail "operatorConsole.enabled requires operatorConsole.auth.trustedHeader" }}
{{- end }}
{{- /* header mode trusts the identity header its source network carries,
so the boundary must be enforced not documented: the chart pairs header mode
with a default-deny-ingress NetworkPolicy built from
operatorConsole.auth.headerAllowedPeers, and a header-mode render without
peers fails. console-networkpolicy.yaml.tpl owns the peers guards and drives
them off the same effective mode this template settles above; where both
templates can fail for one input they emit identical messages, so helm's
concurrent template rendering stays deterministic per failure class. */}}
{{- $consoleCookieSecure := $operatorConsole.auth.cookieSecure }}
{{- if not (kindIs "bool" $consoleCookieSecure) }}
{{- fail "operatorConsole.auth.cookieSecure must be a boolean" }}
{{- end }}
{{- if not $hasConsoleAuthMode }}{{- $consoleArgs = append $consoleArgs (printf "--auth-mode=%s" $effectiveMode) }}{{- end }}
{{- if eq $effectiveMode "token" }}
{{- if not $hasConsoleSessionKeyFile }}{{- $consoleArgs = append $consoleArgs "--session-key-file=/etc/courier/console/session-key" }}{{- end }}
{{- if not $hasConsoleTokensFile }}{{- $consoleArgs = append $consoleArgs "--operator-tokens-file=/etc/courier/console/tokens" }}{{- end }}
{{- else if eq $effectiveMode "oidc" }}
{{- if not $hasConsoleSessionKeyFile }}{{- $consoleArgs = append $consoleArgs "--session-key-file=/etc/courier/console/session-key" }}{{- end }}
{{- if not $hasConsoleOIDCIssuer }}{{- $consoleArgs = append $consoleArgs (printf "--oidc-issuer=%s" $effectiveOIDCIssuer) }}{{- end }}
{{- if not $hasConsoleOIDCClientID }}{{- $consoleArgs = append $consoleArgs (printf "--oidc-client-id=%s" $effectiveOIDCClientID) }}{{- end }}
{{- if not $hasConsoleOIDCClientSecretFile }}{{- $consoleArgs = append $consoleArgs (printf "--oidc-client-secret-file=%s" $oidcClientSecretPath) }}{{- end }}
{{- if not $hasConsoleOIDCCallbackURL }}{{- $consoleArgs = append $consoleArgs (printf "--oidc-callback-url=%s" $effectiveOIDCCallbackURL) }}{{- end }}
{{- if and (not $hasConsoleOIDCAllowedSubjects) (not (empty $effectiveOIDCAllowedSubjects)) }}{{- $consoleArgs = append $consoleArgs (printf "--oidc-allowed-subjects=%s" (join "," $effectiveOIDCAllowedSubjects)) }}{{- end }}
{{- if and (not $hasConsoleOIDCGroupClaim) (not (empty $effectiveOIDCGroupClaim)) }}{{- $consoleArgs = append $consoleArgs (printf "--oidc-group-claim=%s" $effectiveOIDCGroupClaim) }}{{- end }}
{{- if and (not $hasConsoleOIDCAllowedGroups) (not (empty $effectiveOIDCAllowedGroups)) }}{{- $consoleArgs = append $consoleArgs (printf "--oidc-allowed-groups=%s" (join "," $effectiveOIDCAllowedGroups)) }}{{- end }}
{{- if and (not $hasConsoleOIDCScopes) (not (empty $effectiveOIDCScopes)) }}{{- $consoleArgs = append $consoleArgs (printf "--oidc-scopes=%s" (join "," $effectiveOIDCScopes)) }}{{- end }}
{{- else if not $hasConsoleTrustedHeader }}
{{- $consoleArgs = append $consoleArgs (printf "--trusted-header=%s" $effectiveTrustedHeader) }}
{{- end }}
{{- if and $operatorConsole.backendURL (not $hasConsoleBackendURL) }}
{{- $consoleArgs = append $consoleArgs (printf "--backend-url=%s" $operatorConsole.backendURL) }}
{{- end }}
{{- if and $operatorConsole.forgeURL (not $hasConsoleForgeURL) }}
{{- $consoleArgs = append $consoleArgs (printf "--forge-base-url=%s" $operatorConsole.forgeURL) }}
{{- end }}
{{- /* The effective contribution pair mirrors the binary's own startup
rule: values and raw args both count, and half a pair fails the render
instead of crash-looping the console. */}}
{{- if ne (empty $effectiveContributeURL) (empty $effectiveContributeToken) }}
{{- fail "operatorConsole.contribute.url and operatorConsole.contribute.tokenSecret must be set together (a raw --contribute-url or --contribute-token-file arg counts)" }}
{{- end }}
{{- $effectiveContribute := and (not (empty $effectiveContributeURL)) $effectiveContributeToken }}
{{- if and $effectiveContribute (or (eq $effectiveMode "header") (eq $effectiveMode "oidc")) }}
{{- fail "operatorConsole.contribute requires token mode (operatorConsole.auth.mode): header and oidc consoles stay read-only" }}
{{- end }}
{{- if and $consoleContributeValues.url (not $hasConsoleContributeURL) }}{{- $consoleArgs = append $consoleArgs (printf "--contribute-url=%s" $consoleContributeValues.url) }}{{- end }}
{{- if and $consoleContributeValues.tokenSecret (not $hasConsoleContributeTokenFile) }}{{- $consoleArgs = append $consoleArgs "--contribute-token-file=/etc/courier/console/contribute-token" }}{{- end }}
{{- /* The effective contribution-status pair mirrors the binary's own startup
rule: values and raw args both count, and half a pair fails the render
instead of crash-looping the console. */}}
{{- if ne (empty $effectiveContributeStatusURL) (empty $effectiveContributeStatusToken) }}
{{- fail "operatorConsole.contributeStatus.url and operatorConsole.contributeStatus.tokenSecret must be set together (a raw --contribute-status-url or --contribute-status-token-file arg counts)" }}
{{- end }}
{{- /* A raw token-file arg completes the flag pair but the chart mounts the
token content only from tokenSecret, so without it the binary would start
paired and exit reading a file that was never mounted. Fail the render for
that half-supplied pair too. */}}
{{- if and $hasConsoleContributeStatusTokenFile (empty $consoleContributeStatusValues.tokenSecret) }}
{{- fail "operatorConsole.contributeStatus.tokenSecret must be set with a raw --contribute-status-token-file arg: the chart mounts the contribution status token only from that Secret" }}
{{- end }}
{{- /* The chart mounts the contribution status token Secret at exactly one
path, so a raw token-file arg is only usable when it names that path: any
other value completes the flag pair but points the binary at a file that is
never mounted, and the console would exit at startup. Force the canonical
path instead of rendering an unstartable pairing. */}}
{{- if and $hasConsoleContributeStatusTokenFile (ne $effectiveContributeStatusTokenFilePath $contributeStatusTokenPath) }}
{{- fail (printf "operatorConsole.contributeStatus: a raw --contribute-status-token-file arg must name the canonical path %s, the only path the chart mounts the token Secret at" $contributeStatusTokenPath) }}
{{- end }}
{{- if and $consoleContributeStatusValues.tokenSecret (hasKey $consoleContributeStatusValues "tokenSecretKey") (empty $consoleContributeStatusValues.tokenSecretKey) }}
{{- fail "operatorConsole.contributeStatus.tokenSecretKey must name a Secret entry when tokenSecret is set" }}
{{- end }}
{{- if and (not (empty $effectiveContributeStatusURL)) (not $managerServesStatusReads) }}
{{- fail "operatorConsole.contributeStatus.url requires the manager to serve status reads (contributeAPI.enabled with contributeAPI.readKeySecret, or raw --contribute-read-key-secret, --contribute-admission-bind, and --contribute-admission-key-secret manager args): the contribution listener answers status reads only with a read key on an admission listener started with its key" }}
{{- end }}
{{- if and $consoleContributeStatusValues.url (not $hasConsoleContributeStatusURL) }}{{- $consoleArgs = append $consoleArgs (printf "--contribute-status-url=%s" $consoleContributeStatusValues.url) }}{{- end }}
{{- if and $consoleContributeStatusValues.tokenSecret (not $hasConsoleContributeStatusTokenFile) }}{{- $consoleArgs = append $consoleArgs (printf "--contribute-status-token-file=%s" $contributeStatusTokenPath) }}{{- end }}
{{- if and $operatorConsole.readAPITokenSecret (not $hasConsoleReadAPITokenFile) }}
{{- $consoleArgs = append $consoleArgs "--readapi-token-file=/etc/courier/console/readapi-token" }}
{{- end }}
{{- if not $hasConsoleBind }}{{- $consoleArgs = append $consoleArgs (printf "--bind=:%d" (int $operatorConsole.port)) }}{{- end }}
{{- /* cookie posture is explicit in the Deployment, so a reviewer sees the
Secure-cookie setting without reading defaults. */}}
{{- if not $hasConsoleCookieSecure }}{{- $consoleArgs = append $consoleArgs (printf "--cookie-secure=%t" $consoleCookieSecure) }}{{- end }}
{{- $_ := set $consoleContainer "args" $consoleArgs }}
{{- /* The console's probe and Service follow the configured port, so an
  operatorConsole.port override moves the whole console, not just --bind. */}}
{{- $consoleProbes := $consoleContainer.probes | default (dict) }}
{{- range $probeName, $probe := $consoleProbes }}
{{- if $probe.spec.httpGet }}{{- $_ := set $probe.spec.httpGet "port" (int $operatorConsole.port) }}{{- end }}
{{- end }}
{{- $_ := set $consoleContainer "probes" $consoleProbes }}
{{- $needsConsolePersistence := false }}
{{- if eq $effectiveMode "token" }}{{- $needsConsolePersistence = true }}{{- end }}
{{- if eq $effectiveMode "oidc" }}{{- $needsConsolePersistence = true }}{{- end }}
{{- if $operatorConsole.readAPITokenSecret }}{{- $needsConsolePersistence = true }}{{- end }}
{{- if and $effectiveContribute (eq $effectiveMode "token") $consoleContributeValues.tokenSecret }}{{- $needsConsolePersistence = true }}{{- end }}
{{- if $consoleContributeStatusValues.tokenSecret }}{{- $needsConsolePersistence = true }}{{- end }}
{{- if $needsConsolePersistence }}
{{- $persistence := deepCopy (.Values.persistence | default dict) }}
{{- if and $effectiveContribute (eq $effectiveMode "token") $consoleContributeValues.tokenSecret }}
{{- $_ := set $persistence "console-contribute-token" (dict
  "type" "secret"
  "name" $consoleContributeValues.tokenSecret
  "items" (list (dict "key" $consoleContributeValues.tokenSecretKey "path" "contribute-token"))
  "advancedMounts" (dict "console" (dict "console" (list (dict "path" "/etc/courier/console/contribute-token" "subPath" "contribute-token" "readOnly" true))))) }}
{{- end }}
{{- if or (eq $effectiveMode "token") (eq $effectiveMode "oidc") }}
{{- $_ := set $persistence "console-session-key" (dict
  "type" "secret"
  "name" $operatorConsole.auth.sessionKeySecret
  "items" (list (dict "key" $operatorConsole.auth.sessionKeySecretKey "path" "session-key"))
  "advancedMounts" (dict "console" (dict "console" (list (dict "path" "/etc/courier/console/session-key" "subPath" "session-key" "readOnly" true))))) }}
{{- end }}
{{- if eq $effectiveMode "token" }}
{{- $_ := set $persistence "console-tokens" (dict
  "type" "secret"
  "name" $operatorConsole.auth.operatorTokensSecret
  "items" (list (dict "key" $operatorConsole.auth.operatorTokensSecretKey "path" "tokens"))
  "advancedMounts" (dict "console" (dict "console" (list (dict "path" "/etc/courier/console/tokens" "subPath" "tokens" "readOnly" true))))) }}
{{- end }}
{{- if eq $effectiveMode "oidc" }}
{{- $_ := set $persistence "console-oidc-client-secret" (dict
  "type" "secret"
  "name" $effectiveOIDCClientSecret
  "items" (list (dict "key" ($consoleOIDCValues.clientSecretKey | default "client-secret") "path" "oidc-client-secret"))
  "advancedMounts" (dict "console" (dict "console" (list (dict "path" $oidcClientSecretPath "subPath" "oidc-client-secret" "readOnly" true))))) }}
{{- end }}
{{- if $operatorConsole.readAPITokenSecret }}
{{- $_ := set $persistence "console-readapi-token" (dict
  "type" "secret"
  "name" $operatorConsole.readAPITokenSecret
  "items" (list (dict "key" $operatorConsole.readAPITokenSecretKey "path" "readapi-token"))
  "advancedMounts" (dict "console" (dict "console" (list (dict "path" "/etc/courier/console/readapi-token" "subPath" "readapi-token" "readOnly" true))))) }}
{{- end }}
{{- if $consoleContributeStatusValues.tokenSecret }}
{{- $_ := set $persistence "console-contribute-status-token" (dict
  "type" "secret"
  "name" $consoleContributeStatusValues.tokenSecret
  "items" (list (dict "key" ($consoleContributeStatusValues.tokenSecretKey | default "token") "path" "contribute-status-token"))
  "advancedMounts" (dict "console" (dict "console" (list (dict "path" "/etc/courier/console/contribute-status-token" "subPath" "contribute-status-token" "readOnly" true))))) }}
{{- end }}
{{- $_ := set .Values "persistence" $persistence }}
{{- end }}
{{- $_ := set $console "enabled" true }}
{{- $consoleServices := deepCopy (.Values.service | default dict) }}
{{- if hasKey $consoleServices "console" }}
{{- $consoleService := index $consoleServices "console" }}
{{- $_ := set $consoleService "enabled" true }}
{{- if $consoleService.ports }}{{- range $portName, $port := $consoleService.ports }}{{- $_ := set $port "targetPort" (int $operatorConsole.port) }}{{- end }}{{- end }}
{{- end }}
{{- $_ := set .Values "service" $consoleServices }}
{{- end }}
{{- $retention := .Values.retention }}
{{- if $retention }}
{{- $hasDoneRetention := false }}
{{- $hasFailedRetention := false }}
{{- $hasNeedsHumanRetention := false }}
{{- $hasAuditKeep := false }}
{{- range $arg := $args }}
{{- if hasPrefix "--done-retention=" $arg }}{{- $hasDoneRetention = true }}{{- end }}
{{- if hasPrefix "--failed-retention=" $arg }}{{- $hasFailedRetention = true }}{{- end }}
{{- if hasPrefix "--needs-human-retention=" $arg }}{{- $hasNeedsHumanRetention = true }}{{- end }}
{{- if hasPrefix "--terminal-audit-keep=" $arg }}{{- $hasAuditKeep = true }}{{- end }}
{{- end }}
{{- if and $retention.done (not $hasDoneRetention) }}{{- $args = append $args (printf "--done-retention=%s" $retention.done) }}{{- end }}
{{- if and $retention.failed (not $hasFailedRetention) }}{{- $args = append $args (printf "--failed-retention=%s" $retention.failed) }}{{- end }}
{{- if and $retention.needsHuman (not $hasNeedsHumanRetention) }}{{- $args = append $args (printf "--needs-human-retention=%s" $retention.needsHuman) }}{{- end }}
{{- if and $retention.auditKeep (not $hasAuditKeep) }}{{- $args = append $args (printf "--terminal-audit-keep=%d" (int $retention.auditKeep)) }}{{- end }}
{{- end }}
{{- $ownership := .Values.ownership | default (dict) }}
{{- $valueOwned := $ownership.namespaces | default (list) }}
{{- $hasLeaderElectionID := false }}
{{- $explicitOwned := list }}
{{- $hasExplicitOwned := false }}
{{- $argCount := len $args }}
{{- range $i, $arg := $args }}
{{- if hasPrefix "--leader-election-id=" $arg }}{{- $hasLeaderElectionID = true }}{{- end }}
{{- if hasPrefix "--owned-namespace=" $arg }}
{{- $hasExplicitOwned = true }}
{{- $explicitOwned = append $explicitOwned (trimPrefix "--owned-namespace=" $arg) }}
{{- else if eq $arg "--owned-namespace" }}
{{- $hasExplicitOwned = true }}
{{- if and (lt (add1 $i) $argCount) (not (hasPrefix "-" (index $args (add1 $i)))) }}
{{- $explicitOwned = append $explicitOwned (index $args (add1 $i)) }}
{{- else }}
{{- fail "a bare --owned-namespace argument has no value at render time: the operator's flag parser consumes the next argument, so pass --owned-namespace=<namespace> or a value that does not start with '-'" }}
{{- end }}
{{- end }}
{{- end }}
{{- if and $hasExplicitOwned $valueOwned }}
{{- range $namespace := $valueOwned }}
{{- if not (has $namespace $explicitOwned) }}
{{- fail (printf "ownership.namespaces %v are ignored because explicit --owned-namespace args are present and render the boundary %v: the two disagree" $valueOwned $explicitOwned) }}
{{- end }}
{{- end }}
{{- range $namespace := $explicitOwned }}
{{- if not (has $namespace $valueOwned) }}
{{- fail (printf "explicit --owned-namespace args %v disagree with ownership.namespaces %v: the values are ignored by the operator" $explicitOwned $valueOwned) }}
{{- end }}
{{- end }}
{{- end }}
{{- if not $hasExplicitOwned }}
{{- range $namespace := $valueOwned }}
{{- if or (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $namespace)) (gt (len $namespace) 63) }}
{{- fail (printf "ownership.namespaces entry %q must be a valid DNS-1123 label (lowercase alphanumeric or '-', at most 63 characters, starting and ending with an alphanumeric)" $namespace) }}
{{- end }}
{{- $args = append $args (printf "--owned-namespace=%s" $namespace) }}
{{- end }}
{{- else }}
{{- range $namespace := $explicitOwned }}
{{- if or (not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $namespace)) (gt (len $namespace) 63) }}
{{- fail (printf "--owned-namespace entry %q must be a valid DNS-1123 label (lowercase alphanumeric or '-', at most 63 characters, starting and ending with an alphanumeric)" $namespace) }}
{{- end }}
{{- end }}
{{- end }}
{{- if $ownership.leaderElectionID }}
{{- if not (regexMatch "^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$" $ownership.leaderElectionID) }}
{{- fail (printf "ownership.leaderElectionID %q must be a lowercase DNS-1123 subdomain" $ownership.leaderElectionID) }}
{{- end }}
{{- if not $hasLeaderElectionID }}{{- $args = append $args (printf "--leader-election-id=%s" $ownership.leaderElectionID) }}{{- end }}
{{- end }}
{{- /* Mirror the operator's startup coupling (resolveOwnership) at render
  time so the boundary fails at upgrade instead of CrashLoopBackOff: secure
  mode's runs live in secure.runNamespace, and discovery materializes runs
  in the operator namespace (the release namespace). */}}
{{- $ownershipList := $explicitOwned }}
{{- if not $hasExplicitOwned }}{{- $ownershipList = $valueOwned }}{{- end }}
{{- $ownershipSource := "explicit --owned-namespace args" }}
{{- if not $hasExplicitOwned }}{{- $ownershipSource = "ownership.namespaces" }}{{- end }}
{{- $discoveryEnabled := or $dispatch.enabled $labelSource.enabled (ne (len ($cronSchedules | default (dict))) 0) }}
{{- if $ownershipList }}
{{- if and $secure.enabled (not (has $secure.runNamespace $ownershipList)) }}
{{- fail (printf "secure.runNamespace %q must appear in %s; a secure controller never reconciles runs outside its run namespace" $secure.runNamespace $ownershipSource) }}
{{- end }}
{{- if and $discoveryEnabled (not (has .Release.Namespace $ownershipList)) }}
{{- fail (printf "discovery sources materialize CoderRuns in the release namespace %q, which %s %v do not own; deploy this release inside an owned namespace or drop the boundary" .Release.Namespace $ownershipSource $ownershipList) }}
{{- end }}
{{- else }}
{{- if and $secure.enabled $discoveryEnabled (ne .Release.Namespace $secure.runNamespace) }}
{{- fail (printf "a secure release with discovery enabled derives an ownership boundary of just secure.runNamespace %q, so it must be deployed there (release namespace %q); list ownership.namespaces explicitly to choose otherwise" $secure.runNamespace .Release.Namespace) }}
{{- end }}
{{- end }}
{{- $_ := set $container "args" $args }}

{{- /* The namespaced evidence Secret authority renders only when the intake is enabled. */}}
{{- if not $evidence.enabled }}
{{- if hasKey .Values.rbac.roles "evidence" }}{{- $_ := unset .Values.rbac.roles "evidence" }}{{- end }}
{{- if hasKey .Values.rbac.bindings "evidence" }}{{- $_ := unset .Values.rbac.bindings "evidence" }}{{- end }}
{{- end }}

{{- include "bjw-s.common.loader.generate" . }}
