{{- /* courier.scanGoFlags resolves watched flags through an argument list the
  way the Go flag package does, for the binary that will parse the list:
  -flag and --flag both count, --flag=value and a bare --flag value take the
  value (a bare flag takes the next argument whatever it looks like), and the
  last occurrence wins. Parsing ends at the first positional argument or at
  --, and a boolean flag never takes a separate value. boolFlags must list
  the binary's boolean flag names and knownFlags every flag the binary
  registers; TestGoFlagRegistriesMatchBinaries pins both lists to the flag
  registries of cmd/main.go and cmd/courier-console/main.go.

  Args: args, boolFlags, knownFlags, watch (names to resolve), out (dict
  mutated here).
  out gets each watched flag's raw value — a bare watched boolean takes no
  next argument and records "true", the value the Go parser gives it —
  "<name>.seen" once the flag parses, "<name>.values" the ordered list of
  every value a repeated watched value flag took in the parsed region, and
  "<name>.bare" when a bare watched value flag sat at the end of the list or
  before a flag-like argument: the binary still consumes that token as the
  value (or runs out of arguments), but the chart cannot capture a usable
  value, so a caller that needs one refuses the render. broken=true when the
  binary would exit instead of running: a trailing bare flag, a malformed
  flag, -h/--help, or a flag the binary does not define, and stopped=true
  when parsing ends before the end of the list at a positional argument or
  --, the arguments past it being ones the binary never sees. */ -}}
{{- define "courier.scanGoFlags" -}}
{{- $out := .out }}
{{- $args := .args }}
{{- $bools := .boolFlags }}
{{- $knownFlags := .knownFlags }}
{{- $watch := .watch }}
{{- $count := len $args }}
{{- $helpFlags := (list "h" "help") }}
{{- $skip := false }}
{{- $stop := false }}
{{- range $i, $arg := $args }}
{{- if $stop }}{{- /* the parser reads nothing past the end of the flags */ -}}
{{- else if $skip }}{{- $skip = false }}{{- /* this argument was consumed as a value */ -}}
{{- else if or (lt (len $arg) 2) (not (hasPrefix "-" $arg)) (eq $arg "--") }}{{- $stop = true }}{{- $_ := set $out "stopped" true }}
{{- else }}
{{- $rest := trimPrefix "-" $arg }}
{{- if hasPrefix "--" $arg }}{{- $rest = trimPrefix "--" $arg }}{{- end }}
{{- $inline := contains "=" $rest }}
{{- $name := $rest }}
{{- $value := "" }}
{{- if $inline }}{{- $name = regexFind "^[^=]+" $rest }}{{- $value = trimPrefix (printf "%s=" $name) $rest }}{{- end }}
{{- if or (eq $name "") (hasPrefix "-" $name) (has $name $helpFlags) }}
{{- $stop = true }}{{- $_ := set $out "broken" true }}
{{- else if has $name $watch }}
{{- if has $name $bools }}
{{- if not $inline }}{{- $value = "true" }}{{- end }}
{{- $_ := set $out $name $value }}
{{- $_ := set $out (printf "%s.seen" $name) true }}
{{- else }}
{{- if not $inline }}
{{- if lt (add1 $i) $count }}
{{- $value = index $args (add1 $i) }}{{- $skip = true }}
{{- if hasPrefix "-" $value }}{{- $_ := set $out (printf "%s.bare" $name) true }}{{- end }}
{{- else }}
{{- $stop = true }}{{- $_ := set $out "broken" true }}{{- $_ := set $out (printf "%s.bare" $name) true }}
{{- end }}
{{- end }}
{{- $_ := set $out $name $value }}
{{- $_ := set $out (printf "%s.seen" $name) true }}
{{- $seenValues := default (list) (get $out (printf "%s.values" $name)) }}
{{- $_ := set $out (printf "%s.values" $name) (append $seenValues $value) }}
{{- end }}
{{- else if has $name $bools }}{{- /* a boolean flag takes no separate value: the next argument still parses */ -}}
{{- else if not (has $name $knownFlags) }}{{- /* flag.Parse refuses a flag the binary does not define and exits at startup */ -}}
{{- $stop = true }}{{- $_ := set $out "broken" true }}
{{- else if not $inline }}{{- /* a bare value-taking flag consumes the next argument whatever it looks like */ -}}
{{- if lt (add1 $i) $count }}{{- $skip = true }}{{- else }}{{- $stop = true }}{{- $_ := set $out "broken" true }}{{- end }}
{{- end }}
{{- end }}
{{- end }}
{{- end -}}

{{- /* courier.scanConsoleArgs resolves raw courier-console arguments with
  courier.scanGoFlags and the console binary's flag registries: the boolean
  names and every registered flag from parseFlags in
  cmd/courier-console/main.go. TestGoFlagRegistriesMatchBinaries pins both
  lists to that source, so every template that reasons about what
  courier-console parses shares one model of it.
  Args: args, watch (names to resolve), out (dict mutated here). */ -}}
{{- define "courier.scanConsoleArgs" -}}
{{- $consoleBoolFlags := (list "cookie-secure" "login-rate-limit") }}
{{- $consoleKnownFlags := (list "actions-timeout" "actions-token-file" "actions-url" "auth-mode" "backend-timeout" "backend-url" "bind" "contribute-status-token-file" "contribute-status-url" "contribute-timeout" "contribute-token-file" "contribute-url" "cookie-secure" "forge-base-url" "login-rate-limit" "login-rate-limit-attempts" "login-rate-limit-window" "oidc-allowed-groups" "oidc-allowed-subjects" "oidc-callback-url" "oidc-client-id" "oidc-client-secret-file" "oidc-group-claim" "oidc-issuer" "oidc-scopes" "operator-tokens-file" "readapi-token-file" "session-key-file" "trusted-header" "trusted-proxy") }}
{{- $_ := include "courier.scanGoFlags" (dict "args" .args "boolFlags" $consoleBoolFlags "knownFlags" $consoleKnownFlags "watch" .watch "out" .out) }}
{{- end -}}
