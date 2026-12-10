{{- /* courier.scanGoFlags resolves watched flags through an argument list the
  way the Go flag package does, for the binary that will parse the list:
  -flag and --flag both count, --flag=value and a bare --flag value take the
  value (a bare flag takes the next argument whatever it looks like), and the
  last occurrence wins. Parsing ends at the first positional argument or at
  --, and a boolean flag never takes a separate value. boolFlags must list
  the binary's boolean flag names; TestGoFlagRegistriesMatchBinaries pins it
  to cmd/main.go and cmd/courier-console/main.go.

  Args: args, boolFlags, watch (names to resolve), out (dict mutated here).
  out gets each watched flag's raw value, "<name>.seen" once the flag
  parses, and broken=true when the binary would exit instead of running: a
  trailing bare flag, a malformed flag, or -h/--help. A bare flag neither
  watched nor boolean consumes the next argument, unknown names included:
  the binary refuses unknown flags, so consuming one only covers a chart
  older than the image, never a flag the binary would parse.
*/ -}}
{{- define "courier.scanGoFlags" -}}
{{- $out := .out }}
{{- $args := .args }}
{{- $bools := .boolFlags }}
{{- $watch := .watch }}
{{- $count := len $args }}
{{- $helpFlags := (list "h" "help") }}
{{- $skip := false }}
{{- $stop := false }}
{{- range $i, $arg := $args }}
{{- if $stop }}{{- /* the parser reads nothing past the end of the flags */ -}}
{{- else if $skip }}{{- $skip = false }}{{- /* this argument was consumed as a value */ -}}
{{- else if or (lt (len $arg) 2) (not (hasPrefix "-" $arg)) (eq $arg "--") }}{{- $stop = true }}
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
{{- if and (not $inline) (not (has $name $bools)) }}
{{- if lt (add1 $i) $count }}{{- $value = index $args (add1 $i) }}{{- $skip = true }}
{{- else }}{{- $stop = true }}{{- $_ := set $out "broken" true }}{{- end }}
{{- end }}
{{- $_ := set $out $name $value }}
{{- $_ := set $out (printf "%s.seen" $name) true }}
{{- else if has $name $bools }}{{- /* a boolean flag takes no separate value: the next argument still parses */ -}}
{{- else if not $inline }}{{- /* a bare value-taking flag consumes the next argument whatever it looks like */ -}}
{{- if lt (add1 $i) $count }}{{- $skip = true }}{{- else }}{{- $stop = true }}{{- $_ := set $out "broken" true }}{{- end }}
{{- end }}
{{- end }}
{{- end }}
{{- end -}}
