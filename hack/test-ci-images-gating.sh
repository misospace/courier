#!/bin/bash

set -euo pipefail

export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
classifier="$script_dir/ci-change-classifier.sh"
aggregator="$script_dir/ci-images-aggregate.sh"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/nonrepo"

pass=0
fail=0
case_n=0

report() {
  local status="$1" desc="$2" detail="${3:-}"
  if [ -n "$detail" ]; then
    echo "$status: $desc ($detail)"
  else
    echo "$status: $desc"
  fi
  if [ "$status" = "PASS" ]; then
    pass=$((pass + 1))
  else
    fail=$((fail + 1))
  fi
}

check_classifier() {
  local desc="$1" expected="$2" content="$3"
  local f out rc
  case_n=$((case_n + 1))
  f="$work/files-$case_n.txt"
  printf '%s' "$content" > "$f"
  out="$(env -u GITHUB_OUTPUT bash "$classifier" --files-from "$f" 2>"$work/err-$case_n.log")" && rc=0 || rc=$?
  if [ "$rc" -eq 0 ] && [ "$out" = "$expected" ]; then
    report PASS "classifier: $desc"
  else
    report FAIL "classifier: $desc" "rc=$rc out=[$out] want=[$expected]"
  fi
}

check_classifier_error() {
  local desc="$1"
  shift
  local out rc
  out="$(cd "$work/nonrepo" && bash "$classifier" "$@" 2>/dev/null)" && rc=0 || rc=$?
  if [ "$rc" -ne 0 ] && ! printf '%s' "$out" | grep -q 'images_required='; then
    report PASS "classifier fail-closed: $desc"
  else
    report FAIL "classifier fail-closed: $desc" "rc=$rc out=[$out]"
  fi
}

check_aggregator() {
  local desc="$1" expected="$2"
  shift 2
  local rc
  bash "$aggregator" "$@" >/dev/null 2>&1 && rc=0 || rc=$?
  if [ "$rc" -eq "$expected" ]; then
    report PASS "aggregator: $desc"
  else
    report FAIL "aggregator: $desc" "rc=$rc want=$expected"
  fi
}

git_setup() {
  local repo="$1"
  git init -q "$repo"
  git -C "$repo" config user.email "ci@localhost"
  git -C "$repo" config user.name "ci"
  mkdir -p "$repo/docs"
  printf 'readme\n' > "$repo/README.md"
  printf 'ok\n' > "$repo/docs/ok.md"
  git -C "$repo" add -A
  git -C "$repo" commit -q -m "docs baseline"
  printf 'cafe\n' > "$repo/docs/café.md"
  git -C "$repo" add -A
  git -C "$repo" commit -q -m "non-ascii docs"
  git -C "$repo" rev-parse HEAD~1
}

git_setup_code() {
  local repo="$1"
  git init -q "$repo"
  git -C "$repo" config user.email "ci@localhost"
  git -C "$repo" config user.name "ci"
  mkdir -p "$repo/docs"
  printf 'readme\n' > "$repo/README.md"
  printf 'ok\n' > "$repo/docs/ok.md"
  git -C "$repo" add -A
  git -C "$repo" commit -q -m "docs baseline"
  printf 'package main\n' > "$repo/main.go"
  git -C "$repo" add -A
  git -C "$repo" commit -q -m "code change"
  git -C "$repo" rev-parse HEAD~1
}

check_classifier_gitmode() {
  local desc="$1" expected="$2" setup="${3:-git_setup}"
  case_n=$((case_n + 1))
  local repo base out rc
  repo="$work/gitrepo-$case_n"
  base="$("$setup" "$repo" 2>"$work/err-gitmode-$case_n.log")" && rc=0 || rc=$?
  if [ "$rc" -ne 0 ]; then
    report FAIL "classifier git-mode: $desc" "git setup rc=$rc"
    return
  fi
  out="$(cd "$repo" && env -u GITHUB_OUTPUT bash "$classifier" --base-ref "$base" 2>"$work/err-gitmode-$case_n.log")" && rc=0 || rc=$?
  if [ "$rc" -eq 0 ] && [ "$out" = "$expected" ]; then
    report PASS "classifier git-mode: $desc"
  else
    report FAIL "classifier git-mode: $desc" "rc=$rc out=[$out] want=[$expected]"
  fi
}

check_classifier "README.md" "images_required=false" "README.md"
check_classifier "docs plus nested README" "images_required=false" "docs/repository-settings.md
internal/foo/README.md"
check_classifier "nested non-README markdown" "images_required=true" "internal/prompt/system.md"
check_classifier "top-level markdown" "images_required=false" "DESIGN.md"
check_classifier "docs to code rename" "images_required=true" "docs/a.md
x.go"
check_classifier "Dockerfile" "images_required=true" "Dockerfile"
check_classifier ".dockerignore" "images_required=true" ".dockerignore"
check_classifier "Makefile" "images_required=true" "Makefile"
check_classifier "go.mod" "images_required=true" "go.mod"
check_classifier "CI workflow" "images_required=true" ".github/workflows/ci.yaml"
check_classifier "hack script" "images_required=true" "hack/verify-courier-go-runtime.sh"
check_classifier "chart values" "images_required=true" "charts/courier/values.yaml"
check_classifier "unknown path" "images_required=true" "src/some/new/unknown/path.txt"
check_classifier "empty file" "images_required=true" ""
check_classifier "blank line fails closed" "images_required=true" "docs/ok.md

"
check_classifier "path with space" "images_required=false" "docs/my notes.md"

check_classifier_error "unreadable files-from" --files-from /nonexistent/missing
check_classifier_error "no mode flag"
check_classifier_error "unresolvable base-ref" --base-ref refs/heads/nope-nope
check_classifier_error "both mode flags" --base-ref main --files-from "$work/nonrepo/both.txt"

check_classifier_gitmode "non-ascii docs-only" "images_required=false"
check_classifier_gitmode "code change fails closed" "images_required=true" git_setup_code

gh_out="$work/github_output.txt"
gh_files="$work/gh-files.txt"
printf '%s\n' "README.md" > "$gh_files"
gh_out_content="$(GITHUB_OUTPUT="$gh_out" bash "$classifier" --files-from "$gh_files" 2>/dev/null)" && gh_rc=0 || gh_rc=$?
if [ "$gh_rc" -eq 0 ] && grep -qx 'images_required=false' "$gh_out"; then
  report PASS "classifier GITHUB_OUTPUT append"
else
  report FAIL "classifier GITHUB_OUTPUT append" "rc=$gh_rc out=[$gh_out_content]"
fi

check_aggregator "docs-only, all skipped" 0 success false skipped skipped skipped skipped
check_aggregator "required, all succeeded" 0 success true success success success success
check_aggregator "classify failed, required" 1 failure true skipped skipped skipped skipped
check_aggregator "classify failed, not required" 1 failure false skipped skipped skipped skipped
check_aggregator "coordinator failed" 1 success true success failure success success
check_aggregator "coordinator-go skipped" 1 success true success success skipped success
check_aggregator "manager ran, skip expected" 1 success false skipped success skipped skipped
check_aggregator "jobs ran, skip expected" 1 success false success success success skipped
check_aggregator "not required, job neutral" 1 success false neutral skipped skipped skipped
check_aggregator "not required, job cancelled" 1 success false skipped cancelled skipped skipped
check_aggregator "empty images_required" 1 success "" skipped skipped skipped skipped
check_aggregator "unknown images_required value" 1 success TRUE skipped skipped skipped skipped
check_aggregator "nonsense images_required value" 1 success yes skipped skipped skipped skipped
check_aggregator "classify cancelled" 1 cancelled true skipped skipped skipped skipped
check_aggregator "classify skipped" 1 skipped false skipped skipped skipped skipped
check_aggregator "required, job neutral" 1 success true success neutral success success

for result in failure skipped cancelled neutral unknown ""; do
  check_aggregator "required, harness [$result]" 1 success true success success success "$result"
done
for result in success failure cancelled neutral unknown ""; do
  check_aggregator "docs-only, harness [$result]" 1 success false skipped skipped skipped "$result"
done

workflow="${1:-$script_dir/../.github/workflows/ci.yaml}"
harness_job="$work/harness-job.yaml"
awk '/^  image-harness:$/ {inside=1; next} inside && /^  [^[:space:]].*:/ {exit} inside {print}' "$workflow" > "$harness_job"
if grep -Fqx '    needs: images-classify' "$harness_job" &&
  grep -Fqx "    if: needs.images-classify.outputs.images_required == 'true'" "$harness_job"; then
  report PASS "workflow: harness uses the image classification gate"
else
  report FAIL "workflow: harness uses the image classification gate"
fi
images_job="$work/images-job.yaml"
awk '/^  images:$/ {inside=1; next} inside && /^  [^[:space:]].*:/ {exit} inside {print}' "$workflow" > "$images_job"
if grep -Fqx '    needs: [images-classify, image-manager, image-coordinator, image-coordinator-go, image-harness]' "$images_job"; then
  report PASS "workflow: images waits for all image jobs"
else
  report FAIL "workflow: images waits for all image jobs"
fi
if grep -Fqx '    if: ${{ !cancelled() }}' "$images_job"; then
  report PASS "workflow: aggregate retains cancellation semantics"
else
  report FAIL "workflow: aggregate retains cancellation semantics"
fi
inventory_job="$work/image-inventory-job.yaml"
awk '/^  image-inventory:$/ {inside=1; next} inside && /^  [^[:space:]].*:/ {exit} inside {print}' "$workflow" > "$inventory_job"
if grep -Fqx '    needs: [images-classify, image-manager, image-coordinator, image-coordinator-go, image-harness]' "$inventory_job" &&
  grep -Fqx "    if: needs.images-classify.outputs.images_required == 'true'" "$inventory_job"; then
  report PASS "workflow: image inventory uses the image classification gate"
else
  report FAIL "workflow: image inventory uses the image classification gate"
fi
awk '/^          bash hack\/ci-images-aggregate.sh/ {inside=1} inside && /^[[:space:]]*$/ {exit} inside {print}' "$images_job" > "$work/actual-command"
cat > "$work/expected-command" <<'EOF'
          bash hack/ci-images-aggregate.sh \
            '${{ needs.images-classify.result }}' \
            '${{ needs.images-classify.outputs.images_required }}' \
            '${{ needs.image-manager.result }}' \
            '${{ needs.image-coordinator.result }}' \
            '${{ needs.image-coordinator-go.result }}' \
            '${{ needs.image-harness.result }}'
EOF
if diff -u "$work/expected-command" "$work/actual-command"; then
  report PASS "workflow: aggregate receives all results in argument order"
else
  report FAIL "workflow: aggregate receives all results in argument order"
fi

agg_rc=0
bash "$aggregator" success true success success success >/dev/null 2>&1 || agg_rc=$?
if [ "$agg_rc" -eq 2 ]; then
  report PASS "aggregator: wrong arg count"
else
  report FAIL "aggregator: wrong arg count" "rc=$agg_rc"
fi

agg_rc=0
bash "$aggregator" success true success success success success success >/dev/null 2>&1 || agg_rc=$?
if [ "$agg_rc" -eq 2 ]; then
  report PASS "aggregator: too many args"
else
  report FAIL "aggregator: too many args" "rc=$agg_rc"
fi
# Every image job builds with `context: .`, so .dockerignore decides what the
# builder sees. The invariant worth enforcing is that no path the Dockerfile
# reads out of the context may be excluded, because that breaks every image
# build. `.git` is asserted excluded as well, since shipping repo history to the
# builder is the cost this file exists to avoid, and an all-empty ignore file
# would otherwise satisfy every other case below.
#
# This deliberately does NOT pin the full rule list. The set of non-build paths
# is repo layout, it changes as the tree changes, and ci-change-classifier.sh
# already forces the real image builds to run on any .dockerignore change -- so
# the expensive non-inputs are covered by those builds, not by asserting here
# that a particular directory name is still present.
dockerignore="$script_dir/../.dockerignore"
dockerfile="$script_dir/../Dockerfile"

# Paths every COPY/ADD reads from the build context, one per line, sorted and
# deduplicated. Line continuations are joined first (an unwrapped COPY loses
# sources silently), --flags are dropped rather than mistaken for sources, and
# the trailing destination is discarded. Sources are normalised to paths with no
# trailing slash so a directory source compares equal to what the ignore rules
# match against.
context_sources() {
  awk '
    {
      line = $0
      while (line ~ /\\[[:space:]]*$/) {
        sub(/\\[[:space:]]*$/, "", line)
        if ((getline nxt) <= 0) break
        line = line " " nxt
      }
      sub(/^[[:space:]]+/, "", line)
      if (line !~ /^(COPY|ADD|copy|add)[[:space:]]/) next
      # --from= reads another stage, so it contributes no context source.
      if (line ~ /--from=/) next
      sub(/^(COPY|ADD|copy|add)[[:space:]]+/, "", line)
      n = split(line, field, /[[:space:]]+/)
      m = 0
      for (i = 1; i <= n; i++) {
        if (field[i] == "" || field[i] ~ /^--/) continue
        gsub(/^["\047]|["\047]$/, "", field[i])
        src[++m] = field[i]
      }
      for (i = 1; i < m; i++) {
        s = src[i]
        sub(/\/+$/, "", s)
        print s
      }
    }
  ' "$1" | sort -u
}

# True when .dockerignore would exclude the given context path, modelling
# Docker's rules: * and ? stop at "/", a pattern matches at any depth, and
# matching a directory excludes everything beneath it. Kept deliberately
# minimal -- it understands no `**`, matching Docker closely enough for the
# single-star patterns this repository uses and failing closed below if a COPY
# source appears that it cannot reason about.
dockerignore_drops() {
  awk -v df="$dockerignore" -v target="$1" '
    function to_ere(p,   out, i, c) {
      out = ""
      for (i = 1; i <= length(p); i++) {
        c = substr(p, i, 1)
        if (c == "*") out = out "[^/]*"
        else if (c == "?") out = out "[^/]"
        else if (index("\\^$.[]|()", c) > 0) out = out "\\" c
        else out = out c
      }
      return out
    }
    FILENAME == df {
      if ($0 ~ /^[[:space:]]*(#|$)/) next
      if ($0 ~ /^[[:space:]]*!/) next
      p = $0
      sub(/^[[:space:]]+/, "", p)
      sub(/^\/+/, "", p)
      sub(/\/+$/, "", p)
      if (p == "") next
      ere[++np] = "^" to_ere(p) "$"
      next
    }
    END {
      if (target == "" || target == ".") { print "unanalysable"; exit }
      for (i = 1; i <= np; i++) {
        probe = target
        while (1) {
          if (probe ~ ere[i]) { print "drops"; exit }
          if (probe !~ /\//) break
          # Dynamic regex: macOS awk ends /.../ constants at unescaped / inside brackets.
          sub("/[^/]*$", "", probe)
        }
      }
      print "keeps"
    }
  ' "$dockerignore"
}

if [ ! -r "$dockerignore" ]; then
  report FAIL "dockerignore: present" "missing $(basename "$dockerignore")"
elif [ ! -r "$dockerfile" ]; then
  report FAIL "dockerignore: reads Dockerfile" "missing $(basename "$dockerfile")"
else
  report PASS "dockerignore: present"
  case_n=$((case_n + 1))
  if [ "$(dockerignore_drops .git)" = "drops" ]; then
    report PASS "dockerignore: excludes .git"
  else
    report FAIL "dockerignore: excludes .git" "repo history would reach the builder"
  fi
  sources_file="$work/context-sources.txt"
  context_sources "$dockerfile" > "$sources_file"
  if [ ! -s "$sources_file" ]; then
    report FAIL "dockerignore: reads Dockerfile context sources" "parsed none"
  else
    while IFS= read -r source; do
      case_n=$((case_n + 1))
      case "$(dockerignore_drops "$source")" in
        drops)
          report FAIL "dockerignore: keeps Dockerfile input $source" "excluded by .dockerignore"
          ;;
        unanalysable)
          report FAIL "dockerignore: keeps Dockerfile input $source" "cannot analyse this source"
          ;;
        *)
          report PASS "dockerignore: keeps Dockerfile input $source"
          ;;
      esac
    done < "$sources_file"
  fi
fi

# The go image notice contract: every module a baked tool's module manifest
# lists must carry the license and notice files the tool's notice manifest
# records, and every recorded file must exist and be non-empty. The check
# lives in a function so the contract is exercised here against fixture trees,
# without building an image. The recorded paths are plain relative paths and
# the recorded files are real files inside the tool's own notice tree, so a
# manifest naming a path outside that tree, or standing a symlink in for a
# notice file, fails the contract.
# shellcheck source=hack/verify-image-licenses.sh
source "$script_dir/verify-image-licenses.sh"

build_notice_tree() {
  local root="$1"
  mkdir -p "$root/modules/example.com/lib/sub"
  printf 'example.com/lib v1.0.0\nexample.com/lib/sub v0.1.0\n' > "$root/modules.txt"
  printf 'example.com/lib LICENSE\nexample.com/lib/sub LICENSE\n' > "$root/notices.txt"
  printf 'parent notice\n' > "$root/modules/example.com/lib/LICENSE"
  printf 'child notice\n' > "$root/modules/example.com/lib/sub/LICENSE"
}

check_notices() {
  local desc="$1" expected="$2" tree="$3"
  local rc
  case_n=$((case_n + 1))
  check_baked_tool_notices fixture "$tree" controller-gen >/dev/null 2>&1 && rc=0 || rc=$?
  if [ "$rc" -eq "$expected" ]; then
    report PASS "notices: $desc"
  else
    report FAIL "notices: $desc" "rc=$rc want=$expected"
  fi
}

tree="$work/notices-complete"
build_notice_tree "$tree"
check_notices "complete tree passes" 0 "$tree"

tree="$work/notices-missing-file"
build_notice_tree "$tree"
rm "$tree/modules/example.com/lib/LICENSE"
check_notices "missing expected file fails" 1 "$tree"

tree="$work/notices-empty-file"
build_notice_tree "$tree"
: > "$tree/modules/example.com/lib/LICENSE"
check_notices "empty expected file fails" 1 "$tree"

tree="$work/notices-nested-module"
build_notice_tree "$tree"
printf 'example.com/lib/sub LICENSE\n' > "$tree/notices.txt"
rm "$tree/modules/example.com/lib/LICENSE"
check_notices "nested child module files do not satisfy the parent module" 1 "$tree"

tree="$work/notices-unlisted-module"
build_notice_tree "$tree"
printf 'example.com/lib LICENSE\nexample.com/lib/sub LICENSE\nexample.com/other LICENSE\n' > "$tree/notices.txt"
check_notices "a module missing from modules.txt fails" 1 "$tree"

tree="$work/notices-no-manifest"
build_notice_tree "$tree"
rm "$tree/notices.txt"
check_notices "missing notices.txt fails" 1 "$tree"

tree="$work/notices-dotdot-module"
build_notice_tree "$tree"
printf 'example.com/../evil v1.0.0\nexample.com/lib v1.0.0\nexample.com/lib/sub v0.1.0\n' > "$tree/modules.txt"
printf 'example.com/../evil LICENSE\nexample.com/lib LICENSE\nexample.com/lib/sub LICENSE\n' > "$tree/notices.txt"
check_notices "a module path with a .. component fails" 1 "$tree"

tree="$work/notices-absolute-module"
build_notice_tree "$tree"
printf '/etc/passwd v1.0.0\nexample.com/lib v1.0.0\nexample.com/lib/sub v0.1.0\n' > "$tree/modules.txt"
printf '/etc/passwd LICENSE\nexample.com/lib LICENSE\nexample.com/lib/sub LICENSE\n' > "$tree/notices.txt"
check_notices "an absolute module path fails" 1 "$tree"

tree="$work/notices-empty-component-module"
build_notice_tree "$tree"
printf 'example.com//lib v1.0.0\nexample.com/lib v1.0.0\nexample.com/lib/sub v0.1.0\n' > "$tree/modules.txt"
printf 'example.com//lib LICENSE\nexample.com/lib LICENSE\nexample.com/lib/sub LICENSE\n' > "$tree/notices.txt"
check_notices "a module path with an empty component fails" 1 "$tree"

tree="$work/notices-whitespace-module"
build_notice_tree "$tree"
printf 'example.com/li\tb v1.0.0\nexample.com/lib v1.0.0\nexample.com/lib/sub v0.1.0\n' > "$tree/modules.txt"
check_notices "a module path containing whitespace fails" 1 "$tree"

# bash read drops NUL bytes, so a manifest carrying one would validate a
# path other than the recorded one; the manifest is rejected before parsing.
tree="$work/notices-nul-module-manifest"
build_notice_tree "$tree"
{ printf 'example.com/li'; printf '\000'; printf 'b v1.0.0\nexample.com/lib v1.0.0\nexample.com/lib/sub v0.1.0\n'; } > "$tree/modules.txt"
check_notices "a module manifest containing a NUL byte fails" 1 "$tree"

tree="$work/notices-nul-notice-manifest"
build_notice_tree "$tree"
{ printf 'example.com/lib LIC'; printf '\000'; printf 'ENSE\nexample.com/lib/sub LICENSE\n'; } > "$tree/notices.txt"
check_notices "a notice manifest containing a NUL byte fails" 1 "$tree"

tree="$work/notices-escaping-file"
build_notice_tree "$tree"
printf 'example.com/lib LICENSE\nexample.com/lib ../../LICENSE\nexample.com/lib/sub LICENSE\n' > "$tree/notices.txt"
check_notices "a notice file path escaping the notice tree fails" 1 "$tree"

tree="$work/notices-trailing-slash-file"
build_notice_tree "$tree"
printf 'example.com/lib LICENSE\nexample.com/lib sub/\nexample.com/lib/sub LICENSE\n' > "$tree/notices.txt"
check_notices "a notice file path with a trailing separator fails" 1 "$tree"

tree="$work/notices-symlinked-file"
build_notice_tree "$tree"
printf 'outside notice\n' > "$work/outside-LICENSE"
rm "$tree/modules/example.com/lib/LICENSE"
ln -s "$work/outside-LICENSE" "$tree/modules/example.com/lib/LICENSE"
check_notices "a symlinked notice file fails" 1 "$tree"

tree="$work/notices-symlinked-module-dir"
build_notice_tree "$tree"
mkdir -p "$work/outside-lib/sub"
printf 'outside notice\n' > "$work/outside-lib/LICENSE"
printf 'outside child notice\n' > "$work/outside-lib/sub/LICENSE"
rm -rf "$tree/modules/example.com/lib"
ln -s "$work/outside-lib" "$tree/modules/example.com/lib"
check_notices "a symlinked module directory fails" 1 "$tree"

tree="$work/notices-symlinked-manifest"
build_notice_tree "$tree"
mv "$tree/notices.txt" "$work/real-notices.txt"
ln -s "$work/real-notices.txt" "$tree/notices.txt"
check_notices "a symlinked notices.txt fails" 1 "$tree"

tree="$work/notices-symlinked-module-manifest"
build_notice_tree "$tree"
mv "$tree/modules.txt" "$work/real-modules.txt"
ln -s "$work/real-modules.txt" "$tree/modules.txt"
check_notices "a symlinked modules.txt fails" 1 "$tree"

tree="$work/notices-symlinked-tool-dir"
mkdir -p "$work/notices-symlinked-tool-dir-parent"
build_notice_tree "$work/outside-tool"
ln -s "$work/outside-tool" "$work/notices-symlinked-tool-dir-parent/controller-gen"
check_notices "a symlinked tool notice tree fails" 1 "$work/notices-symlinked-tool-dir-parent/controller-gen"

tree="$work/notices-symlinked-tool-parent"
mkdir -p "$tree"
build_notice_tree "$work/outside-tool-parent"
ln -s "$work/outside-tool-parent" "$tree/controller-gen"
check_notices "a symlinked tool tree parent fails" 1 "$tree/controller-gen"

tree="$work/notices-symlinked-modules-dir"
build_notice_tree "$tree"
mkdir -p "$work/outside-modules"
printf 'outside notice\n' > "$work/outside-modules/LICENSE"
rm -rf "$tree/modules"
ln -s "$work/outside-modules" "$tree/modules"
check_notices "a symlinked modules directory fails" 1 "$tree"

# The tool's own license file is a notice file too: a symlink in its place
# would satisfy the check with content the image does not carry there.
check_notice_file() {
  local desc="$1" expected="$2" path="$3"
  local rc
  case_n=$((case_n + 1))
  baked_tool_notice_file_ok fixture controller-gen "$path" >/dev/null 2>&1 && rc=0 || rc=$?
  if [ "$rc" -eq "$expected" ]; then
    report PASS "notices: $desc"
  else
    report FAIL "notices: $desc" "rc=$rc want=$expected"
  fi
}

printf 'controller-gen license\n' > "$work/tool-LICENSE"
check_notice_file "a real tool license passes" 0 "$work/tool-LICENSE"
check_notice_file "a missing tool license fails" 1 "$work/no-such-LICENSE"
: > "$work/empty-LICENSE"
check_notice_file "an empty tool license fails" 1 "$work/empty-LICENSE"
ln -s "$work/tool-LICENSE" "$work/symlinked-LICENSE"
check_notice_file "a symlinked tool license fails" 1 "$work/symlinked-LICENSE"

# Mise pin drift (#768): the pinned launcher version must agree across
# hack/bootstrap.sh, Dockerfile, and .mise/config.toml (the keep-together
# contract in bootstrap.sh's bump comment), and the linux-x64 digest must
# match between bootstrap.sh and the Dockerfile so a mise bump cannot land
# half-applied with one file still carrying the previous release's digest.
# Extraction is fail-closed: an unreadable, missing, duplicated, malformed,
# or commented-out pin reports FAIL. A version string that is not a mise
# release number (mise releases are CalVer: three dot-separated numbers)
# fails even when all three pins agree, and the binary pins must carry the
# "v" prefix, so a consistently formatted corruption cannot pass as
# aligned. Each bootstrap case branch must pin exactly one well-formed
# digest bound to the pinned version's release asset name, matching what
# resolve_mise_digest hands to the runtime checksum check; a bare count of
# well-formed digest lines could not tell which release a digest belongs
# to. Assignment accounting guards the pre-case initializers: a non-empty
# assignment before resolve_mise_digest runs would make it return early
# with an unverified digest. The asset binding is verified for real: all
# four branch digests are compared against the SHASUMS256.txt of the pinned
# mise release, fetched from github.com/jdx/mise. Without that comparison a
# stale digest carried over from another mise release (or a digest of a
# different asset in the same release) is still well-formed and would pass.
# The fetch is fail-closed: an unreachable release or a checksum file that
# does not name an asset is a FAIL, not a pass, because a digest that
# cannot be verified provides no provenance. The regression mutations are
# checked for effect as well: a mutation that leaves the pinned digest in
# place would verify clean, so such a case is a FAIL rather than a green
# regression.
bootstrap_sh="$script_dir/bootstrap.sh"
mise_config="$script_dir/../.mise/config.toml"
bs_version="$(sed -n 's/^MISE_VERSION=//p' "$bootstrap_sh" 2>/dev/null)" || bs_version=
docker_version="$(sed -n 's/^ARG MISE_VERSION=//p' "$dockerfile" 2>/dev/null)" || docker_version=
min_version="$(sed -n 's/^min_version = "\(.*\)"$/\1/p' "$mise_config" 2>/dev/null)" || min_version=
mise_release_number() {
  printf '%s' "$1" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+$'
}
case_n=$((case_n + 1))
if mise_release_number "${bs_version#v}" && mise_release_number "${docker_version#v}" &&
  mise_release_number "$min_version" &&
  [ "$bs_version" = "v$min_version" ] && [ "$docker_version" = "v$min_version" ]; then
  report PASS "mise pin: version aligned and well-formed across bootstrap.sh, Dockerfile, config.toml ($bs_version)"
else
  report FAIL "mise pin: version aligned and well-formed across bootstrap.sh, Dockerfile, config.toml" \
    "bootstrap.sh=[$bs_version] Dockerfile=[$docker_version] config.toml=[$min_version]"
fi
mise_branch_check() {
  local label="$1" suffix="$2" desc block asset digests
  desc="mise pin: $label branch pins one digest for mise-\${MISE_VERSION}-$suffix"
  block="$(sed -n "\\|$label)|,/;;/p" "$bootstrap_sh" 2>/dev/null)" || block=
  asset="$(printf '%s\n' "$block" | sed -n 's/^[[:space:]]*mise_asset="\(.*\)"$/\1/p')"
  digests="$(printf '%s\n' "$block" | sed -n 's/^[[:space:]]*mise_sha256=//p')"
  case_n=$((case_n + 1))
  if [ "$asset" = 'mise-${MISE_VERSION}-'"$suffix" ] &&
    [ "$(printf '%s\n' "$digests" | grep -c . || true)" -eq 1 ] &&
    [ "$(printf '%s\n' "$digests" | grep -cE '^[0-9a-f]{64}$' || true)" -eq 1 ]; then
    report PASS "$desc"
  else
    report FAIL "$desc" "asset=[$asset] digests=[$digests]"
  fi
}
mise_branch_check 'Linux/x86_64' linux-x64
mise_branch_check 'Linux/aarch64' linux-arm64
mise_branch_check 'Darwin/arm64' macos-arm64
mise_branch_check 'Darwin/x86_64' macos-x64
case_n=$((case_n + 1))
bs_sha_total="$(grep -cE '^[[:space:]]*mise_sha256=' "$bootstrap_sh" || true)"
bs_sha_empty="$(grep -cE '^[[:space:]]*mise_sha256=$' "$bootstrap_sh" || true)"
bs_asset_total="$(grep -cE '^[[:space:]]*mise_asset=' "$bootstrap_sh" || true)"
bs_asset_empty="$(grep -cE '^[[:space:]]*mise_asset=$' "$bootstrap_sh" || true)"
if [ "$bs_sha_total" -eq 5 ] && [ "$bs_sha_empty" -eq 1 ] &&
  [ "$bs_asset_total" -eq 5 ] && [ "$bs_asset_empty" -eq 1 ]; then
  report PASS "mise pin: bootstrap.sh asset and digest assignments accounted for (4 branches + 1 empty initializer each)"
else
  report FAIL "mise pin: bootstrap.sh asset and digest assignments accounted for (4 branches + 1 empty initializer each)" \
    "digests=$bs_sha_total (empty: $bs_sha_empty) assets=$bs_asset_total (empty: $bs_asset_empty)"
fi
bs_x64="$(sed -n '\|Linux/x86_64)|,/;;/s/^[[:space:]]*mise_sha256=//p' "$bootstrap_sh" 2>/dev/null)" || bs_x64=
docker_x64="$(grep -oE '[0-9a-f]{64}[[:space:]]+/tmp/mise' "$dockerfile" | cut -d' ' -f1 || true)"
case_n=$((case_n + 1))
if [ "$(printf '%s\n' "$bs_x64" | grep -cE '^[0-9a-f]{64}$' || true)" -eq 1 ] &&
  [ -n "$docker_x64" ] && [ "$bs_x64" = "$docker_x64" ]; then
  report PASS "mise pin: linux-x64 digest aligned between bootstrap.sh and Dockerfile"
else
  report FAIL "mise pin: linux-x64 digest aligned between bootstrap.sh and Dockerfile" \
    "bootstrap.sh=[$bs_x64] Dockerfile=[$docker_x64]"
fi

# The downloader preference mirrors hack/bootstrap.sh so a host that can
# run the bootstrap can also run this check. One retry softens a transient
# failure; the check itself stays fail-closed.
fetch_url() {
  local url="$1" dest="$2" attempt
  for attempt in 1 2; do
    if command -v curl >/dev/null 2>&1; then
      curl -fsSL -o "$dest" "$url" && return 0
    elif command -v wget >/dev/null 2>&1; then
      wget -nv -O "$dest" "$url" && return 0
    elif command -v node >/dev/null 2>&1; then
      node -e '
const [url, dest] = process.argv.slice(1);
fetch(url).then((r) => {
  if (!r.ok) throw new Error(`HTTP ${r.status}`);
  return r.arrayBuffer();
}).then((b) => require("fs").writeFileSync(dest, Buffer.from(b))
).catch((e) => { console.error(`download failed: ${e.message}`); process.exit(1); });
' "$url" "$dest" && return 0
    else
      return 127
    fi
  done
  return 1
}

# Returns every checksum in the release checksum file $1 that names the
# mise asset $2 (the version, "v" prefixed) for the platform suffix $3.
# An empty result means the release does not publish that asset.
mise_asset_digests() {
  local shasums="$1" version="$2" suffix="$3"
  [ -r "$shasums" ] || return 0
  grep -E "^[0-9a-f]{64}[[:space:]]+\./mise-${version}-${suffix}\$" "$shasums" 2>/dev/null | cut -d' ' -f1 || true
}

# The first checksum the release file lists for the asset, or an empty
# string when the release does not publish it.
mise_first_digest() {
  local all
  all="$(mise_asset_digests "$1" "$2" "$3")"
  printf '%s\n' "$all" | sed -n '1p'
}

# Verifies every branch digest in bootstrap.sh $1 against the release
# checksum file $2. Prints a reason and returns 1 on the first mismatch;
# prints nothing and returns 0 when each digest matches exactly one
# checksum line for its release asset. The asset name is rebuilt from the
# version pinned in the file under test, so a version bump whose digests
# were not updated fails on the asset lookup, and a digest carried over
# from another release or asset fails on the comparison.
mise_verify_branch_digests() {
  local bs="$1" shasums="$2" version pair label suffix want got
  [ -r "$shasums" ] || { printf 'release checksum file unreadable\n'; return 1; }
  version="$(sed -n 's/^MISE_VERSION=//p' "$bs" 2>/dev/null)" || version=
  if ! mise_release_number "${version#v}" || [ "${version#v}" = "$version" ]; then
    printf 'bootstrap.sh pins malformed MISE_VERSION [%s]\n' "$version"; return 1
  fi
  for pair in \
    'Linux/x86_64:linux-x64' \
    'Linux/aarch64:linux-arm64' \
    'Darwin/arm64:macos-arm64' \
    'Darwin/x86_64:macos-x64'; do
    label="${pair%%:*}"
    suffix="${pair##*:}"
    want="$(sed -n "\\|$label)|,/;;/s/^[[:space:]]*mise_sha256=//p" "$bs" 2>/dev/null |
      sed -n 's/^\([0-9a-f]\{64\}\)[[:space:]]*$/\1/p')"
    if [ "$(printf '%s\n' "$want" | grep -c . || true)" -ne 1 ]; then
      printf '%s branch does not pin exactly one well-formed digest\n' "$label"; return 1
    fi
    got="$(mise_asset_digests "$shasums" "$version" "$suffix")"
    if [ "$(printf '%s\n' "$got" | grep -c . || true)" -ne 1 ]; then
      printf 'mise-%s-%s appears %s times in SHASUMS256.txt\n' \
        "$version" "$suffix" "$(printf '%s\n' "$got" | grep -c . || true)"; return 1
    fi
    if [ "$want" != "$got" ]; then
      printf '%s digest %s does not match the %s release digest %s for mise-%s-%s\n' \
        "$label" "$want" "$version" "$got" "$version" "$suffix"; return 1
    fi
  done
}

case_n=$((case_n + 1))
mise_shasums="$work/mise-shasums.txt"
mise_shasums_url="https://github.com/jdx/mise/releases/download/${bs_version}/SHASUMS256.txt"
if fetch_url "$mise_shasums_url" "$mise_shasums"; then
  mise_reason="$(mise_verify_branch_digests "$bootstrap_sh" "$mise_shasums")" || true
  if [ -z "$mise_reason" ]; then
    report PASS "mise pin: all four branch digests match the ${bs_version} release SHASUMS256.txt"
  else
    report FAIL "mise pin: all four branch digests match the ${bs_version} release SHASUMS256.txt" "$mise_reason"
  fi
else
  report FAIL "mise pin: all four branch digests match the ${bs_version} release SHASUMS256.txt" \
    "could not fetch $mise_shasums_url (the digest verification is fail-closed)"
fi

# Regression cases run the same verification against mutated copies of
# bootstrap.sh, each of which must be rejected. The digest mutations are
# well-formed 64-hex digests, so only the asset binding can catch them:
# one is the linux-x64 digest copied into the linux-arm64 branch, the
# other is the digest of a different asset in the same release. The
# version mutation keeps the digests and moves the pin, so the asset
# lookup itself must fail.
#
# Every mutation must actually change the value it claims to change: a
# mutation that rewrote a branch with the release's own digest would
# verify clean and would pass for the wrong reason, so such a case fails
# loudly instead of reporting a green regression.
mise_digest_reject_case() {
  local desc="$1" bs="$2" label="$3" suffix="$4" reason expected actual
  case_n=$((case_n + 1))
  expected="$(mise_first_digest "$mise_shasums" "$bs_version" "$suffix")"
  actual="$(sed -n "\\|$label)|,/;;/s/^[[:space:]]*mise_sha256=//p" "$bs" 2>/dev/null |
    sed -n 's/^\([0-9a-f]\{64\}\)[[:space:]]*$/\1/p')"
  if [ -z "$expected" ]; then
    report FAIL "mise pin fail-closed: $desc" \
      "the release checksum file does not publish the $suffix asset, so the mutation cannot be checked"
    return
  fi
  if [ "$actual" = "$expected" ]; then
    report FAIL "mise pin fail-closed: $desc" \
      "the mutation did not replace the $suffix digest (mutated=[$actual] release=[$expected])"
    return
  fi
  reason="$(mise_verify_branch_digests "$bs" "$mise_shasums")" || true
  if [ -n "$reason" ]; then
    report PASS "mise pin fail-closed: $desc" "$reason"
  else
    report FAIL "mise pin fail-closed: $desc" "mutated bootstrap.sh passed the digest verification"
  fi
}

mise_version_reject_case() {
  local desc="$1" bs="$2" reason pinned
  case_n=$((case_n + 1))
  pinned="$(sed -n 's/^MISE_VERSION=//p' "$bs" 2>/dev/null)" || pinned=
  if [ "$pinned" = "$bs_version" ]; then
    report FAIL "mise pin fail-closed: $desc" "the mutation did not change MISE_VERSION"
    return
  fi
  reason="$(mise_verify_branch_digests "$bs" "$mise_shasums")" || true
  if [ -n "$reason" ]; then
    report PASS "mise pin fail-closed: $desc" "$reason"
  else
    report FAIL "mise pin fail-closed: $desc" "mutated bootstrap.sh passed the digest verification"
  fi
}

bs_x64_digest="$(printf '%s\n' "$bs_x64" | sed -n '1p')"
sed '\|Linux/aarch64)|,/;;/s/^[[:space:]]*mise_sha256=.*/\tmise_sha256='"$bs_x64_digest"'/' \
  "$bootstrap_sh" > "$work/bootstrap-stale-arm64.sh"
mise_digest_reject_case "stale linux-arm64 digest (carries the linux-x64 digest)" \
  "$work/bootstrap-stale-arm64.sh" 'Linux/aarch64' linux-arm64

# The macos-arm64 mutation carries the digest of a different asset in the
# same release, so only the asset binding can catch it. The preferred
# asset is the linux-x64-musl binary; when a release stops publishing
# it, the digest of another published asset of the same release is used
# (linux-arm64, then macos-x64). Every candidate is a real asset of the
# pinned release, so the case stays a wrong-digest case instead of
# degrading into a copy of the linux-arm64 mutation. The last resort, a
# corrupted copy of the macos-arm64 digest, is still a well-formed digest
# that the verification has to reject.
mutation_digest=""
mutation_asset=""
for candidate in linux-x64-musl linux-arm64 macos-x64; do
  candidate_digest="$(mise_first_digest "$mise_shasums" "$bs_version" "$candidate")"
  if [ -z "$candidate_digest" ]; then
    continue
  fi
  mutation_digest="$candidate_digest"
  mutation_asset="mise-${bs_version}-${candidate}"
  break
done
if [ -z "$mutation_digest" ]; then
  expected_macos="$(mise_first_digest "$mise_shasums" "$bs_version" macos-arm64)"
  last_char="$(printf '%s' "$expected_macos" | sed 's/.*\(.\)$/\1/')"
  if [ "$last_char" = "0" ]; then
    mutation_digest="${expected_macos%?}1"
  else
    mutation_digest="${expected_macos%?}0"
  fi
  mutation_asset="a corrupted copy of the macos-arm64 digest"
fi
sed '\|Darwin/arm64)|,/;;/s/^[[:space:]]*mise_sha256=.*/\tmise_sha256='"$mutation_digest"'/' \
  "$bootstrap_sh" > "$work/bootstrap-stale-macos-arm64.sh"
mise_digest_reject_case "stale macos-arm64 digest (digest of a different release asset: $mutation_asset)" \
  "$work/bootstrap-stale-macos-arm64.sh" 'Darwin/arm64' macos-arm64

# The version mutation keeps the digests and moves the pin, so the asset
# lookup itself must fail. The stale version is picked so it differs from
# the pinned one on every release instead of naming one fixed release.
stale_version=""
for candidate in v2026.10.13 v2026.9.0 v2020.1.1; do
  if [ "$candidate" = "$bs_version" ]; then
    continue
  fi
  stale_version="$candidate"
  break
done
if [ -z "$stale_version" ]; then
  case_n=$((case_n + 1))
  report FAIL "mise pin fail-closed: pinned version changed without updating the digests" \
    "no stale version candidate differs from the pinned $bs_version"
else
  sed "s/^MISE_VERSION=.*/MISE_VERSION=$stale_version/" \
    "$bootstrap_sh" > "$work/bootstrap-stale-version.sh"
  mise_version_reject_case "pinned version changed without updating the digests ($stale_version)" \
    "$work/bootstrap-stale-version.sh"
fi

# Helm pin drift (#1140): the Helm release must be the same one across the
# Dockerfile ARG that bakes Helm into the toolchain image, the mise tool pin
# and its lock, and every azure/setup-helm step in the CI and release
# workflows. An unpinned setup-helm step installs the moving latest release
# at job runtime, so the chart a rerun publishes is not the chart the last
# run published; a major/minor version installs the newest patch of that
# line, so only a full release number pins. The Dockerfile module path must
# carry the pinned major, because helm.sh/helm/v3 and helm.sh/helm/v4 are
# different modules with different dependency graphs, and its bake_tool go
# install version must stay ${HELM_VERSION}, not a literal, so the image
# installs the release the ARG names. Extraction is fail-closed: a missing,
# duplicated, or malformed pin fails, and a workflow without a setup-helm
# step fails too, so deleting the step cannot pass vacuously.
helm_release_number() {
  printf '%s' "$1" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+$'
}

# Prints one line per azure/setup-helm step in the workflow file $1: the
# step's version input, or the word unpinned when the step pins none.
helm_setup_versions() {
  awk '
    function flush() {
      if (step) { print (found ? version : "unpinned") }
      step = 0; found = 0; version = ""; in_with = 0; with_indent = -1
    }
    /^[[:space:]]*-[[:space:]]/ {
      match($0, /^[[:space:]]*/)
      last_item_indent = RLENGTH
    }
    /["\047]?uses["\047]?[[:space:]]*:[[:space:]]*["\047]?azure\/setup-helm@/ {
      # emit the prior step first, or an adjacent setup-helm step is dropped
      flush()
      match($0, /^[[:space:]]*/)
      if ($0 ~ /^[[:space:]]*-[[:space:]]/) { item_indent = RLENGTH } else { item_indent = last_item_indent }
      step = 1; found = 0; version = ""; in_with = 0; with_indent = -1
      next
    }
    step {
      if ($0 ~ /^[[:space:]]*(#|$)/) next
      match($0, /^[[:space:]]*/)
      cur = RLENGTH
      if (cur <= item_indent) { flush(); next }
      if ($0 ~ /^[[:space:]]*["\047]?with["\047]?[[:space:]]*:[[:space:]]*/) { in_with = 1; with_indent = cur; next }
      if (in_with && cur <= with_indent) { in_with = 0 }
      if (in_with && $0 ~ /^[[:space:]]*["\047]?version["\047]?[[:space:]]*:[[:space:]]*/) {
        value = $0
        sub(/^[[:space:]]*["\047]?version["\047]?[[:space:]]*:[[:space:]]*/, "", value)
        gsub(/["\047]/, "", value)
        gsub(/[[:space:]]/, "", value)
        version = value
        found = 1
      }
    }
    END { flush() }
  ' "$1" 2>/dev/null || true
}

# Prints the version the mise lock pins for helm, or nothing when the lock
# carries no helm entry.
helm_lock_version() {
  awk '
    /^\[\[tools\.helm\]\]$/ { inblock = 1; next }
    /^\[\[/ { inblock = 0 }
    inblock && /^version = "/ {
      value = $0
      sub(/^version = "/, "", value)
      sub(/"$/, "", value)
      print value
      exit
    }
  ' "$1" 2>/dev/null || true
}

# Reports why the Helm pins diverge, or nothing when they agree.
helm_pin_divergence() {
  local dockerfile="$1" mise_config="$2" mise_lock="$3" ci_wf="$4" release_wf="$5"
  local docker_pin mise_pin lock_pin reference pin workflow versions count major package module bake_ver
  docker_pin="$(sed -n 's/^ARG HELM_VERSION=//p' "$dockerfile" 2>/dev/null)" || docker_pin=
  mise_pin="$(sed -n 's/^helm = "\(.*\)"$/\1/p' "$mise_config" 2>/dev/null)" || mise_pin=
  lock_pin="$(helm_lock_version "$mise_lock")"
  reference="${mise_pin#v}"
  if ! helm_release_number "$reference"; then
    echo "the mise tool pin [$mise_pin] is not a Helm release number"
    return 0
  fi
  if ! helm_release_number "${docker_pin#v}"; then
    echo "the Dockerfile pin [$docker_pin] is not a Helm release number"
    return 0
  fi
  if [ "${docker_pin#v}" != "$reference" ]; then
    echo "the Dockerfile pin [$docker_pin] does not match the mise tool pin [$mise_pin]"
    return 0
  fi
  if ! helm_release_number "${lock_pin#v}"; then
    echo "the mise.lock pin [$lock_pin] is not a Helm release number"
    return 0
  fi
  if [ "${lock_pin#v}" != "$reference" ]; then
    echo "the mise.lock pin [$lock_pin] does not match the mise tool pin [$mise_pin]"
    return 0
  fi
  for workflow in "$ci_wf" "$release_wf"; do
    versions="$(helm_setup_versions "$workflow")"
    count="$(printf '%s\n' "$versions" | grep -c . || true)"
    if [ "$count" -eq 0 ]; then
      echo "$(basename "$workflow") carries no azure/setup-helm step"
      return 0
    fi
    while IFS= read -r pin; do
      if [ "$pin" = "unpinned" ]; then
        echo "$(basename "$workflow") has an azure/setup-helm step with no version input"
        return 0
      fi
      if ! helm_release_number "${pin#v}"; then
        echo "$(basename "$workflow") pins the Helm version [$pin], which is not a release number"
        return 0
      fi
      if [ "${pin#v}" != "$reference" ]; then
        echo "$(basename "$workflow") pins the Helm version [$pin], which does not match the mise tool pin [$mise_pin]"
        return 0
      fi
    done <<EOF
$versions
EOF
  done
  major="${reference%%.*}"
  package="$(sed -n 's/^[[:space:]]*bake_tool helm \([^ ]*\) \([^ ]*\) .*/\1/p' "$dockerfile" 2>/dev/null)" || package=
  module="$(sed -n 's/^[[:space:]]*bake_tool helm \([^ ]*\) \([^ ]*\) .*/\2/p' "$dockerfile" 2>/dev/null)" || module=
  if [ "$module" != "helm.sh/helm/v$major" ] || [ "$package" != "helm.sh/helm/v$major/cmd/helm" ]; then
    echo "the Dockerfile bakes Helm from [$package] [$module], which does not carry the pinned major v$major"
    return 0
  fi
  # The go install version is the bake_tool argument after the module path; it
  # must stay ${HELM_VERSION} so the image bakes the ARG the gate already pins.
  bake_ver="$(sed -n 's/^[[:space:]]*bake_tool helm [^ ]* [^ ]* \([^ ]*\).*/\1/p' "$dockerfile" 2>/dev/null)" || bake_ver=
  bake_ver="${bake_ver%;}"
  bake_ver="$(printf '%s' "$bake_ver" | tr -d '[:space:]')"
  bake_ver="${bake_ver#\"}"
  bake_ver="${bake_ver%\"}"
  if [ "$bake_ver" != '${HELM_VERSION}' ]; then
    echo "the Dockerfile bakes Helm with go install version [$bake_ver], which is not \${HELM_VERSION}"
    return 0
  fi
}

helm_config="$script_dir/../.mise/config.toml"
helm_lock="$script_dir/../.mise/mise.lock"
release_workflow="$script_dir/../.github/workflows/release.yaml"

case_n=$((case_n + 1))
helm_reason="$(helm_pin_divergence "$dockerfile" "$helm_config" "$helm_lock" "$workflow" "$release_workflow")" || true
if [ -z "$helm_reason" ]; then
  report PASS "helm pin: one release pinned across the Dockerfile, mise, and the setup-helm steps"
else
  report FAIL "helm pin: one release pinned across the Dockerfile, mise, and the setup-helm steps" "$helm_reason"
fi

# The mise lock carries the checksum and the download URL of the pinned
# release's archive for every platform block, so each one is verified
# against the published artifact: a platform left on an older release
# fails here even when the top-level pin and the linux-x64 entry moved
# together, instead of installing the older archive at job runtime.
helm_lock_platform_entries() {
  awk '
    function emit() {
      if (platform != "") {
        printf "%s\t%s\t%s\n", platform, url, checksum
      }
      platform = ""; url = ""; checksum = ""
    }
    /^\[tools\.helm\."platforms\./ {
      emit()
      platform = $0
      sub(/^\[tools\.helm\."platforms\./, "", platform)
      sub(/"\]$/, "", platform)
      next
    }
    platform != "" && /^\[/ { emit(); next }
    platform != "" && /^url = "/ {
      url = $0
      sub(/^url = "/, "", url)
      sub(/"$/, "", url)
      next
    }
    platform != "" && /^checksum = "/ {
      checksum = $0
      sub(/^checksum = "/, "", checksum)
      sub(/"$/, "", checksum)
      next
    }
    END { emit() }
  ' "$1" 2>/dev/null || true
}

# Reports why any helm platform lock entry does not name the published
# archive of the pinned release, or nothing when they all agree.
helm_lock_archive_divergence() {
  local mise_config="$1" mise_lock="$2"
  local reference entries platform url checksum archive_version published
  reference="$(sed -n 's/^helm = "\(.*\)"$/\1/p' "$mise_config" 2>/dev/null)" || reference=
  entries="$(helm_lock_platform_entries "$mise_lock")"
  if [ -z "$entries" ]; then
    echo "the mise lock carries no helm platform entries"
    return 0
  fi
  while IFS=$'\t' read -r platform url checksum; do
    [ -n "$platform" ] || continue
    case "$url" in
      https://get.helm.sh/helm-v*.tar.gz | https://get.helm.sh/helm-v*.zip) ;;
      *)
        echo "the [$platform] lock url [$url] is not a get.helm.sh helm archive"
        return 0
        ;;
    esac
    archive_version="${url#https://get.helm.sh/helm-v}"
    archive_version="${archive_version%%-*}"
    if ! helm_release_number "$archive_version"; then
      echo "the [$platform] lock url [$url] names [$archive_version], which is not a release number"
      return 0
    fi
    if [ "$archive_version" != "${reference#v}" ]; then
      echo "the [$platform] lock url [$url] names helm v$archive_version, not the pinned v${reference#v}"
      return 0
    fi
    published=""
    rm -f "$work/helm-lock-archive.sha256"
    if fetch_url "https://get.helm.sh/${url##*/}.sha256" "$work/helm-lock-archive.sha256" >/dev/null 2>&1; then
      published="$(tr -d '[:space:]' < "$work/helm-lock-archive.sha256" 2>/dev/null || true)"
    fi
    if [ -z "$published" ]; then
      echo "the published checksum for [${url##*/}] is unavailable"
      return 0
    fi
    if [ "$published" != "${checksum#sha256:}" ]; then
      echo "the [$platform] lock checksum [${checksum#sha256:}] does not match the published [${published}] for [${url##*/}]"
      return 0
    fi
  done <<EOF
$entries
EOF
}

case_n=$((case_n + 1))
helm_reference="$(sed -n 's/^helm = "\(.*\)"$/\1/p' "$helm_config" 2>/dev/null)" || helm_reference=
helm_lock_reason="$(helm_lock_archive_divergence "$helm_config" "$helm_lock")" || true
if [ -z "$helm_lock_reason" ]; then
  report PASS "helm pin: every mise lock helm platform names the published v${helm_reference#v} release archive"
else
  report FAIL "helm pin: every mise lock helm platform names the published v${helm_reference#v} release archive" \
    "$helm_lock_reason"
fi

# The mutations below move one pin at a time in a copy of the file that
# carries it. Each mutation must change the file it claims to change, so a
# mutation that cannot move a pin is a FAIL rather than a green regression.
helm_reject_case() {
  local desc="$1" dockerfile="$2" mise_config="$3" mise_lock="$4" ci_wf="$5" release_wf="$6"
  local reason
  case_n=$((case_n + 1))
  reason="$(helm_pin_divergence "$dockerfile" "$mise_config" "$mise_lock" "$ci_wf" "$release_wf")" || true
  if [ -z "$reason" ]; then
    report FAIL "helm pin fail-closed: $desc" "the mutated pins passed the drift check"
  else
    report PASS "helm pin fail-closed: $desc" "$reason"
  fi
}

case_n=$((case_n + 1))
sed 's/^ARG HELM_VERSION=.*/ARG HELM_VERSION=v0.0.1/' "$dockerfile" > "$work/dockerfile-helm-moved"
if cmp -s "$dockerfile" "$work/dockerfile-helm-moved"; then
  report FAIL "helm pin fail-closed: the Dockerfile pin moved" "the mutation did not change the Dockerfile pin"
else
  helm_reject_case "the Dockerfile pin moved" "$work/dockerfile-helm-moved" \
    "$helm_config" "$helm_lock" "$workflow" "$release_workflow"
fi

# The bake_tool go install version must stay ${HELM_VERSION}; a literal
# release there would bake a different Helm than the ARG the gate pins. The
# anchor carries no module path, so it survives a coordinated major upgrade.
case_n=$((case_n + 1))
sed 's/^\([[:space:]]*bake_tool helm [^ ]* [^ ]* \)"${HELM_VERSION}"/\1"v0.0.1"/' \
  "$dockerfile" > "$work/dockerfile-helm-bakever"
if cmp -s "$dockerfile" "$work/dockerfile-helm-bakever"; then
  report FAIL "helm pin fail-closed: the bake_tool Helm version argument overridden" "the mutation did not change the bake_tool version argument"
else
  helm_reject_case "the bake_tool Helm version argument overridden" "$work/dockerfile-helm-bakever" \
    "$helm_config" "$helm_lock" "$workflow" "$release_workflow"
fi

case_n=$((case_n + 1))
sed 's/^helm = ".*"/helm = "0.0.1"/' "$helm_config" > "$work/mise-config-helm-moved"
if cmp -s "$helm_config" "$work/mise-config-helm-moved"; then
  report FAIL "helm pin fail-closed: the mise tool pin moved" "the mutation did not change the mise tool pin"
else
  helm_reject_case "the mise tool pin moved" "$dockerfile" "$work/mise-config-helm-moved" \
    "$helm_lock" "$workflow" "$release_workflow"
fi

case_n=$((case_n + 1))
awk '
  /^\[\[tools\.helm\]\]$/ { inblock = 1; print; next }
  /^\[\[/ { inblock = 0 }
  inblock && /^version = "/ { print "version = \"0.0.1\""; next }
  { print }
' "$helm_lock" > "$work/mise-lock-helm-moved"
if cmp -s "$helm_lock" "$work/mise-lock-helm-moved"; then
  report FAIL "helm pin fail-closed: the mise lock pin moved" "the mutation did not change the mise lock pin"
else
  helm_reject_case "the mise lock pin moved" "$dockerfile" "$helm_config" \
    "$work/mise-lock-helm-moved" "$workflow" "$release_workflow"
fi

# A coordinated bump can move the top-level pin and the linux-x64 entry
# while leaving another platform's URL and checksum on the older release;
# locked bootstrap on that platform then installs the older archive while
# the gate stays green. The per-platform check must reject it.
case_n=$((case_n + 1))
awk '
  /^\[tools\.helm\."platforms\.macos-arm64"\]$/ { inblock = 1; print; next }
  /^\[/ { inblock = 0 }
  inblock && /^url = "/ { print "url = \"https://get.helm.sh/helm-v4.2.0-darwin-arm64.tar.gz\""; next }
  inblock && /^checksum = "/ { print "checksum = \"sha256:f13f959015447b6bc309f9fd506509926543988a39035c088b52522ec95e2acb\""; next }
  { print }
' "$helm_lock" > "$work/mise-lock-helm-stale-platform"
if cmp -s "$helm_lock" "$work/mise-lock-helm-stale-platform"; then
  report FAIL "helm pin fail-closed: a lock platform left on an older release" "the mutation did not change the platform entry"
else
  helm_lock_reason="$(helm_lock_archive_divergence "$helm_config" "$work/mise-lock-helm-stale-platform")" || true
  if [ -z "$helm_lock_reason" ]; then
    report FAIL "helm pin fail-closed: a lock platform left on an older release" "the stale platform passed the archive check"
  else
    report PASS "helm pin fail-closed: a lock platform left on an older release" "$helm_lock_reason"
  fi
fi

ci_pin="$(helm_setup_versions "$workflow" | sed -n '1p')"
ci_pin_re="$(printf '%s' "$ci_pin" | sed 's/\./\\./g')"
case_n=$((case_n + 1))
if [ -z "$ci_pin" ] || [ "$ci_pin" = "unpinned" ]; then
  report FAIL "helm pin fail-closed: the CI workflow pin moved" "the CI workflow carries no setup-helm version pin to move"
else
  sed "s/^\([[:space:]]*\)version: ${ci_pin_re}\$/\1version: v0.0.1/" "$workflow" > "$work/ci-helm-moved.yaml"
  if cmp -s "$workflow" "$work/ci-helm-moved.yaml"; then
    report FAIL "helm pin fail-closed: the CI workflow pin moved" "the mutation did not change the CI workflow pin"
  else
    helm_reject_case "the CI workflow pin moved" "$dockerfile" "$helm_config" "$helm_lock" \
      "$work/ci-helm-moved.yaml" "$release_workflow"
  fi
fi

case_n=$((case_n + 1))
sed "/^[[:space:]]*version: ${ci_pin_re}\$/d" "$workflow" > "$work/ci-helm-unpinned.yaml"
if cmp -s "$workflow" "$work/ci-helm-unpinned.yaml"; then
  report FAIL "helm pin fail-closed: the CI workflow pin removed" "the mutation did not remove the CI workflow pin"
else
  helm_reject_case "the CI workflow pin removed" "$dockerfile" "$helm_config" "$helm_lock" \
    "$work/ci-helm-unpinned.yaml" "$release_workflow"
fi

case_n=$((case_n + 1))
sed '/uses:[[:space:]]*azure\/setup-helm@/d' "$workflow" > "$work/ci-helm-no-step.yaml"
if cmp -s "$workflow" "$work/ci-helm-no-step.yaml"; then
  report FAIL "helm pin fail-closed: the CI workflow setup-helm step removed" "the mutation did not remove the setup-helm step"
else
  helm_reject_case "the CI workflow setup-helm step removed" "$dockerfile" "$helm_config" "$helm_lock" \
    "$work/ci-helm-no-step.yaml" "$release_workflow"
fi

# An unpinned setup-helm step directly before a pinned one must still be
# reported; the parser used to reset without emitting the previous step.
# The insertion uses awk: GNU sed's same-line i\text is invalid on macOS BSD sed.
case_n=$((case_n + 1))
awk '
  !inserted && /["\047]?uses["\047]?[[:space:]]*:[[:space:]]*["\047]?azure\/setup-helm@/ {
    print "      - uses: azure/setup-helm@v5.1.0"
    inserted = 1
  }
  { print }
' "$workflow" > "$work/ci-helm-adjacent.yaml"
if cmp -s "$workflow" "$work/ci-helm-adjacent.yaml"; then
  report FAIL "helm pin fail-closed: an adjacent unpinned setup-helm step" "the mutation did not add an adjacent setup-helm step"
else
  helm_reject_case "an adjacent unpinned setup-helm step" "$dockerfile" "$helm_config" "$helm_lock" \
    "$work/ci-helm-adjacent.yaml" "$release_workflow"
fi

# A quoted action value is a setup-helm step like any other; the parser
# used to match unquoted values only, letting a quoted drifted or unpinned
# step pass while the job ran it.
case_n=$((case_n + 1))
awk '
  !inserted && /uses:[[:space:]]*["\047]?azure\/setup-helm@/ {
    print "      - uses: \"azure/setup-helm@v5.1.0\""
    print "        with:"
    print "          version: v4.2.0"
    inserted = 1
  }
  { print }
' "$workflow" > "$work/ci-helm-quoted-drift.yaml"
if cmp -s "$workflow" "$work/ci-helm-quoted-drift.yaml"; then
  report FAIL "helm pin fail-closed: a quoted setup-helm step pins a different version" "the mutation did not add the quoted step"
else
  helm_reject_case "a quoted setup-helm step pins a different version" "$dockerfile" "$helm_config" "$helm_lock" \
    "$work/ci-helm-quoted-drift.yaml" "$release_workflow"
fi

case_n=$((case_n + 1))
awk '
  !inserted && /uses:[[:space:]]*["\047]?azure\/setup-helm@/ {
    print "      - uses: \"azure/setup-helm@v5.1.0\""
    inserted = 1
  }
  { print }
' "$workflow" > "$work/ci-helm-quoted-unpinned.yaml"
if cmp -s "$workflow" "$work/ci-helm-quoted-unpinned.yaml"; then
  report FAIL "helm pin fail-closed: a quoted setup-helm step carries no version input" "the mutation did not add the quoted step"
else
  helm_reject_case "a quoted setup-helm step carries no version input" "$dockerfile" "$helm_config" "$helm_lock" \
    "$work/ci-helm-quoted-unpinned.yaml" "$release_workflow"
fi

# A quoted YAML key is the same step as an unquoted one: GitHub Actions
# runs it either way, so the parser must see it too.
case_n=$((case_n + 1))
awk '
  !inserted && /uses:[[:space:]]*["\047]?azure\/setup-helm@/ {
    print "      - \"uses\": azure/setup-helm@v5.1.0"
    print "        \"with\":"
    print "          \"version\": v4.2.0"
    inserted = 1
  }
  { print }
' "$workflow" > "$work/ci-helm-quoted-key-drift.yaml"
if cmp -s "$workflow" "$work/ci-helm-quoted-key-drift.yaml"; then
  report FAIL "helm pin fail-closed: a quoted-key setup-helm step pins a different version" "the mutation did not add the quoted-key step"
else
  helm_reject_case "a quoted-key setup-helm step pins a different version" "$dockerfile" "$helm_config" "$helm_lock" \
    "$work/ci-helm-quoted-key-drift.yaml" "$release_workflow"
fi

case_n=$((case_n + 1))
awk '
  !inserted && /uses:[[:space:]]*["\047]?azure\/setup-helm@/ {
    print "      - \"uses\": azure/setup-helm@v5.1.0"
    inserted = 1
  }
  { print }
' "$workflow" > "$work/ci-helm-quoted-key-unpinned.yaml"
if cmp -s "$workflow" "$work/ci-helm-quoted-key-unpinned.yaml"; then
  report FAIL "helm pin fail-closed: a quoted-key setup-helm step carries no version input" "the mutation did not add the quoted-key step"
else
  helm_reject_case "a quoted-key setup-helm step carries no version input" "$dockerfile" "$helm_config" "$helm_lock" \
    "$work/ci-helm-quoted-key-unpinned.yaml" "$release_workflow"
fi

release_pin="$(helm_setup_versions "$release_workflow" | sed -n '1p')"
release_pin_re="$(printf '%s' "$release_pin" | sed 's/\./\\./g')"
case_n=$((case_n + 1))
if [ -z "$release_pin" ] || [ "$release_pin" = "unpinned" ]; then
  report FAIL "helm pin fail-closed: the release workflow pin moved" "the release workflow carries no setup-helm version pin to move"
else
  sed "s/^\([[:space:]]*\)version: ${release_pin_re}\$/\1version: v0.0.1/" "$release_workflow" > "$work/release-helm-moved.yaml"
  if cmp -s "$release_workflow" "$work/release-helm-moved.yaml"; then
    report FAIL "helm pin fail-closed: the release workflow pin moved" "the mutation did not change the release workflow pin"
  else
    helm_reject_case "the release workflow pin moved" "$dockerfile" "$helm_config" "$helm_lock" \
      "$workflow" "$work/release-helm-moved.yaml"
  fi
fi

# Controller-gen pin drift (#1167): the coordinator-go image installs
# controller-gen twice — the toolchain stage bakes it from the Dockerfile
# CONTROLLER_TOOLS_VERSION ARG, and the coordinator-go RUN installs a second
# copy from the Makefile pin. The pins can drift unnoticed, so the Dockerfile
# RUN compares them before installing the second binary; hack/ is excluded
# from the build context, so the gate lives inline in the Dockerfile. These
# checks read the real Dockerfile and Makefile, execute the extracted gate
# fragment as a fixture, and reject mutations that remove the gate or add a
# second default or Makefile pin declaration.
cg_makefile="$script_dir/../Makefile"

# Prints the body of Dockerfile stage $2 (the lines after its FROM up to the
# next FROM), or nothing when the stage is absent.
dockerfile_stage() {
  awk -v stage="$2" '
    $0 ~ "^FROM .* AS " stage "$" { instage = 1; next }
    instage && /^FROM / { exit }
    instage { print }
  ' "$1"
}

# Reports why the Dockerfile does not declare exactly one global
# CONTROLLER_TOOLS_VERSION default before its first FROM, or nothing when it
# does: a second default declaration would let the stages disagree silently.
cg_single_default_reason() {
  local dockerfile="$1" count default_line first_from
  count="$(grep -cE '^ARG CONTROLLER_TOOLS_VERSION=.+$' "$dockerfile" || true)"
  if [ "$count" -ne 1 ]; then
    echo "the Dockerfile declares $count CONTROLLER_TOOLS_VERSION default lines, want exactly one"
    return 0
  fi
  default_line="$(grep -nE '^ARG CONTROLLER_TOOLS_VERSION=.+$' "$dockerfile" | cut -d: -f1 | sed -n '1p')"
  first_from="$(grep -n '^FROM ' "$dockerfile" | cut -d: -f1 | sed -n '1p' || true)"
  if [ -z "$first_from" ] || [ "$default_line" -ge "$first_from" ]; then
    echo "the CONTROLLER_TOOLS_VERSION default (line $default_line) is not before the first FROM (line ${first_from:-none})"
    return 0
  fi
}

# Reports why the toolchain stage does not re-declare the bare
# CONTROLLER_TOOLS_VERSION ARG and bake controller-gen with it, or nothing
# when it does.
cg_toolchain_reason() {
  local dockerfile="$1" stage bare bake
  stage="$(dockerfile_stage "$dockerfile" toolchain)"
  if [ -z "$stage" ]; then
    echo "the Dockerfile carries no toolchain stage"
    return 0
  fi
  bare="$(printf '%s\n' "$stage" | grep -c '^ARG CONTROLLER_TOOLS_VERSION$' || true)"
  if [ "$bare" -ne 1 ]; then
    echo "the toolchain stage declares $bare bare CONTROLLER_TOOLS_VERSION ARG lines, want exactly one"
    return 0
  fi
  bake="$(printf '%s\n' "$stage" | grep -c 'bake_tool controller-gen' || true)"
  if [ "$bake" -ne 1 ]; then
    echo "the toolchain stage bakes controller-gen $bake times, want exactly one"
    return 0
  fi
  if ! printf '%s\n' "$stage" | grep 'bake_tool controller-gen' | grep -qF '"${CONTROLLER_TOOLS_VERSION}"'; then
    echo "the toolchain stage does not bake controller-gen with the CONTROLLER_TOOLS_VERSION ARG"
    return 0
  fi
}

# Reports why the coordinator-go stage does not re-declare the bare
# CONTROLLER_TOOLS_VERSION ARG, or nothing when it does: without the
# re-declaration the stage cannot see the global ARG the gate compares.
cg_coordinator_arg_reason() {
  local dockerfile="$1" stage bare
  stage="$(dockerfile_stage "$dockerfile" coordinator-go)"
  if [ -z "$stage" ]; then
    echo "the Dockerfile carries no coordinator-go stage"
    return 0
  fi
  bare="$(printf '%s\n' "$stage" | grep -c '^ARG CONTROLLER_TOOLS_VERSION$' || true)"
  if [ "$bare" -ne 1 ]; then
    echo "the coordinator-go stage declares $bare bare CONTROLLER_TOOLS_VERSION ARG lines, want exactly one"
    return 0
  fi
}

# Reports why the Makefile pin and the Dockerfile default disagree, or nothing
# when they agree. The extraction is the same sed the coordinator-go gate uses,
# so a duplicated pin line — which the build gate would read as one multi-line
# value and reject — is reported here too instead of passing on the first line.
cg_makefile_reason() {
  local dockerfile="$1" makefile="$2" docker_default make_pins make_pin_count make_pin
  docker_default="$(sed -n 's/^ARG CONTROLLER_TOOLS_VERSION=//p' "$dockerfile" 2>/dev/null | sed -n '1p')" || docker_default=
  make_pins="$(sed -n 's/^CONTROLLER_TOOLS_VERSION ?= //p' "$makefile" 2>/dev/null)" || make_pins=
  make_pin_count="$(printf '%s\n' "$make_pins" | grep -c . || true)"
  if [ -z "$docker_default" ]; then
    echo "the Dockerfile declares no CONTROLLER_TOOLS_VERSION default"
    return 0
  fi
  if [ "$make_pin_count" -eq 0 ]; then
    echo "the Makefile carries no CONTROLLER_TOOLS_VERSION pin"
    return 0
  fi
  if [ "$make_pin_count" -ne 1 ]; then
    echo "the Makefile declares $make_pin_count CONTROLLER_TOOLS_VERSION pin lines, want exactly one"
    return 0
  fi
  make_pin="$(printf '%s\n' "$make_pins" | sed -n '1p')"
  if [ "$make_pin" != "$docker_default" ]; then
    echo "the Makefile pins [$make_pin] but the Dockerfile default is [$docker_default]"
    return 0
  fi
}

# Prints the coordinator-go gate fragment of $1: the RUN lines from the cg_pin
# read through the line before the se_pin read.
cg_gate_lines() {
  awk '
    /^[[:space:]]*cg_pin=/ { ingate = 1 }
    ingate && /^[[:space:]]*se_pin=/ { exit }
    ingate { print }
  ' "$1"
}

# Rebuilds the gate fragment into one shell line: backslash continuations
# stripped, trailing && dropped.
cg_gate_line() {
  cg_gate_lines "$1" | sed 's/[[:space:]]*\\$//' | paste -sd' ' - | sed 's/[[:space:]]*&&[[:space:]]*$//'
}

# Reports why the coordinator-go RUN does not gate the controller-gen pins
# before the second go install, or nothing when the gate is present, complete,
# and positioned before the install.
cg_gate_reason() {
  local dockerfile="$1" lines empty_cg empty_docker mismatch cg_start install_line
  lines="$(cg_gate_lines "$dockerfile")"
  if [ -z "$lines" ]; then
    echo "the coordinator-go RUN reads no cg_pin before se_pin"
    return 0
  fi
  empty_cg="$(printf '%s\n' "$lines" | grep -cF '[ -z "$cg_pin" ]' || true)"
  if [ "$empty_cg" -ne 1 ]; then
    echo "the gate carries $empty_cg empty-cg_pin checks, want one"
    return 0
  fi
  empty_docker="$(printf '%s\n' "$lines" | grep -cF '[ -z "${CONTROLLER_TOOLS_VERSION:-}" ]' || true)"
  if [ "$empty_docker" -ne 1 ]; then
    echo "the gate carries $empty_docker empty-Dockerfile-pin checks, want one"
    return 0
  fi
  mismatch="$(printf '%s\n' "$lines" | grep -cF '[ "$cg_pin" != "${CONTROLLER_TOOLS_VERSION}" ]' || true)"
  if [ "$mismatch" -ne 1 ]; then
    echo "the gate carries $mismatch pin-comparison checks, want one"
    return 0
  fi
  cg_start="$(grep -n '^[[:space:]]*cg_pin=' "$dockerfile" | cut -d: -f1 | sed -n '1p' || true)"
  install_line="$(grep -nF 'controller-gen@${cg_pin}' "$dockerfile" | cut -d: -f1 | sed -n '1p' || true)"
  if [ -z "$install_line" ]; then
    echo "the Dockerfile carries no second controller-gen go install to position the gate before"
    return 0
  fi
  if [ -z "$cg_start" ] || [ "$cg_start" -ge "$install_line" ]; then
    echo "the controller-gen gate is not positioned before the second controller-gen go install"
    return 0
  fi
}

# Runs the extracted gate fragment with sh in a fixture directory carrying the
# given Makefile content, with CONTROLLER_TOOLS_VERSION set in the environment
# to simulate the Docker ARG. Every remaining argument is a fixed-string
# stderr pattern that must appear in the run's stderr.
cg_gate_case() {
  local desc="$1" expected_rc="$2" makefile_content="$3" docker_arg="$4"
  shift 4
  local stderr_patterns=("$@")
  case_n=$((case_n + 1))
  if [ -z "$(tr -d '[:space:]' < "$work/cg-gate-line.txt" 2>/dev/null)" ]; then
    report FAIL "controller-gen gate: $desc" "the gate fragment could not be extracted from the Dockerfile"
    return
  fi
  local fixture="$work/cg-gate-$case_n" rc pattern
  mkdir -p "$fixture"
  printf '%s\n' "$makefile_content" > "$fixture/Makefile"
  rc=0
  ( cd "$fixture" && CONTROLLER_TOOLS_VERSION="$docker_arg" sh -c "$(cat "$work/cg-gate-line.txt")" ) \
    >"$work/cg-gate-stdout-$case_n.log" 2>"$work/cg-gate-stderr-$case_n.log" || rc=$?
  if [ "$rc" -ne "$expected_rc" ]; then
    report FAIL "controller-gen gate: $desc" "rc=$rc want=$expected_rc"
    return
  fi
  for pattern in "${stderr_patterns[@]}"; do
    if ! grep -qF "$pattern" "$work/cg-gate-stderr-$case_n.log"; then
      report FAIL "controller-gen gate: $desc" "stderr does not name [$pattern]"
      return
    fi
  done
  report PASS "controller-gen gate: $desc"
}

case_n=$((case_n + 1))
cg_single_reason="$(cg_single_default_reason "$dockerfile")" || true
if [ -z "$cg_single_reason" ]; then
  report PASS "controller-gen pin: the Dockerfile declares exactly one global CONTROLLER_TOOLS_VERSION default"
else
  report FAIL "controller-gen pin: the Dockerfile declares exactly one global CONTROLLER_TOOLS_VERSION default" "$cg_single_reason"
fi

case_n=$((case_n + 1))
cg_toolchain_reason_out="$(cg_toolchain_reason "$dockerfile")" || true
if [ -z "$cg_toolchain_reason_out" ]; then
  report PASS "controller-gen pin: the toolchain stage re-declares the bare ARG and bakes controller-gen with it"
else
  report FAIL "controller-gen pin: the toolchain stage re-declares the bare ARG and bakes controller-gen with it" "$cg_toolchain_reason_out"
fi

case_n=$((case_n + 1))
cg_coordinator_arg_out="$(cg_coordinator_arg_reason "$dockerfile")" || true
if [ -z "$cg_coordinator_arg_out" ]; then
  report PASS "controller-gen pin: the coordinator-go stage re-declares the bare ARG"
else
  report FAIL "controller-gen pin: the coordinator-go stage re-declares the bare ARG" "$cg_coordinator_arg_out"
fi

case_n=$((case_n + 1))
cg_makefile_out="$(cg_makefile_reason "$dockerfile" "$cg_makefile")" || true
if [ -z "$cg_makefile_out" ]; then
  report PASS "controller-gen pin: the Makefile pin equals the Dockerfile default"
else
  report FAIL "controller-gen pin: the Makefile pin equals the Dockerfile default" "$cg_makefile_out"
fi

case_n=$((case_n + 1))
cg_gate_out="$(cg_gate_reason "$dockerfile")" || true
if [ -z "$cg_gate_out" ]; then
  report PASS "controller-gen pin: the coordinator-go RUN gates both pins before the second controller-gen install"
else
  report FAIL "controller-gen pin: the coordinator-go RUN gates both pins before the second controller-gen install" "$cg_gate_out"
fi

cg_gate_line "$dockerfile" > "$work/cg-gate-line.txt"
cg_gate_case "matching pins pass" 0 \
  'CONTROLLER_TOOLS_VERSION ?= v0.16.5' 'v0.16.5'
cg_gate_case "mismatched pins fail and name both versions" 1 \
  'CONTROLLER_TOOLS_VERSION ?= v0.16.5' 'v0.9.9' 'v0.16.5' 'v0.9.9'
cg_gate_case "a Makefile without the pin fails" 1 \
  'ENVTEST_VERSION ?= release-0.25' 'v0.16.5' 'could not read CONTROLLER_TOOLS_VERSION from the Makefile'
cg_gate_case "an empty CONTROLLER_TOOLS_VERSION fails" 1 \
  'CONTROLLER_TOOLS_VERSION ?= v0.16.5' '' 'Dockerfile CONTROLLER_TOOLS_VERSION pin is empty'
cg_docker_default="$(sed -n 's/^ARG CONTROLLER_TOOLS_VERSION=//p' "$dockerfile" | sed -n '1p')" || cg_docker_default=
cg_gate_case "the real Makefile with the Dockerfile default passes" 0 \
  "$(cat "$cg_makefile")" "$cg_docker_default"

case_n=$((case_n + 1))
awk '
  /^[[:space:]]*cg_pin=/ { ingate = 1; print; next }
  /^[[:space:]]*se_pin=/ { ingate = 0 }
  ingate && /^[[:space:]]*if \[/ { next }
  { print }
' "$dockerfile" > "$work/dockerfile-cg-no-gate"
if cmp -s "$dockerfile" "$work/dockerfile-cg-no-gate"; then
  report FAIL "controller-gen pin fail-closed: the gate block removed" "the mutation did not remove the gate block"
else
  cg_reject_reason="$(cg_gate_reason "$work/dockerfile-cg-no-gate")" || true
  if [ -n "$cg_reject_reason" ]; then
    report PASS "controller-gen pin fail-closed: the gate block removed" "$cg_reject_reason"
  else
    report FAIL "controller-gen pin fail-closed: the gate block removed" "the mutated Dockerfile passed the gate check"
  fi
fi

case_n=$((case_n + 1))
awk '
  { print }
  /^ARG CONTROLLER_TOOLS_VERSION=.+$/ { print "ARG CONTROLLER_TOOLS_VERSION=v0.9.9" }
' "$dockerfile" > "$work/dockerfile-cg-second-default"
if cmp -s "$dockerfile" "$work/dockerfile-cg-second-default"; then
  report FAIL "controller-gen pin fail-closed: a second default line" "the mutation did not add a second default line"
else
  cg_reject_reason="$(cg_single_default_reason "$work/dockerfile-cg-second-default")" || true
  if [ -n "$cg_reject_reason" ]; then
    report PASS "controller-gen pin fail-closed: a second default line" "$cg_reject_reason"
  else
    report FAIL "controller-gen pin fail-closed: a second default line" "the mutated Dockerfile passed the single-declaration check"
  fi
fi

case_n=$((case_n + 1))
awk '
  { print }
  index($0, "CONTROLLER_TOOLS_VERSION ?= ") == 1 { print "CONTROLLER_TOOLS_VERSION ?= v0.9.9" }
' "$cg_makefile" > "$work/makefile-cg-second-pin"
if cmp -s "$cg_makefile" "$work/makefile-cg-second-pin"; then
  report FAIL "controller-gen pin fail-closed: a second Makefile pin line" "the mutation did not add a second pin line"
else
  cg_reject_reason="$(cg_makefile_reason "$dockerfile" "$work/makefile-cg-second-pin")" || true
  if [ -n "$cg_reject_reason" ]; then
    report PASS "controller-gen pin fail-closed: a second Makefile pin line" "$cg_reject_reason"
  else
    report FAIL "controller-gen pin fail-closed: a second Makefile pin line" "the mutated Makefile passed the pin check"
  fi
fi

echo
echo "total: $((pass + fail)) passed: $pass failed: $fail"
if [ "$fail" -gt 0 ]; then
  exit 1
fi
