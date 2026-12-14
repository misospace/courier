#!/usr/bin/env bash
set -euo pipefail

# The go image carries, per baked tool, a module manifest (the Go modules
# whose packages are linked into that binary) and a notice manifest (the exact
# license and notice files each of those modules contributes). A module is
# satisfied only by the files recorded under its own name and present at their
# own path, so a nested child module's files never stand in for its parent's
# and a module missing one of its files fails the check.
check_baked_tool_notices() {
  local image="$1" root="$2" tool="$3"
  local manifest="$root/modules.txt" notices="$root/notices.txt"
  local module file
  local -A listed=()
  local -A carried=()
  if [[ ! -s "$manifest" ]]; then
    echo "$image: $tool: no module manifest at $manifest" >&2
    return 1
  fi
  if [[ ! -s "$notices" ]]; then
    echo "$image: $tool: no notice manifest at $notices" >&2
    return 1
  fi
  while read -r module _; do
    [[ -n "$module" ]] || continue
    listed["$module"]=1
  done < "$manifest"
  while read -r module file || [[ -n "$module" ]]; do
    [[ -n "$module" ]] || continue
    if [[ -z "$file" ]]; then
      echo "$image: $tool: the notice manifest records module $module without a file" >&2
      return 1
    fi
    if [[ "$file" == /* || "$file" == ".." || "$file" == ../* || "$file" == */.. || "$file" == */../* ]]; then
      echo "$image: $tool: the notice manifest records the unsafe path $file for module $module" >&2
      return 1
    fi
    if [[ -z "${listed[$module]+x}" ]]; then
      echo "$image: $tool: the notice manifest names module $module, which the module manifest does not list" >&2
      return 1
    fi
    if [[ ! -s "$root/modules/$module/$file" ]]; then
      echo "$image: $tool: module $module carries no license or notice file at modules/$module/$file" >&2
      return 1
    fi
    carried["$module"]=1
  done < "$notices"
  for module in "${!listed[@]}"; do
    if [[ -z "${carried[$module]+x}" ]]; then
      echo "$image: $tool: module $module has no license or notice file recorded in $notices" >&2
      return 1
    fi
  done
}

verify_image_licenses() {
  local image="${1:?image required}"
  local kind="${2:?manager, toolchain, or go required}"
  local work container expected_license licenses_label
  local tool manifest
  work=$(mktemp -d)
  container=$(docker create "$image")
  trap 'docker rm "$container" >/dev/null; rm -rf "$work"' EXIT
  expected_license=AGPL-3.0-only
  licenses_label=$(docker inspect --format '{{ index .Config.Labels "org.opencontainers.image.licenses" }}' "$image")
  if [[ "$licenses_label" == "<no value>" ]]; then
    licenses_label="<missing>"
  fi
  if [[ "$licenses_label" != "$expected_license" ]]; then
    echo "$image: org.opencontainers.image.licenses=$licenses_label, expected $expected_license" >&2
    exit 1
  fi
  docker cp "$container:/usr/share/doc/courier/." "$work"
  cmp LICENSE "$work/LICENSE"
  cmp NOTICE "$work/NOTICE"
  cmp LICENSES/Apache-2.0.txt "$work/LICENSES/Apache-2.0.txt"
  test -s "$work/third-party/go/go/LICENSE"
  test -s "$work/third-party/go/go/PATENTS"
  test -n "$(find "$work/third-party/go/modules" -type f -print -quit)"
  if [[ "$kind" == toolchain || "$kind" == go ]]; then
    test -s "$work/third-party/mise/LICENSE"
    test -s "$work/third-party/opencode/LICENSE"
    git_dir="$work/third-party/git"
    echo "f61ffa245b9a353a8d32b1c6c22d92ccf9a888419edb850260ceb4ce1b2b3cae  $git_dir/git-v2.47.3.tar.gz" | sha256sum -c -
    tar -xOzf "$git_dir/git-v2.47.3.tar.gz" git-2.47.3/COPYING | cmp - "$git_dir/COPYING"
  fi
  if [[ "$kind" == go ]]; then
    for tool in controller-gen helm; do
      test -s "$work/third-party/$tool/LICENSE"
      manifest="$work/third-party/$tool/modules.txt"
      test -s "$manifest"
      check_baked_tool_notices "$image" "$work/third-party/$tool" "$tool"
    done
  fi
}

if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  verify_image_licenses "$@"
fi
