#!/usr/bin/env bash
set -euo pipefail

# The go image carries, per baked tool, a module manifest (the Go modules
# whose packages are linked into that binary) and a notice manifest (the exact
# license and notice files each of those modules contributes). A module is
# satisfied only by the files recorded under its own name and present at their
# own path, so a nested child module's files never stand in for its parent's
# and a module missing one of its files fails the check.

# The notice contract is plain relative paths and real files: a recorded path
# that escapes the tool's own notice tree, or a symlink standing in for a
# notice file, would satisfy the check with content the tool does not carry.

# Every component must be non-empty and neither "." nor "..", so no recorded path can name a file outside the notice tree. The reason is printed and the call fails when the path is unsafe.
baked_tool_path_reason() {
  local path="$1" rest component
  if [[ -z "$path" ]]; then
    printf 'the path is empty'
    return 1
  fi
  if [[ "$path" == /* ]]; then
    printf 'the path is absolute'
    return 1
  fi
  rest="$path"
  while :; do
    component="${rest%%/*}"
    if [[ -z "$component" ]]; then
      printf 'the path has an empty component'
      return 1
    fi
    if [[ "$component" == "." || "$component" == ".." ]]; then
      printf 'the path has a %s component' "$component"
      return 1
    fi
    if [[ "$rest" != */* ]]; then
      break
    fi
    rest="${rest#*/}"
  done
  return 0
}

# A manifest must be a plain regular file: a symlinked one could name paths the notice tree does not carry.
baked_tool_manifest_ok() {
  local image="$1" tool="$2" kind="$3" path="$4"
  if [[ -L "$path" ]]; then
    echo "$image: $tool: the $kind manifest $path is a symlink" >&2
    return 1
  fi
  if [[ ! -f "$path" ]]; then
    echo "$image: $tool: no $kind manifest at $path" >&2
    return 1
  fi
  if [[ ! -s "$path" ]]; then
    echo "$image: $tool: the $kind manifest $path is empty" >&2
    return 1
  fi
  # bash read drops NUL bytes, so a manifest carrying one would validate a path other than the recorded one.
  if [[ "$(wc -c < "$path")" -ne "$(tr -d '\000' < "$path" | wc -c)" ]]; then
    echo "$image: $tool: the $kind manifest $path contains a NUL byte" >&2
    return 1
  fi
}

# A symlinked directory inside the notice tree would carry content from outside it.
baked_tool_no_symlink_component() {
  local base="$1" relative="$2"
  local prefix="$base" rest="$relative" component
  if [[ -L "$base" ]]; then
    return 1
  fi
  while :; do
    component="${rest%%/*}"
    prefix="$prefix/$component"
    if [[ -L "$prefix" ]]; then
      return 1
    fi
    if [[ "$rest" != */* ]]; then
      break
    fi
    rest="${rest#*/}"
  done
  return 0
}

# A notice file must be a real file in the image's document tree: a symlink
# would satisfy the check with content the image does not carry there.
baked_tool_notice_file_ok() {
  local image="$1" tool="$2" path="$3"
  if [[ -L "$path" ]]; then
    echo "$image: $tool: the notice file $path is a symlink" >&2
    return 1
  fi
  if [[ ! -f "$path" ]]; then
    echo "$image: $tool: no notice file at $path" >&2
    return 1
  fi
  if [[ ! -s "$path" ]]; then
    echo "$image: $tool: the notice file $path is empty" >&2
    return 1
  fi
}

check_baked_tool_notices() {
  local image="$1" root="$2" tool="$3"
  local manifest="$root/modules.txt" notices="$root/notices.txt"
  local line module file reason notice_path
  local -A listed=()
  local -A carried=()
  # The tool's own notice tree must be a real directory inside the image's
  # document tree: a symlinked root or a symlinked modules directory would
  # carry content the image does not place there.
  if [[ -L "$root" || -L "${root%/*}" || -L "$root/modules" ]]; then
    echo "$image: $tool: the notice tree of $root lies behind a symlinked component" >&2
    return 1
  fi
  baked_tool_manifest_ok "$image" "$tool" module "$manifest" || return 1
  baked_tool_manifest_ok "$image" "$tool" notice "$notices" || return 1
  while read -r line || [[ -n "$line" ]]; do
    [[ -n "$line" ]] || continue
    module="${line%% *}"
    if [[ "$module" =~ [[:space:]] ]]; then
      echo "$image: $tool: the module manifest records the module path $module, which contains whitespace" >&2
      return 1
    fi
    if ! reason="$(baked_tool_path_reason "$module")"; then
      echo "$image: $tool: the module manifest records the invalid module path $module ($reason)" >&2
      return 1
    fi
    listed["$module"]=1
  done < "$manifest"
  while read -r line || [[ -n "$line" ]]; do
    [[ -n "$line" ]] || continue
    module="${line%% *}"
    if [[ "$line" != *" "* ]]; then
      echo "$image: $tool: the notice manifest records module $module without a file" >&2
      return 1
    fi
    # The manifest field behind the module path, without its surrounding whitespace: a manifest line reads "<module path> <recorded path>".
    file="${line#* }"
    file="${file#"${file%%[![:space:]]*}"}"
    file="${file%"${file##*[![:space:]]}"}"
    if [[ "$module" =~ [[:space:]] ]]; then
      echo "$image: $tool: the notice manifest records the module path $module, which contains whitespace" >&2
      return 1
    fi
    if ! reason="$(baked_tool_path_reason "$module")"; then
      echo "$image: $tool: the notice manifest records the invalid module path $module ($reason)" >&2
      return 1
    fi
    if ! reason="$(baked_tool_path_reason "$file")"; then
      echo "$image: $tool: the notice manifest records the invalid path $file for module $module ($reason)" >&2
      return 1
    fi
    if [[ -z "${listed["$module"]+x}" ]]; then
      echo "$image: $tool: the notice manifest names module $module, which the module manifest does not list" >&2
      return 1
    fi
    notice_path="$root/modules/$module/$file"
    if [[ ! -e "$notice_path" && ! -L "$notice_path" ]]; then
      echo "$image: $tool: module $module carries no license or notice file at modules/$module/$file" >&2
      return 1
    fi
    if [[ -L "$notice_path" ]]; then
      echo "$image: $tool: the notice file modules/$module/$file for module $module is a symlink" >&2
      return 1
    fi
    if [[ ! -f "$notice_path" ]]; then
      echo "$image: $tool: the notice file modules/$module/$file for module $module is not a regular file" >&2
      return 1
    fi
    if [[ ! -s "$notice_path" ]]; then
      echo "$image: $tool: module $module carries no license or notice file at modules/$module/$file" >&2
      return 1
    fi
    if ! baked_tool_no_symlink_component "$root/modules" "$module" ||
      ! baked_tool_no_symlink_component "$root/modules/$module" "$file"; then
      echo "$image: $tool: the notice file modules/$module/$file for module $module lies behind a symlinked component" >&2
      return 1
    fi
    carried["$module"]=1
  done < "$notices"
  for module in "${!listed[@]}"; do
    if [[ -z "${carried["$module"]+x}" ]]; then
      echo "$image: $tool: module $module has no license or notice file recorded in $notices" >&2
      return 1
    fi
  done
}

verify_image_licenses() {
  local image="${1:?image required}"
  local kind="${2:?manager, toolchain, or go required}"
  local work container expected_license licenses_label
  local tool
  work=$(mktemp -d)
  container=$(docker create "$image")
  trap "docker rm '$container' >/dev/null; rm -rf '$work'" EXIT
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
      baked_tool_notice_file_ok "$image" "$tool" "$work/third-party/$tool/LICENSE" || exit 1
      check_baked_tool_notices "$image" "$work/third-party/$tool" "$tool" || exit 1
    done
  fi
}

if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  verify_image_licenses "$@"
fi
