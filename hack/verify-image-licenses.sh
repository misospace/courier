#!/usr/bin/env bash
set -euo pipefail

image=${1:?image required}
kind=${2:?manager, toolchain, or go required}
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
    while read -r module _; do
      [[ -n "$module" ]] || continue
      if [[ -z "$(find "$work/third-party/$tool/modules/$module" -type f -print -quit 2>/dev/null)" ]]; then
        echo "$image: no license or notice file for module $module under third-party/$tool/modules" >&2
        exit 1
      fi
    done < "$manifest"
  done
fi
