#!/usr/bin/env python3
"""Verify the redistribution release assets of a Courier release.

Usage:
  verify-release-assets.py --release TAG --repo OWNER/NAME [--repo-dir DIR]
  verify-release-assets.py --release TAG --assets-dir DIR [--repo-dir DIR]

The release workflow calls this after hack/publish-release-assets.py has
uploaded the per-digest inventory and, when a third-party source manifest
exists, the third-party corresponding-source archive. With --repo the tool
reads the live release, draft or published, through the gh CLI, downloads the
inventory asset, and checks the assets it expects.
With --assets-dir the tool verifies a directory of files as if they were the
release assets, which is how the hermetic tests exercise the checks offline.

The checks:

  - the inventory asset courier-image-inventory-<version>.json is present
    and non-empty, parses, and carries schema courier-image-inventory-set/v1;
  - all five image targets (manager, coordinator, coordinator-go, harness,
    harness-go) appear in the inventory, each with a sha256 manifest digest
    of kind "manifest" that the entry's own repo digests also carry;
  - the inventory audit passed; every audit failure is reported with its
    target, problem, and action;
  - when <repo-dir>/config/third-party-source-manifest.json exists, its
    release key must name the release being verified, and the archive asset
    courier-third-party-source-<version>.tar.gz is present and non-empty;
    without a manifest the archive is not required, because the
    redistribution contract records the archive exceptions (docs/licensing.md).

Every violation is one line on standard error naming the target, the asset,
the problem, and the action that fixes it. The exit code is 0 when the
release passes, 1 on any failure it reports, including wrong inputs, and 2
on an argparse usage error.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

SCHEMA_SET = "courier-image-inventory-set/v1"
MANIFEST_RELATIVE_PATH = os.path.join("config", "third-party-source-manifest.json")
REQUIRED_TARGETS = ("manager", "coordinator", "coordinator-go", "harness", "harness-go")
TAG_RE = re.compile(r"^v([0-9]+\.[0-9]+\.[0-9]+)$")
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


class Failure(Exception):
    pass


def fail(component, problem, action):
    raise Failure(f"{component}: {problem}; {action}")


def require(condition, component, problem, action):
    if not condition:
        fail(component, problem, action)


def require_clean_argument(name, value):
    require(value is None or "\x00" not in value, "input", f"{name} carries an embedded null byte", "pass an argument without an embedded null byte")


class CommandResult:
    def __init__(self, returncode, stdout, stderr):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


def default_runner(command):
    result = subprocess.run(command, capture_output=True, text=True)
    return CommandResult(result.returncode, result.stdout, result.stderr)


def version_from_tag(tag):
    match = TAG_RE.match(tag or "")
    if not match:
        fail("release", f"tag {tag!r} is not a v-prefixed semver tag", "pass the release tag, for example v0.1.31")
    return match.group(1)


def asset_names(version):
    return (
        f"courier-image-inventory-{version}.json",
        f"courier-third-party-source-{version}.tar.gz",
    )


def inventory_violations(document, inventory_name):
    """Return one (target, asset, problem, action) tuple per inventory violation."""
    require(isinstance(document, dict), inventory_name, "the inventory asset is not a JSON object", "regenerate it with hack/inventory-image-packages.py merge")
    violations = []
    if document.get("schema") != SCHEMA_SET:
        violations.append(
            ("release", inventory_name, f"inventory schema is {document.get('schema')!r}, not {SCHEMA_SET}", "regenerate it with hack/inventory-image-packages.py merge")
        )
    images = document.get("images")
    if not isinstance(images, list):
        violations.append(("release", inventory_name, "the inventory carries no images list", "regenerate it with hack/inventory-image-packages.py merge"))
        images = []
    by_target = {}
    for entry in images:
        if isinstance(entry, dict) and isinstance(entry.get("target"), str):
            by_target.setdefault(entry["target"], entry)
    for target in REQUIRED_TARGETS:
        entry = by_target.get(target)
        if entry is None:
            violations.append(
                (target, inventory_name, "the target is missing from the inventory", f"run extract for {target} and merge with --require manager,coordinator,coordinator-go,harness,harness-go")
            )
            continue
        digest = entry.get("digest")
        if not isinstance(digest, str) or not DIGEST_RE.match(digest):
            violations.append((target, inventory_name, f"the target carries no sha256 manifest digest (digest={digest!r})", "re-run extract with --manifest-digest from the registry RepoDigests of the published image"))
            continue
        if entry.get("digest_kind") != "manifest":
            violations.append((target, inventory_name, f"the digest kind is {entry.get('digest_kind')!r}, not \"manifest\"", "re-run extract with the registry manifest digest"))
        repo_digests = entry.get("repo_digests") or []
        served = any(isinstance(rd, str) and rd.rsplit("@", 1)[-1] == digest for rd in repo_digests)
        if not served:
            violations.append((target, inventory_name, f"the recorded digest {digest} is not among the repo digests the registry serves for the image", "re-run extract against the published image so the digest and the repo digests agree"))
    audit = document.get("audit")
    if not isinstance(audit, dict):
        audit = {}
    if audit.get("passed") is not True:
        failures = [failure for failure in audit.get("failures", []) if isinstance(failure, dict)]
        if failures:
            for failure in failures:
                violations.append(
                    (failure.get("target") or "release", inventory_name, failure.get("problem") or "the inventory audit failed", failure.get("action") or "fix the inventory inputs and re-run merge")
                )
        else:
            violations.append(("release", inventory_name, "the inventory audit did not pass", "re-run hack/inventory-image-packages.py merge and fix every audit failure"))
    return violations


def manifest_binding_violation(manifest_path, release):
    """The (target, asset, problem, action) tuple for a manifest not keyed to release, or None."""
    try:
        with open(manifest_path, encoding="utf-8") as handle:
            manifest = json.load(handle)
    except (OSError, UnicodeError, ValueError) as exc:
        return ("release", MANIFEST_RELATIVE_PATH, f"the third-party source manifest cannot be read: {exc}", "fix the manifest so the check can bind it to the release")
    declared = manifest.get("release") if isinstance(manifest, dict) else None
    if declared != release:
        return ("release", MANIFEST_RELATIVE_PATH, f"the third-party source manifest is keyed to release {declared!r}, not {release}", f"verify against the released revision's checkout, or curate the manifest for {release}")
    return None


def check_release_assets(asset_files, manifest_path, inventory_name, archive_name, release):
    """Return one (target, asset, problem, action) tuple per release-asset violation.

    asset_files maps asset name to whether the asset is present and non-empty.
    """
    violations = []
    if not asset_files.get(inventory_name):
        violations.append(
            ("release", inventory_name, f"the inventory asset {inventory_name} is missing or empty from the release", "run hack/publish-release-assets.py for this release tag")
        )
    if os.path.isfile(manifest_path):
        binding = manifest_binding_violation(manifest_path, release)
        if binding is not None:
            violations.append(binding)
        elif not asset_files.get(archive_name):
            violations.append(
                ("release", archive_name, "the third-party source manifest exists but the archive asset is missing or empty from the release", "run hack/package-third-party-source.py with the manifest and upload the archive to the release")
            )
    return violations


def load_inventory(path, inventory_name):
    try:
        with open(path, encoding="utf-8") as handle:
            document = json.load(handle)
    except (OSError, UnicodeError, ValueError) as exc:
        fail(inventory_name, f"cannot read the inventory asset: {exc}", "regenerate it with hack/inventory-image-packages.py merge and re-upload")
    return document


def download_inventory(release, repo, inventory_name, work, runner):
    command = ["gh", "release", "download", release, "--repo", repo, "--pattern", inventory_name, "--dir", work]
    result = runner(command)
    if result.returncode != 0:
        fail(inventory_name, f"gh release download failed: {result.stderr.strip() or result.stdout.strip()}", f"check that {inventory_name} is attached to release {release}")
    path = os.path.join(work, inventory_name)
    if not os.path.isfile(path):
        fail(inventory_name, "the downloaded asset is not in the download directory", "check the asset name and the release")
    return path


def release_asset_view(release, repo, runner):
    """Return (is_draft, asset name to size) for the live release via gh."""
    command = ["gh", "release", "view", release, "--repo", repo, "--json", "isDraft,assets"]
    result = runner(command)
    if result.returncode != 0:
        fail("release", f"gh release view failed: {result.stderr.strip() or result.stdout.strip()}", f"check that release {release} exists in {repo}")
    try:
        view = json.loads(result.stdout)
    except ValueError as exc:
        fail("release", f"cannot parse the gh release view output: {exc}", "re-run the check")
    sizes = {}
    for asset in view.get("assets", []):
        if isinstance(asset, dict) and asset.get("name"):
            sizes[asset["name"]] = asset.get("size") or 0
    return bool(view.get("isDraft")), sizes


def main(argv, runner=default_runner):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--release", required=True, help="release tag, for example v0.1.31")
    parser.add_argument("--repo", help="repository OWNER/NAME; read the live release through gh")
    parser.add_argument("--assets-dir", help="directory of files standing in for the release assets (offline check)")
    parser.add_argument("--repo-dir", help="repository checkout that carries config/third-party-source-manifest.json for the release being verified; for a historical release, the released revision's checkout (default: the checkout containing this script)")
    parser.add_argument("--inventory", help="inventory asset name (default: courier-image-inventory-<version>.json)")
    parser.add_argument("--archive", help="archive asset name (default: courier-third-party-source-<version>.tar.gz)")
    args = parser.parse_args(argv)
    try:
        return run(args, runner)
    except Failure as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


def run(args, runner):
    require_clean_argument("--release", args.release)
    require_clean_argument("--repo", args.repo)
    require_clean_argument("--assets-dir", args.assets_dir)
    require_clean_argument("--repo-dir", args.repo_dir)
    require_clean_argument("--inventory", args.inventory)
    require_clean_argument("--archive", args.archive)
    version = version_from_tag(args.release)
    default_inventory, default_archive = asset_names(version)
    inventory_name = args.inventory or default_inventory
    archive_name = args.archive or default_archive
    repo_dir = args.repo_dir or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    manifest_path = os.path.join(repo_dir, MANIFEST_RELATIVE_PATH)

    if bool(args.repo) == bool(args.assets_dir):
        fail("input", "pass exactly one of --repo or --assets-dir", "point the check at the live release or at a directory of release assets")

    asset_files = {}
    inventory_path = None
    work = None
    try:
        if args.repo:
            _, sizes = release_asset_view(args.release, args.repo, runner)
            asset_files = {name: size > 0 for name, size in sizes.items()}
            if asset_files.get(inventory_name):
                work = tempfile.mkdtemp(prefix="courier-release-assets-")
                inventory_path = download_inventory(args.release, args.repo, inventory_name, work, runner)
        else:
            assets_dir = args.assets_dir
            if not os.path.isdir(assets_dir):
                fail("input", f"assets directory {assets_dir} does not exist", "pass a directory that stands in for the release assets")
            for name in os.listdir(assets_dir):
                path = os.path.join(assets_dir, name)
                # A release asset is a regular file; a symlink standing in for one is not the asset.
                asset_files[name] = not os.path.islink(path) and os.path.isfile(path) and os.path.getsize(path) > 0
            candidate = os.path.join(assets_dir, inventory_name)
            if asset_files.get(inventory_name):
                inventory_path = candidate

        violations = check_release_assets(asset_files, manifest_path, inventory_name, archive_name, args.release)
        if inventory_path is not None:
            document = load_inventory(inventory_path, inventory_name)
            violations.extend(inventory_violations(document, inventory_name))

        for target, asset, problem, action in violations:
            print(f"error: target={target} asset={asset}: {problem}; {action}", file=sys.stderr)
        if violations:
            return 1
        if not os.path.isfile(manifest_path):
            print(f"release {args.release}: no third-party source manifest in {repo_dir}; the archive asset is not required while the redistribution contract records the exception")
        return 0
    finally:
        if work:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
