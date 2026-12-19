#!/usr/bin/env python3
"""Publish the redistribution release assets for one Courier release.

Usage:
  publish-release-assets.py --release TAG --repo OWNER/NAME
      --image TARGET=REPO [--image ...] [--snapshot TS] [--repo-dir DIR]
      [--released-dir DIR] [--work-dir DIR]

The release workflow runs this after the published images pass the
redistribution gate, and the backfill job runs it for historical releases
that are still being distributed. One run:

  1. requires the release to be published (not a draft);
  2. pulls each of the five images (manager, coordinator, coordinator-go,
     harness, harness-go) by its release tag, reads the manifest digest the
     registry serves for it from the image's repo digests, and extracts a
     per-image inventory document with hack/inventory-image-packages.py;
  3. merges the documents into the per-digest inventory
     courier-image-inventory-<version>.json, pinning the snapshot.debian.org
     mapping to the release creation day so re-runs are deterministic;
  4. when config/third-party-source-manifest.json exists in the released
     revision's checkout, requires the manifest's release key to name the
     requested release tag, then builds courier-third-party-source-<version>.tar.gz
     with hack/package-third-party-source.py; without a manifest the archive
     is not required, because the redistribution contract records the archive
     exceptions (docs/licensing.md);
  5. attaches both assets to the release, inventory first; an existing asset
     whose regenerated content differs is preserved and fails the run unless
     --replace-assets is given, so a moved historical tag cannot silently
     overwrite published evidence;
  6. runs hack/verify-release-assets.py against the live release and
     propagates its result.

Both assets are built, and every existing asset is reconciled against its
regenerated content, before the first attach, so neither a build failure nor
a preservation failure can leave a partial or mixed asset set on the release.

--repo-dir names the trusted checkout that carries the hack tools.
--released-dir names the released revision's checkout, which carries the
release-specific inputs: the declared build pins the inventory records as
provenance and the third-party source manifest. The two are the same
checkout for a normal release. The backfill job checks the published tag
out alongside the default branch, so a historical inventory never records
current pins as its provenance and a manifest keyed to another release
cannot be attached under this release's asset name.

Merge and the gate stay the enforcement points for completeness: merge fails
with the package, the component, and the required action when an image
target's inventory is incomplete. This tool's exit code is 0 when the assets
are published and verified, 1 on a failure it reports, and 2 on an argparse
usage error.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile

TAG_RE = re.compile(r"^v([0-9]+\.[0-9]+\.[0-9]+)$")
CREATED_AT_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})T")
MANIFEST_RELATIVE_PATH = os.path.join("config", "third-party-source-manifest.json")
REQUIRED_TARGETS = ("manager", "coordinator", "coordinator-go", "harness", "harness-go")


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


def run_command(runner, command, component, action):
    result = runner(command)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        fail(component, f"{command[0]} failed: {detail}", action)
    return result


def version_from_tag(tag):
    match = TAG_RE.match(tag or "")
    if not match:
        fail("release", f"tag {tag!r} is not a v-prefixed semver tag", "pass the release tag, for example v0.1.31")
    return match.group(1)


def require_manifest_release(manifest_path, release):
    """The archive manifest must be keyed to the release it is attached to."""
    try:
        with open(manifest_path, encoding="utf-8") as handle:
            manifest = json.load(handle)
    except (OSError, UnicodeError, ValueError) as exc:
        fail("manifest", f"cannot read {manifest_path}: {exc}", "fix the third-party source manifest and re-run")
    declared = manifest.get("release") if isinstance(manifest, dict) else None
    require(
        declared == release,
        "manifest",
        f"the manifest is keyed to release {declared!r}, not {release}",
        f"curate config/third-party-source-manifest.json for {release}",
    )


def asset_names(version):
    return (
        f"courier-image-inventory-{version}.json",
        f"courier-third-party-source-{version}.tar.gz",
    )


def snapshot_from_created_at(created_at):
    match = CREATED_AT_RE.match(created_at or "")
    if not match:
        fail("release", f"the release createdAt {created_at!r} is not an ISO timestamp", "pass --snapshot in snapshot.debian.org timestamp form")
    return f"{match.group(1)}{match.group(2)}{match.group(3)}T000000Z"


def select_repo_digest(repo, inspect_stdout):
    try:
        digests = json.loads(inspect_stdout)
    except ValueError as exc:
        fail(repo, f"cannot parse docker image inspect output: {exc}", "re-run the pull and inspect")
    require(isinstance(digests, list), repo, "docker image inspect did not return a list of repo digests", "re-run the pull and inspect")
    prefix = repo + "@"
    for entry in digests:
        if isinstance(entry, str) and entry.startswith(prefix):
            return entry[len(prefix):]
    fail(repo, "the image carries no repo digest for its repository", "pull the image by its registry reference so the registry records the digest")


def inventories_equal(path_a, path_b):
    documents = []
    for path in (path_a, path_b):
        try:
            with open(path, encoding="utf-8") as handle:
                document = json.load(handle)
        except (OSError, UnicodeError, ValueError):
            return False
        if not isinstance(document, dict):
            return False
        documents.append(document)
    for document in documents:
        document.pop("generated_at", None)
    return json.dumps(documents[0], sort_keys=True) == json.dumps(documents[1], sort_keys=True)


def files_equal(path_a, path_b):
    if not (os.path.isfile(path_a) and os.path.isfile(path_b)):
        return False
    with open(path_a, "rb") as first, open(path_b, "rb") as second:
        while True:
            chunk_a = first.read(1 << 16)
            chunk_b = second.read(1 << 16)
            if chunk_a != chunk_b:
                return False
            if not chunk_a:
                return True


def plan_asset(runner, release, repo, name, local_path, asset_sizes, compare, replace):
    """Decide the attach action for local_path without changing the release."""
    if name not in asset_sizes:
        return "uploaded"
    work = tempfile.mkdtemp(prefix="courier-release-asset-")
    try:
        run_command(
            runner,
            ["gh", "release", "download", release, "--repo", repo, "--pattern", name, "--dir", work],
            name,
            f"check that {name} can be downloaded from release {release}",
        )
        downloaded = os.path.join(work, name)
        if compare(local_path, downloaded):
            return "unchanged"
        require(
            replace,
            name,
            f"the release already carries {name} and the regenerated content differs; a historical release tag may have moved since publication",
            "re-run with --replace-assets to correct the asset explicitly after confirming the correction is intended",
        )
        return "replaced"
    finally:
        shutil.rmtree(work, ignore_errors=True)


def apply_asset(runner, release, repo, name, local_path, action):
    """Carry out the action plan_asset decided; never re-decides it."""
    if action == "uploaded":
        run_command(
            runner,
            ["gh", "release", "upload", release, local_path, "--repo", repo],
            name,
            f"check the repository token can upload assets to release {release}",
        )
    elif action == "replaced":
        run_command(
            runner,
            ["gh", "release", "upload", release, local_path, "--repo", repo, "--clobber"],
            name,
            f"check the repository token can replace assets on release {release}",
        )


def parse_images(pairs):
    images = {}
    for pair in pairs:
        target, separator, repo = pair.partition("=")
        require(separator and target and repo, "input", f"--image {pair!r} is not TARGET=REPO", "pass one --image manager=ghcr.io/misospace/courier pair per target")
        require(target not in images, "input", f"duplicate --image for target {target}", "pass one image per target")
        require(target in REQUIRED_TARGETS, "input", f"unknown image target {target}", f"pass one of {', '.join(REQUIRED_TARGETS)}")
        images[target] = repo
    for target in REQUIRED_TARGETS:
        require(target in images, "input", f"no --image given for target {target}", f"pass --image {target}=REPO for every target")
    return images


def build_inventory(runner, repo_dir, released_dir, images, version, snapshot, work):
    inv_script = os.path.join(repo_dir, "hack", "inventory-image-packages.py")
    inventory_name, _ = asset_names(version)
    documents_dir = os.path.join(work, "documents")
    os.makedirs(documents_dir, exist_ok=True)
    for target in REQUIRED_TARGETS:
        repo = images[target]
        ref = f"{repo}:{version}"
        run_command(runner, ["docker", "pull", ref], ref, "check the image exists at the release tag and the registry credentials allow the pull")
        inspect = run_command(
            runner,
            ["docker", "image", "inspect", "--format", "{{json .RepoDigests}}", ref],
            ref,
            "re-run the pull so the image carries its registry repo digests",
        )
        digest = select_repo_digest(repo, inspect.stdout)
        document = os.path.join(documents_dir, f"inventory-{target}.json")
        run_command(
            runner,
            [sys.executable, inv_script, "extract", "--target", target, "--ref", ref, "--manifest-digest", digest, "--out", document],
            target,
            "fix the reported extraction problem and re-run",
        )
    out = os.path.join(work, inventory_name)
    run_command(
        runner,
        [
            sys.executable, inv_script, "merge",
            "--in", documents_dir,
            "--require", ",".join(REQUIRED_TARGETS),
            "--snapshot", snapshot,
            "--repo", released_dir,
            "--out", out,
        ],
        "inventory",
        "fix the reported inventory audit failure and re-run",
    )
    return out


def main(argv, runner=default_runner):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--release", required=True, help="release tag, for example v0.1.31")
    parser.add_argument("--repo", required=True, help="repository OWNER/NAME")
    parser.add_argument("--image", action="append", default=[], metavar="TARGET=REPO", help=f"image repository per target (repeatable, one for each of {', '.join(REQUIRED_TARGETS)})")
    parser.add_argument("--snapshot", help="snapshot.debian.org timestamp (default: the release creation day)")
    parser.add_argument("--repo-dir", help="repository checkout with the hack tools (default: the checkout containing this script)")
    parser.add_argument("--released-dir", help="checkout of the released revision that carries the release-specific inputs: the declared build pins for the inventory provenance and config/third-party-source-manifest.json (default: --repo-dir)")
    parser.add_argument("--work-dir", help="working directory for the generated assets (default: a temporary directory)")
    parser.add_argument("--replace-assets", action="store_true", help="replace an existing release asset whose regenerated content differs; without it a differing asset is preserved and the run fails")
    args = parser.parse_args(argv)

    try:
        require_clean_argument("--release", args.release)
        require_clean_argument("--repo", args.repo)
        for pair in args.image:
            require_clean_argument("--image", pair)
        require_clean_argument("--snapshot", args.snapshot)
        require_clean_argument("--repo-dir", args.repo_dir)
        require_clean_argument("--released-dir", args.released_dir)
        require_clean_argument("--work-dir", args.work_dir)
        version = version_from_tag(args.release)
        inventory_name, archive_name = asset_names(version)
        images = parse_images(args.image)
        repo_dir = args.repo_dir or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        released_dir = args.released_dir or repo_dir
        require(os.path.isdir(released_dir), "input", f"the released revision directory {released_dir!r} does not exist", "check out the release tag, or pass --released-dir pointing at the released revision")
        manifest_path = os.path.join(released_dir, MANIFEST_RELATIVE_PATH)
        if os.path.isfile(manifest_path):
            require_manifest_release(manifest_path, args.release)

        view = run_command(
            runner,
            ["gh", "release", "view", args.release, "--repo", args.repo, "--json", "isDraft,createdAt,assets"],
            "release",
            f"check that release {args.release} exists in {args.repo}",
        )
        try:
            release = json.loads(view.stdout)
        except ValueError as exc:
            fail("release", f"cannot parse the gh release view output: {exc}", "re-run the publish")
        if release.get("isDraft"):
            fail("release", f"release {args.release} is a draft", "publish the release before attaching its redistribution assets")
        asset_sizes = {}
        for asset in release.get("assets", []):
            if isinstance(asset, dict) and asset.get("name"):
                asset_sizes[asset["name"]] = asset.get("size") or 0
        snapshot = args.snapshot or snapshot_from_created_at(release.get("createdAt"))

        work = args.work_dir or tempfile.mkdtemp(prefix="courier-release-assets-")
        created_work = args.work_dir is None
        try:
            inventory_path = build_inventory(runner, repo_dir, released_dir, images, version, snapshot, work)
            archive_path = None
            if os.path.isfile(manifest_path):
                archive_path = os.path.join(work, archive_name)
                assembler = os.path.join(repo_dir, "hack", "package-third-party-source.py")
                run_command(
                    runner,
                    [sys.executable, assembler, manifest_path, archive_path],
                    archive_name,
                    "fix the reported manifest or download problem and re-run",
                )
            inventory_action = plan_asset(runner, args.release, args.repo, inventory_name, inventory_path, asset_sizes, inventories_equal, args.replace_assets)
            archive_action = None
            if archive_path is not None:
                archive_action = plan_asset(runner, args.release, args.repo, archive_name, archive_path, asset_sizes, files_equal, args.replace_assets)
            apply_asset(runner, args.release, args.repo, inventory_name, inventory_path, inventory_action)
            print(f"{inventory_name}: {inventory_action}")

            if archive_path is not None:
                apply_asset(runner, args.release, args.repo, archive_name, archive_path, archive_action)
                print(f"{archive_name}: {archive_action}")
            else:
                print(f"{archive_name}: skipped, no third-party source manifest in {released_dir} while the redistribution contract records the archive exception")

            verify = runner(
                [
                    sys.executable,
                    os.path.join(repo_dir, "hack", "verify-release-assets.py"),
                    "--release", args.release,
                    "--repo", args.repo,
                    "--repo-dir", released_dir,
                ]
            )
            if verify.stdout:
                sys.stdout.write(verify.stdout)
            if verify.returncode != 0:
                sys.stderr.write(verify.stderr)
                fail("release", f"the release asset verification failed with exit code {verify.returncode}", "fix the reported asset problem and re-run")
            return 0
        finally:
            if created_work:
                shutil.rmtree(work, ignore_errors=True)
    except Failure as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
