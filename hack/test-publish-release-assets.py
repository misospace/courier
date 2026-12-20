#!/usr/bin/env python3
"""Hermetic tests for hack/publish-release-assets.py.

No docker, no gh, no network: the orchestration runs against an injected
runner that records every command and answers from fixtures, so the publish
sequence, the digest selection, the asset sync decisions, the archive
conditional, and the failure propagation are all covered offline. The pure
helpers run directly against fixtures.
"""

import contextlib
import importlib.util
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SCRIPT = REPO / "hack" / "publish-release-assets.py"

spec = importlib.util.spec_from_file_location("publish_release_assets", SCRIPT)
pub = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pub)

TARGETS = pub.REQUIRED_TARGETS
IMAGES = {
    "manager": "ghcr.io/misospace/courier",
    "coordinator": "ghcr.io/misospace/courier-opencode",
    "coordinator-go": "ghcr.io/misospace/courier-go",
    "harness": "ghcr.io/misospace/courier-harness",
    "harness-go": "ghcr.io/misospace/courier-harness-go",
}


def digest_for(target):
    import hashlib

    return "sha256:" + hashlib.sha256(target.encode()).hexdigest()


class CommandResult:
    def __init__(self, returncode=0, stdout="", stderr=""):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class FakeRunner:
    """Records commands; answers docker/gh/python tool calls from fixtures."""

    def __init__(self, release=None, existing_assets=None, merge_rc=0, merge_stderr="", verify_rc=0, verify_stderr="", repo_digests=None, inspect_outputs=None, assembler_rc=0, assembler_stderr=""):
        self.commands = []
        self.uploads = []
        self.release = release or {
            "isDraft": False,
            "createdAt": "2026-12-15T05:56:44Z",
            "assets": existing_assets or [],
        }
        self.existing_assets = existing_assets or {}
        self.merge_rc = merge_rc
        self.merge_stderr = merge_stderr
        self.verify_rc = verify_rc
        self.verify_stderr = verify_stderr
        self.repo_digests = repo_digests or {}
        self.inspect_outputs = inspect_outputs or {}
        self.assembler_rc = assembler_rc
        self.assembler_stderr = assembler_stderr

    def __call__(self, command):
        self.commands.append(list(command))
        if command[:3] == ["gh", "release", "view"]:
            return CommandResult(stdout=json.dumps(self.release))
        if command[:3] == ["gh", "release", "upload"]:
            path = command[4]
            self.uploads.append({"name": os.path.basename(path), "clobber": "--clobber" in command, "path": path})
            return CommandResult()
        if command[:3] == ["gh", "release", "download"]:
            name = command[command.index("--pattern") + 1]
            dest = os.path.join(command[command.index("--dir") + 1], name)
            payload = self.existing_assets.get(name)
            if payload is None:
                return CommandResult(returncode=1, stderr="asset not found")
            with open(dest, "wb") as handle:
                handle.write(payload if isinstance(payload, bytes) else payload.encode())
            return CommandResult()
        if command[:2] == ["docker", "pull"]:
            return CommandResult()
        if command[:2] == ["docker", "image"]:
            ref = command[-1]
            repo = ref.rsplit(":", 1)[0]
            if repo in self.inspect_outputs:
                return CommandResult(stdout=self.inspect_outputs[repo])
            digest = self.repo_digests.get(repo, digest_for(repo.rsplit("-", 1)[-1]))
            return CommandResult(stdout=json.dumps([f"{repo}@{digest}", "other.registry/x@sha256:" + "e" * 64]))
        if os.path.basename(command[0]).startswith("python"):
            script = os.path.basename(command[1])
            if script == "inventory-image-packages.py" and "extract" in command:
                target = command[command.index("--target") + 1]
                ref = command[command.index("--ref") + 1]
                digest = command[command.index("--manifest-digest") + 1]
                out = command[command.index("--out") + 1]
                document = {
                    "schema": "courier-image-inventory/v1",
                    "target": target,
                    "image": {"ref": ref, "manifest_digest": digest, "config_digest": "sha256:" + "0" * 64, "repo_digests": [f"{ref.rsplit(':', 1)[0]}@{digest}"], "architecture": "amd64"},
                    "debian": {"present": True, "suite": "bookworm", "packages": []},
                    "npm": {"present": False, "packages": []},
                    "binaries": [],
                    "notices": [],
                    "copy_errors": [],
                }
                with open(out, "w", encoding="utf-8") as handle:
                    json.dump(document, handle)
                return CommandResult()
            if script == "inventory-image-packages.py" and "merge" in command:
                out = command[command.index("--out") + 1]
                if self.merge_rc != 0:
                    return CommandResult(returncode=self.merge_rc, stderr=self.merge_stderr)
                with open(out, "w", encoding="utf-8") as handle:
                    json.dump({"schema": "courier-image-inventory-set/v1", "generated_at": "2026-12-15T06:00:00Z", "images": [], "audit": {"passed": True}}, handle)
                return CommandResult()
            if script == "package-third-party-source.py":
                if self.assembler_rc != 0:
                    return CommandResult(returncode=self.assembler_rc, stderr=self.assembler_stderr)
                out = command[-1]
                with open(out, "wb") as handle:
                    handle.write(b"fixture-archive")
                return CommandResult()
            if script == "verify-release-assets.py":
                return CommandResult(returncode=self.verify_rc, stderr=self.verify_stderr, stdout="verify ok\n" if self.verify_rc == 0 else "")
        return CommandResult(returncode=127, stderr=f"fake runner cannot handle {command}")

    def script_calls(self, script_name):
        return [command for command in self.commands if len(command) > 1 and os.path.basename(command[1]) == script_name]


class HelperTests(unittest.TestCase):
    def test_version_from_tag(self):
        self.assertEqual(pub.version_from_tag("v0.1.31"), "0.1.31")
        with self.assertRaises(pub.Failure):
            pub.version_from_tag("0.1.31")

    def test_snapshot_from_created_at_pins_the_release_day(self):
        self.assertEqual(pub.snapshot_from_created_at("2026-12-15T05:56:44Z"), "20261215T000000Z")
        with self.assertRaises(pub.Failure):
            pub.snapshot_from_created_at("yesterday")
        with self.assertRaises(pub.Failure):
            pub.snapshot_from_created_at(None)

    def test_select_repo_digest_picks_the_matching_repository(self):
        stdout = json.dumps(["ghcr.io/misospace/courier-harness@sha256:" + "a" * 64, "ghcr.io/misospace/courier@sha256:" + "b" * 64])
        self.assertEqual(pub.select_repo_digest("ghcr.io/misospace/courier", stdout), "sha256:" + "b" * 64)

    def test_select_repo_digest_without_match_fails(self):
        stdout = json.dumps(["ghcr.io/other@sha256:" + "a" * 64])
        with self.assertRaises(pub.Failure):
            pub.select_repo_digest("ghcr.io/misospace/courier", stdout)

    def test_select_repo_digest_without_json_fails(self):
        with self.assertRaises(pub.Failure):
            pub.select_repo_digest("ghcr.io/misospace/courier", "not json")

    def test_parse_images_requires_all_five_targets(self):
        pairs = [f"{target}={repo}" for target, repo in IMAGES.items()]
        self.assertEqual(pub.parse_images(pairs), IMAGES)
        with self.assertRaises(pub.Failure):
            pub.parse_images(pairs[:-1])
        with self.assertRaises(pub.Failure):
            pub.parse_images(pairs + ["manager=extra"])
        with self.assertRaises(pub.Failure):
            pub.parse_images(pairs + ["unknown=ghcr.io/x"])
        with self.assertRaises(pub.Failure):
            pub.parse_images(["manager"])

    def test_inventories_equal_ignores_generated_at(self):
        with tempfile.TemporaryDirectory() as work:
            first = os.path.join(work, "a.json")
            second = os.path.join(work, "b.json")
            with open(first, "w") as handle:
                json.dump({"generated_at": "2026-12-15T06:00:00Z", "images": [1]}, handle)
            with open(second, "w") as handle:
                json.dump({"generated_at": "2027-01-01T00:00:00Z", "images": [1]}, handle)
            self.assertTrue(pub.inventories_equal(first, second))
            with open(second, "w") as handle:
                json.dump({"generated_at": "2027-01-01T00:00:00Z", "images": [2]}, handle)
            self.assertFalse(pub.inventories_equal(first, second))

    def test_inventories_equal_unparseable_is_false(self):
        with tempfile.TemporaryDirectory() as work:
            first = os.path.join(work, "a.json")
            second = os.path.join(work, "b.json")
            with open(first, "w") as handle:
                handle.write("{broken")
            with open(second, "w") as handle:
                handle.write("{}")
            self.assertFalse(pub.inventories_equal(first, second))

    def test_files_equal(self):
        with tempfile.TemporaryDirectory() as work:
            first = os.path.join(work, "a")
            second = os.path.join(work, "b")
            with open(first, "wb") as handle:
                handle.write(b"x")
            with open(second, "wb") as handle:
                handle.write(b"x")
            self.assertTrue(pub.files_equal(first, second))
            with open(second, "wb") as handle:
                handle.write(b"y")
            self.assertFalse(pub.files_equal(first, second))
            self.assertFalse(pub.files_equal(first, os.path.join(work, "missing")))


class PublishFlowTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.repo_dir = os.path.join(self.work.name, "repo")
        os.makedirs(self.repo_dir)
        self.pairs = [f"{target}={repo}" for target, repo in IMAGES.items()]

    def run_publish(self, runner, release="v0.1.31", extra=()):
        argv = ["--release", release, "--repo", "misospace/courier", "--repo-dir", self.repo_dir, "--work-dir", os.path.join(self.work.name, "work"), *extra]
        for pair in self.pairs:
            argv += ["--image", pair]
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return pub.main(argv, runner=runner)

    def make_released_dir(self):
        released = os.path.join(self.work.name, "released")
        os.makedirs(released, exist_ok=True)
        return released

    def write_manifest(self, directory, release):
        manifest = os.path.join(directory, "config", "third-party-source-manifest.json")
        os.makedirs(os.path.dirname(manifest), exist_ok=True)
        with open(manifest, "w", encoding="utf-8") as handle:
            json.dump({"schema": "courier-third-party-source-manifest/v1", "release": release, "components": []}, handle)
        return manifest

    def test_happy_path_uploads_inventory_and_verifies(self):
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner), 0)
        pulls = [command for command in runner.commands if command[:2] == ["docker", "pull"]]
        self.assertEqual(len(pulls), 5)
        extracts = runner.script_calls("inventory-image-packages.py")
        self.assertEqual(sum(1 for command in extracts if "extract" in command), 5)
        self.assertEqual(sum(1 for command in extracts if "merge" in command), 1)
        merge = next(command for command in extracts if "merge" in command)
        self.assertIn("20261215T000000Z", merge)
        self.assertIn(",".join(TARGETS), merge)
        self.assertEqual([upload["name"] for upload in runner.uploads], ["courier-image-inventory-0.1.31.json"])
        self.assertFalse(runner.uploads[0]["clobber"])
        self.assertEqual(len(runner.script_calls("verify-release-assets.py")), 1)

    def test_draft_release_receives_its_assets(self):
        runner = FakeRunner(release={"isDraft": True, "createdAt": "2026-12-15T05:56:44Z", "assets": []})
        self.assertEqual(self.run_publish(runner), 0)
        self.assertEqual([upload["name"] for upload in runner.uploads], ["courier-image-inventory-0.1.31.json"])
        self.assertEqual(len(runner.script_calls("verify-release-assets.py")), 1)

    def test_existing_identical_inventory_is_left_unchanged(self):
        local_document = {"schema": "courier-image-inventory-set/v1", "generated_at": "2026-12-15T06:00:00Z", "images": [], "audit": {"passed": True}}
        existing = dict(local_document)
        existing["generated_at"] = "2026-12-14T06:00:00Z"
        runner = FakeRunner(
            release={"isDraft": False, "createdAt": "2026-12-15T05:56:44Z", "assets": [{"name": "courier-image-inventory-0.1.31.json", "size": 10}]},
            existing_assets={"courier-image-inventory-0.1.31.json": json.dumps(existing)},
        )
        self.assertEqual(self.run_publish(runner), 0)
        self.assertEqual(runner.uploads, [])

    def test_existing_different_inventory_is_preserved_unless_replace_assets(self):
        different = {"schema": "courier-image-inventory-set/v1", "generated_at": "2026-12-14T06:00:00Z", "images": [{"target": "stale"}], "audit": {"passed": True}}
        runner = FakeRunner(
            release={"isDraft": False, "createdAt": "2026-12-15T05:56:44Z", "assets": [{"name": "courier-image-inventory-0.1.31.json", "size": 10}]},
            existing_assets={"courier-image-inventory-0.1.31.json": json.dumps(different)},
        )
        self.assertEqual(self.run_publish(runner), 1)
        self.assertEqual(runner.uploads, [])
        self.assertEqual(runner.script_calls("verify-release-assets.py"), [])

    def test_replace_assets_replaces_a_different_inventory(self):
        different = {"schema": "courier-image-inventory-set/v1", "generated_at": "2026-12-14T06:00:00Z", "images": [{"target": "stale"}], "audit": {"passed": True}}
        runner = FakeRunner(
            release={"isDraft": False, "createdAt": "2026-12-15T05:56:44Z", "assets": [{"name": "courier-image-inventory-0.1.31.json", "size": 10}]},
            existing_assets={"courier-image-inventory-0.1.31.json": json.dumps(different)},
        )
        self.assertEqual(self.run_publish(runner, extra=["--replace-assets"]), 0)
        self.assertEqual(len(runner.uploads), 1)
        self.assertTrue(runner.uploads[0]["clobber"])

    def test_existing_different_archive_is_preserved_unless_replace_assets(self):
        self.write_manifest(self.repo_dir, "v0.1.31")
        runner = FakeRunner(
            release={"isDraft": False, "createdAt": "2026-12-15T05:56:44Z", "assets": [{"name": "courier-third-party-source-0.1.31.tar.gz", "size": 7}]},
            existing_assets={"courier-third-party-source-0.1.31.tar.gz": b"older-archive"},
        )
        self.assertEqual(self.run_publish(runner), 1)
        self.assertEqual(runner.uploads, [])
        downloads = [command for command in runner.commands if command[:3] == ["gh", "release", "download"]]
        self.assertEqual(len(downloads), 1)
        self.assertEqual(runner.script_calls("verify-release-assets.py"), [])

    def test_two_differing_assets_are_refused_before_any_upload(self):
        self.write_manifest(self.repo_dir, "v0.1.31")
        different = {"schema": "courier-image-inventory-set/v1", "generated_at": "2026-12-14T06:00:00Z", "images": [{"target": "stale"}], "audit": {"passed": True}}
        runner = FakeRunner(
            release={"isDraft": False, "createdAt": "2026-12-15T05:56:44Z", "assets": [{"name": "courier-image-inventory-0.1.31.json", "size": 10}, {"name": "courier-third-party-source-0.1.31.tar.gz", "size": 7}]},
            existing_assets={"courier-image-inventory-0.1.31.json": json.dumps(different), "courier-third-party-source-0.1.31.tar.gz": b"older-archive"},
        )
        self.assertEqual(self.run_publish(runner), 1)
        self.assertEqual(runner.uploads, [])
        downloads = [command for command in runner.commands if command[:3] == ["gh", "release", "download"]]
        self.assertEqual(len(downloads), 1)
        self.assertEqual(runner.script_calls("verify-release-assets.py"), [])

    def test_replace_assets_replaces_a_different_archive(self):
        self.write_manifest(self.repo_dir, "v0.1.31")
        runner = FakeRunner(
            release={"isDraft": False, "createdAt": "2026-12-15T05:56:44Z", "assets": [{"name": "courier-third-party-source-0.1.31.tar.gz", "size": 7}]},
            existing_assets={"courier-third-party-source-0.1.31.tar.gz": b"older-archive"},
        )
        self.assertEqual(self.run_publish(runner, extra=["--replace-assets"]), 0)
        archive_upload = next(upload for upload in runner.uploads if upload["name"] == "courier-third-party-source-0.1.31.tar.gz")
        self.assertTrue(archive_upload["clobber"])

    def test_manifest_builds_and_uploads_archive(self):
        manifest = os.path.join(self.repo_dir, "config", "third-party-source-manifest.json")
        os.makedirs(os.path.dirname(manifest))
        with open(manifest, "w", encoding="utf-8") as handle:
            json.dump({"schema": "courier-third-party-source-manifest/v1", "release": "v0.1.31", "components": []}, handle)
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner), 0)
        self.assertEqual(len(runner.script_calls("package-third-party-source.py")), 1)
        names = [upload["name"] for upload in runner.uploads]
        self.assertEqual(names, ["courier-image-inventory-0.1.31.json", "courier-third-party-source-0.1.31.tar.gz"])

    def test_missing_manifest_skips_archive(self):
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner), 0)
        self.assertEqual(runner.script_calls("package-third-party-source.py"), [])

    def test_archive_build_failure_uploads_nothing(self):
        self.write_manifest(self.repo_dir, "v0.1.31")
        runner = FakeRunner(assembler_rc=1, assembler_stderr="error: pinned download failed")
        self.assertEqual(self.run_publish(runner), 1)
        self.assertEqual(len(runner.script_calls("package-third-party-source.py")), 1)
        self.assertEqual(runner.uploads, [])
        self.assertEqual(runner.script_calls("verify-release-assets.py"), [])

    def test_merge_reads_the_pins_from_the_released_revision(self):
        released = self.make_released_dir()
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner, extra=["--released-dir", released]), 0)
        extracts = runner.script_calls("inventory-image-packages.py")
        merge = next(command for command in extracts if "merge" in command)
        self.assertEqual(merge[merge.index("--repo") + 1], released)
        for command in extracts:
            self.assertEqual(os.path.dirname(os.path.dirname(command[1])), self.repo_dir)

    def test_merge_reads_the_pins_from_the_repo_dir_when_no_released_dir_is_given(self):
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner), 0)
        merge = next(command for command in runner.script_calls("inventory-image-packages.py") if "merge" in command)
        self.assertEqual(merge[merge.index("--repo") + 1], self.repo_dir)

    def test_manifest_comes_from_the_released_revision(self):
        released = self.make_released_dir()
        manifest = self.write_manifest(released, "v0.1.31")
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner, extra=["--released-dir", released]), 0)
        assembler_call = runner.script_calls("package-third-party-source.py")[0]
        self.assertEqual(assembler_call[2], manifest)
        self.assertIn("courier-third-party-source-0.1.31.tar.gz", [upload["name"] for upload in runner.uploads])

    def test_manifest_in_the_tools_checkout_does_not_attach_to_a_historical_release(self):
        self.write_manifest(self.repo_dir, "v0.1.31")
        released = self.make_released_dir()
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner, extra=["--released-dir", released]), 0)
        self.assertEqual(runner.script_calls("package-third-party-source.py"), [])
        self.assertEqual([upload["name"] for upload in runner.uploads], ["courier-image-inventory-0.1.31.json"])

    def test_manifest_keyed_to_another_release_is_refused_before_any_command(self):
        self.write_manifest(self.repo_dir, "v0.2.0")
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner), 1)
        self.assertEqual(runner.commands, [])
        self.assertEqual(runner.uploads, [])

    def test_manifest_without_a_release_key_is_refused_before_any_command(self):
        manifest = os.path.join(self.repo_dir, "config", "third-party-source-manifest.json")
        os.makedirs(os.path.dirname(manifest))
        with open(manifest, "w", encoding="utf-8") as handle:
            json.dump({"schema": "courier-third-party-source-manifest/v1", "components": []}, handle)
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner), 1)
        self.assertEqual(runner.commands, [])

    def test_unparseable_manifest_is_refused_before_any_command(self):
        manifest = os.path.join(self.repo_dir, "config", "third-party-source-manifest.json")
        os.makedirs(os.path.dirname(manifest))
        with open(manifest, "w", encoding="utf-8") as handle:
            handle.write("{not json")
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner), 1)
        self.assertEqual(runner.commands, [])

    def test_verifier_receives_the_released_revision_dir(self):
        released = self.make_released_dir()
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner, extra=["--released-dir", released]), 0)
        verify = runner.script_calls("verify-release-assets.py")[0]
        self.assertEqual(verify[verify.index("--repo-dir") + 1], released)

    def test_missing_released_dir_is_refused_before_any_command(self):
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner, extra=["--released-dir", os.path.join(self.work.name, "nope")]), 1)
        self.assertEqual(runner.commands, [])

    def test_merge_failure_propagates(self):
        runner = FakeRunner(merge_rc=1, merge_stderr="error: inventory: Debian package bash has no exact source version; map it")
        self.assertEqual(self.run_publish(runner), 1)
        self.assertEqual(runner.uploads, [])
        self.assertEqual(runner.script_calls("verify-release-assets.py"), [])

    def test_verify_failure_propagates(self):
        runner = FakeRunner(verify_rc=1, verify_stderr="error: target=coordinator asset=courier-image-inventory-0.1.31.json: the target is missing from the inventory; re-run")
        self.assertEqual(self.run_publish(runner), 1)

    def test_missing_image_argument_fails_before_any_command(self):
        runner = FakeRunner()
        argv = ["--release", "v0.1.31", "--repo", "misospace/courier", "--repo-dir", self.repo_dir, "--image", "manager=ghcr.io/misospace/courier"]
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(pub.main(argv, runner=runner), 1)
        self.assertEqual(runner.commands, [])

    def test_historical_tag_produces_version_keyed_assets(self):
        runner = FakeRunner(release={"isDraft": False, "createdAt": "2026-03-02T10:00:00Z", "assets": []})
        self.assertEqual(self.run_publish(runner, release="v0.1.5"), 0)
        names = [upload["name"] for upload in runner.uploads]
        self.assertEqual(names, ["courier-image-inventory-0.1.5.json"])
        merge = next(command for command in runner.script_calls("inventory-image-packages.py") if "merge" in command)
        self.assertIn("20260302T000000Z", merge)

    def test_explicit_snapshot_overrides_release_day(self):
        runner = FakeRunner()
        self.assertEqual(self.run_publish(runner, extra=["--snapshot", "20260101T000000Z"]), 0)
        merge = next(command for command in runner.script_calls("inventory-image-packages.py") if "merge" in command)
        self.assertIn("20260101T000000Z", merge)

    def test_repo_digest_mismatch_stops_the_run(self):
        runner = FakeRunner(
            inspect_outputs={
                IMAGES["manager"]: json.dumps(["ghcr.io/other@sha256:" + "d" * 64]),
            }
        )
        self.assertEqual(self.run_publish(runner), 1)
        self.assertEqual(runner.uploads, [])

    def test_null_byte_arguments_are_rejected_before_any_command(self):
        runner = FakeRunner()
        pairs = []
        for pair in self.pairs:
            pairs += ["--image", pair]
        cases = [
            ["--release", "v0.1.31\x00x", "--repo", "misospace/courier", *pairs],
            ["--release", "v0.1.31", "--repo", "misospace/courier\x00x", *pairs],
            ["--release", "v0.1.31", "--repo", "misospace/courier", "--image", "manager=ghcr.io/misospace/cou\x00rier", *pairs],
            ["--release", "v0.1.31", "--repo", "misospace/courier", "--snapshot", "20260101T00\x0000Z", *pairs],
            ["--release", "v0.1.31", "--repo", "misospace/courier", "--repo-dir", self.repo_dir + "\x00x", *pairs],
            ["--release", "v0.1.31", "--repo", "misospace/courier", "--released-dir", self.repo_dir + "\x00x", *pairs],
            ["--release", "v0.1.31", "--repo", "misospace/courier", "--work-dir", os.path.join(self.work.name, "work") + "\x00x", *pairs],
        ]
        for argv in cases:
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = pub.main(argv, runner=runner)
            self.assertEqual(code, 1, argv)
            self.assertIn("null byte", err.getvalue())
            self.assertEqual(runner.commands, [])


class FakeRunnerInterpreterTests(unittest.TestCase):
    def test_version_suffixed_interpreters_are_answered(self):
        with tempfile.TemporaryDirectory() as work:
            for interpreter in ["python", "python3", "python3.12", "/usr/bin/python3.12"]:
                out = os.path.join(work, "merged.json")
                result = FakeRunner()([interpreter, "hack/inventory-image-packages.py", "merge", "--out", out])
                self.assertEqual(result.returncode, 0, interpreter)
                self.assertTrue(os.path.exists(out), interpreter)

    def test_non_interpreter_is_not_answered_as_python(self):
        with tempfile.TemporaryDirectory() as work:
            out = os.path.join(work, "merged.json")
            result = FakeRunner()(["my-python3-wrapper", "hack/inventory-image-packages.py", "merge", "--out", out])
            self.assertEqual(result.returncode, 127)


if __name__ == "__main__":
    unittest.main()
