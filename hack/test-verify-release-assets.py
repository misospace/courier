#!/usr/bin/env python3
"""Hermetic tests for hack/verify-release-assets.py.

No docker, no gh, no network: the offline --assets-dir mode stands in for the
live release, the pure checks run against fixture inventory documents, and
the CLI behavior is checked through subprocess runs. A cross-check pins the
asset names and tag parsing of hack/publish-release-assets.py to this tool's,
and pins the shared target list to the redistribution contract and the
release workflow's gate list, so the publisher and the verifier cannot drift
apart.
"""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SCRIPT = REPO / "hack" / "verify-release-assets.py"
PUBLISH_SCRIPT = REPO / "hack" / "publish-release-assets.py"


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ver = load_module("verify_release_assets", SCRIPT)
pub = load_module("publish_release_assets", PUBLISH_SCRIPT)

TARGETS = ("manager", "coordinator", "coordinator-go", "harness", "harness-go")


def digest_for(target):
    return "sha256:" + hashlib.sha256(target.encode()).hexdigest()


def image_entry(target, repo="ghcr.io/misospace/courier"):
    digest = digest_for(target)
    return {
        "target": target,
        "ref": f"{repo}:{digest[-8:]}",
        "digest": digest,
        "digest_kind": "manifest",
        "config_digest": "sha256:" + "0" * 64,
        "repo_digests": [f"{repo}@{digest}"],
        "architecture": "amd64",
    }


def make_inventory(targets=TARGETS, audit_passed=True, schema=ver.SCHEMA_SET, mutate=None):
    document = {
        "schema": schema,
        "generated_at": "2026-12-15T00:00:00Z",
        "snapshot": {"timestamp": "20261215T000000Z"},
        "images": [image_entry(target) for target in targets],
        "packages": {"debian": [], "npm": [], "binaries": []},
        "notices": [],
        "audit": {
            "passed": audit_passed,
            "failures": [] if audit_passed else [{"target": "manager", "problem": "notice missing", "action": "add the file"}],
            "warnings": [],
        },
    }
    if mutate is not None:
        mutate(document)
    return document


def write_json(path, document):
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(document, handle)


class CommandResult:
    def __init__(self, returncode=0, stdout="", stderr=""):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class FakeRunner:
    """Answers gh release view and download from fixtures."""

    def __init__(self, is_draft, assets, downloads=None):
        self.commands = []
        self.release = {"isDraft": is_draft, "assets": assets}
        self.downloads = downloads or {}

    def __call__(self, command):
        self.commands.append(list(command))
        if command[:3] == ["gh", "release", "view"]:
            return CommandResult(stdout=json.dumps(self.release))
        if command[:3] == ["gh", "release", "download"]:
            name = command[command.index("--pattern") + 1]
            payload = self.downloads.get(name)
            if payload is None:
                return CommandResult(returncode=1, stderr="asset not found")
            dest = os.path.join(command[command.index("--dir") + 1], name)
            write_json(dest, payload)
            return CommandResult()
        return CommandResult(returncode=127, stderr=f"fake runner cannot handle {command}")


def run_cli(*args):
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        capture_output=True,
        text=True,
    )


class HelperTests(unittest.TestCase):
    def test_version_from_tag_accepts_v_semver(self):
        self.assertEqual(ver.version_from_tag("v0.1.31"), "0.1.31")
        self.assertEqual(ver.version_from_tag("v10.20.30"), "10.20.30")

    def test_version_from_tag_rejects_other_shapes(self):
        for tag in ("0.1.31", "v0.1", "v0.1.31-rc1", "release/v0.1.31", "", None):
            with self.assertRaises(ver.Failure):
                ver.version_from_tag(tag)

    def test_asset_names_are_version_keyed(self):
        self.assertEqual(
            ver.asset_names("0.1.31"),
            ("courier-image-inventory-0.1.31.json", "courier-third-party-source-0.1.31.tar.gz"),
        )

    def test_publish_and_verify_agree_on_names_and_tags(self):
        for tag in ("v0.1.31", "v1.2.3"):
            self.assertEqual(pub.version_from_tag(tag), ver.version_from_tag(tag))
            version = ver.version_from_tag(tag)
            self.assertEqual(pub.asset_names(version), ver.asset_names(version))

    def test_publish_and_verify_agree_on_targets(self):
        self.assertEqual(pub.REQUIRED_TARGETS, ver.REQUIRED_TARGETS)

    def test_targets_match_the_redistribution_contract(self):
        requirements = json.loads((REPO / "config" / "redistribution" / "requirements.json").read_text(encoding="utf-8"))
        contract = tuple(entry["target"] for entry in requirements["targets"])
        self.assertEqual(pub.REQUIRED_TARGETS, contract)
        self.assertEqual(ver.REQUIRED_TARGETS, contract)

    def test_targets_match_the_release_workflow_gate_list(self):
        workflow = (REPO / ".github" / "workflows" / "release.yaml").read_text(encoding="utf-8")
        gated = set(re.findall(r'"--target ([a-z0-9-]+) ', workflow))
        self.assertEqual(gated, set(pub.REQUIRED_TARGETS))

    def test_backfill_wires_the_replace_assets_correction_path(self):
        workflow = (REPO / ".github" / "workflows" / "release.yaml").read_text(encoding="utf-8")
        self.assertIn("replace_assets:", workflow)
        self.assertIn("github.event.inputs.replace_assets", workflow)
        self.assertIn("--replace-assets", workflow)

    def test_release_trigger_is_the_tag_push_and_the_draft_publish_is_last(self):
        workflow = (REPO / ".github" / "workflows" / "release.yaml").read_text(encoding="utf-8")
        self.assertRegex(workflow, r"(?m)^  push:\n    tags: \[\"v\[0-9\]\*\"\]\n")
        self.assertNotRegex(workflow, r"(?m)^  release:\s*$")
        self.assertIn("github.event_name == 'push'", workflow)
        self.assertIn("name: Wait for the release to exist", workflow)
        self.assertLess(
            workflow.index("Wait for the release to exist"),
            workflow.index("Publish the draft release"),
        )


class InventoryViolationTests(unittest.TestCase):
    def test_complete_inventory_has_no_violations(self):
        self.assertEqual(ver.inventory_violations(make_inventory(), "inv.json"), [])

    def test_missing_target_is_named(self):
        document = make_inventory(targets=("manager", "coordinator", "harness"))
        violations = ver.inventory_violations(document, "inv.json")
        targets = [violation[0] for violation in violations]
        self.assertIn("coordinator-go", targets)
        self.assertIn("harness-go", targets)
        self.assertTrue(any("missing from the inventory" in violation[2] for violation in violations))

    def test_missing_digest_is_named(self):
        def mutate(document):
            document["images"][0]["digest"] = None

        violations = ver.inventory_violations(make_inventory(mutate=mutate), "inv.json")
        self.assertTrue(any(violation[0] == "manager" and "no sha256 manifest digest" in violation[2] for violation in violations))

    def test_wrong_digest_shape_is_named(self):
        def mutate(document):
            document["images"][1]["digest"] = "sha256:abc"

        violations = ver.inventory_violations(make_inventory(mutate=mutate), "inv.json")
        self.assertTrue(any(violation[0] == "coordinator" for violation in violations))

    def test_config_digest_kind_is_rejected(self):
        def mutate(document):
            document["images"][2]["digest_kind"] = "config"

        violations = ver.inventory_violations(make_inventory(mutate=mutate), "inv.json")
        self.assertTrue(any(violation[0] == "coordinator-go" and "digest kind" in violation[2] for violation in violations))

    def test_digest_absent_from_repo_digests_is_rejected(self):
        def mutate(document):
            document["images"][3]["repo_digests"] = ["ghcr.io/misospace/courier@sha256:" + "f" * 64]

        violations = ver.inventory_violations(make_inventory(mutate=mutate), "inv.json")
        self.assertTrue(any(violation[0] == "harness" and "repo digests" in violation[2] for violation in violations))

    def test_failed_audit_reports_each_failure(self):
        document = make_inventory(audit_passed=False)
        document["audit"]["failures"].append({"target": "coordinator", "problem": "package unresolved", "action": "map it"})
        violations = ver.inventory_violations(document, "inv.json")
        problems = " ".join(violation[2] for violation in violations)
        self.assertIn("notice missing", problems)
        self.assertIn("package unresolved", problems)

    def test_audit_missing_is_a_violation(self):
        def mutate(document):
            document["audit"] = None

        violations = ver.inventory_violations(make_inventory(mutate=mutate), "inv.json")
        self.assertTrue(any("audit did not pass" in violation[2] for violation in violations))

    def test_wrong_schema_is_a_violation(self):
        violations = ver.inventory_violations(make_inventory(schema="courier-image-inventory/v1"), "inv.json")
        self.assertTrue(any("inventory schema" in violation[2] for violation in violations))

    def test_missing_images_list_is_a_violation(self):
        def mutate(document):
            document["images"] = None

        violations = ver.inventory_violations(make_inventory(mutate=mutate), "inv.json")
        self.assertTrue(any("no images list" in violation[2] for violation in violations))

    def test_non_object_document_fails(self):
        with self.assertRaises(ver.Failure):
            ver.inventory_violations(["not", "an", "object"], "inv.json")


class ReleaseAssetCheckTests(unittest.TestCase):
    def test_missing_inventory_asset_is_reported(self):
        violations = ver.check_release_assets({}, "/nonexistent/manifest.json", "inv-0.1.31.json", "arc-0.1.31.tar.gz", "v0.1.31")
        self.assertTrue(any("missing or empty" in violation[2] for violation in violations))

    def test_archive_required_only_when_manifest_exists(self):
        with tempfile.TemporaryDirectory() as repo:
            manifest = self.write_manifest(repo, "v0.1.31")
            violations = ver.check_release_assets(
                {"inv-0.1.31.json": True}, manifest, "inv-0.1.31.json", "arc-0.1.31.tar.gz", "v0.1.31"
            )
            self.assertTrue(any("third-party source manifest exists" in violation[2] for violation in violations))

    def test_archive_present_passes_with_manifest(self):
        with tempfile.TemporaryDirectory() as repo:
            manifest = self.write_manifest(repo, "v0.1.31")
            violations = ver.check_release_assets(
                {"inv-0.1.31.json": True, "arc-0.1.31.tar.gz": True},
                manifest,
                "inv-0.1.31.json",
                "arc-0.1.31.tar.gz",
                "v0.1.31",
            )
            self.assertEqual(violations, [])

    def test_no_manifest_means_archive_not_required(self):
        violations = ver.check_release_assets({"inv-0.1.31.json": True}, "/nonexistent/manifest.json", "inv-0.1.31.json", "arc-0.1.31.tar.gz", "v0.1.31")
        self.assertEqual(violations, [])

    def write_manifest(self, repo, release):
        manifest = os.path.join(repo, "config", "third-party-source-manifest.json")
        os.makedirs(os.path.dirname(manifest))
        with open(manifest, "w", encoding="utf-8") as handle:
            json.dump({"release": release}, handle)
        return manifest


class ManifestBindingTests(unittest.TestCase):
    def test_manifest_for_another_release_is_a_violation_and_does_not_require_the_archive(self):
        with tempfile.TemporaryDirectory() as repo:
            manifest = os.path.join(repo, "config", "third-party-source-manifest.json")
            os.makedirs(os.path.dirname(manifest))
            with open(manifest, "w", encoding="utf-8") as handle:
                json.dump({"release": "v0.2.0"}, handle)
            violations = ver.check_release_assets(
                {"inv-0.1.31.json": True}, manifest, "inv-0.1.31.json", "arc-0.1.31.tar.gz", "v0.1.31"
            )
            self.assertEqual(len(violations), 1)
            target, asset, problem, action = violations[0]
            self.assertEqual(target, "release")
            self.assertEqual(asset, ver.MANIFEST_RELATIVE_PATH)
            self.assertIn("keyed to release 'v0.2.0', not v0.1.31", problem)
            self.assertIn("v0.1.31", action)

    def test_manifest_without_a_release_key_is_a_violation(self):
        with tempfile.TemporaryDirectory() as repo:
            manifest = os.path.join(repo, "config", "third-party-source-manifest.json")
            os.makedirs(os.path.dirname(manifest))
            with open(manifest, "w", encoding="utf-8") as handle:
                handle.write("{}")
            violations = ver.check_release_assets(
                {"inv-0.1.31.json": True, "arc-0.1.31.tar.gz": True}, manifest, "inv-0.1.31.json", "arc-0.1.31.tar.gz", "v0.1.31"
            )
            self.assertEqual(len(violations), 1)
            self.assertIn("keyed to release None", violations[0][2])

    def test_unparseable_manifest_is_a_violation(self):
        with tempfile.TemporaryDirectory() as repo:
            manifest = os.path.join(repo, "config", "third-party-source-manifest.json")
            os.makedirs(os.path.dirname(manifest))
            with open(manifest, "w", encoding="utf-8") as handle:
                handle.write("{not json")
            violations = ver.check_release_assets(
                {"inv-0.1.31.json": True}, manifest, "inv-0.1.31.json", "arc-0.1.31.tar.gz", "v0.1.31"
            )
            self.assertEqual(len(violations), 1)
            self.assertIn("cannot be read", violations[0][2])


class CliOfflineTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.assets = os.path.join(self.work.name, "assets")
        self.repo = os.path.join(self.work.name, "repo")
        os.makedirs(self.assets)
        os.makedirs(self.repo)

    def seed_inventory(self, document=None):
        write_json(os.path.join(self.assets, "courier-image-inventory-0.1.31.json"), document or make_inventory())

    def test_complete_simulated_release_passes(self):
        self.seed_inventory()
        result = run_cli("--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("archive asset is not required", result.stdout)

    def test_missing_target_fails_with_specific_error(self):
        self.seed_inventory(make_inventory(targets=("manager", "coordinator", "harness")))
        result = run_cli("--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 1)
        self.assertIn("target=coordinator-go asset=courier-image-inventory-0.1.31.json", result.stderr)
        self.assertIn("missing from the inventory", result.stderr)
        self.assertIn("target=harness-go", result.stderr)

    def test_missing_inventory_asset_fails(self):
        result = run_cli("--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 1)
        self.assertIn("courier-image-inventory-0.1.31.json is missing or empty", result.stderr)

    def test_empty_inventory_asset_fails(self):
        open(os.path.join(self.assets, "courier-image-inventory-0.1.31.json"), "w").close()
        result = run_cli("--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 1)
        self.assertIn("missing or empty", result.stderr)

    def test_archive_required_when_manifest_present(self):
        self.seed_inventory()
        manifest = os.path.join(self.repo, "config", "third-party-source-manifest.json")
        os.makedirs(os.path.dirname(manifest))
        with open(manifest, "w", encoding="utf-8") as handle:
            json.dump({"release": "v0.1.31"}, handle)
        result = run_cli("--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 1)
        self.assertIn("courier-third-party-source-0.1.31.tar.gz", result.stderr)
        self.assertIn("manifest exists", result.stderr)

    def test_archive_present_with_manifest_passes(self):
        self.seed_inventory()
        manifest = os.path.join(self.repo, "config", "third-party-source-manifest.json")
        os.makedirs(os.path.dirname(manifest))
        with open(manifest, "w", encoding="utf-8") as handle:
            json.dump({"release": "v0.1.31"}, handle)
        archive = os.path.join(self.assets, "courier-third-party-source-0.1.31.tar.gz")
        with open(archive, "wb") as handle:
            handle.write(b"fixture")
        result = run_cli("--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_manifest_keyed_to_another_release_fails(self):
        self.seed_inventory()
        manifest = os.path.join(self.repo, "config", "third-party-source-manifest.json")
        os.makedirs(os.path.dirname(manifest))
        with open(manifest, "w", encoding="utf-8") as handle:
            json.dump({"release": "v0.2.0"}, handle)
        result = run_cli("--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 1)
        self.assertIn("keyed to release 'v0.2.0', not v0.1.31", result.stderr)

    def test_bad_tag_fails_with_actionable_error(self):
        self.seed_inventory()
        result = run_cli("--release", "0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 1)
        self.assertIn("not a v-prefixed semver tag", result.stderr)

    def test_both_repo_and_assets_dir_is_rejected(self):
        self.seed_inventory()
        result = run_cli("--release", "v0.1.31", "--repo", "misospace/courier", "--assets-dir", self.assets)
        self.assertEqual(result.returncode, 1)
        self.assertIn("exactly one of --repo or --assets-dir", result.stderr)

    def test_neither_repo_nor_assets_dir_is_rejected(self):
        result = run_cli("--release", "v0.1.31")
        self.assertEqual(result.returncode, 1)
        self.assertIn("exactly one of --repo or --assets-dir", result.stderr)

    def test_missing_assets_dir_is_rejected(self):
        result = run_cli("--release", "v0.1.31", "--assets-dir", os.path.join(self.work.name, "nope"))
        self.assertEqual(result.returncode, 1)
        self.assertIn("does not exist", result.stderr)

    def test_unparseable_inventory_fails(self):
        with open(os.path.join(self.assets, "courier-image-inventory-0.1.31.json"), "w") as handle:
            handle.write("{not json")
        result = run_cli("--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 1)
        self.assertIn("cannot read the inventory asset", result.stderr)

    def test_symlinked_inventory_asset_is_not_counted(self):
        real = os.path.join(self.work.name, "real-inventory.json")
        write_json(real, make_inventory())
        os.symlink(real, os.path.join(self.assets, "courier-image-inventory-0.1.31.json"))
        result = run_cli("--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 1)
        self.assertIn("courier-image-inventory-0.1.31.json is missing or empty", result.stderr)

    def test_symlinked_archive_asset_is_not_counted(self):
        self.seed_inventory()
        real = os.path.join(self.work.name, "real-archive.tar.gz")
        with open(real, "wb") as handle:
            handle.write(b"fixture")
        manifest = os.path.join(self.repo, "config", "third-party-source-manifest.json")
        os.makedirs(os.path.dirname(manifest))
        with open(manifest, "w", encoding="utf-8") as handle:
            json.dump({"release": "v0.1.31"}, handle)
        os.symlink(real, os.path.join(self.assets, "courier-third-party-source-0.1.31.tar.gz"))
        result = run_cli("--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo)
        self.assertEqual(result.returncode, 1)
        self.assertIn("courier-third-party-source-0.1.31.tar.gz", result.stderr)
        self.assertIn("manifest exists", result.stderr)

    def test_null_byte_arguments_are_rejected_cleanly(self):
        self.seed_inventory()
        cases = [
            ["--release", "v0.1.31\x00x", "--assets-dir", self.assets],
            ["--release", "v0.1.31", "--repo", "misospace/courier\x00x"],
            ["--release", "v0.1.31", "--assets-dir", self.assets + "\x00x"],
            ["--release", "v0.1.31", "--assets-dir", self.assets, "--repo-dir", self.repo + "\x00x"],
            ["--release", "v0.1.31", "--assets-dir", self.assets, "--inventory", "inv\x00.json"],
            ["--release", "v0.1.31", "--assets-dir", self.assets, "--archive", "arc\x00.gz"],
        ]
        for argv in cases:
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                code = ver.main(argv)
            self.assertEqual(code, 1, argv)
            self.assertIn("null byte", err.getvalue())


class CliLiveTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.repo_dir = os.path.join(self.work.name, "repo")
        os.makedirs(self.repo_dir)

    def run_live(self, runner, release="v0.1.31"):
        argv = ["--release", release, "--repo", "misospace/courier", "--repo-dir", self.repo_dir]
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = ver.main(argv, runner=runner)
        return code, out.getvalue(), err.getvalue()

    def test_draft_release_with_complete_inventory_passes(self):
        runner = FakeRunner(
            is_draft=True,
            assets=[{"name": "courier-image-inventory-0.1.31.json", "size": 10}],
            downloads={"courier-image-inventory-0.1.31.json": make_inventory()},
        )
        code, out, err = self.run_live(runner)
        self.assertEqual(code, 0, err)
        self.assertIn("archive asset is not required", out)

    def test_published_release_with_complete_inventory_passes(self):
        runner = FakeRunner(
            is_draft=False,
            assets=[{"name": "courier-image-inventory-0.1.31.json", "size": 10}],
            downloads={"courier-image-inventory-0.1.31.json": make_inventory()},
        )
        code, out, err = self.run_live(runner)
        self.assertEqual(code, 0, err)

    def test_draft_release_missing_inventory_asset_fails(self):
        runner = FakeRunner(is_draft=True, assets=[])
        code, out, err = self.run_live(runner)
        self.assertEqual(code, 1)
        self.assertIn("courier-image-inventory-0.1.31.json is missing or empty", err)


if __name__ == "__main__":
    unittest.main()
