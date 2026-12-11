#!/usr/bin/env python3
"""Hermetic tests for hack/inventory-image-packages.py.

No docker and no network: the docker extraction path is exercised through its
pure parsing and audit functions against fixture trees, and the snapshot.debian.org
resolver runs against an injected fetcher with recorded-style fixtures. The
Debian binary-to-source mapping function is covered for exact matches, binNMU
derivations, epoch-stripped retries, index-discovered source names, and the
unresolved paths. CLI behavior is checked through subprocess runs.
"""

import importlib.util
import io
import json
import lzma
import os
import subprocess
import sys
import tempfile
import unittest
import urllib.error
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SCRIPT = REPO / "hack" / "inventory-image-packages.py"

_spec = importlib.util.spec_from_file_location("inventory_image_packages", SCRIPT)
inv = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(inv)

DPKG_STATUS = """\
Package: bash
Essential: yes
Status: install ok installed
Architecture: amd64
Version: 5.2.15-2+b13
Multi-Arch: foreign

Package: libc6
Status: install ok installed
Architecture: amd64
Version: 2.36-9+deb12u14
Multi-Arch: same

Package: halfpkg
Status: install half-installed
Architecture: amd64
Version: 1.0-1

Package: configpkg
Status: install ok config-files
Architecture: amd64
Version: 2.0-1
"""

PACKAGES_INDEX = """\
Package: libc6
Status: install ok installed
Architecture: amd64
Source: glibc
Version: 2.36-9+deb12u14
Multi-Arch: same
Description: embedded GNU C library

Package: bash
Architecture: amd64
Source: bash
Version: 5.2.15-2
"""

SECURITY_INDEX = """\
Package: openssl
Architecture: amd64
Source: openssl
Version: 3.0.17-1~deb12u1
"""


def xz_bytes(text):
    buf = io.BytesIO()
    with lzma.open(buf, "w", format=lzma.FORMAT_XZ) as fobj:
        fobj.write(text.encode("utf-8"))
    return buf.getvalue()


class FakeSnapshot:
    """Fetcher fixture keyed by URL suffix; raises HTTPError 404 for misses."""

    def __init__(self, index=PACKAGES_INDEX, security=None, mr=None):
        self.index = index
        self.security = security
        self.mr = mr or {}
        self.calls = []

    def fetch(self, url):
        self.calls.append(url)
        if "Packages.xz" in url:
            if "debian-security" in url:
                if self.security is None:
                    raise urllib.error.HTTPError(url, 404, "NOT FOUND", {}, None)
                return xz_bytes(self.security)
            if self.index is None:
                raise urllib.error.HTTPError(url, 404, "NOT FOUND", {}, None)
            return xz_bytes(self.index)
        for suffix, payload in self.mr.items():
            if url.endswith(suffix):
                if payload is None:
                    raise urllib.error.HTTPError(url, 404, "NOT FOUND", {}, None)
                if isinstance(payload, Exception):
                    raise payload
                return payload if isinstance(payload, bytes) else payload.encode("utf-8")
        raise urllib.error.HTTPError(url, 404, "NOT FOUND", {}, None)


def mr_json(versions):
    return json.dumps({"package": "x", "result": [{"version": v} for v in versions]}).encode("utf-8")


def mr_compact(versions):
    body = "[{}]".format(len(versions)) + "{version:string}\n" + "\n".join(versions)
    return json.dumps({"package": "x", "result": body}).encode("utf-8")


def image_document(target, packages=(), notices_extra=(), npm_packages=(), binaries=(), toolchain=None):
    kind = inv.KINDS[target]
    notices = [
        {"path": "/usr/share/doc/courier/" + relative, "sha256": "0" * 64, "size": 10}
        for relative in inv.DOC_CONTRACT[kind]
    ]
    notices.append(
        {
            "path": "/usr/share/doc/courier/third-party/go/modules/example/LICENSE",
            "sha256": "0" * 64,
            "size": 3,
        }
    )
    if kind in ("coordinator", "go"):
        notices.append(
            {
                "path": "/usr/share/doc/courier/third-party/git/git-v2.47.3.tar.gz",
                "sha256": "0" * 64,
                "size": 7,
            }
        )
    notices.extend(notices_extra)
    if toolchain is None:
        toolchain = {"go_version": None, "tool_pins": {}, "envtest": [], "mise_installs": [], "repo_binaries": []}
        if kind == "go":
            toolchain = {
                "go_version": "go1.27.5",
                "tool_pins": {"controller-gen": "v0.16.5", "setup-envtest": "release-0.25"},
                "envtest": [
                    {
                        "k8s_version": "1.37.0",
                        "platform": "linux_amd64",
                        "binaries": [
                            {"name": name, "path": name, "sha256": "0" * 64, "size": 5}
                            for name in inv.ENVTEST_BINARIES
                        ],
                    }
                ],
                "mise_installs": ["go/1.27.5", "helm/4.3.3"],
                "repo_binaries": [],
            }
    return {
        "schema": inv.SCHEMA_IMAGE,
        "target": target,
        "image": {
            "ref": target + ":ci",
            "id": "sha256:" + target,
            "repo_digests": [],
            "labels": {},
            "os": "linux",
            "architecture": "amd64",
        },
        "os_release": {"VERSION_CODENAME": "bookworm"} if packages else {},
        "debian": {
            "present": bool(packages),
            "suite": "bookworm" if packages else None,
            "packages": list(packages),
        },
        "npm": {"present": bool(npm_packages), "packages": list(npm_packages)},
        "notices": notices,
        "toolchain": toolchain,
        "binaries": list(binaries),
    }


def debian_package(name, version, architecture="amd64"):
    return {"name": name, "version": version, "architecture": architecture}


ALL_TARGETS = ["manager", "coordinator", "coordinator-go", "harness", "harness-go"]


def run_cli(*args):
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        capture_output=True,
        text=True,
        cwd=str(REPO),
    )


class ParsingTests(unittest.TestCase):
    def test_dpkg_status_keeps_only_installed(self):
        packages = inv.parse_dpkg_status(DPKG_STATUS)
        self.assertEqual(
            packages,
            [
                debian_package("bash", "5.2.15-2+b13"),
                debian_package("libc6", "2.36-9+deb12u14"),
            ],
        )

    def test_dpkg_status_empty(self):
        self.assertEqual(inv.parse_dpkg_status(""), [])

    def test_os_release_strips_quotes(self):
        fields = inv.parse_os_release('ID=debian\nVERSION_CODENAME="bookworm"\nVERSION_ID="12"\n')
        self.assertEqual(fields["VERSION_CODENAME"], "bookworm")
        self.assertEqual(fields["VERSION_ID"], "12")

    def test_packages_index_reads_source_field(self):
        stanzas = inv.parse_packages_index(PACKAGES_INDEX)
        by_name = {stanza["Package"]: stanza for stanza in stanzas}
        self.assertEqual(by_name["libc6"]["Source"], "glibc")
        self.assertEqual(by_name["libc6"]["Version"], "2.36-9+deb12u14")
        self.assertEqual(by_name["bash"]["Source"], "bash")

    def test_mr_result_json_array_encoding(self):
        versions = inv.parse_mr_result(mr_json(["2.44-4", "2.36-9+deb12u14"]))
        self.assertEqual(versions, ["2.44-4", "2.36-9+deb12u14"])

    def test_mr_result_compact_string_encoding(self):
        versions = inv.parse_mr_result(mr_compact(["5.3-4", "5.2.15-2", "5.2.15-1"]))
        self.assertEqual(versions, ["5.3-4", "5.2.15-2", "5.2.15-1"])

    def test_mr_result_rejects_garbage(self):
        with self.assertRaises(inv.Failure):
            inv.parse_mr_result(b"not json")
        with self.assertRaises(inv.Failure):
            inv.parse_mr_result(json.dumps({"package": "x", "result": "[3]{version:string}\nonly-two"}).encode())
        with self.assertRaises(inv.Failure):
            inv.parse_mr_result(json.dumps({"package": "x", "result": {"unexpected": 1}}).encode())

    def test_tool_pins(self):
        pins = inv.parse_tool_pins("controller-gen v0.16.5\nsetup-envtest release-0.25\n")
        self.assertEqual(pins, {"controller-gen": "v0.16.5", "setup-envtest": "release-0.25"})

    def test_strip_epoch(self):
        self.assertEqual(inv.strip_epoch("1:2.36-9"), "2.36-9")
        self.assertEqual(inv.strip_epoch("2.36-9"), "2.36-9")
        self.assertEqual(inv.strip_epoch("up:shot:1"), "up:shot:1")


class SourceVersionMatchTests(unittest.TestCase):
    def test_exact_match_wins(self):
        self.assertEqual(
            inv.match_source_version("2.36-9+deb12u14", ["2.44-4", "2.36-9+deb12u14"]),
            ("2.36-9+deb12u14", "exact"),
        )

    def test_binnmu_derivation(self):
        self.assertEqual(
            inv.match_source_version("5.2.15-2+b13", ["5.3-4", "5.2.15-2", "5.2.15-1"]),
            ("5.2.15-2", "binnmu"),
        )

    def test_longest_prefix_wins(self):
        self.assertEqual(
            inv.match_source_version("1.2-3+b1", ["1.2", "1.2-3"]),
            ("1.2-3", "binnmu"),
        )

    def test_epoch_retry(self):
        self.assertEqual(
            inv.match_source_version("1:2.36-9+deb12u14", ["2.36-9+deb12u14"]),
            ("2.36-9+deb12u14", "epoch-exact"),
        )
        self.assertEqual(
            inv.match_source_version("1:5.2.15-2+b1", ["5.2.15-2"]),
            ("5.2.15-2", "epoch-binnmu"),
        )

    def test_no_match(self):
        self.assertIsNone(inv.match_source_version("9.9-1", ["1.0-1", "2.0-1"]))
        self.assertIsNone(inv.match_source_version("bash", ["bash-doc"]))


class ResolverTests(unittest.TestCase):
    def setUp(self):
        self.fake = FakeSnapshot(
            mr={
                "/mr/package/glibc/": mr_json(["2.44-4", "2.36-9+deb12u14", "2.36-9"]),
                "/mr/package/bash/": mr_compact(["5.2.15-2", "5.2.15-1"]),
            }
        )
        self.resolver = inv.SnapshotResolver(self.fake.fetch, "20261211T000000Z")

    def test_index_exact_match_maps_source_name_from_source_field(self):
        mapping = self.resolver.map_package("bookworm", "amd64", "libc6", "2.36-9+deb12u14")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "glibc", "version": "2.36-9+deb12u14"})
        self.assertEqual(mapping["how"], "index-exact")
        self.assertIn("binary-amd64/Packages.xz", mapping["reference"]["index"])
        self.assertNotIn("/mr/", "".join(self.fake.calls))

    def test_binnmu_version_resolves_through_history(self):
        mapping = self.resolver.map_package("bookworm", "amd64", "bash", "5.2.15-2+b13")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "bash", "version": "5.2.15-2"})
        self.assertEqual(mapping["how"], "binnmu-history")
        self.assertIn("/mr/package/bash/", mapping["reference"]["mr"])

    def test_absent_package_is_unresolved_with_reason(self):
        mapping = self.resolver.map_package("bookworm", "amd64", "libssl3", "3.0.17")
        self.assertEqual(mapping["status"], "unresolved")
        self.assertIsNone(mapping["source"])
        self.assertTrue(mapping["reason"])

    def test_superseded_version_with_history_match(self):
        # bash 5.2.15-2+b13 is not in the index (only 5.2.15-2 is), so the
        # resolver discovers the source name from the index and the version
        # from the history.
        mapping = self.resolver.map_package("bookworm", "amd64", "bash", "5.2.15-2+b13")
        self.assertEqual(mapping["source"], {"name": "bash", "version": "5.2.15-2"})

    def test_superseded_version_without_history_is_source_name_only(self):
        superseded_index = "Package: libc6\nSource: glibc\nVersion: 2.41-12\nArchitecture: amd64\n"
        fake = FakeSnapshot(index=superseded_index, mr={"/mr/package/glibc/": mr_json(["2.44-4"])})
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "libc6", "2.36-9+deb12u14")
        self.assertEqual(mapping["status"], "source-name-only")
        self.assertEqual(mapping["source"], {"name": "glibc", "version": None})

    def test_security_index_is_merged(self):
        fake = FakeSnapshot(security=SECURITY_INDEX, mr={"/mr/package/openssl/": mr_json(["3.0.17-1~deb12u1"])})
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "openssl", "3.0.17-1~deb12u1")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "openssl", "version": "3.0.17-1~deb12u1"})

    def test_index_download_failure_is_recorded_not_fatal(self):
        def broken(url):
            if "Packages.xz" in url:
                raise OSError("connection reset")
            return mr_json(["1.0"])

        resolver = inv.SnapshotResolver(broken, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "libc6", "2.36-9+deb12u14")
        self.assertEqual(mapping["status"], "unresolved")
        self.assertIn("index unavailable", mapping["reason"])

    def test_history_download_failure_is_recorded_not_fatal(self):
        def broken(url):
            if "Packages.xz" in url:
                raise urllib.error.HTTPError(url, 404, "NOT FOUND", {}, None)
            raise OSError("connection reset")

        resolver = inv.SnapshotResolver(broken, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "libc6", "2.36-9+deb12u14")
        self.assertEqual(mapping["status"], "unresolved")
        self.assertIn("version history unavailable", mapping["reason"])

    def test_without_suite_only_history_is_used(self):
        mapping = self.resolver.map_package(None, "amd64", "bash", "5.2.15-2+b13")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "bash", "version": "5.2.15-2"})

    def test_index_is_cached_per_suite_and_arch(self):
        self.resolver.map_package("bookworm", "amd64", "libc6", "2.36-9+deb12u14")
        index_calls = len([url for url in self.fake.calls if "Packages.xz" in url])
        self.resolver.map_package("bookworm", "amd64", "bash", "5.2.15-2+b13")
        self.assertEqual(len([url for url in self.fake.calls if "Packages.xz" in url]), index_calls)


class NpmAndToolchainFixtureTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.root = Path(self.work.name)
        self.addCleanup(self.work.cleanup)

    def write(self, relative, content):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        return path

    def test_npm_root_reads_packages_and_license_files(self):
        self.write("node_modules/opencode-ai/package.json", json.dumps({"name": "opencode-ai", "version": "1.18.31", "license": "MIT"}))
        self.write("node_modules/opencode-ai/LICENSE", "MIT fixture")
        self.write("node_modules/@scope/pkg/package.json", json.dumps({"name": "@scope/pkg", "version": "0.1.0"}))
        self.write("node_modules/not-a-package/README.md", "no manifest here")
        packages = inv.parse_npm_root(str(self.root / "node_modules"))
        by_name = {package["name"]: package for package in packages}
        self.assertEqual(set(by_name), {"opencode-ai", "@scope/pkg"})
        self.assertEqual(by_name["opencode-ai"]["version"], "1.18.31")
        self.assertEqual(len(by_name["opencode-ai"]["license_files"]), 1)
        self.assertEqual(by_name["@scope/pkg"]["license_files"], [])

    def test_envtest_collection(self):
        for name in inv.ENVTEST_BINARIES:
            self.write(f"envtest-store/k8s/1.37.0/linux_amd64/{name}", "binary")
        sets = inv.collect_envtest(str(self.root / "envtest-store"))
        self.assertEqual(len(sets), 1)
        self.assertEqual(sets[0]["k8s_version"], "1.37.0")
        self.assertEqual(sorted(b["name"] for b in sets[0]["binaries"]), sorted(inv.ENVTEST_BINARIES))

    def test_envtest_missing_store(self):
        self.assertEqual(inv.collect_envtest(str(self.root / "absent")), [])

    def test_declared_pins_from_fixture_repo(self):
        repo = self.root / "repo"
        (repo / ".mise").mkdir(parents=True)
        (repo / "Dockerfile").write_text(
            "ARG CONTROLLER_TOOLS_VERSION=v0.16.5\nARG HELM_VERSION=v3.18.6\nARG MISE_VERSION=v2026.10.17\nARG OPENCODE_VERSION=1.18.31\n",
            encoding="utf-8",
        )
        (repo / "Makefile").write_text(
            "OPENCODE_VERSION ?= 1.18.31\nCONTROLLER_TOOLS_VERSION ?= v0.16.5\nENVTEST_VERSION ?= release-0.25\nENVTEST_K8S_VERSION ?= 1.37.0\n",
            encoding="utf-8",
        )
        (repo / ".mise" / "config.toml").write_text(
            '[tools]\ngo = "1.27.5"\nhelm = "4.3.3"\n\n[tasks.check]\nrun = []\n',
            encoding="utf-8",
        )
        pins = inv.declared_pins(str(repo))
        self.assertEqual(pins["dockerfile"]["HELM_VERSION"], "v3.18.6")
        self.assertEqual(pins["makefile"]["ENVTEST_K8S_VERSION"], "1.37.0")
        self.assertEqual(pins["mise"]["tools"], {"go": "1.27.5", "helm": "4.3.3"})

    def test_declared_pins_survive_missing_files(self):
        with tempfile.TemporaryDirectory() as empty:
            pins = inv.declared_pins(empty)
        self.assertEqual(pins, {"dockerfile": {}, "makefile": {}, "mise": {}})


class AuditTests(unittest.TestCase):
    def test_complete_go_image_passes(self):
        self.assertEqual(inv.audit_image(image_document("harness-go")), [])

    def test_complete_manager_image_passes(self):
        self.assertEqual(inv.audit_image(image_document("manager")), [])

    def test_missing_git_tarball_fails(self):
        document = image_document("coordinator")
        document["notices"] = [n for n in document["notices"] if "git-v2.47.3" not in n["path"]]
        violations = inv.audit_image(document)
        self.assertEqual(len(violations), 1)
        self.assertIn("Git source tarball", violations[0][0])
        self.assertTrue(violations[0][1])

    def test_missing_mise_license_fails(self):
        document = image_document("coordinator")
        document["notices"] = [n for n in document["notices"] if not n["path"].endswith("mise/LICENSE")]
        violations = inv.audit_image(document)
        self.assertTrue(any("mise/LICENSE" in problem for problem, _ in violations))

    def test_empty_notice_file_fails(self):
        document = image_document("manager")
        for notice in document["notices"]:
            if notice["path"].endswith("/LICENSE"):
                notice["size"] = 0
        violations = inv.audit_image(document)
        self.assertTrue(any("missing or empty notice LICENSE" in problem for problem, _ in violations))

    def test_manager_contract_does_not_require_git(self):
        document = image_document("manager")
        self.assertEqual(inv.audit_image(document), [])

    def test_go_image_without_envtest_binaries_fails(self):
        document = image_document("coordinator-go")
        document["toolchain"]["envtest"] = []
        violations = inv.audit_image(document)
        self.assertTrue(any("envtest" in problem for problem, _ in violations))

    def test_go_image_without_tool_pins_fails(self):
        document = image_document("harness-go")
        document["toolchain"]["tool_pins"] = {}
        violations = inv.audit_image(document)
        self.assertTrue(any("controller-gen" in problem for problem, _ in violations))

    def test_unknown_target_fails(self):
        document = image_document("manager")
        document["target"] = "mystery"
        violations = inv.audit_image(document)
        self.assertTrue(any("unknown target" in problem for problem, _ in violations))


class BuildInventoryTests(unittest.TestCase):
    def setUp(self):
        self.fake = FakeSnapshot(
            mr={
                "/mr/package/glibc/": mr_json(["2.36-9+deb12u14"]),
                "/mr/package/bash/": mr_compact(["5.2.15-2"]),
            }
        )
        self.resolver = inv.SnapshotResolver(self.fake.fetch, "20261211T000000Z")

    def documents(self):
        return [
            image_document("manager"),
            image_document("coordinator", [debian_package("libc6", "2.36-9+deb12u14")]),
            image_document(
                "coordinator-go",
                [debian_package("libc6", "2.36-9+deb12u14"), debian_package("bash", "5.2.15-2+b13")],
            ),
            image_document("harness", [debian_package("libc6", "2.36-9+deb12u14")]),
            image_document("harness-go"),
        ]

    def test_deduplicates_across_images_and_maps_sources(self):
        inventory = inv.build_inventory(self.documents(), self.resolver, str(REPO), ALL_TARGETS)
        self.assertTrue(inventory["audit"]["passed"])
        debian = inventory["packages"]["debian"]
        self.assertEqual(len(debian), 2)
        libc6 = next(row for row in debian if row["name"] == "libc6")
        self.assertEqual(libc6["source"], {"name": "glibc", "version": "2.36-9+deb12u14"})
        self.assertEqual(sorted(libc6["images"]), ["coordinator", "coordinator-go", "harness"])
        bash = next(row for row in debian if row["name"] == "bash")
        self.assertEqual(bash["source"], {"name": "bash", "version": "5.2.15-2"})
        self.assertEqual(inventory["debian_source_mapping"]["mapped"], 2)
        self.assertEqual(inventory["snapshot"]["timestamp"], "20261211T000000Z")

    def test_missing_required_target_fails(self):
        documents = self.documents()[:-1]
        with self.assertRaises(inv.Failure) as caught:
            inv.build_inventory(documents, self.resolver, str(REPO), ALL_TARGETS)
        self.assertIn("harness-go", str(caught.exception))

    def test_duplicate_target_fails(self):
        documents = self.documents()
        with self.assertRaises(inv.Failure) as caught:
            inv.build_inventory(documents + [documents[0]], self.resolver, str(REPO), [])
        self.assertIn("duplicate", str(caught.exception))

    def test_no_resolver_marks_unresolved(self):
        inventory = inv.build_inventory(self.documents(), None, str(REPO), [])
        for row in inventory["packages"]["debian"]:
            self.assertEqual(row["source_status"], "unresolved")
            self.assertIn("mapping disabled", row["source_note"])

    def test_audit_failure_surfaces_in_output(self):
        documents = self.documents()
        documents[2]["notices"] = [n for n in documents[2]["notices"] if "git-v2.47.3" not in n["path"]]
        inventory = inv.build_inventory(documents, self.resolver, str(REPO), ALL_TARGETS)
        self.assertFalse(inventory["audit"]["passed"])
        self.assertEqual(inventory["audit"]["failures"][0]["target"], "coordinator-go")

    def test_provenance_records_repo_pins_and_toolchain(self):
        inventory = inv.build_inventory(self.documents(), self.resolver, str(REPO), ALL_TARGETS)
        pins = inventory["provenance"]["declared_pins"]
        self.assertEqual(pins["makefile"]["ENVTEST_K8S_VERSION"], "1.37.0")
        self.assertIn("coordinator-go", inventory["provenance"]["toolchain_by_image"])
        self.assertNotIn("manager", inventory["provenance"]["toolchain_by_image"])

    def test_notices_are_deduplicated_across_images(self):
        inventory = inv.build_inventory(self.documents(), self.resolver, str(REPO), ALL_TARGETS)
        license_row = next(row for row in inventory["notices"] if row["path"] == "/usr/share/doc/courier/LICENSE")
        self.assertEqual(sorted(license_row["images"]), sorted(ALL_TARGETS))
        git_row = next(row for row in inventory["notices"] if row["path"].endswith("git-v2.47.3.tar.gz"))
        self.assertEqual(sorted(git_row["images"]), ["coordinator", "coordinator-go", "harness", "harness-go"])

    def test_npm_license_warning_recorded(self):
        documents = self.documents()
        documents[1]["npm"] = {
            "present": True,
            "packages": [{"name": "opencode-ai", "version": "1.18.31", "license": "MIT", "license_files": []}],
        }
        inventory = inv.build_inventory(documents, self.resolver, str(REPO), ALL_TARGETS)
        self.assertTrue(any("opencode-ai" in warning for warning in inventory["audit"]["warnings"]))

    def test_output_is_json_serializable_and_sorted(self):
        inventory = inv.build_inventory(self.documents(), self.resolver, str(REPO), ALL_TARGETS)
        payload = json.dumps(inventory, sort_keys=True)
        self.assertEqual(json.loads(payload), inventory)


class CliTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.root = Path(self.work.name)
        self.addCleanup(self.work.cleanup)

    def write_documents(self, documents):
        paths = []
        for document in documents:
            path = self.root / (document["target"] + ".json")
            path.write_text(json.dumps(document), encoding="utf-8")
            paths.append(path)
        return paths

    def test_merge_no_map_writes_inventory(self):
        documents = self.write_documents(
            [
                image_document("manager"),
                image_document("coordinator", [debian_package("libc6", "2.36-9+deb12u14")]),
                image_document("coordinator-go"),
                image_document("harness"),
                image_document("harness-go"),
            ]
        )
        out = self.root / "out.json"
        args = [
            "merge",
            "--in",
            str(self.root),
            "--no-map",
            "--require",
            ",".join(ALL_TARGETS),
            "--repo",
            str(REPO),
            "--out",
            str(out),
        ]
        result = run_cli(*args)
        self.assertEqual(result.returncode, 0, result.stderr)
        inventory = json.loads(out.read_text(encoding="utf-8"))
        self.assertEqual(inventory["schema"], inv.SCHEMA_SET)
        self.assertTrue(inventory["audit"]["passed"])
        self.assertEqual(len(inventory["images"]), 5)

    def test_merge_fails_when_required_target_missing(self):
        documents = self.write_documents([image_document("manager")])
        out = self.root / "out.json"
        result = run_cli(
            "merge",
            "--in",
            str(self.root),
            "--no-map",
            "--require",
            ",".join(ALL_TARGETS),
            "--repo",
            str(REPO),
            "--out",
            str(out),
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("required image coordinator is missing", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_merge_rejects_bad_snapshot_timestamp(self):
        documents = self.write_documents([image_document("manager")])
        result = run_cli(
            "merge",
            "--in",
            str(self.root),
            "--no-map",
            "--snapshot",
            "not-a-timestamp",
            "--out",
            str(self.root / "out.json"),
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("YYYYMMDDHHMMSSZ", result.stderr)

    def test_merge_rejects_missing_input_directory(self):
        result = run_cli("merge", "--in", str(self.root / "absent"), "--no-map")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not exist", result.stderr)

    def test_merge_rejects_malformed_document(self):
        (self.root / "bad.json").write_text("{not json", encoding="utf-8")
        result = run_cli("merge", "--in", str(self.root), "--no-map", "--out", str(self.root / "out.json"))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("bad.json", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_merge_fails_on_audit_violation_but_still_writes(self):
        document = image_document("coordinator")
        document["notices"] = [n for n in document["notices"] if "git-v2.47.3" not in n["path"]]
        self.write_documents([document])
        out = self.root / "out.json"
        result = run_cli(
            "merge",
            "--in",
            str(self.root),
            "--no-map",
            "--repo",
            str(REPO),
            "--out",
            str(out),
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Git source tarball", result.stderr)
        self.assertTrue(out.is_file())

    def test_extract_without_docker_fails_actionably(self):
        result = run_cli("extract", "--target", "manager", "--ref", "courier:ci", "--out", str(self.root / "out.json"))
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("Traceback", result.stderr)

    def test_extract_rejects_unknown_target_at_merge_time(self):
        # extract validates through docker; the target table is enforced at
        # audit time, which the merge path exercises.
        document = image_document("manager")
        document["target"] = "mystery"
        self.write_documents([document])
        result = run_cli(
            "merge", "--in", str(self.root), "--no-map", "--repo", str(REPO), "--out", str(self.root / "out.json")
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unknown target", result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)