#!/usr/bin/env python3
"""Hermetic tests for hack/inventory-image-packages.py.

No docker and no network: the docker extraction path runs against a fake
docker CLI backed by a rootfs fixture, the pure parsing and audit functions
run against fixture trees, and the snapshot.debian.org resolver runs against
an injected fetcher with recorded-style fixtures. The
Debian binary-to-source mapping function is covered for exact matches, binNMU
derivations, epoch-stripped retries, index-discovered source names, and the
unresolved paths. CLI behavior is checked through subprocess runs.
"""

import hashlib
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
Source: bash (5.2.15-2)
Multi-Arch: foreign

Package: libc6
Status: install ok installed
Architecture: amd64
Version: 2.36-9+deb12u14
Source: glibc
Multi-Arch: same

Package: ncurses-base
Status: install ok installed
Architecture: all
Version: 6.4-4
Source: ncurses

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
Package: base-files
Architecture: amd64
Version: 13.8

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


def image_document(target, packages=None, notices_extra=(), npm_packages=(), binaries=(), toolchain=None):
    if packages is None:
        packages = [debian_package("base-files", "13.8")]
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
    if kind == "go":
        for tool, module in (("controller-gen", "example.com/cg/dep"), ("helm", "example.com/helm/dep")):
            notices.append(
                {
                    "path": f"/usr/share/doc/courier/third-party/{tool}/modules/{module}/LICENSE",
                    "sha256": "0" * 64,
                    "size": 4,
                }
            )
    notices.extend(notices_extra)
    if toolchain is None:
        toolchain = {
            "go_version": None,
            "tool_pins": {},
            "envtest": [],
            "mise_installs": [],
            "repo_binaries": [],
            "controller_gen_modules": [],
            "helm_modules": [],
            "controller_gen_notices": [],
            "helm_notices": [],
        }
        if kind == "go":
            toolchain = {
                "go_version": "go1.27.5",
                "tool_pins": {"controller-gen": "v0.16.5", "setup-envtest": "release-0.25"},
                "envtest": [
                    {
                        "k8s_version": "1.37.0",
                        "platform": "1.37.0-linux-amd64",
                        "os": "linux",
                        "arch": "amd64",
                        "binaries": [
                            {"name": name, "path": name, "sha256": "0" * 64, "size": 5}
                            for name in inv.ENVTEST_BINARIES
                        ],
                    }
                ],
                "mise_installs": ["go/1.27.5", "helm/4.3.3"],
                "repo_binaries": [],
                "controller_gen_modules": [{"module": "example.com/cg/dep", "version": "v1.0.0"}],
                "helm_modules": [{"module": "example.com/helm/dep", "version": "v2.0.0"}],
                "controller_gen_notices": [{"module": "example.com/cg/dep", "files": ["LICENSE"]}],
                "helm_notices": [{"module": "example.com/helm/dep", "files": ["LICENSE"]}],
            }
    return {
        "schema": inv.SCHEMA_IMAGE,
        "target": target,
        "image": {
            "ref": target + ":ci",
            "manifest_digest": "sha256:" + hashlib.sha256(target.encode("utf-8")).hexdigest(),
            "config_digest": "sha256:" + hashlib.sha256((target + "-config").encode("utf-8")).hexdigest(),
            "repo_digests": [],
            "labels": {},
            "os": "linux",
            "architecture": "amd64",
        },
        "os_release": {"VERSION_CODENAME": "bookworm"} if packages else {},
        "debian": {
            "present": bool(packages),
            "format": "status" if packages else None,
            "suite": "bookworm" if packages else None,
            "packages": list(packages),
        },
        "npm": {"present": bool(npm_packages), "packages": list(npm_packages)},
        "notices": notices,
        "toolchain": toolchain,
        "binaries": list(binaries),
    }


def debian_package(name, version, architecture="amd64", source_name=None, source_version=None):
    return {
        "name": name,
        "version": version,
        "architecture": architecture,
        "source_name": source_name,
        "source_version": source_version,
    }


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
                debian_package("bash", "5.2.15-2+b13", "amd64", "bash", "5.2.15-2"),
                debian_package("libc6", "2.36-9+deb12u14", "amd64", "glibc", None),
                debian_package("ncurses-base", "6.4-4", "all", "ncurses", None),
            ],
        )

    def test_dpkg_status_empty(self):
        self.assertEqual(inv.parse_dpkg_status(""), [])

    def test_dpkg_control_reads_installed_record_without_status(self):
        # The distroless status.d control files carry no Status field; the
        # file's presence is the installed record.
        record = inv.parse_dpkg_control(
            "Package: tzdata-legacy\n"
            "Version: 2026f-0+deb13u1\n"
            "Architecture: all\n"
            "Source: tzdata\n"
            "Description: legacy timezone data\n"
            " This is a continuation line.\n"
        )
        self.assertEqual(record["name"], "tzdata-legacy")
        self.assertEqual(record["version"], "2026f-0+deb13u1")
        self.assertEqual(record["architecture"], "all")
        self.assertEqual(record["source_name"], "tzdata")
        self.assertIsNone(record["source_version"])

    def test_dpkg_control_keeps_parenthesized_source_version(self):
        record = inv.parse_dpkg_control(
            "Package: bsdutils\nVersion: 1:2.38.1-5+deb12u3\nSource: util-linux (2.38.1-5+deb12u3)\n"
        )
        self.assertEqual(record["source_name"], "util-linux")
        self.assertEqual(record["source_version"], "2.38.1-5+deb12u3")

    def test_dpkg_control_without_package_is_none(self):
        self.assertIsNone(inv.parse_dpkg_control("Version: 1.0-1\nArchitecture: all\n"))

    def test_dpkg_status_d_walks_the_production_layout(self):
        with tempfile.TemporaryDirectory() as root:
            control = Path(root)
            (control / "base-files").write_text(
                "Package: base-files\nVersion: 13.8+deb13u8\nArchitecture: amd64\n", encoding="utf-8"
            )
            (control / "base-files.md5sums").write_text(
                "abc123  usr/share/doc/base-files/copyright\n", encoding="utf-8"
            )
            (control / "tzdata-legacy").write_text(
                "Package: tzdata-legacy\nVersion: 2026f-0+deb13u1\nArchitecture: all\nSource: tzdata\n",
                encoding="utf-8",
            )
            os.symlink("/etc/passwd", os.path.join(root, "escaped"))
            packages = inv.parse_dpkg_status_d(root)
        self.assertEqual([package["name"] for package in packages], ["base-files", "tzdata-legacy"])
        self.assertEqual(packages[1]["source_name"], "tzdata")

    def test_dpkg_status_d_missing_directory_is_empty(self):
        self.assertEqual(inv.parse_dpkg_status_d("/nonexistent/status.d"), [])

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

    def test_module_manifest_parses_path_version(self):
        text = "github.com/fatih/color v1.18.0\nhelm.sh/helm/v3 v3.18.6\n\nmalformed-line\n"
        self.assertEqual(
            inv.parse_module_manifest(text),
            [
                {"module": "github.com/fatih/color", "version": "v1.18.0"},
                {"module": "helm.sh/helm/v3", "version": "v3.18.6"},
            ],
        )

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

    def test_binmu_source_field_yields_the_source_version(self):
        # Debian writes the source version in parentheses for a binNMU binary,
        # so the field is not the source name on its own.
        index = "Package: bash\nArchitecture: amd64\nSource: bash (5.2.15-2)\nVersion: 5.2.15-2+b13\n"
        resolver = inv.SnapshotResolver(FakeSnapshot(index=index).fetch, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "bash", "5.2.15-2+b13")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "bash", "version": "5.2.15-2"})
        self.assertEqual(mapping["how"], "index-exact")

    def test_binmu_source_field_names_the_history_lookup(self):
        index = "Package: bash\nArchitecture: amd64\nSource: bash (5.2.15-2)\nVersion: 5.2.15-2\n"
        fake = FakeSnapshot(index=index, mr={"/mr/package/bash/": mr_json(["5.2.15-2"])})
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "bash", "5.2.15-2+b13")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "bash", "version": "5.2.15-2"})
        self.assertEqual(mapping["reference"]["mr"], "https://snapshot.debian.org/mr/package/bash/")

    def test_index_exact_prefers_installed_source_version(self):
        # The source package does not carry the binary's epoch, so the
        # installed Source field's version is authoritative over the binary
        # version even when the binary version matches the suite index. The
        # mapping is attributed to the installed Source field, not the index.
        index = "Package: bsdutils\nArchitecture: amd64\nSource: util-linux\nVersion: 1:2.38.1-5+deb12u3\n"
        resolver = inv.SnapshotResolver(FakeSnapshot(index=index).fetch, "20261211T000000Z")
        mapping = resolver.map_package(
            "bookworm",
            "amd64",
            "bsdutils",
            "1:2.38.1-5+deb12u3",
            "util-linux",
            "2.38.1-5+deb12u3",
        )
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "util-linux", "version": "2.38.1-5+deb12u3"})
        self.assertEqual(mapping["how"], "installed-source")

    def test_index_exact_installed_source_name_attributed_without_history(self):
        # The tzdata-legacy shape: the installed Source field names the
        # source package and the clean binary version is the source version
        # verbatim, so the index-exact match maps without a history query.
        index = "Package: tzdata-legacy\nArchitecture: all\nSource: tzdata\nVersion: 2026f-0+deb13u1\n"
        fake = FakeSnapshot(index=index)
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        mapping = resolver.map_package("trixie", "amd64", "tzdata-legacy", "2026f-0+deb13u1", "tzdata", None)
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "tzdata", "version": "2026f-0+deb13u1"})
        self.assertEqual(mapping["how"], "installed-source")
        self.assertNotIn("/mr/", "".join(fake.calls))

    def test_index_exact_epoch_version_falls_through_to_history(self):
        # A source package may or may not carry the binary's epoch, so a
        # derivable version without an explicit Source version is verified
        # against the source package history instead of claimed verbatim.
        index = "Package: bsdutils\nArchitecture: amd64\nSource: util-linux\nVersion: 1:2.38.1-5+deb12u3\n"
        fake = FakeSnapshot(index=index, mr={"/mr/package/util-linux/": mr_json(["2.38.1-5+deb12u3"])})
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "bsdutils", "1:2.38.1-5+deb12u3")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "util-linux", "version": "2.38.1-5+deb12u3"})
        self.assertEqual(mapping["how"], "index-source-name-epoch-exact")

    def test_index_exact_binnmu_without_source_version_falls_through_to_history(self):
        index = "Package: bash\nArchitecture: amd64\nVersion: 5.2.15-2+b13\n"
        fake = FakeSnapshot(index=index, mr={"/mr/package/bash/": mr_json(["5.2.15-2"])})
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "bash", "5.2.15-2+b13")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "bash", "version": "5.2.15-2"})
        self.assertEqual(mapping["how"], "index-source-name-binnmu")

    def test_installed_source_field_names_the_source_package(self):
        # The installed Source field is the binary-to-source map of the
        # installed version, so a binary whose name differs from its source
        # package resolves without the suite index.
        fake = FakeSnapshot(index=None, mr={"/mr/package/shadow/": mr_json(["1:4.13+dfsg1-1+deb12u2"])})
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        mapping = resolver.map_package(
            "bookworm",
            "amd64",
            "login",
            "1:4.13+dfsg1-1+deb12u2",
            "shadow",
            None,
        )
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "shadow", "version": "1:4.13+dfsg1-1+deb12u2"})
        self.assertEqual(mapping["how"], "installed-source-exact")

    def test_installed_source_version_wins_over_the_binary_version(self):
        # bsdutils carries the source version in parentheses because the
        # source package does not carry the binary's epoch.
        fake = FakeSnapshot(index=None, mr={"/mr/package/util-linux/": mr_json(["2.38.1-5+deb12u3"])})
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        mapping = resolver.map_package(
            "bookworm",
            "amd64",
            "bsdutils",
            "1:2.38.1-5+deb12u3",
            "util-linux",
            "2.38.1-5+deb12u3",
        )
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "util-linux", "version": "2.38.1-5+deb12u3"})

    def test_arch_all_package_resolves_through_the_image_architecture(self):
        # The Debian archive has no binary-all index; an Architecture: all
        # package is published in the binary-<arch> index of the image.
        index = "Package: ncurses-base\nArchitecture: all\nSource: ncurses\nVersion: 6.4-4\n"
        fake = FakeSnapshot(index=index)
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "ncurses-base", "6.4-4")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "ncurses", "version": "6.4-4"})
        self.assertTrue(any("binary-amd64" in url for url in fake.calls))
        self.assertFalse(any("binary-all" in url for url in fake.calls))

    def test_blank_source_field_falls_back_to_the_binary_name(self):
        index = "Package: foo\nArchitecture: amd64\nSource:\nVersion: 1.0-1\n"
        resolver = inv.SnapshotResolver(FakeSnapshot(index=index).fetch, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "foo", "1.0-1")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "foo", "version": "1.0-1"})

    def test_binnmu_version_resolves_through_history(self):
        mapping = self.resolver.map_package("bookworm", "amd64", "bash", "5.2.15-2+b13")
        self.assertEqual(mapping["status"], "mapped")
        self.assertEqual(mapping["source"], {"name": "bash", "version": "5.2.15-2"})
        self.assertEqual(mapping["how"], "index-source-name-binnmu")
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

    def test_superseded_version_without_history_is_unresolved(self):
        superseded_index = "Package: libc6\nSource: glibc\nVersion: 2.41-12\nArchitecture: amd64\n"
        fake = FakeSnapshot(index=superseded_index, mr={"/mr/package/glibc/": mr_json(["2.44-4"])})
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        mapping = resolver.map_package("bookworm", "amd64", "libc6", "2.36-9+deb12u14")
        self.assertEqual(mapping["status"], "unresolved")
        self.assertIsNone(mapping["source"])
        self.assertTrue(mapping["reason"])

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

    def test_npm_root_skips_symlinked_package_directories(self):
        # A symlinked package directory can point outside the extracted root,
        # so it is never walked or hashed into the inventory.
        self.write("node_modules/real/package.json", json.dumps({"name": "real", "version": "1.0.0"}))
        self.write("outside/package.json", json.dumps({"name": "outside", "version": "2.0.0"}))
        self.write("outside/LICENSE", "leaked")
        os.symlink(str(self.root / "outside"), str(self.root / "node_modules" / "evil"), target_is_directory=True)
        self.write("node_modules/@scope/real/package.json", json.dumps({"name": "@scope/real", "version": "1.0.0"}))
        os.symlink(str(self.root / "outside"), str(self.root / "node_modules" / "@scope" / "evil"), target_is_directory=True)
        packages = inv.parse_npm_root(str(self.root / "node_modules"))
        self.assertEqual({package["name"] for package in packages}, {"real", "@scope/real"})

    def test_npm_root_skips_a_symlinked_manifest(self):
        # package.json itself can be a symlink to a file outside the copied
        # root; opening it through the link would read that file.
        self.write("node_modules/real/package.json", json.dumps({"name": "real", "version": "1.0.0"}))
        self.write("outside/package.json", json.dumps({"name": "outside", "version": "9.9.9"}))
        (self.root / "node_modules" / "evil").mkdir(parents=True)
        os.symlink(
            str(self.root / "outside" / "package.json"),
            str(self.root / "node_modules" / "evil" / "package.json"),
        )
        (self.root / "node_modules" / "@scope").mkdir(parents=True)
        (self.root / "node_modules" / "@scope" / "evil").mkdir()
        os.symlink(
            str(self.root / "outside" / "package.json"),
            str(self.root / "node_modules" / "@scope" / "evil" / "package.json"),
        )
        packages = inv.parse_npm_root(str(self.root / "node_modules"))
        self.assertEqual({package["name"] for package in packages}, {"real"})

    def test_envtest_collection(self):
        # setup-envtest writes <XDG_DATA_HOME>/kubebuilder-envtest/k8s/
        # <version>-<os>-<arch>/, which is what the image bake produces.
        for name in inv.ENVTEST_BINARIES:
            self.write(f"envtest-store/kubebuilder-envtest/k8s/1.37.0-linux-amd64/{name}", "binary")
        sets = inv.collect_envtest(str(self.root / "envtest-store"))
        self.assertEqual(len(sets), 1)
        self.assertEqual(sets[0]["k8s_version"], "1.37.0")
        self.assertEqual(sets[0]["platform"], "1.37.0-linux-amd64")
        self.assertEqual(sets[0]["os"], "linux")
        self.assertEqual(sets[0]["arch"], "amd64")
        self.assertEqual(sorted(b["name"] for b in sets[0]["binaries"]), sorted(inv.ENVTEST_BINARIES))

    def test_envtest_two_platforms(self):
        for arch in ("amd64", "arm64"):
            for name in inv.ENVTEST_BINARIES:
                self.write(f"envtest-store/kubebuilder-envtest/k8s/1.37.0-linux-{arch}/{name}", "binary")
        sets = inv.collect_envtest(str(self.root / "envtest-store"))
        self.assertEqual([asset["arch"] for asset in sets], ["amd64", "arm64"])

    def test_envtest_nestled_platform_dirs_are_not_assets(self):
        # The old k8s/<version>/<platform> shape is not what setup-envtest
        # writes; reading it would invent an empty asset set.
        for name in inv.ENVTEST_BINARIES:
            self.write(f"envtest-store/kubebuilder-envtest/k8s/1.37.0/linux_amd64/{name}", "binary")
        self.assertEqual(inv.collect_envtest(str(self.root / "envtest-store")), [])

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

    def test_missing_debian_database_fails(self):
        document = image_document("manager")
        document["debian"] = {"present": False, "format": None, "suite": None, "packages": []}
        violations = inv.audit_image(document)
        self.assertTrue(any("Debian package database" in problem for problem, _ in violations))

    def test_empty_debian_database_fails(self):
        document = image_document("manager")
        document["debian"]["packages"] = []
        violations = inv.audit_image(document)
        self.assertTrue(any("Debian package database" in problem for problem, _ in violations))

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

    def test_missing_manifest_digest_fails(self):
        document = image_document("coordinator")
        document["image"]["manifest_digest"] = None
        violations = inv.audit_image(document)
        self.assertTrue(any("manifest digest" in problem for problem, _ in violations))

    def test_missing_controller_gen_notice_fails(self):
        document = image_document("coordinator-go")
        document["notices"] = [n for n in document["notices"] if "controller-gen" not in n["path"]]
        violations = inv.audit_image(document)
        self.assertTrue(any("controller-gen/LICENSE" in problem for problem, _ in violations))

    def test_missing_helm_notice_fails(self):
        document = image_document("harness-go")
        document["notices"] = [n for n in document["notices"] if "third-party/helm" not in n["path"]]
        violations = inv.audit_image(document)
        self.assertTrue(any("helm/LICENSE" in problem for problem, _ in violations))

    def test_go_image_without_controller_gen_module_tree_fails(self):
        document = image_document("coordinator-go")
        document["notices"] = [n for n in document["notices"] if "/third-party/controller-gen/modules/" not in n["path"]]
        violations = inv.audit_image(document)
        self.assertTrue(
            any("missing or empty notice file LICENSE for controller-gen module example.com/cg/dep" in problem for problem, _ in violations)
        )

    def test_go_image_without_helm_module_tree_fails(self):
        document = image_document("harness-go")
        document["notices"] = [n for n in document["notices"] if "/third-party/helm/modules/" not in n["path"]]
        violations = inv.audit_image(document)
        self.assertTrue(
            any("missing or empty notice file LICENSE for helm module example.com/helm/dep" in problem for problem, _ in violations)
        )

    def test_go_image_missing_one_module_notice_fails(self):
        document = image_document("coordinator-go")
        document["toolchain"]["controller_gen_modules"].append({"module": "example.com/cg/other", "version": "v1.1.0"})
        document["toolchain"]["controller_gen_notices"].append({"module": "example.com/cg/other", "files": ["NOTICE"]})
        document["notices"].append(
            {
                "path": "/usr/share/doc/courier/third-party/controller-gen/modules/example.com/cg/other/NOTICE",
                "sha256": "0" * 64,
                "size": 4,
            }
        )
        document["notices"] = [
            n for n in document["notices"] if "/third-party/controller-gen/modules/example.com/cg/dep/" not in n["path"]
        ]
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertTrue(
            any("missing or empty notice file LICENSE for controller-gen module example.com/cg/dep" in problem for problem in problems)
        )
        self.assertFalse(any("cg/other" in problem for problem in problems))

    def test_go_image_module_prefix_does_not_satisfy_a_longer_module(self):
        document = image_document("coordinator-go")
        document["toolchain"]["controller_gen_modules"].append({"module": "example.com/cg/dep-extended", "version": "v1.1.0"})
        document["toolchain"]["controller_gen_notices"].append({"module": "example.com/cg/dep-extended", "files": ["LICENSE"]})
        document["notices"] = [
            n for n in document["notices"] if "/third-party/controller-gen/modules/example.com/cg/dep/" not in n["path"]
        ]
        document["notices"].append(
            {
                "path": "/usr/share/doc/courier/third-party/controller-gen/modules/example.com/cg/dep-extended/LICENSE",
                "sha256": "0" * 64,
                "size": 4,
            }
        )
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn("missing or empty notice file LICENSE for controller-gen module example.com/cg/dep", problems)
        self.assertFalse(any("dep-extended" in problem for problem in problems))

    def test_go_image_nested_module_files_do_not_satisfy_the_parent_module(self):
        # The notice files of example.com/lib/sub live under the parent
        # module's directory, but they are the child's files: the parent
        # module still carries no notice file of its own.
        document = image_document("coordinator-go")
        document["toolchain"]["controller_gen_modules"] = [
            {"module": "example.com/lib", "version": "v1.0.0"},
            {"module": "example.com/lib/sub", "version": "v0.1.0"},
        ]
        document["toolchain"]["controller_gen_notices"] = [{"module": "example.com/lib/sub", "files": ["LICENSE"]}]
        document["notices"] = [
            n for n in document["notices"] if "/third-party/controller-gen/modules/example.com/cg/" not in n["path"]
        ]
        document["notices"].append(
            {
                "path": "/usr/share/doc/courier/third-party/controller-gen/modules/example.com/lib/sub/LICENSE",
                "sha256": "0" * 64,
                "size": 4,
            }
        )
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn("no license or notice file recorded for controller-gen module example.com/lib", problems)
        self.assertFalse(any("example.com/lib/sub" in problem for problem in problems))

    def test_go_image_module_without_expected_files_fails(self):
        document = image_document("coordinator-go")
        document["toolchain"]["controller_gen_notices"] = [{"module": "example.com/cg/dep", "files": []}]
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn("no license or notice file recorded for controller-gen module example.com/cg/dep", problems)

    def test_go_image_notice_manifest_naming_an_unlisted_module_fails(self):
        document = image_document("coordinator-go")
        document["toolchain"]["controller_gen_notices"].append({"module": "example.com/cg/other", "files": ["LICENSE"]})
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn(
            "the notice manifest names controller-gen module example.com/cg/other, which the module manifest does not list",
            problems,
        )

    def test_go_image_module_path_with_a_parent_component_fails(self):
        # A recorded module path that walks out of the tool's own notice tree
        # would satisfy the contract with a module the tool does not carry.
        document = image_document("coordinator-go")
        document["toolchain"]["controller_gen_modules"] = [{"module": "example.com/../evil", "version": "v1.0.0"}]
        document["toolchain"]["controller_gen_notices"] = [{"module": "example.com/../evil", "files": ["LICENSE"]}]
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertTrue(any("invalid module path example.com/../evil" in problem for problem in problems))
        self.assertTrue(any("the path has a .. component" in problem for problem in problems))

    def test_go_image_notice_file_path_with_a_parent_component_fails(self):
        document = image_document("coordinator-go")
        document["toolchain"]["controller_gen_notices"] = [{"module": "example.com/cg/dep", "files": ["../../LICENSE"]}]
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertTrue(
            any("invalid path ../../LICENSE for module example.com/cg/dep" in problem for problem in problems)
        )
        # the offending path is not counted as a carried notice file
        self.assertIn("no license or notice file recorded for controller-gen module example.com/cg/dep", problems)

    def test_walk_files_does_not_record_a_symlinked_file(self):
        # A symlinked notice file can point at content outside the tree, so
        # the walk never records it as a carried notice file.
        with tempfile.TemporaryDirectory() as root:
            Path(root, "LICENSE").write_text("notice\n", encoding="utf-8")
            os.symlink(str(Path(root, "LICENSE")), str(Path(root, "COPYING")))
            entries = inv.walk_files(root)
        self.assertEqual([entry["path"] for entry in entries], ["LICENSE"])

    def test_go_image_without_the_notice_manifest_fails(self):
        document = image_document("coordinator-go")
        document["toolchain"]["controller_gen_notices"] = []
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn("no controller-gen notice manifest recorded", problems)

    def test_go_image_empty_expected_notice_file_fails(self):
        document = image_document("coordinator-go")
        for notice in document["notices"]:
            if notice["path"].endswith("/third-party/controller-gen/modules/example.com/cg/dep/LICENSE"):
                notice["size"] = 0
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn("missing or empty notice file LICENSE for controller-gen module example.com/cg/dep", problems)

    def test_go_image_without_recorded_modules_fails(self):
        document = image_document("harness-go")
        document["toolchain"]["helm_modules"] = []
        document["notices"] = [n for n in document["notices"] if "/third-party/helm/modules/" not in n["path"]]
        violations = inv.audit_image(document)
        self.assertTrue(any("no helm modules recorded" in problem for problem, _ in violations))

    def test_missing_controller_gen_modules_manifest_fails(self):
        document = image_document("coordinator-go")
        document["notices"] = [n for n in document["notices"] if not n["path"].endswith("controller-gen/modules.txt")]
        violations = inv.audit_image(document)
        self.assertTrue(any("controller-gen/modules.txt" in problem for problem, _ in violations))

    def test_missing_helm_modules_manifest_fails(self):
        document = image_document("harness-go")
        document["notices"] = [n for n in document["notices"] if not n["path"].endswith("helm/modules.txt")]
        violations = inv.audit_image(document)
        self.assertTrue(any("helm/modules.txt" in problem for problem, _ in violations))

    def test_coordinator_contract_does_not_require_the_go_tool_notices(self):
        document = image_document("coordinator")
        self.assertEqual(inv.audit_image(document), [])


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
        self.assertEqual(len(debian), 3)
        libc6 = next(row for row in debian if row["name"] == "libc6")
        self.assertEqual(libc6["source"], {"name": "glibc", "version": "2.36-9+deb12u14"})
        self.assertEqual(sorted(libc6["images"]), ["coordinator", "coordinator-go", "harness"])
        bash = next(row for row in debian if row["name"] == "bash")
        self.assertEqual(bash["source"], {"name": "bash", "version": "5.2.15-2"})
        base_files = next(row for row in debian if row["name"] == "base-files")
        self.assertEqual(base_files["source"], {"name": "base-files", "version": "13.8"})
        self.assertEqual(sorted(base_files["images"]), ["harness-go", "manager"])
        self.assertEqual(inventory["debian_source_mapping"]["mapped"], 3)
        self.assertEqual(inventory["snapshot"]["timestamp"], "20261211T000000Z")

    def test_arch_all_package_maps_through_the_image_architecture(self):
        # The Debian archive has no binary-all index, so the merge reads the
        # suite index for the image's own architecture.
        index = "Package: ncurses-base\nArchitecture: all\nSource: ncurses\nVersion: 6.4-4\n"
        fake = FakeSnapshot(index=index)
        resolver = inv.SnapshotResolver(fake.fetch, "20261211T000000Z")
        documents = self.documents()
        for document in documents:
            document["debian"]["packages"] = []
        documents[1]["debian"]["packages"] = [debian_package("ncurses-base", "6.4-4", "all", "ncurses")]
        inventory = inv.build_inventory(documents, resolver, str(REPO), ALL_TARGETS)
        row = next(row for row in inventory["packages"]["debian"] if row["name"] == "ncurses-base")
        self.assertEqual(row["source"], {"name": "ncurses", "version": "6.4-4"})
        self.assertEqual(row["architecture"], "all")
        self.assertEqual(row["source_name"], "ncurses")
        self.assertTrue(any("binary-amd64" in url for url in fake.calls))
        self.assertFalse(any("binary-all" in url for url in fake.calls))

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

    def test_mapping_disabled_warns_instead_of_failing(self):
        inventory = inv.build_inventory(self.documents(), None, str(REPO), ALL_TARGETS)
        self.assertTrue(inventory["audit"]["passed"])
        self.assertTrue(any("mapping was disabled" in warning for warning in inventory["audit"]["warnings"]))

    def test_unmapped_debian_package_fails_the_audit(self):
        documents = self.documents()
        documents[1]["debian"]["packages"] = [debian_package("unobtainium", "1.0")]
        inventory = inv.build_inventory(documents, self.resolver, str(REPO), ALL_TARGETS)
        self.assertFalse(inventory["audit"]["passed"])
        failure = next(f for f in inventory["audit"]["failures"] if "unobtainium" in f["problem"])
        self.assertIn("no exact source version", failure["problem"])
        self.assertIn("unobtainium", failure["action"])

    def test_images_record_the_manifest_digest(self):
        inventory = inv.build_inventory(self.documents(), self.resolver, str(REPO), ALL_TARGETS)
        by_target = {image["target"]: image for image in inventory["images"]}
        self.assertEqual(by_target["manager"]["digest"], image_document("manager")["image"]["manifest_digest"])
        self.assertEqual(by_target["manager"]["digest_kind"], "manifest")
        self.assertTrue(by_target["manager"]["config_digest"].startswith("sha256:"))
        self.assertEqual(by_target["manager"]["repo_digests"], [])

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


class DockerExtractTests(unittest.TestCase):
    """Extract against a fake docker CLI, with a rootfs fixture as the image.

    The fake reproduces the two shapes of real docker output that the extractor
    depends on: `docker image inspect` prints a JSON array, while
    `--format '{{json .}}'` prints one bare object, so a regression to the
    template form fails here. It words a missing path differently for the
    directory and file forms, as docker does across versions and storage
    backends, because the extractor must not read that wording. It copies
    symlinks as symlinks, as docker cp does, so a symlinked notice file stays
    a symlink in the extracted tree.
    """

    FAKE_DOCKER = r'''
import json
import os
import shutil
import sys

state = json.load(open(os.environ["FAKE_DOCKER_STATE"], encoding="utf-8"))
with open(os.environ["FAKE_DOCKER_LOG"], "a", encoding="utf-8") as log:
    log.write(" ".join(sys.argv[1:]) + "\n")
argv = sys.argv[1:]


def err(message):
    sys.stderr.write(message + "\n")
    raise SystemExit(1)


if argv[:2] == ["image", "inspect"]:
    if "--format" in argv:
        print(json.dumps(state["inspect"][0]))
    else:
        print(json.dumps(state["inspect"], indent=4))
    raise SystemExit(0)
if argv[0] == "create":
    print("cafebabe0001")
    raise SystemExit(0)
if argv[0] == "rm":
    raise SystemExit(0)
if argv[0] == "cp":
    container, _, path = argv[1].partition(":")
    dest = argv[2]
    if container != "cafebabe0001":
        err("Error: No such container: " + container)
    contents = path.endswith("/.")
    if contents:
        path = path[:-2]
    source = os.path.join(state["rootfs"], path.lstrip("/"))
    if not os.path.exists(source):
        if contents:
            err("Error: No such container:path: " + container + ":" + path)
        err("Error: Could not copy source path " + path)
    if contents:
        shutil.copytree(source, dest, dirs_exist_ok=True, symlinks=True)
    elif os.path.isdir(source):
        shutil.copytree(source, os.path.join(dest, os.path.basename(path)), symlinks=True)
    else:
        shutil.copy(source, dest, follow_symlinks=False)
    raise SystemExit(0)
err("fake docker: unsupported arguments " + " ".join(argv))
'''

    IMAGE_INFO = [
        {
            "Id": "sha256:aaaa",
            "RepoDigests": ["ghcr.io/misospace/courier/manager@sha256:aaaa"],
            "Config": {"Labels": {"org.opencontainers.image.licenses": "AGPL-3.0-only"}},
            "Os": "linux",
            "Architecture": "amd64",
        }
    ]

    GO_TOOLCHAIN = {
        "usr/local/go/VERSION": "go1.27.5",
        "usr/local/share/courier/tools/.tool-pins": "controller-gen v0.16.5\nsetup-envtest release-0.25\n",
        "usr/local/share/courier/tools/bin/controller-gen": "cg",
        "usr/local/share/courier/envtest-store/kubebuilder-envtest/k8s/1.37.0-linux-amd64/etcd": "etcd",
        "usr/local/share/courier/envtest-store/kubebuilder-envtest/k8s/1.37.0-linux-amd64/kube-apiserver": "apiserver",
        "usr/local/share/courier/envtest-store/kubebuilder-envtest/k8s/1.37.0-linux-amd64/kubectl": "kubectl",
        "usr/local/share/courier/mise-data/installs/go/1.27.5/bin/go": "go",
    }

    CONTRACT_DOCS = {
        "usr/share/doc/courier/LICENSE": "AGPL",
        "usr/share/doc/courier/NOTICE": "notice",
        "usr/share/doc/courier/LICENSES/Apache-2.0.txt": "apache",
        "usr/share/doc/courier/third-party/go/go/LICENSE": "go",
        "usr/share/doc/courier/third-party/go/go/PATENTS": "patents",
        "usr/share/doc/courier/third-party/go/modules/example.com/mod/LICENSE": "dep",
        "usr/share/doc/courier/third-party/mise/LICENSE": "mise",
        "usr/share/doc/courier/third-party/opencode/LICENSE": "opencode",
        "usr/share/doc/courier/third-party/git/COPYING": "git",
        "usr/share/doc/courier/third-party/git/git-v2.47.3.tar.gz": "tarball",
        "usr/share/doc/courier/third-party/controller-gen/LICENSE": "controller-gen",
        "usr/share/doc/courier/third-party/controller-gen/modules.txt": "example.com/cg/dep v1.0.0\n",
        "usr/share/doc/courier/third-party/controller-gen/notices.txt": "example.com/cg/dep LICENSE\n",
        "usr/share/doc/courier/third-party/controller-gen/modules/example.com/cg/dep/LICENSE": "cg dep",
        "usr/share/doc/courier/third-party/helm/LICENSE": "helm",
        "usr/share/doc/courier/third-party/helm/modules.txt": "example.com/helm/dep v2.0.0\n",
        "usr/share/doc/courier/third-party/helm/notices.txt": "example.com/helm/dep LICENSE\n",
        "usr/share/doc/courier/third-party/helm/modules/example.com/helm/dep/LICENSE": "helm dep",
    }

    MANIFEST_DIGEST = "sha256:" + "b" * 64

    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.root = Path(self.work.name)
        self.addCleanup(self.work.cleanup)
        stub = self.root / "docker-stub.py"
        stub.write_text(self.FAKE_DOCKER, encoding="utf-8")
        bin_dir = self.root / "bin"
        bin_dir.mkdir()
        wrapper = bin_dir / "docker"
        wrapper.write_text(f"#!/bin/sh\nexec {sys.executable} {stub} \"$@\"\n", encoding="utf-8")
        wrapper.chmod(0o755)
        self.bin_dir = bin_dir
        self.state = self.root / "state.json"
        self.log = self.root / "calls.log"
        self.invocations = []

    def extract(self, target, files, manifest_digest=None, links=None):
        for relative, content in files.items():
            path = self.root / "rootfs" / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
        for relative, target_path in (links or {}).items():
            path = self.root / "rootfs" / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            os.symlink(target_path, path)
        self.state.write_text(
            json.dumps({"rootfs": str(self.root / "rootfs"), "inspect": self.IMAGE_INFO}),
            encoding="utf-8",
        )
        out = self.root / "out.json"
        env = dict(
            os.environ,
            PATH=os.pathsep.join([str(self.bin_dir), os.environ.get("PATH", "")]),
            FAKE_DOCKER_STATE=str(self.state),
            FAKE_DOCKER_LOG=str(self.log),
        )
        digest = self.MANIFEST_DIGEST if manifest_digest is None else manifest_digest
        result = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "extract",
                "--target",
                target,
                "--ref",
                target + ":ci",
                "--manifest-digest",
                digest,
                "--out",
                str(out),
            ],
            capture_output=True,
            text=True,
            cwd=str(REPO),
            env=env,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        document = json.loads(out.read_text(encoding="utf-8"))
        self.invocations = self.log.read_text(encoding="utf-8").splitlines()
        self.log.unlink()
        return document

    def test_extract_reads_the_image_document(self):
        files = dict(self.CONTRACT_DOCS)
        files.update(self.GO_TOOLCHAIN)
        files["var/lib/dpkg/status"] = DPKG_STATUS
        files["etc/os-release"] = 'PRETTY_NAME="Debian GNU/Linux 12 (bookworm)"\nVERSION_CODENAME=bookworm\n'
        files["usr/local/lib/node_modules/opencode-ai/package.json"] = json.dumps(
            {"name": "opencode-ai", "version": "1.18.31", "license": "MIT"}
        )
        files["usr/local/lib/node_modules/opencode-ai/LICENSE"] = "MIT fixture"
        files["usr/local/bin/courier-worker"] = "worker"
        files["manager"] = "manager"
        document = self.extract("coordinator-go", files)

        self.assertEqual(document["schema"], inv.SCHEMA_IMAGE)
        self.assertEqual(document["image"]["manifest_digest"], self.MANIFEST_DIGEST)
        self.assertEqual(document["image"]["config_digest"], "sha256:aaaa")
        self.assertEqual(document["image"]["architecture"], "amd64")
        self.assertEqual(document["image"]["labels"]["org.opencontainers.image.licenses"], "AGPL-3.0-only")
        self.assertEqual(document["image"]["repo_digests"], self.IMAGE_INFO[0]["RepoDigests"])
        self.assertEqual(document["os_release"]["VERSION_CODENAME"], "bookworm")
        self.assertTrue(document["debian"]["present"])
        self.assertEqual(document["debian"]["format"], "status")
        self.assertEqual(document["debian"]["suite"], "bookworm")
        self.assertEqual(
            [package["name"] for package in document["debian"]["packages"]],
            ["bash", "libc6", "ncurses-base"],
        )
        self.assertEqual(
            [package["source_name"] for package in document["debian"]["packages"]],
            ["bash", "glibc", "ncurses"],
        )
        self.assertEqual(document["npm"]["packages"][0]["name"], "opencode-ai")
        self.assertEqual(len(document["npm"]["packages"][0]["license_files"]), 1)
        self.assertEqual(len(document["notices"]), len(self.CONTRACT_DOCS))
        self.assertTrue(all(entry["path"].startswith("/usr/share/doc/courier/") for entry in document["notices"]))
        self.assertIn("/usr/share/doc/courier/third-party/git/git-v2.47.3.tar.gz", {entry["path"] for entry in document["notices"]})
        paths = [entry["path"] for entry in document["binaries"]]
        self.assertEqual(paths, ["/manager", "/usr/local/bin/courier-worker"])
        self.assertEqual(document["toolchain"]["go_version"], "go1.27.5")
        self.assertEqual(document["toolchain"]["tool_pins"], {"controller-gen": "v0.16.5", "setup-envtest": "release-0.25"})
        self.assertEqual(
            [binary["name"] for asset in document["toolchain"]["envtest"] for binary in asset["binaries"]],
            list(inv.ENVTEST_BINARIES),
        )
        self.assertEqual(
            [(asset["k8s_version"], asset["os"], asset["arch"]) for asset in document["toolchain"]["envtest"]],
            [("1.37.0", "linux", "amd64")],
        )
        self.assertEqual(document["toolchain"]["mise_installs"], ["go", "go/1.27.5"])
        self.assertEqual(
            [entry["path"] for entry in document["toolchain"]["repo_binaries"]],
            ["/usr/local/share/courier/tools/bin/controller-gen"],
        )
        self.assertEqual(
            document["toolchain"]["controller_gen_modules"],
            [{"module": "example.com/cg/dep", "version": "v1.0.0"}],
        )
        self.assertEqual(
            document["toolchain"]["helm_modules"],
            [{"module": "example.com/helm/dep", "version": "v2.0.0"}],
        )
        self.assertEqual(
            document["toolchain"]["controller_gen_notices"],
            [{"module": "example.com/cg/dep", "files": ["LICENSE"]}],
        )
        self.assertEqual(
            document["toolchain"]["helm_notices"],
            [{"module": "example.com/helm/dep", "files": ["LICENSE"]}],
        )
        notice_paths = {entry["path"] for entry in document["notices"]}
        self.assertIn("/usr/share/doc/courier/third-party/controller-gen/modules/example.com/cg/dep/LICENSE", notice_paths)
        self.assertIn("/usr/share/doc/courier/third-party/helm/modules/example.com/helm/dep/LICENSE", notice_paths)
        self.assertEqual(document["copy_errors"], [])
        self.assertEqual(inv.audit_image(document), [])

    def test_extract_does_not_record_a_symlinked_notice_file(self):
        # docker cp copies a symlink as a symlink, so a notice file that is a
        # symlink stays out of the inventory and the audit fails it as the
        # missing notice file it effectively is.
        files = dict(self.CONTRACT_DOCS)
        files.update(self.GO_TOOLCHAIN)
        files["var/lib/dpkg/status"] = DPKG_STATUS
        files["etc/os-release"] = 'PRETTY_NAME="Debian GNU/Linux 12 (bookworm)"\nVERSION_CODENAME=bookworm\n'
        files["usr/share/doc/courier/third-party/controller-gen/notices.txt"] = (
            "example.com/cg/dep LICENSE\nexample.com/cg/dep COPYING\n"
        )
        files["manager"] = "manager"
        links = {
            "usr/share/doc/courier/third-party/controller-gen/modules/example.com/cg/dep/COPYING": (
                "/usr/share/doc/courier/LICENSE"
            ),
        }
        document = self.extract("coordinator-go", files, links=links)

        paths = {entry["path"] for entry in document["notices"]}
        self.assertNotIn(
            "/usr/share/doc/courier/third-party/controller-gen/modules/example.com/cg/dep/COPYING",
            paths,
        )
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn(
            "missing or empty notice file COPYING for controller-gen module example.com/cg/dep",
            problems,
        )

    def test_extract_does_not_read_a_symlinked_module_manifest(self):
        # docker cp copies a symlink as a symlink, so a manifest that is a
        # symlink would be read from outside the tool's own notice tree. The
        # manifest is not read, so the audit fails it as the missing manifest
        # it effectively is.
        files = dict(self.CONTRACT_DOCS)
        files.update(self.GO_TOOLCHAIN)
        files["var/lib/dpkg/status"] = DPKG_STATUS
        files["etc/os-release"] = 'PRETTY_NAME="Debian GNU/Linux 12 (bookworm)"\nVERSION_CODENAME=bookworm\n'
        files["manager"] = "manager"
        del files["usr/share/doc/courier/third-party/controller-gen/modules.txt"]
        links = {
            "usr/share/doc/courier/third-party/controller-gen/modules.txt": "../helm/modules.txt",
        }
        document = self.extract("coordinator-go", files, links=links)

        self.assertEqual(document["toolchain"]["controller_gen_modules"], [])
        self.assertEqual(
            document["toolchain"]["helm_modules"],
            [{"module": "example.com/helm/dep", "version": "v2.0.0"}],
        )
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn("no controller-gen modules recorded", problems)
        self.assertIn(
            {
                "path": "/usr/share/doc/courier/third-party/controller-gen/modules.txt",
                "error": "the manifest is a symlink",
            },
            document["copy_errors"],
        )

    def test_extract_does_not_read_a_symlinked_notice_manifest(self):
        files = dict(self.CONTRACT_DOCS)
        files.update(self.GO_TOOLCHAIN)
        files["var/lib/dpkg/status"] = DPKG_STATUS
        files["etc/os-release"] = 'PRETTY_NAME="Debian GNU/Linux 12 (bookworm)"\nVERSION_CODENAME=bookworm\n'
        files["manager"] = "manager"
        del files["usr/share/doc/courier/third-party/controller-gen/notices.txt"]
        links = {
            "usr/share/doc/courier/third-party/controller-gen/notices.txt": "../helm/notices.txt",
        }
        document = self.extract("coordinator-go", files, links=links)

        self.assertEqual(document["toolchain"]["controller_gen_notices"], [])
        self.assertEqual(
            document["toolchain"]["helm_notices"],
            [{"module": "example.com/helm/dep", "files": ["LICENSE"]}],
        )
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn("no controller-gen notice manifest recorded", problems)

    def test_extract_does_not_read_through_a_symlinked_tool_directory(self):
        # The tool's own notice tree must be a real directory in the image, so
        # a symlinked one does not hand another directory's manifest to the
        # tool it stands in for.
        files = dict(self.CONTRACT_DOCS)
        files.update(self.GO_TOOLCHAIN)
        files["var/lib/dpkg/status"] = DPKG_STATUS
        files["etc/os-release"] = 'PRETTY_NAME="Debian GNU/Linux 12 (bookworm)"\nVERSION_CODENAME=bookworm\n'
        files["manager"] = "manager"
        for relative in list(files):
            if relative.startswith("usr/share/doc/courier/third-party/controller-gen/"):
                del files[relative]
        links = {
            "usr/share/doc/courier/third-party/controller-gen": "helm",
        }
        document = self.extract("coordinator-go", files, links=links)

        self.assertEqual(document["toolchain"]["controller_gen_modules"], [])
        self.assertEqual(document["toolchain"]["controller_gen_notices"], [])
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn("no controller-gen modules recorded", problems)
        self.assertIn("no controller-gen notice manifest recorded", problems)

    def test_extract_records_a_non_directory_manifest_ancestor(self):
        # A manifest under a parent component that is not a directory cannot
        # resolve inside the document tree; the extractor records that as a
        # confinement failure instead of an absent manifest with no reason.
        files = dict(self.CONTRACT_DOCS)
        files.update(self.GO_TOOLCHAIN)
        files["var/lib/dpkg/status"] = DPKG_STATUS
        files["etc/os-release"] = 'PRETTY_NAME="Debian GNU/Linux 12 (bookworm)"\nVERSION_CODENAME=bookworm\n'
        files["manager"] = "manager"
        for relative in list(files):
            if relative.startswith("usr/share/doc/courier/third-party/controller-gen/"):
                del files[relative]
        files["usr/share/doc/courier/third-party/controller-gen"] = "not a directory"
        document = self.extract("coordinator-go", files)

        self.assertEqual(document["toolchain"]["controller_gen_modules"], [])
        self.assertEqual(document["toolchain"]["controller_gen_notices"], [])
        problems = [problem for problem, _ in inv.audit_image(document)]
        self.assertIn("no controller-gen modules recorded", problems)
        self.assertIn("no controller-gen notice manifest recorded", problems)
        self.assertIn(
            {
                "path": "/usr/share/doc/courier/third-party/controller-gen/modules.txt",
                "error": "the manifest lies behind a non-directory component",
            },
            document["copy_errors"],
        )

    def test_extract_reads_the_distroless_status_database(self):
        # The distroless manager image carries the dpkg database as per-package
        # control files under /var/lib/dpkg/status.d, with .md5sums sidecars
        # and no combined status document.
        files = dict(self.CONTRACT_DOCS)
        files["var/lib/dpkg/status.d/base-files"] = (
            "Package: base-files\nVersion: 13.8+deb13u8\nArchitecture: amd64\n"
        )
        files["var/lib/dpkg/status.d/base-files.md5sums"] = (
            "abc123  usr/share/doc/base-files/copyright\n"
        )
        files["var/lib/dpkg/status.d/tzdata-legacy"] = (
            "Package: tzdata-legacy\nVersion: 2026f-0+deb13u1\nArchitecture: all\nSource: tzdata\n"
        )
        files["etc/os-release"] = 'PRETTY_NAME="Debian GNU/Linux 13 (trixie)"\nVERSION_CODENAME=trixie\n'
        files["manager"] = "manager"
        document = self.extract("manager", files)

        self.assertTrue(document["debian"]["present"])
        self.assertEqual(document["debian"]["format"], "status.d")
        self.assertEqual(document["debian"]["suite"], "trixie")
        self.assertEqual(
            [package["name"] for package in document["debian"]["packages"]],
            ["base-files", "tzdata-legacy"],
        )
        self.assertEqual(document["debian"]["packages"][1]["source_name"], "tzdata")
        # the combined status document is absent in this layout, and the
        # probe records that fact rather than failing
        self.assertIn("/var/lib/dpkg/status", {entry["path"] for entry in document["copy_errors"]})
        self.assertEqual(inv.audit_image(document), [])

    def test_extract_records_absent_layout_paths(self):
        files = {"etc/os-release": 'VERSION_CODENAME="trixie"\n'}
        files.update(self.CONTRACT_DOCS)
        files["manager"] = "manager"
        document = self.extract("manager", files)

        self.assertFalse(document["debian"]["present"])
        self.assertEqual(document["debian"]["packages"], [])
        self.assertFalse(document["npm"]["present"])
        self.assertIsNone(document["toolchain"]["go_version"])
        self.assertEqual(document["toolchain"]["envtest"], [])
        self.assertEqual([entry["path"] for entry in document["binaries"]], ["/manager"])
        absent = {entry["path"] for entry in document["copy_errors"]}
        self.assertEqual(
            absent,
            {
                "/var/lib/dpkg/status",
                "/var/lib/dpkg/status.d",
                "/usr/local/lib/node_modules",
                "/usr/local/go/VERSION",
                inv.TOOLS_DIR,
                "/usr/local/share/courier/envtest-store",
                "/usr/local/share/courier/mise-data/installs",
                "/usr/local/bin",
            },
        )
        self.assertTrue(all(entry["error"] for entry in document["copy_errors"]))

    def test_extract_removes_its_container(self):
        document = self.extract("manager", {"etc/os-release": "VERSION_CODENAME=trixie\n"})
        self.assertEqual(document["target"], "manager")
        self.assertIn("create manager:ci", self.invocations)
        self.assertIn("rm cafebabe0001", self.invocations)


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
        result = run_cli(
            "extract",
            "--target",
            "manager",
            "--ref",
            "courier:ci",
            "--manifest-digest",
            "sha256:" + "b" * 64,
            "--out",
            str(self.root / "out.json"),
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertNotIn("Traceback", result.stderr)

    def test_extract_requires_a_manifest_digest(self):
        result = run_cli("extract", "--target", "manager", "--ref", "courier:ci", "--out", str(self.root / "out.json"))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--manifest-digest", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_extract_rejects_a_malformed_manifest_digest(self):
        result = run_cli(
            "extract",
            "--target",
            "manager",
            "--ref",
            "courier:ci",
            "--manifest-digest",
            "not-a-digest",
            "--out",
            str(self.root / "out.json"),
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("is not a sha256 digest", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_merge_fails_when_an_image_carries_no_manifest_digest(self):
        document = image_document("manager")
        document["image"]["manifest_digest"] = None
        self.write_documents([document])
        result = run_cli(
            "merge", "--in", str(self.root), "--no-map", "--repo", str(REPO), "--out", str(self.root / "out.json")
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("manifest digest", result.stderr)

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