#!/usr/bin/env python3
"""Hermetic tests for hack/package-third-party-source.py using local file:// fixtures."""

import gzip
import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest
import urllib.request
import zipfile
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SCRIPT = REPO / "hack" / "package-third-party-source.py"

GPL_TEXT = b"GNU GENERAL PUBLIC LICENSE\nVersion 3, 29 June 2007\n(fixture)\n"
LGPL_TEXT = b"GNU LIBRARY GENERAL PUBLIC LICENSE\n(fixture)\n"
MIT_TEXT = b"MIT License\n(fixture)\n"
COPYRIGHT_TEXT = b"Format: https://www.debian.org/doc/packaging-manuals/copyright-format/1.0/\nFiles: *\nCopyright: fixture\nLicense: GPL-3.0-or-later\n"


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 16), b""):
            digest.update(chunk)
    return digest.hexdigest()


def file_url(path):
    return "file://" + urllib.request.pathname2url(str(path))


def add_bytes(tar, name, data):
    info = tarfile.TarInfo(name)
    info.size = len(data)
    info.mode = 0o644
    tar.addfile(info, io.BytesIO(data))


def make_tar_gz(path, members):
    with tarfile.open(path, "w:gz") as tar:
        for name, data in members:
            add_bytes(tar, name, data)


def make_tar_xz(path, members):
    with tarfile.open(path, "w:xz") as tar:
        for name, data in members:
            add_bytes(tar, name, data)


def write_dsc(path, payload, signed=True):
    armored = [
        "-----BEGIN PGP SIGNED MESSAGE-----",
        "Hash: SHA256",
        "",
        *payload,
        "-----BEGIN PGP SIGNATURE-----",
        "",
        "ZmFrZQ==",
        "-----END PGP SIGNATURE-----",
    ]
    path.write_text("\n".join(armored if signed else payload) + "\n", encoding="utf-8")
    return path


def make_debian(work, name="bash", version="5.2.15-2+b13", upstream="5.2.15", copyright_text=COPYRIGHT_TEXT, orig_license=GPL_TEXT, orig_copyright=None, signed=True):
    orig = work / f"{name}_{upstream}.orig.tar.gz"
    members = [(f"{name}-{upstream}/Makefile", b"all:\n")]
    if orig_license is not None:
        members.append((f"{name}-{upstream}/COPYING", orig_license))
    if orig_copyright is not None:
        members.append((f"{name}-{upstream}/debian/copyright", orig_copyright))
    make_tar_gz(orig, members)
    signature = work / f"{name}_{upstream}.orig.tar.gz.asc"
    signature.write_bytes(b"-----BEGIN PGP SIGNATURE-----\nZmFrZQ==\n-----END PGP SIGNATURE-----\n")
    patch = work / f"{name}_{version}.debian.tar.xz"
    patch_members = [("debian/rules", b"#!/usr/bin/make -f\n")]
    if copyright_text is not None:
        patch_members.append(("debian/copyright", copyright_text))
    make_tar_xz(patch, members=patch_members)
    dsc = work / f"{name}_{version}.dsc"
    payload = [
        "Format: 3.0 (quilt)",
        f"Source: {name}",
        f"Version: {version}",
        "Architecture: amd64",
        "",
        "Files:",
    ]
    for path in (orig, signature, patch):
        data = path.read_bytes()
        payload.append(
            f" {hashlib.md5(data).hexdigest()} {hashlib.sha1(data).hexdigest()} {sha256_bytes(data)} {len(data)} {path.name}"
        )
    payload.append("Checksums-Sha256:")
    for path in (orig, signature, patch):
        data = path.read_bytes()
        payload.append(f" {sha256_bytes(data)} {len(data)} {path.name}")
    write_dsc(dsc, payload, signed=signed)
    return {
        "name": name,
        "version": version,
        "kind": "debian",
        "license": "GPL-3.0-or-later",
        "artifacts": [{"url": file_url(dsc), "sha256": sha256_file(dsc)}],
    }


def make_debian_native(work, name="netbase", version="6.6", root="work", copyright_text=COPYRIGHT_TEXT, signed=True):
    """A native (3.0 native) Debian source: one <name>_<version>.tar.xz carrying debian/copyright."""
    tarball = work / f"{name}_{version}.tar.xz"
    members = [(f"{root}/debian/control", b"Source: netbase\n"), (f"{root}/etc/services", b"# services\n")]
    if copyright_text is not None:
        members.append((f"{root}/debian/copyright", copyright_text))
    make_tar_xz(tarball, members=members)
    dsc = work / f"{name}_{version}.dsc"
    data = tarball.read_bytes()
    payload = [
        "Format: 3.0 (native)",
        f"Source: {name}",
        f"Version: {version}",
        "Architecture: all",
        "",
        "Checksums-Sha256:",
        f" {sha256_bytes(data)} {len(data)} {tarball.name}",
    ]
    write_dsc(dsc, payload, signed=signed)
    return {
        "name": name,
        "version": version,
        "kind": "debian",
        "license": "GPL-3.0-or-later",
        "artifacts": [{"url": file_url(dsc), "sha256": sha256_file(dsc)}],
    }


def make_npm(work, name="opencode-linux-x64", version="1.0.0", license_text=MIT_TEXT):
    path = work / f"{name}-{version}.tgz"
    members = [("package/index.js", b"module.exports = 1;\n")]
    if license_text is not None:
        members.append(("package/LICENSE", license_text))
    make_tar_gz(path, members)
    return {
        "name": name,
        "version": version,
        "kind": "npm",
        "license": "MIT",
        "artifacts": [{"url": file_url(path), "sha256": sha256_file(path)}],
    }


def make_go_tar(work, name="make", version="4.3"):
    path = work / f"{name}-{version}.tar.gz"
    make_tar_gz(path, [(f"{name}-{version}/Makefile.am", b"bin_PROGRAMS = make\n"), (f"{name}-{version}/COPYING", GPL_TEXT)])
    return {
        "name": name,
        "version": version,
        "kind": "go",
        "license": "GPL-3.0-or-later",
        "artifacts": [{"url": file_url(path), "sha256": sha256_file(path)}],
    }


def make_go_zip(work, name="gostaticcheck", version="1.0.0"):
    path = work / f"{name}-{version}.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(f"{name}-{version}/main.go", b"package main\n")
        archive.writestr(f"{name}-{version}/LICENSE", MIT_TEXT)
    return {
        "name": name,
        "version": version,
        "kind": "go",
        "license": "MIT",
        "artifacts": [{"url": file_url(path), "sha256": sha256_file(path)}],
    }


def make_go_module_zip(work, module="github.com/example/tool", version="v1.2.3"):
    """A Go module zip: every member lives under <module>@<version>/."""
    path = work / "module.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(f"{module}@{version}/main.go", b"package main\n")
        archive.writestr(f"{module}@{version}/LICENSE", MIT_TEXT)
    return {
        "name": "tool",
        "version": "1.2.3",
        "kind": "go",
        "license": "MIT",
        "artifacts": [{"url": file_url(path), "sha256": sha256_file(path)}],
    }


def make_relinked_lgpl(work, name="libfoo", version="2.4-1", upstream="2.4"):
    entry = make_debian(work, name=name, version=version, upstream=upstream, orig_license=LGPL_TEXT)
    deb = work / f"{name}1_{version}_amd64.deb"
    deb.write_bytes(b"!<arch>\nfixture-shared-library-payload\n")
    entry["relink"] = True
    entry["license"] = "LGPL-2.1-or-later"
    entry["relink_artifacts"] = [{"url": file_url(deb), "sha256": sha256_file(deb)}]
    return entry


def write_manifest(work, entries, release="v0.1.30"):
    manifest = {"schema": "courier-third-party-source-manifest/v1", "release": release, "components": entries}
    path = work / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return path


def run_assembler(manifest, output, env=None):
    child_env = dict(os.environ)
    if env:
        child_env.update(env)
    return subprocess.run(
        [sys.executable, str(SCRIPT), str(manifest), str(output)],
        capture_output=True,
        text=True,
        env=child_env,
    )


def tar_member_names(path):
    with tarfile.open(path, "r:gz") as archive:
        return sorted(archive.getnames())


def tar_extract(path, name):
    with tarfile.open(path, "r:gz") as archive:
        return archive.extractfile(name).read()


class AssemblerTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.work = Path(tmp.name)
        self.out = self.work / "dist" / "courier-third-party-source-v0.1.30.tar.gz"

    def full_entries(self):
        return [
            make_debian(self.work),
            make_npm(self.work),
            make_go_tar(self.work),
            make_go_zip(self.work),
            make_relinked_lgpl(self.work),
        ]

    def assemble(self, entries, env=None):
        manifest = write_manifest(self.work, entries)
        result = run_assembler(manifest, self.out, env)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result

    def assert_failure(self, entries, needle, env=None):
        manifest = write_manifest(self.work, entries)
        result = run_assembler(manifest, self.out, env)
        self.assertNotEqual(result.returncode, 0, f"expected failure, stdout: {result.stdout}")
        self.assertIn(needle, result.stderr, result.stderr)

    def test_structure_and_license_texts(self):
        self.assemble(self.full_entries(), env={"SOURCE_DATE_EPOCH": "1700000000"})
        names = tar_member_names(self.out)
        root = "courier-third-party-source-v0.1.30"
        for expected in [
            f"{root}/README.md",
            f"{root}/manifest.json",
            f"{root}/components/debian/bash/5.2.15-2+b13/bash_5.2.15-2+b13.dsc",
            f"{root}/components/debian/bash/5.2.15-2+b13/bash_5.2.15.orig.tar.gz",
            f"{root}/components/debian/bash/5.2.15-2+b13/bash_5.2.15.orig.tar.gz.asc",
            f"{root}/components/debian/bash/5.2.15-2+b13/bash_5.2.15-2+b13.debian.tar.xz",
            f"{root}/components/debian/bash/5.2.15-2+b13/licenses/debian_copyright",
            f"{root}/components/debian/bash/5.2.15-2+b13/licenses/bash-5.2.15_COPYING",
            f"{root}/components/npm/opencode-linux-x64/1.0.0/opencode-linux-x64-1.0.0.tgz",
            f"{root}/components/npm/opencode-linux-x64/1.0.0/licenses/package_LICENSE",
            f"{root}/components/go/make/4.3/make-4.3.tar.gz",
            f"{root}/components/go/make/4.3/licenses/make-4.3_COPYING",
            f"{root}/components/go/gostaticcheck/1.0.0/gostaticcheck-1.0.0.zip",
            f"{root}/components/go/gostaticcheck/1.0.0/licenses/gostaticcheck-1.0.0_LICENSE",
            f"{root}/components/debian/libfoo/2.4-1/relinking/RELINKING.md",
            f"{root}/components/debian/libfoo/2.4-1/relinking/0-libfoo1_2.4-1_amd64.deb",
        ]:
            self.assertIn(expected, names)
        self.assertEqual(tar_extract(self.out, f"{root}/components/debian/bash/5.2.15-2+b13/licenses/debian_copyright"), COPYRIGHT_TEXT)
        readme = tar_extract(self.out, f"{root}/README.md").decode()
        self.assertIn("separate from Courier's own AGPL", readme)
        self.assertIn("bash 5.2.15-2+b13", readme)
        self.assertIn("relinking materials", readme)
        manifest_copy = json.loads(tar_extract(self.out, f"{root}/manifest.json"))
        self.assertEqual(manifest_copy["schema"], "courier-third-party-source-manifest/v1")
        self.assertEqual(len(manifest_copy["components"]), 5)

    def test_relinking_materials_included(self):
        self.assemble([make_relinked_lgpl(self.work)])
        root = "courier-third-party-source-v0.1.30"
        note = tar_extract(self.out, f"{root}/components/debian/libfoo/2.4-1/relinking/RELINKING.md").decode()
        self.assertIn("re-linking", note)
        self.assertIn("LGPL", note)
        self.assertIn("License: LGPL-2.1-or-later", note)
        self.assertIn(b"fixture-shared-library-payload", tar_extract(self.out, f"{root}/components/debian/libfoo/2.4-1/relinking/0-libfoo1_2.4-1_amd64.deb"))

    def test_separate_from_courier_agpl_archive(self):
        agpl = self.work / "dist" / "courier-source-deadbeef.tar.gz"
        agpl.parent.mkdir(parents=True, exist_ok=True)
        with tarfile.open(agpl, "w:gz") as tar:
            add_bytes(tar, "courier/cmd/main.go", b"package main\n")
            add_bytes(tar, "courier/LICENSE", b"AGPL-3.0-only\n")
        before = sha256_file(agpl)
        self.assemble(self.full_entries())
        self.assertEqual(sha256_file(agpl), before)
        names = tar_member_names(self.out)
        self.assertTrue(all(name.startswith("courier-third-party-source-") for name in names))
        self.assertFalse(any(name.endswith("cmd/main.go") for name in names))
        roots = {name.split("/", 1)[0] for name in names}
        self.assertEqual(roots, {"courier-third-party-source-v0.1.30"})

    def test_reproducible_output(self):
        entries = self.full_entries()
        manifest = write_manifest(self.work, entries)
        first = self.work / "first.tar.gz"
        second = self.work / "second.tar.gz"
        for output in (first, second):
            result = run_assembler(manifest, output)
            self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(sha256_file(first), sha256_file(second))

    def test_source_date_epoch_honored(self):
        self.assemble(self.full_entries(), env={"SOURCE_DATE_EPOCH": "1700000000"})
        with tarfile.open(self.out, "r:gz") as archive:
            for member in archive.getmembers():
                self.assertEqual(member.mtime, 1700000000, member.name)

    def test_sha256_pin_mismatch_fails(self):
        entries = self.full_entries()
        entries[1]["artifacts"][0]["sha256"] = "0" * 64
        self.assert_failure(entries, "sha256 mismatch")

    def test_referenced_debian_file_tampered_fails(self):
        entries = [make_debian(self.work)]
        (self.work / "bash_5.2.15.orig.tar.gz").write_bytes(b"tampered")
        self.assert_failure(entries, "sha256 mismatch")

    def test_missing_npm_license_fails(self):
        self.assert_failure([make_npm(self.work, license_text=None)], "no license text")

    def test_debian_without_any_license_text_fails(self):
        self.assert_failure([make_debian(self.work, copyright_text=None, orig_license=None)], "no copyright or license text")

    def test_relink_true_without_artifacts_fails(self):
        entry = make_debian(self.work)
        entry["relink"] = True
        self.assert_failure([entry], "relink_artifacts")

    def test_relink_artifacts_without_relink_fails(self):
        entry = make_relinked_lgpl(self.work)
        del entry["relink"]
        self.assert_failure([entry], "relink_artifacts set without relink true")

    def test_unknown_kind_fails(self):
        entry = make_npm(self.work)
        entry["kind"] = "cargo"
        self.assert_failure([entry], "unknown kind")

    def test_missing_schema_fails(self):
        entries = self.full_entries()
        manifest = write_manifest(self.work, entries)
        data = json.loads(manifest.read_text())
        del data["schema"]
        manifest.write_text(json.dumps(data))
        result = run_assembler(manifest, self.out)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("schema", result.stderr)

    def test_empty_components_fails(self):
        self.assert_failure([], "no components listed")

    def test_duplicate_components_fails(self):
        self.assert_failure([make_debian(self.work), make_debian(self.work)], "duplicate component")

    def test_unsafe_component_name_fails(self):
        entry = make_npm(self.work)
        entry["name"] = "../evil"
        self.assert_failure([entry], "not path-safe")

    def test_dsc_referenced_null_byte_filename_fails(self):
        entry = make_debian(self.work)
        dsc = self.work / f"bash_{entry['version']}.dsc"
        tampered = dsc.read_text(encoding="utf-8").replace(
            "Checksums-Sha256:",
            f"Checksums-Sha256:\n {'0' * 64} 1 evil\x00orig.tar.gz",
        )
        dsc.write_text(tampered, encoding="utf-8")
        entry["artifacts"][0]["sha256"] = sha256_file(dsc)
        manifest = write_manifest(self.work, [entry])
        result = run_assembler(manifest, self.out)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("is not a plain name", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_license_symlink_not_followed(self):
        path = self.work / "evilpkg-1.0.0.tgz"
        with tarfile.open(path, "w:gz") as tar:
            add_bytes(tar, "package/index.js", b"module.exports = 1;\n")
            link = tarfile.TarInfo("package/LICENSE")
            link.type = tarfile.SYMTYPE
            link.linkname = "/etc/shadow"
            tar.addfile(link)
        entry = {
            "name": "evilpkg",
            "version": "1.0.0",
            "kind": "npm",
            "license": "MIT",
            "artifacts": [{"url": file_url(path), "sha256": sha256_file(path)}],
        }
        self.assert_failure([entry], "no license text")
        self.assertFalse(self.out.exists())

    def test_unsupported_url_scheme_fails(self):
        entry = make_npm(self.work)
        entry["artifacts"][0]["url"] = "ftp://example.invalid/package.tgz"
        self.assert_failure([entry], "unsupported URL scheme")

    def test_malformed_sha256_fails(self):
        entry = make_npm(self.work)
        entry["artifacts"][0]["sha256"] = "nothex"
        self.assert_failure([entry], "sha256")

    def test_dsc_version_drift_fails(self):
        entries = self.full_entries()
        entries[0]["version"] = "9.9.9-1"
        self.assert_failure(entries, "does not match manifest version")

    def test_plain_unsigned_dsc_supported(self):
        self.assemble([make_debian(self.work, signed=False)])
        names = tar_member_names(self.out)
        self.assertIn("courier-third-party-source-v0.1.30/components/debian/bash/5.2.15-2+b13/licenses/debian_copyright", names)

    def test_debian_copyright_wins_over_upstream_copy(self):
        entry = make_debian(self.work, orig_copyright=b"upstream copyright notice\n")
        self.assemble([entry])
        root = "courier-third-party-source-v0.1.30"
        self.assertEqual(
            tar_extract(self.out, f"{root}/components/debian/bash/5.2.15-2+b13/licenses/debian_copyright"),
            COPYRIGHT_TEXT,
        )

    def test_debian_native_source_supported(self):
        self.assemble([make_debian_native(self.work)])
        root = "courier-third-party-source-v0.1.30"
        names = tar_member_names(self.out)
        self.assertIn(f"{root}/components/debian/netbase/6.6/netbase_6.6.tar.xz", names)
        self.assertIn(f"{root}/components/debian/netbase/6.6/licenses/work_debian_copyright", names)
        self.assertEqual(
            tar_extract(self.out, f"{root}/components/debian/netbase/6.6/licenses/work_debian_copyright"),
            COPYRIGHT_TEXT,
        )

    def test_debian_native_source_without_license_fails(self):
        entry = make_debian_native(self.work, copyright_text=None)
        self.assert_failure([entry], "no copyright or license text")

    def test_go_module_zip_license_supported(self):
        self.assemble([make_go_module_zip(self.work)])
        root = "courier-third-party-source-v0.1.30"
        names = tar_member_names(self.out)
        self.assertIn(f"{root}/components/go/tool/1.2.3/licenses/github.com_example_tool@v1.2.3_LICENSE", names)
        self.assertEqual(
            tar_extract(self.out, f"{root}/components/go/tool/1.2.3/licenses/github.com_example_tool@v1.2.3_LICENSE"),
            MIT_TEXT,
        )

    def test_long_license_member_path_stays_bounded(self):
        module = "github.com/" + "/".join(f"segment{index}" for index in range(40)) + "/tool"
        entry = make_go_module_zip(self.work, module=module)
        self.assemble([entry])
        names = [name for name in tar_member_names(self.out) if "/licenses/" in name]
        self.assertTrue(names)
        for name in names:
            self.assertLessEqual(len(os.path.basename(name)), 200)

    def test_repeated_identical_reference_staged_once(self):
        entry = make_debian(self.work)
        dsc = self.work / f"bash_{entry['version']}.dsc"
        original = self.work / "bash_5.2.15.orig.tar.gz"
        line = f" {sha256_bytes(original.read_bytes())} {original.stat().st_size} {original.name}"
        tampered = dsc.read_text(encoding="utf-8").replace("Checksums-Sha256:", f"Checksums-Sha256:\n{line}")
        dsc.write_text(tampered, encoding="utf-8")
        entry["artifacts"][0]["sha256"] = sha256_file(dsc)
        self.assemble([entry])
        names = tar_member_names(self.out)
        self.assertEqual(
            len([name for name in names if name.endswith("bash_5.2.15.orig.tar.gz")]),
            1,
        )

    def test_colliding_staged_file_name_fails(self):
        entry = make_debian(self.work)
        dsc = self.work / f"bash_{entry['version']}.dsc"
        tampered = dsc.read_text(encoding="utf-8").replace(
            "Checksums-Sha256:",
            f"Checksums-Sha256:\n {'0' * 64} 12 {dsc.name}",
        )
        dsc.write_text(tampered, encoding="utf-8")
        entry["artifacts"][0]["sha256"] = sha256_file(dsc)
        manifest = write_manifest(self.work, [entry])
        result = run_assembler(manifest, self.out)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("would be stored as", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_reserved_stage_name_fails(self):
        entry = make_debian(self.work)
        dsc = self.work / f"bash_{entry['version']}.dsc"
        tampered = dsc.read_text(encoding="utf-8").replace(
            "Checksums-Sha256:",
            f"Checksums-Sha256:\n {'0' * 64} 12 licenses",
        )
        dsc.write_text(tampered, encoding="utf-8")
        entry["artifacts"][0]["sha256"] = sha256_file(dsc)
        manifest = write_manifest(self.work, [entry])
        result = run_assembler(manifest, self.out)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("reserved directory name", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_download_size_cap_fails(self):
        self.assert_failure(self.full_entries(), "exceeds", env={"COURIER_THIRD_PARTY_SOURCE_MAX_BYTES": "16"})

    def test_output_is_valid_gzip_tar(self):
        self.assemble(self.full_entries())
        with gzip.open(self.out, "rb") as raw:
            self.assertTrue(tarfile.is_tarfile(raw))


if __name__ == "__main__":
    unittest.main(verbosity=2)
