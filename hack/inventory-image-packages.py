#!/usr/bin/env python3
"""Build the per-digest redistribution inventory for the Courier images.

Usage:
  inventory-image-packages.py extract --target NAME --ref IMAGE --manifest-digest DIGEST [--out FILE]
  inventory-image-packages.py merge --in DIR [--require NAME,...] [--snapshot TS] [--repo DIR] [--out FILE]

extract inspects one locally built image (docker create + docker cp, the same
mechanism hack/verify-image-licenses.sh uses) and writes one JSON document of
extracted facts: the dpkg package database (the combined /var/lib/dpkg/status
document, or the per-package control files under /var/lib/dpkg/status.d that
the distroless manager image carries), the npm global tree, Courier's notice
tree, the baked toolchain (Go VERSION, .tool-pins, envtest assets, mise
installs, and each baked tool's module and notice manifests), and sha256
digests of every binary under /usr/local/bin. It runs
where the image exists, so CI runs it inside each image job. A layout path an
image does not carry (no node_modules in the manager image, for example) is
recorded as absent with the copy error instead of failing: the notice and
package-database contracts are enforced by the merge audit and by
hack/verify-image-licenses.sh.

The image is identified by its manifest digest, the digest a registry serves
for the built content. CI builds locally, so that digest comes from the build
metadata (buildx containerimage.digest) and reaches extract through
--manifest-digest; the docker image ID is the image config digest and is
recorded as such. The published digest is the one the release workflow
attaches to the release with the inventory (#996).

merge combines the per-image documents into the per-digest inventory: it
deduplicates packages across images, maps Debian binary versions to source
package versions through snapshot.debian.org, records the repository-declared
build pins for the baked tools (mise, envtest, controller-gen, Helm, the
custom Git build, OpenCode), and audits the extracted notice trees against the
image contract. A Debian package that does not resolve to an exact source
version is an audit failure, as is missing contract notice material: both
exit non-zero with the package, the component, and the required action.

Debian source mapping resolves an installed binary (name, version) against:
  1. the Source field of the installed dpkg status stanza, which names the
     source package of that exact installed version and carries the source
     version in parentheses when it differs from the binary version (a binNMU
     binary, or a source package that does not carry the binary's epoch);
  2. the suite binary Packages index at the requested snapshot (main, then
     <suite>-security from the debian-security archive), read for the image's
     own architecture so that an Architecture: all package resolves against
     binary-<arch> rather than a binary-all index that does not exist;
  3. the snapshot.debian.org per-package version history
     (https://snapshot.debian.org/mr/package/<name>/), which proves that the
     exact source version exists in the Debian archive.
The snapshot timestamp defaults to the current UTC day and is recorded in the
output so a reader can re-resolve every mapping.

The inventory is an input to redistribution review and to the third-party
source manifest assembled by hack/package-third-party-source.py; it does not
replace hack/verify-image-licenses.sh, which stays the enforcement gate for
the notice contract.
"""

import argparse
import hashlib
import json
import lzma
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

SCHEMA_IMAGE = "courier-image-inventory/v1"
SCHEMA_SET = "courier-image-inventory-set/v1"
SNAPSHOT_ARCHIVE_BASE = "https://snapshot.debian.org/archive"
SNAPSHOT_MR_BASE = "https://snapshot.debian.org/mr"
USER_AGENT = "courier-image-inventory/1"
FETCH_TIMEOUT = 60
LICENSE_MEMBER_MAX_BYTES = 1 << 20
TIMESTAMP_RE = re.compile(r"^\d{8}T\d{6}Z$")
SUITE_RE = re.compile(r"^[a-z][a-z0-9-]*$")
PACKAGE_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9.+-]*$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
MR_HEADER_RE = re.compile(r"^\[(\d+)\]\{version:string\}$")
SOURCE_FIELD_RE = re.compile(r"^([^\s(]+)(?: \(([^()]*)\))?$")
BINNMU_RE = re.compile(r"^(.*)\+b\d+$")
GIT_TARBALL_RE = re.compile(r"^git-v[0-9][^/]*\.tar\.gz$")
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")

# The five Dockerfile targets and the notice contract each one carries. The
# table mirrors the Dockerfile stages; verify-image-licenses.sh remains the
# enforcement gate, and this audit records the same contract per digest.
KINDS = {
    "manager": "manager",
    "coordinator": "coordinator",
    "harness": "coordinator",
    "coordinator-go": "go",
    "harness-go": "go",
}
DOC_CONTRACT = {
    "manager": [
        "LICENSE",
        "NOTICE",
        "LICENSES/Apache-2.0.txt",
        "third-party/go/go/LICENSE",
        "third-party/go/go/PATENTS",
    ],
    "coordinator": [
        "LICENSE",
        "NOTICE",
        "LICENSES/Apache-2.0.txt",
        "third-party/go/go/LICENSE",
        "third-party/go/go/PATENTS",
        "third-party/mise/LICENSE",
        "third-party/opencode/LICENSE",
        "third-party/git/COPYING",
    ],
    "go": [
        "LICENSE",
        "NOTICE",
        "LICENSES/Apache-2.0.txt",
        "third-party/go/go/LICENSE",
        "third-party/go/go/PATENTS",
        "third-party/mise/LICENSE",
        "third-party/opencode/LICENSE",
        "third-party/git/COPYING",
        "third-party/controller-gen/LICENSE",
        "third-party/controller-gen/modules.txt",
        "third-party/controller-gen/notices.txt",
        "third-party/helm/LICENSE",
        "third-party/helm/modules.txt",
        "third-party/helm/notices.txt",
    ],
}
# Extra go-kind contract items checked outside the doc tree.
ENVTEST_BINARIES = ("etcd", "kube-apiserver", "kubectl")
TOOL_PIN_NAMES = ("controller-gen", "setup-envtest")
# Tools whose binary the go image bakes, and the manifest files under each
# tool's notice directory: the module manifest records the Go module set
# linked into that binary, the notice manifest records the exact license and
# notice files each of those modules carries. The go contract also requires
# every module the module manifest lists to carry its recorded notice files
# under third-party/<tool>/modules/<module>/.
BAKED_TOOLS = ("controller-gen", "helm")
BAKED_TOOL_MODULES_FILE = "modules.txt"
BAKED_TOOL_NOTICES_FILE = "notices.txt"
BAKED_TOOL_MODULE_FIELDS = {
    "controller-gen": "controller_gen_modules",
    "helm": "helm_modules",
}
BAKED_TOOL_NOTICE_FIELDS = {
    "controller-gen": "controller_gen_notices",
    "helm": "helm_notices",
}
LICENSE_FILE_RE = re.compile(r"^(license|licence|copying|notice|copyright|patents)([^/]*)$", re.IGNORECASE)


class Failure(Exception):
    pass


def fail(target, problem, action):
    raise Failure(f"{target}: {problem}; {action}")


def require(condition, target, problem, action):
    if not condition:
        fail(target, problem, action)


def sha256_file(path):
    hasher = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(1 << 16)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def walk_files(root, prefix=""):
    """Sorted (path, sha256, size) for every regular file under root.

    prefix is the image path the walk came from, so entries from separate
    directories stay distinguishable once merged.
    """
    entries = []
    for current, dirs, names in os.walk(root):
        dirs.sort()
        for name in sorted(names):
            path = os.path.join(current, name)
            if os.path.islink(path) or not os.path.isfile(path):
                continue
            rel = os.path.relpath(path, root).replace(os.sep, "/")
            entries.append(
                {
                    "path": f"{prefix}/{rel}" if prefix else rel,
                    "sha256": sha256_file(path),
                    "size": os.path.getsize(path),
                }
            )
    return entries


def confined_file(root, relative):
    """A plain regular file under root, and why it is not one.

    The extractor copies symlinks as symlinks, so a file behind one would be
    read from outside the extracted tree. The path is None when the file is
    absent, and the reason says why when the file is present but is not a
    plain file under root, or when a parent component is not a directory.
    """
    components = relative.split("/")
    current = root
    for index, component in enumerate(components):
        current = os.path.join(current, component)
        if os.path.islink(current):
            if index == len(components) - 1:
                return None, "is a symlink"
            return None, "lies behind a symlinked component"
        if index < len(components) - 1 and os.path.exists(current) and not os.path.isdir(current):
            return None, "lies behind a non-directory component"
    if not os.path.exists(current):
        return None, ""
    if not os.path.isfile(current):
        return None, "is not a regular file"
    return current, None


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------


def parse_dpkg_status(text):
    """Installed packages from a /var/lib/dpkg/status document.

    The Source field is the binary-to-source map of the installed version:
    dpkg records the source name when it differs from the binary name, and
    the source version in parentheses when it differs from the binary version.
    """
    packages = []
    stanza = {}
    for line in text.splitlines() + [""]:
        if not line:
            status = stanza.get("Status", "")
            if stanza.get("Package") and status.split()[:3] == ["install", "ok", "installed"]:
                raw_source = stanza.get("Source", "")
                if raw_source:
                    source_name, source_version = parse_source_field(raw_source, stanza["Package"])
                else:
                    source_name, source_version = None, None
                packages.append(
                    {
                        "name": stanza["Package"],
                        "version": stanza.get("Version", ""),
                        "architecture": stanza.get("Architecture", ""),
                        "source_name": source_name,
                        "source_version": source_version,
                    }
                )
            stanza = {}
            continue
        if line.startswith((" ", "\t")):
            continue
        if ":" in line:
            key, _, value = line.partition(":")
            stanza[key.strip()] = value.strip()
    return packages


def parse_dpkg_control(text):
    """One installed package record from a dpkg control file.

    The distroless images carry the dpkg database as one control file per
    package under /var/lib/dpkg/status.d instead of the combined status
    document. These control files carry the same control fields as a status
    stanza but no Status field; the file's presence is the installed record.
    The Source field is preserved exactly as in the combined document.
    """
    fields = {}
    for line in text.splitlines():
        if line.startswith((" ", "\t")):
            continue
        if ":" in line:
            key, _, value = line.partition(":")
            fields[key.strip()] = value.strip()
    name = fields.get("Package")
    if not name:
        return None
    raw_source = fields.get("Source", "")
    if raw_source:
        source_name, source_version = parse_source_field(raw_source, name)
    else:
        source_name, source_version = None, None
    return {
        "name": name,
        "version": fields.get("Version", ""),
        "architecture": fields.get("Architecture", ""),
        "source_name": source_name,
        "source_version": source_version,
    }


def parse_dpkg_status_d(root):
    """Installed packages from a copied /var/lib/dpkg/status.d directory.

    Each control file is one installed record. The .md5sums sidecars and any
    symlinked entry are not control files and are skipped, so the walk never
    reads a path the image did not place under the database.
    """
    packages = []
    if not os.path.isdir(root):
        return packages
    for name in sorted(os.listdir(root)):
        path = os.path.join(root, name)
        if name.endswith(".md5sums") or os.path.islink(path) or not os.path.isfile(path):
            continue
        with open(path, encoding="utf-8", errors="replace") as handle:
            record = parse_dpkg_control(handle.read())
        if record is not None:
            packages.append(record)
    return packages


def parse_os_release(text):
    fields = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        fields[key.strip()] = value.strip().strip('"')
    return fields


def parse_packages_index(text):
    """Binary package stanzas from a dists Packages index."""
    stanzas = []
    stanza = {}
    for line in text.splitlines() + [""]:
        if not line:
            if stanza.get("Package"):
                stanzas.append(stanza)
            stanza = {}
            continue
        if line.startswith((" ", "\t")):
            continue
        if ":" in line:
            key, _, value = line.partition(":")
            stanza[key.strip()] = value.strip()
    return stanzas


def parse_mr_result(payload):
    """Version list from a snapshot.debian.org /mr/ response.

    The service encodes small results as a JSON array of {"version": ...}
    objects and large ones as a compact "[N]{version:string}" string with N
    newline-separated versions.
    """
    try:
        document = json.loads(payload)
    except (ValueError, UnicodeError) as exc:
        raise Failure(f"snapshot response is not JSON: {exc}", "check the endpoint and retry")
    if not isinstance(document, dict):
        raise Failure("snapshot response is not a JSON object", "check the endpoint")
    result = document.get("result")
    if isinstance(result, list):
        versions = []
        for entry in result:
            if not isinstance(entry, dict) or not isinstance(entry.get("version"), str):
                raise Failure("snapshot result entry has no version string", "check the endpoint")
            versions.append(entry["version"])
        return versions
    if isinstance(result, str):
        lines = result.split("\n")
        header = MR_HEADER_RE.match(lines[0]) if lines else None
        if not header:
            raise Failure("unrecognized compact snapshot result format", "check the endpoint")
        count = int(header.group(1))
        body = lines[1 : 1 + count]
        if len(body) != count or any(not line for line in body):
            raise Failure("compact snapshot result does not carry its declared count", "check the endpoint")
        return body
    raise Failure("snapshot result is neither a list nor a compact string", "check the endpoint")


def parse_source_field(value, binary):
    """Split a Packages-index Source field into (name, version).

    The field is the authoritative binary-to-source map. A binNMU binary
    carries its source version in parentheses, for example
    `Source: bash (5.2.15-2)` for binary version `5.2.15-2+b13`.
    """
    text = (value or "").strip()
    if not text:
        return binary, None
    match = SOURCE_FIELD_RE.match(text)
    if not match:
        return text, None
    return match.group(1), match.group(2)


def strip_epoch(version):
    if ":" in version:
        epoch, _, rest = version.partition(":")
        if epoch.isdigit():
            return rest
    return version


def strip_binnmu(version):
    """Drop the binNMU suffix (binary version = source version + "+bN")."""
    match = BINNMU_RE.match(version)
    return match.group(1) if match else version


def source_version_candidates(version, source_version=None):
    """Ordered (version, how) source versions a binary version can carry.

    The installed Source field names the source version outright when it
    differs from the binary version; otherwise the source version is the
    binary version, with the binNMU and epoch derivations as fallbacks.
    """
    candidates = []
    if source_version:
        candidates.append((source_version, "exact"))
    candidates.append((version, "exact"))
    stripped = strip_epoch(version)
    if stripped != version:
        candidates.append((stripped, "epoch-exact"))
    binnmu = strip_binnmu(version)
    if binnmu != version:
        candidates.append((binnmu, "binnmu"))
        stripped_binnmu = strip_epoch(binnmu)
        if stripped_binnmu != binnmu:
            candidates.append((stripped_binnmu, "epoch-binnmu"))
    return candidates


def match_source_version(version, candidates):
    """Map a binary version onto a source version from the same package.

    Returns (source_version, how) for the exact match, the binNMU derivation
    (binary version = source version + "+bN"), or an epoch-stripped retry of
    either; None when nothing matches.
    """
    history = set(candidates)
    for candidate, how in source_version_candidates(version):
        if candidate in history:
            return candidate, how
    return None


# ---------------------------------------------------------------------------
# snapshot.debian.org resolver
# ---------------------------------------------------------------------------


class SnapshotResolver:
    def __init__(self, fetch, timestamp):
        # fetch(url) -> bytes; injected so tests run without network access.
        self.fetch = fetch
        self.timestamp = timestamp
        self._index_cache = {}
        self._mr_cache = {}

    def archive_base(self):
        return f"{SNAPSHOT_ARCHIVE_BASE}/debian/{self.timestamp}"

    def index_url(self, suite, arch, security):
        if security:
            return (
                f"{SNAPSHOT_ARCHIVE_BASE}/debian-security/{self.timestamp}"
                f"/dists/{suite}-security/main/binary-{arch}/Packages.xz"
            )
        return f"{self.archive_base()}/dists/{suite}/main/binary-{arch}/Packages.xz"

    def index_for(self, suite, arch):
        """name -> list of stanzas, from the main and security indexes."""
        key = (suite, arch)
        if key in self._index_cache:
            return self._index_cache[key]
        by_name = {}
        sources = {}
        for security in (False, True):
            url = self.index_url(suite, arch, security)
            try:
                raw = self.fetch(url)
            except urllib.error.HTTPError as exc:
                if exc.code == 404:
                    continue
                raise Failure(f"cannot download {url}: HTTP {exc.code}", "check the snapshot timestamp and suite")
            except OSError as exc:
                raise Failure(f"cannot download {url}: {exc}", "check snapshot.debian.org reachability")
            try:
                text = lzma.decompress(raw).decode("utf-8", "strict")
            except (ValueError, lzma.LZMAError, UnicodeError) as exc:
                raise Failure(f"{url} is not a valid xz-compressed index: {exc}", "check the snapshot timestamp")
            for stanza in parse_packages_index(text):
                name = stanza.get("Package")
                if not name:
                    continue
                by_name.setdefault(name, []).append(stanza)
                sources[name] = url
        self._index_cache[key] = (by_name, sources)
        return self._index_cache[key]

    def mr_url(self, name):
        return f"{SNAPSHOT_MR_BASE}/package/{urllib.parse.quote(name)}/"

    def mr_versions(self, name):
        """Source-version history for a package name; None when unknown (404)."""
        if name in self._mr_cache:
            return self._mr_cache[name]
        url = self.mr_url(name)
        try:
            payload = self.fetch(url).decode("utf-8", "strict")
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                self._mr_cache[name] = None
                return None
            raise Failure(f"cannot download {url}: HTTP {exc.code}", "check the endpoint")
        except OSError as exc:
            raise Failure(f"cannot download {url}: {exc}", "check snapshot.debian.org reachability")
        except UnicodeError as exc:
            raise Failure(f"{url} is not valid UTF-8: {exc}", "check the endpoint")
        versions = parse_mr_result(payload)
        self._mr_cache[name] = versions
        return versions

    def map_package(self, suite, arch, name, version, source_name=None, source_version=None):
        """Resolve one binary package to its source package, recording status.

        The installed Source field is the authoritative binary-to-source map
        for the installed version; the suite index at the snapshot corroborates
        it, and the source package's version history proves that the exact
        source version exists in the Debian archive.
        """
        base = {"name": name, "version": version}
        notes = []
        index_url = None
        index_name = None
        index_version = None
        index_exact = False
        if suite and SUITE_RE.match(suite) and PACKAGE_NAME_RE.match(name):
            try:
                by_name, sources = self.index_for(suite, arch)
            except Failure as exc:
                notes.append(f"index unavailable: {exc}")
            else:
                stanzas = by_name.get(name, [])
                index_url = sources.get(name)
                exact = [stanza for stanza in stanzas if stanza.get("Version") == version]
                if exact:
                    index_name, index_version = parse_source_field(exact[0].get("Source"), name)
                    index_exact = True
                elif stanzas:
                    index_name, _ = parse_source_field(stanzas[0].get("Source"), name)
        if index_exact:
            # An exact suite-index match proves the binary version is in the
            # archive at the snapshot. The source-version claim rides on the
            # installed Source field, which outranks the index, on the index's
            # own Source field, or on the binary version verbatim when it
            # carries no derivation. A derivable version without either
            # Source version falls through to the history path below, which
            # verifies the derivation against the source package history.
            if source_version or index_version or len(source_version_candidates(version)) == 1:
                return {
                    **base,
                    "status": "mapped",
                    "source": {
                        "name": source_name or index_name,
                        "version": source_version or index_version or version,
                    },
                    "how": "installed-source" if source_name or source_version else "index-exact",
                    "reference": {"index": index_url},
                }
        candidates = []
        if source_name:
            candidates.append((source_name, source_version, "installed-source"))
        if index_name:
            candidates.append((index_name, None, "index-source-name"))
        candidates.append((name, None, "binary-name"))
        tried = set()
        for candidate_name, candidate_version, evidence in candidates:
            if candidate_name in tried:
                continue
            tried.add(candidate_name)
            try:
                history = self.mr_versions(candidate_name)
            except Failure as exc:
                notes.append(f"version history unavailable for {candidate_name}: {exc}")
                continue
            if history is None:
                notes.append(f"no version history for the source package {candidate_name}")
                continue
            for candidate, how in source_version_candidates(version, candidate_version):
                if candidate in history:
                    return {
                        **base,
                        "status": "mapped",
                        "source": {"name": candidate_name, "version": candidate},
                        "how": f"{evidence}-{how}",
                        "reference": {
                            "mr": self.mr_url(candidate_name),
                            "source_page": f"https://snapshot.debian.org/package/{urllib.parse.quote(candidate_name)}/{urllib.parse.quote(candidate)}/",
                        },
                    }
        reason = "package absent from the suite index and version history; the source name may differ from the binary name"
        if notes:
            reason = "; ".join(notes)
        return {
            **base,
            "status": "unresolved",
            "source": None,
            "reason": reason,
        }


# ---------------------------------------------------------------------------
# Extraction (docker create + docker cp)
# ---------------------------------------------------------------------------

# Image paths extract probes. Each walk records its entries under the same
# path it copied, so the constants carry both roles.
DOC_DIR = "/usr/share/doc/courier"
BIN_DIR = "/usr/local/bin"
TOOLS_DIR = "/usr/local/share/courier/tools"


def run_cmd(args, target):
    proc = subprocess.run(args, capture_output=True, text=True)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip()
        fail(target, f"`{' '.join(args)}` failed: {detail}", "check docker availability and the image reference")
    return proc.stdout


def docker_extract(target, ref, work, manifest_digest=None):
    """One image document of extracted facts; docker is required."""
    if shutil.which("docker") is None:
        fail(target, "docker is not on PATH", "run extract where the image is built (CI image jobs)")
    inspect_out = run_cmd(["docker", "image", "inspect", ref], target)
    try:
        inspected = json.loads(inspect_out)
    except ValueError as exc:
        fail(target, f"docker image inspect returned invalid JSON: {exc}", "check the image reference")
    require(isinstance(inspected, list) and len(inspected) == 1, target, "docker image inspect returned an unexpected shape", "check the image reference")
    info = inspected[0]
    config = info.get("Config") or {}
    document = {
        "schema": SCHEMA_IMAGE,
        "target": target,
        "image": {
            "ref": ref,
            "manifest_digest": manifest_digest,
            "config_digest": info.get("Id"),
            "repo_digests": info.get("RepoDigests") or [],
            "labels": config.get("Labels") or {},
            "os": info.get("Os"),
            "architecture": info.get("Architecture"),
        },
    }

    container = run_cmd(["docker", "create", ref], target).strip()

    def cleanup():
        subprocess.run(["docker", "rm", container], capture_output=True, text=True)

    copy_errors = []

    def cp(src, dest, want_dir):
        """Copy one container path into work. Directories copy their contents
        (the `/.` form hack/verify-image-licenses.sh uses); files land at dest.

        Returns False when the path is not in the image. Every cp() call here
        probes optional layout, docker phrases a missing path differently
        across versions and storage backends, and hack/verify-image-licenses.sh
        stays the gate for the required notice contract, so a failed copy is
        recorded as absent rather than fatal."""
        path = (src.rstrip("/") + "/.") if want_dir else src
        if want_dir:
            os.makedirs(dest, exist_ok=True)
        proc = subprocess.run(["docker", "cp", f"{container}:{path}", dest], capture_output=True, text=True)
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout or "").strip() or f"exit code {proc.returncode}"
            copy_errors.append({"path": src, "error": detail})
            return False
        return True

    try:
        status_path = os.path.join(work, "dpkg-status")
        status_d_path = os.path.join(work, "dpkg-status.d")
        if cp("/var/lib/dpkg/status", status_path, False):
            with open(status_path, encoding="utf-8", errors="replace") as handle:
                packages = parse_dpkg_status(handle.read())
            database = "status"
        elif cp("/var/lib/dpkg/status.d", status_d_path, True):
            packages = parse_dpkg_status_d(status_d_path)
            database = "status.d"
        else:
            packages = []
            database = None
        document["debian"] = {"present": database is not None, "format": database, "packages": packages}

        os_release = {}
        os_release_path = os.path.join(work, "os-release")
        if cp("/etc/os-release", os_release_path, False):
            with open(os_release_path, encoding="utf-8", errors="replace") as handle:
                os_release = parse_os_release(handle.read())
        document["os_release"] = os_release
        suite = os_release.get("VERSION_CODENAME") or os_release.get("VERSION_ID") or None
        if document["debian"]["present"]:
            document["debian"]["suite"] = suite

        npm_root = os.path.join(work, "node_modules")
        if cp("/usr/local/lib/node_modules", npm_root, True):
            document["npm"] = {"present": True, "packages": parse_npm_root(npm_root)}
        else:
            document["npm"] = {"present": False, "packages": []}

        doc_root = os.path.join(work, "doc")
        if cp(DOC_DIR, doc_root, True):
            document["notices"] = walk_files(doc_root, DOC_DIR)
        else:
            document["notices"] = []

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
        go_version_path = os.path.join(work, "go-VERSION")
        if cp("/usr/local/go/VERSION", go_version_path, False):
            with open(go_version_path, encoding="utf-8", errors="replace") as handle:
                toolchain["go_version"] = handle.read().strip()
        tools_root = os.path.join(work, "courier", "tools")
        if cp(TOOLS_DIR, tools_root, True):
            pins_path = os.path.join(tools_root, ".tool-pins")
            if os.path.isfile(pins_path):
                with open(pins_path, encoding="utf-8", errors="replace") as handle:
                    toolchain["tool_pins"] = parse_tool_pins(handle.read())
            toolchain["repo_binaries"] = walk_files(os.path.join(tools_root, "bin"), TOOLS_DIR + "/bin")
        envtest_root = os.path.join(work, "courier", "envtest-store")
        if cp("/usr/local/share/courier/envtest-store", envtest_root, True):
            toolchain["envtest"] = collect_envtest(envtest_root)
        mise_root = os.path.join(work, "courier", "mise-data", "installs")
        if cp("/usr/local/share/courier/mise-data/installs", mise_root, True):
            installs = []
            for current, dirs, _names in os.walk(mise_root):
                for name in dirs:
                    rel = os.path.relpath(os.path.join(current, name), mise_root)
                    if rel.count(os.sep) <= 1:
                        installs.append(rel.replace(os.sep, "/"))
            toolchain["mise_installs"] = sorted(installs)
        for tool in BAKED_TOOLS:
            tool_root = f"third-party/{tool}"
            manifest, problem = confined_file(doc_root, f"{tool_root}/{BAKED_TOOL_MODULES_FILE}")
            if problem:
                copy_errors.append({"path": f"{DOC_DIR}/{tool_root}/{BAKED_TOOL_MODULES_FILE}", "error": f"the manifest {problem}"})
            if manifest is not None:
                with open(manifest, encoding="utf-8", errors="replace") as handle:
                    toolchain[BAKED_TOOL_MODULE_FIELDS[tool]] = parse_module_manifest(handle.read())
            notices_manifest, problem = confined_file(doc_root, f"{tool_root}/{BAKED_TOOL_NOTICES_FILE}")
            if problem:
                copy_errors.append({"path": f"{DOC_DIR}/{tool_root}/{BAKED_TOOL_NOTICES_FILE}", "error": f"the manifest {problem}"})
            if notices_manifest is not None:
                with open(notices_manifest, encoding="utf-8", errors="replace") as handle:
                    toolchain[BAKED_TOOL_NOTICE_FIELDS[tool]] = parse_notice_manifest(handle.read())
        document["toolchain"] = toolchain

        bin_root = os.path.join(work, "usr-local-bin")
        if cp(BIN_DIR, bin_root, True):
            document["binaries"] = walk_files(bin_root, BIN_DIR)
        else:
            document["binaries"] = []
        manager_path = os.path.join(work, "manager")
        if cp("/manager", manager_path, False) and os.path.isfile(manager_path):
            document["binaries"].append(
                {
                    "path": "/manager",
                    "sha256": sha256_file(manager_path),
                    "size": os.path.getsize(manager_path),
                }
            )
        document["binaries"].sort(key=lambda entry: entry["path"])
        document["copy_errors"] = copy_errors
    finally:
        cleanup()
    return document


def parse_tool_pins(text):
    pins = {}
    for line in text.splitlines():
        name, _, version = line.partition(" ")
        if name.strip() and version.strip():
            pins[name.strip()] = version.strip()
    return pins


def parse_module_manifest(text):
    """The Go module set of a baked tool: [{module, version}] from `path version` lines.

    Lines are the build info of the baked binary written by the Dockerfile
    toolchain stage. A line without both fields is skipped, so a stray header
    or blank does not invent a module.
    """
    modules = []
    for line in text.splitlines():
        module, _, version = line.strip().partition(" ")
        if module and version:
            modules.append({"module": module, "version": version})
    return modules


def parse_notice_manifest(text):
    """The notice files a baked tool carries: [{module, files}].

    Lines are `<module path> <relative file path>` pairs, one per carried
    license or notice file, written by the Dockerfile toolchain stage. A line
    without both fields is skipped, so a stray header or blank does not
    invent a notice file.
    """
    files = {}
    for line in text.splitlines():
        module, _, name = line.strip().partition(" ")
        name = name.strip()
        if module and name:
            files.setdefault(module, []).append(name)
    return [{"module": module, "files": sorted(files[module])} for module in sorted(files)]


def parse_npm_root(root):
    """Top-level (and @scope-nested) global packages with license texts."""
    packages = []
    if not os.path.isdir(root):
        return packages
    for entry in sorted(os.listdir(root)):
        path = os.path.join(root, entry)
        # skip symlinked dirs: they can point outside the extracted root
        if os.path.islink(path):
            continue
        if entry.startswith("@"):
            if not os.path.isdir(path):
                continue
            for nested in sorted(os.listdir(path)):
                nested_path = os.path.join(path, nested)
                if os.path.islink(nested_path):
                    continue
                if os.path.isdir(nested_path):
                    packages.append(npm_package(f"{entry}/{nested}", nested_path, root))
        elif os.path.isdir(path):
            packages.append(npm_package(entry, path, root))
    return [package for package in packages if package is not None]


def npm_package(name, path, root):
    manifest_path = os.path.join(path, "package.json")
    # a symlinked manifest can point outside the extracted root
    if os.path.islink(manifest_path) or not os.path.isfile(manifest_path):
        return None
    try:
        with open(manifest_path, encoding="utf-8", errors="replace") as handle:
            manifest = json.load(handle)
    except (ValueError, UnicodeError):
        manifest = {}
    license_files = []
    for current, dirs, names in os.walk(path):
        dirs.sort()
        for file_name in sorted(names):
            if not LICENSE_FILE_RE.match(file_name):
                continue
            file_path = os.path.join(current, file_name)
            if os.path.islink(file_path) or not os.path.isfile(file_path):
                continue
            size = os.path.getsize(file_path)
            if size == 0 or size > LICENSE_MEMBER_MAX_BYTES:
                continue
            license_files.append(
                {
                    "path": os.path.relpath(file_path, root),
                    "sha256": sha256_file(file_path),
                    "size": size,
                }
            )
    return {
        "name": manifest.get("name", name),
        "version": manifest.get("version"),
        "license": manifest.get("license"),
        "license_files": license_files,
    }


def envtest_asset_sets(root):
    """The directory holding one subdirectory per asset set.

    The image bakes the store with `setup-envtest use` and XDG_DATA_HOME set to
    it, so setup-envtest's own base path applies: <store>/kubebuilder-envtest,
    with the sets under a k8s dir. The k8s-only form is accepted so a store
    copied straight out of a developer's default XDG dir also reads.
    """
    for relative in ("kubebuilder-envtest/k8s", "k8s"):
        candidate = os.path.join(root, *relative.split("/"))
        if os.path.isdir(candidate):
            return candidate
    return None


def collect_envtest(root):
    """envtest asset sets as baked: k8s/<version>-<os>-<arch>/ binaries.

    setup-envtest names each set dir "<major>.<minor>.<patch>-<os>-<arch>", so
    the version never contains a dash and the last two fields are the platform.
    """
    sets = []
    k8s_root = envtest_asset_sets(root)
    if k8s_root is None:
        return sets
    for entry in sorted(os.listdir(k8s_root)):
        asset_dir = os.path.join(k8s_root, entry)
        if not os.path.isdir(asset_dir):
            continue
        version, _, rest = entry.partition("-")
        platform_os, _, platform_arch = rest.rpartition("-")
        if not version or not platform_os or not platform_arch:
            continue
        binaries = []
        for current, dirs, names in os.walk(asset_dir):
            dirs.sort()
            for file_name in sorted(names):
                file_path = os.path.join(current, file_name)
                if os.path.islink(file_path) or not os.path.isfile(file_path):
                    continue
                binaries.append(
                    {
                        "name": file_name,
                        "path": os.path.relpath(file_path, asset_dir),
                        "sha256": sha256_file(file_path),
                        "size": os.path.getsize(file_path),
                    }
                )
        sets.append(
            {
                "k8s_version": version,
                "platform": entry,
                "os": platform_os,
                "arch": platform_arch,
                "binaries": binaries,
            }
        )
    return sets


# ---------------------------------------------------------------------------
# Repository-declared build pins
# ---------------------------------------------------------------------------


def declared_pins(repo):
    """The repository pins that declare what the images bake, for provenance."""
    pins = {"dockerfile": {}, "makefile": {}, "mise": {}}
    dockerfile = os.path.join(repo, "Dockerfile")
    if os.path.isfile(dockerfile):
        with open(dockerfile, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                match = re.match(r"^ARG (MISE_VERSION|OPENCODE_VERSION|CONTROLLER_TOOLS_VERSION|HELM_VERSION)=(.+)$", line.strip())
                if match:
                    pins["dockerfile"][match.group(1)] = match.group(2)
    makefile = os.path.join(repo, "Makefile")
    if os.path.isfile(makefile):
        with open(makefile, encoding="utf-8", errors="replace") as handle:
            for line in handle:
                match = re.match(r"^(MISE_VERSION|OPENCODE_VERSION|CONTROLLER_TOOLS_VERSION|ENVTEST_VERSION|ENVTEST_K8S_VERSION) \?= (.+)$", line.strip())
                if match:
                    pins["makefile"][match.group(1)] = match.group(2)
    mise_config = os.path.join(repo, ".mise", "config.toml")
    if os.path.isfile(mise_config):
        with open(mise_config, encoding="utf-8", errors="replace") as handle:
            text = handle.read()
        tools = {}
        in_tools = False
        for line in text.splitlines():
            stripped = line.strip()
            if stripped == "[tools]":
                in_tools = True
                continue
            if in_tools:
                if stripped.startswith("["):
                    in_tools = False
                    continue
                name, _, value = stripped.partition("=")
                if name.strip() and value.strip():
                    tools[name.strip()] = value.strip().strip('"')
        pins["mise"]["tools"] = tools
    return pins


# ---------------------------------------------------------------------------
# Audit
# ---------------------------------------------------------------------------


# The baked tool notice contract is plain relative paths: a recorded path that escapes the tool's own notice tree would satisfy the audit with content the tool does not carry.
def notice_path_violation(path):
    """Why a recorded path is not a plain relative path, or None."""
    if not path:
        return "the path is empty"
    if path.startswith("/"):
        return "the path is absolute"
    for component in path.split("/"):
        if not component:
            return "the path has an empty component"
        if component in (".", ".."):
            return f"the path has a {component} component"
    return None


def module_path_violation(path):
    """Why a recorded module path is unusable, or None.

    A module path is also the first field of a space-separated manifest line,
    so whitespace in it means the line does not parse as the manifest format.
    """
    reason = notice_path_violation(path)
    if reason:
        return reason
    if any(character.isspace() for character in path):
        return "the path contains whitespace"
    return None


def audit_image(document):
    """Contract violations for one image document, as (problem, action) rows."""
    target = document.get("target", "<unknown>")
    kind = KINDS.get(target)
    if kind is None:
        return [(f"unknown target {target!r}", "pass a target name from the Dockerfile stages: " + ", ".join(sorted(KINDS)))]
    notices = {entry["path"]: entry for entry in document.get("notices", [])}
    violations = []
    if not (document.get("image") or {}).get("manifest_digest"):
        violations.append(
            (
                "image carries no manifest digest",
                "the inventory keys packages by image digest, so extract must run with --manifest-digest carrying the build's containerimage.digest",
            )
        )
    for relative in DOC_CONTRACT[kind]:
        path = f"/usr/share/doc/courier/{relative}"
        entry = notices.get(path)
        if entry is None or entry["size"] == 0:
            violations.append(
                (
                    f"missing or empty notice {relative}",
                    f"the {kind} image contract requires {path}; check the Dockerfile notice installation",
                )
            )
    debian = document.get("debian") or {}
    if not debian.get("present") or not debian.get("packages"):
        violations.append(
            (
                "no installed Debian package database",
                "every Courier image carries a dpkg database at /var/lib/dpkg/status or, for the distroless manager image, per-package control files under /var/lib/dpkg/status.d; the inventory cannot audit an image without installed packages, so check the image base and re-extract",
            )
        )
    module_files = [path for path in notices if path.startswith("/usr/share/doc/courier/third-party/go/modules/")]
    if not module_files:
        violations.append(
            (
                "no vendored Go module notice files",
                "every image carries the vendor-preserved Go dependency notices under third-party/go/modules; check the go-notices stage",
            )
        )
    git_dir = "/usr/share/doc/courier/third-party/git"
    git_files = [path for path in notices if path.startswith(git_dir + "/")]
    if kind in ("coordinator", "go"):
        if not any(GIT_TARBALL_RE.match(os.path.basename(path)) for path in git_files):
            violations.append(
                (
                    "no custom Git source tarball notice",
                    f"the {kind} image contract requires the exact Git source tarball under {git_dir}; check the Dockerfile git build step",
                )
            )
    if kind == "go":
        toolchain = document.get("toolchain", {})
        for tool in BAKED_TOOLS:
            modules = toolchain.get(BAKED_TOOL_MODULE_FIELDS[tool], [])
            if not modules:
                violations.append(
                    (
                        f"no {tool} modules recorded",
                        f"the go image contract requires third-party/{tool}/modules.txt to list the Go modules linked into the baked {tool} binary; check the toolchain stage notice collection",
                    )
                )
            recorded = toolchain.get(BAKED_TOOL_NOTICE_FIELDS[tool], [])
            if not recorded:
                violations.append(
                    (
                        f"no {tool} notice manifest recorded",
                        f"the go image contract requires third-party/{tool}/notices.txt to list the license and notice files the modules of the baked {tool} binary carry; check the toolchain stage notice collection",
                    )
                )
            tree = f"/usr/share/doc/courier/third-party/{tool}/modules/"
            expected = {}
            linked = set()
            for entry in modules:
                module = entry.get("module", "")
                reason = module_path_violation(module)
                if reason:
                    violations.append(
                        (
                            f"the {tool} module manifest records the invalid module path {module} ({reason})",
                            f"the go image contract requires third-party/{tool}/modules.txt to record plain relative module paths without whitespace; check the toolchain stage notice collection",
                        )
                    )
                    continue
                linked.add(module)
            for entry in recorded:
                module = entry.get("module", "")
                reason = module_path_violation(module)
                if reason:
                    violations.append(
                        (
                            f"the {tool} notice manifest records the invalid module path {module} ({reason})",
                            f"the go image contract requires third-party/{tool}/notices.txt to record plain relative module paths without whitespace; check the toolchain stage notice collection",
                        )
                    )
                    continue
                for name in entry.get("files", []):
                    reason = notice_path_violation(name)
                    if reason:
                        violations.append(
                            (
                                f"the {tool} notice manifest records the invalid path {name} for module {module} ({reason})",
                                f"the go image contract requires third-party/{tool}/notices.txt to record plain relative notice file paths; check the toolchain stage notice collection",
                            )
                        )
                        continue
                    expected.setdefault(module, []).append(name)
            for module in sorted(linked):
                files = expected.get(module, [])
                if not files:
                    violations.append(
                        (
                            f"no license or notice file recorded for {tool} module {module}",
                            f"the go image contract requires the license and notice files of {module} under {tree}{module}/; check the toolchain stage notice collection",
                        )
                    )
                    continue
                for name in files:
                    entry = notices.get(f"{tree}{module}/{name}")
                    if entry is None or entry["size"] == 0:
                        violations.append(
                            (
                                f"missing or empty notice file {name} for {tool} module {module}",
                                f"the go image contract requires {tree}{module}/{name} to carry the notice file of {module}; check the toolchain stage notice collection",
                            )
                        )
            for module in sorted(set(expected) - linked):
                violations.append(
                    (
                        f"the notice manifest names {tool} module {module}, which the module manifest does not list",
                        f"the go image contract requires third-party/{tool}/modules.txt to list every module third-party/{tool}/notices.txt names; check the toolchain stage notice collection",
                    )
                )
        if not toolchain.get("go_version"):
            violations.append(
                ("no Go VERSION file", "the go image contract requires /usr/local/go/VERSION; check the toolchain stage copy")
            )
        pins = toolchain.get("tool_pins", {})
        for name in TOOL_PIN_NAMES:
            if name not in pins:
                violations.append(
                    (f"tool pin {name} missing", f"the go image contract requires {name} in .tool-pins; check the Dockerfile toolchain bake")
                )
        envtest = toolchain.get("envtest", [])
        names = {binary["name"] for asset in envtest for binary in asset["binaries"]}
        missing = [name for name in ENVTEST_BINARIES if name not in names]
        if missing:
            violations.append(
                (
                    f"envtest assets incomplete (missing {', '.join(missing)})",
                    "the go image contract bakes the envtest asset store with etcd, kube-apiserver, and kubectl; check the setup-envtest bake",
                )
            )
        if not toolchain.get("mise_installs"):
            violations.append(
                ("no mise-locked tool installs", "the go image contract bakes the mise-locked tools; check the mise install --locked step")
            )
    return violations


# ---------------------------------------------------------------------------
# Merge
# ---------------------------------------------------------------------------


def load_image_documents(paths):
    documents = []
    for path in paths:
        try:
            with open(path, encoding="utf-8") as handle:
                document = json.load(handle)
        except (OSError, UnicodeError, ValueError) as exc:
            fail(path, f"cannot read image inventory: {exc}", "run extract for this image first")
        require(
            isinstance(document, dict) and document.get("schema") == SCHEMA_IMAGE,
            path,
            f"schema must be {SCHEMA_IMAGE}",
            "regenerate with hack/inventory-image-packages.py extract",
        )
        documents.append(document)
    return documents


def build_inventory(documents, resolver, repo, require_targets):
    by_target = {}
    for document in documents:
        target = document.get("target")
        require(isinstance(target, str) and target, str(document.get("image", {}).get("ref", "<unknown>")), "image document has no target", "regenerate with extract --target")
        require(target not in by_target, target, "duplicate image document for this target", "pass one document per image target")
        by_target[target] = document
    for target in require_targets:
        require(target in by_target, target, f"required image {target} is missing from the inputs", "run extract for every image target and re-download the artifacts")

    images = []
    debian_rows = {}
    npm_rows = {}
    binary_rows = {}
    notice_rows = {}
    audit_failures = []
    audit_warnings = []
    for target in sorted(by_target):
        document = by_target[target]
        image = document.get("image", {})
        debian = document.get("debian", {"present": False, "packages": []})
        npm = document.get("npm", {"present": False, "packages": []})
        images.append(
            {
                "target": target,
                "ref": image.get("ref"),
                "digest": image.get("manifest_digest"),
                "digest_kind": "manifest",
                "config_digest": image.get("config_digest"),
                "repo_digests": image.get("repo_digests", []),
                "architecture": image.get("architecture"),
                "kind": KINDS.get(target),
                "debian_packages": len(debian.get("packages", [])),
                "npm_packages": len(npm.get("packages", [])),
                "binaries": len(document.get("binaries", [])),
                "copy_errors": document.get("copy_errors", []),
            }
        )
        suite = debian.get("suite")
        image_arch = image.get("architecture") or "amd64"
        for package in debian.get("packages", []):
            key = (package["name"], package["version"], package.get("architecture", ""))
            row = debian_rows.setdefault(
                key,
                {
                    "name": package["name"],
                    "version": package["version"],
                    "architecture": package.get("architecture", ""),
                    "source_name": package.get("source_name"),
                    "source_version": package.get("source_version"),
                    "images": [],
                },
            )
            if package.get("source_name") and not row["source_name"]:
                row["source_name"] = package["source_name"]
                row["source_version"] = package.get("source_version")
            if target not in row["images"]:
                row["images"].append(target)
        for package in npm.get("packages", []):
            key = (package["name"], package.get("version"))
            row = npm_rows.setdefault(
                key,
                {
                    "name": package["name"],
                    "version": package.get("version"),
                    "license": package.get("license"),
                    "license_files": package.get("license_files", []),
                    "images": [],
                },
            )
            if target not in row["images"]:
                row["images"].append(target)
            if not package.get("license_files"):
                warning = f"npm package {package['name']} {package.get('version')} carries no license file"
                if warning not in audit_warnings:
                    audit_warnings.append(warning)
        for entry in document.get("binaries", []):
            key = (entry["path"], entry["sha256"])
            row = binary_rows.setdefault(
                key,
                {"path": entry["path"], "sha256": entry["sha256"], "size": entry["size"], "images": []},
            )
            if target not in row["images"]:
                row["images"].append(target)
        for entry in document.get("notices", []):
            key = (entry["path"], entry["sha256"])
            row = notice_rows.setdefault(
                key,
                {"path": entry["path"], "sha256": entry["sha256"], "size": entry["size"], "images": []},
            )
            if target not in row["images"]:
                row["images"].append(target)
        for problem, action in audit_image(document):
            audit_failures.append({"target": target, "problem": problem, "action": action})

    # Debian source mapping, grouped so one suite index serves every image.
    # The index is read for the image's own architecture: an Architecture: all
    # package is published in the binary-<arch> index, not in a binary-all
    # index, which the Debian archive does not carry.
    suites = {}
    for row in debian_rows.values():
        suite = None
        arch = None
        for target in row["images"]:
            document = by_target[target]
            suite = document.get("debian", {}).get("suite") or suite
            arch = (document.get("image") or {}).get("architecture") or arch
            if suite and arch:
                break
        suites.setdefault((suite, arch or "amd64"), []).append(row)
    mapping_summary = {"mapped": 0, "unresolved": 0}
    for (suite, arch), rows in sorted(suites.items(), key=lambda item: (str(item[0][0]), item[0][1])):
        for row in sorted(rows, key=lambda item: item["name"]):
            if resolver is not None:
                mapping = resolver.map_package(
                    suite,
                    arch,
                    row["name"],
                    row["version"],
                    row.get("source_name"),
                    row.get("source_version"),
                )
            else:
                mapping = {"status": "unresolved", "source": None, "reason": "mapping disabled"}
            row["source"] = mapping.get("source")
            row["source_status"] = mapping.get("status")
            if mapping.get("how"):
                row["source_how"] = mapping["how"]
            if mapping.get("reference"):
                row["source_reference"] = mapping["reference"]
            if mapping.get("reason"):
                row["source_note"] = mapping["reason"]
            mapping_summary[mapping.get("status", "unresolved")] = mapping_summary.get(mapping.get("status", "unresolved"), 0) + 1
            if resolver is None:
                continue
            status = mapping.get("status")
            if status == "mapped":
                continue
            reason = mapping.get("reason")
            problem = f"Debian package {row['name']} {row['version']} has no exact source version ({status})"
            if reason:
                problem = f"{problem}: {reason}"
            audit_failures.append(
                {
                    "target": ", ".join(row["images"]),
                    "problem": problem,
                    "action": f"map {row['name']} {row['version']} to its exact Debian source package version through snapshot.debian.org, or record an approved exception for it",
                }
            )

    if resolver is None:
        audit_warnings.append("Debian source mapping was disabled, so no exact source versions are recorded")

    toolchain_by_image = {
        target: by_target[target].get("toolchain", {}) for target in sorted(by_target) if KINDS.get(target) == "go"
    }
    return {
        "schema": SCHEMA_SET,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "snapshot": {
            "timestamp": resolver.timestamp if resolver else None,
            "archive_base": resolver.archive_base() if resolver else None,
            "mr_base": SNAPSHOT_MR_BASE,
        },
        "images": images,
        "packages": {
            "debian": [debian_rows[key] for key in sorted(debian_rows)],
            "npm": [npm_rows[key] for key in sorted(npm_rows)],
            "binaries": [binary_rows[key] for key in sorted(binary_rows)],
        },
        "notices": [notice_rows[key] for key in sorted(notice_rows)],
        "debian_source_mapping": {**mapping_summary, "suites": sorted({str(suite) for suite, _ in suites})},
        "provenance": {
            "declared_pins": declared_pins(repo),
            "toolchain_by_image": toolchain_by_image,
        },
        "audit": {
            "passed": not audit_failures,
            "failures": audit_failures,
            "warnings": audit_warnings,
        },
    }


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    subparsers = parser.add_subparsers(dest="command", required=True)

    extract = subparsers.add_parser("extract", help="extract one image's inventory document")
    extract.add_argument("--target", required=True, help="Dockerfile target name (manager, coordinator, coordinator-go, harness, harness-go)")
    extract.add_argument("--ref", required=True, help="local image reference to inspect")
    extract.add_argument("--manifest-digest", required=True, help="digest of the built image manifest (buildx containerimage.digest)")
    extract.add_argument("--out", help="output file (default: stdout)")

    merge = subparsers.add_parser("merge", help="merge per-image documents into the per-digest inventory")
    merge.add_argument("--in", dest="input_dir", help="directory of image inventory documents")
    merge.add_argument("--image-json", action="append", default=[], help="image inventory document (repeatable)")
    merge.add_argument("--require", default="", help="comma-separated targets that must all be present")
    merge.add_argument("--snapshot", help="snapshot.debian.org timestamp (YYYYMMDDHHMMSSZ; default: current UTC day)")
    merge.add_argument("--repo", help="repository checkout for declared pins (default: the script's parent directory)")
    merge.add_argument("--no-map", action="store_true", help="skip snapshot.debian.org mapping (offline)")
    merge.add_argument("--out", help="output file (default: stdout)")

    args = parser.parse_args(argv)
    try:
        if args.command == "extract":
            manifest_digest = args.manifest_digest.strip()
            require(
                DIGEST_RE.match(manifest_digest),
                "extract",
                f"manifest digest {manifest_digest!r} is not a sha256 digest",
                "pass the build's containerimage.digest, for example --manifest-digest sha256:<64 hex characters>",
            )
            with tempfile.TemporaryDirectory(prefix="courier-image-inventory-") as work:
                document = docker_extract(args.target, args.ref, work, manifest_digest)
            payload = json.dumps(document, indent=2, sort_keys=True) + "\n"
            if args.out:
                os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
                with open(args.out, "w", encoding="utf-8") as handle:
                    handle.write(payload)
            else:
                sys.stdout.write(payload)
            return 0

        timestamp = args.snapshot
        if timestamp is None:
            timestamp = time.strftime("%Y%m%d", time.gmtime()) + "T000000Z"
        require(TIMESTAMP_RE.match(timestamp), "merge", f"snapshot timestamp {timestamp!r} is not YYYYMMDDHHMMSSZ", "pass --snapshot in snapshot.debian.org timestamp form")
        paths = list(args.image_json)
        if args.input_dir:
            require(os.path.isdir(args.input_dir), "merge", f"input directory {args.input_dir} does not exist", "download the inventory artifacts first")
            for name in sorted(os.listdir(args.input_dir)):
                path = os.path.join(args.input_dir, name)
                if os.path.isfile(path) and name.endswith(".json") and os.path.abspath(path) != os.path.abspath(args.out or ""):
                    paths.append(path)
        require(paths, "merge", "no image inventory documents given", "pass --in or --image-json")
        documents = load_image_documents(paths)
        require_targets = [name.strip() for name in args.require.split(",") if name.strip()]
        resolver = None
        if not args.no_map:
            def fetch(url):
                request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
                with urllib.request.urlopen(request, timeout=FETCH_TIMEOUT) as response:
                    return response.read()
            resolver = SnapshotResolver(fetch, timestamp)
        repo = args.repo or os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        inventory = build_inventory(documents, resolver, repo, require_targets)
        payload = json.dumps(inventory, indent=2, sort_keys=True) + "\n"
        if args.out:
            os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
            with open(args.out, "w", encoding="utf-8") as handle:
                handle.write(payload)
        else:
            sys.stdout.write(payload)
        if not inventory["audit"]["passed"]:
            for failure in inventory["audit"]["failures"]:
                print(f"error: {failure['target']}: {failure['problem']}; {failure['action']}", file=sys.stderr)
            return 1
        return 0
    except Failure as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))