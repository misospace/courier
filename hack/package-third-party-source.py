#!/usr/bin/env python3
"""Assemble the release-pinned corresponding-source archive for third-party components.

Usage: package-third-party-source.py MANIFEST.json OUTPUT.tar.gz

The manifest is the interface between the per-digest redistribution inventory
and this assembler: it lists exactly the components whose licenses require
corresponding-source delivery (GPL/LGPL and similar copyleft), with immutable
pinned download locations. It is generated from the inventory or hand-curated
against this schema:

  {
    "schema": "courier-third-party-source-manifest/v1",
    "release": "<release tag this archive is keyed to>",
    "components": [
      {
        "name": "<component name>",
        "version": "<component version>",
        "kind": "debian" | "npm" | "go",
        "license": "<license identifier>",
        "artifacts": [{"url": "<https or file url>", "sha256": "<64 hex>"}],
        "relink": false,
        "relink_artifacts": [{"url": "...", "sha256": "..."}]
      }
    ]
  }

debian artifacts are exactly one .dsc; its Checksums-Sha256 stanza must list
every referenced source file, which is downloaded and verified from the same
directory. npm and go artifacts are exactly one source archive (tar or zip)
that must contain a license text. Components with relink true carry
relink_artifacts (object files or equivalent prebuilt binaries for LGPL shared
libraries) into a relinking/ directory.

A license text is a file named LICENSE, COPYING, NOTICE, COPYRIGHT or a
LICENSE-* variant that sits at the archive root, directly inside the archive's
common root directory, or at debian/copyright below that root. Matching the
common root rather than a fixed depth is what lets both the Go module zip
shape (module/path@version/LICENSE) and the native Debian source shape
(source/debian/copyright) carry their license. Debian quilt sources take their
copyright from the .debian.tar patch tar and their upstream license from the
.orig tar; native Debian sources have a single <name>_<version>.tar.xz whose
tree carries debian/copyright.

The archive is separate from Courier's own AGPL corresponding source archive
built by package-corresponding-source.sh and never contains the repository
tree. Set COURIER_THIRD_PARTY_SOURCE_MAX_BYTES to bound each download and
SOURCE_DATE_EPOCH to control the embedded timestamps; output is reproducible.
"""

import argparse
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import sys
import tarfile
import tempfile
import urllib.parse
import urllib.request
import zipfile

MANIFEST_SCHEMA = "courier-third-party-source-manifest/v1"
KINDS = {"debian", "npm", "go"}
LICENSE_NAMES = {
    "LICENSE",
    "LICENSE.TXT",
    "LICENSE.MD",
    "LICENCE",
    "LICENCE.TXT",
    "COPYING",
    "COPYING.TXT",
    "COPYING.MD",
    "COPYING.LIB",
    "COPYING.LESSER",
    "NOTICE",
    "NOTICE.TXT",
    "COPYRIGHT",
}
SAFE_COMPONENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._+~:-]{0,199}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
DEBIAN_PATCH_TAR_RE = re.compile(r"\.(debian\.tar\.(gz|xz|bz2)|diff\.gz)$")
DEBIAN_SOURCE_TAR_RE = re.compile(r"\.(tar|tar\.gz|tar\.xz|tar\.bz2|tgz|tbz2|txz)$")
RESERVED_STAGE_NAMES = {"licenses", "relinking"}
DEFAULT_MAX_BYTES = 1 << 30
LICENSE_MEMBER_MAX_BYTES = 1 << 20
DSC_MAX_BYTES = 1 << 18


class Failure(Exception):
    pass


def fail(component, problem, action):
    raise Failure(f"{component}: {problem}; {action}")


def require(condition, component, problem, action):
    if not condition:
        fail(component, problem, action)


def download(url, dest, sha256_expected, max_bytes, size_expected=None, label=None):
    label = label or url
    scheme = urllib.parse.urlsplit(url).scheme
    require(
        scheme in ("https", "file"),
        label,
        f"unsupported URL scheme {scheme!r} for {url}",
        "pin sources to https or file URLs",
    )
    hasher = hashlib.sha256()
    size = 0
    opener = urllib.request.build_opener()
    opener.addheaders = [("User-Agent", "courier-third-party-source/1")]
    try:
        with opener.open(url, timeout=60) as response, open(dest, "wb") as out:
            while True:
                chunk = response.read(1 << 16)
                if not chunk:
                    break
                size += len(chunk)
                if size > max_bytes:
                    fail(label, f"download {url} exceeds {max_bytes} bytes", "raise the limit or drop the component")
                hasher.update(chunk)
                out.write(chunk)
    except OSError as exc:
        fail(label, f"download {url} failed: {exc}", "check the pinned URL")
    actual = hasher.hexdigest()
    require(actual == sha256_expected, label, f"{url} sha256 mismatch (got {actual})", "fix the manifest pin")
    require(
        size_expected is None or size == size_expected,
        label,
        f"{url} size mismatch (got {size}, stanza declares {size_expected})",
        "fix the manifest or pin a different snapshot",
    )


def load_manifest(path):
    try:
        with open(path, encoding="utf-8") as handle:
            manifest = json.load(handle)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        fail(path, f"cannot read manifest: {exc}", "provide a valid JSON manifest")
    require(
        isinstance(manifest, dict) and manifest.get("schema") == MANIFEST_SCHEMA,
        path,
        f"manifest schema must be {MANIFEST_SCHEMA}",
        "generate or curate the manifest against this schema",
    )
    release = manifest.get("release")
    require(
        isinstance(release, str) and SAFE_COMPONENT_RE.match(release) and release not in (".", ".."),
        path,
        f"release {release!r} is not a usable archive key",
        "set release to the exact release tag",
    )
    components = manifest.get("components")
    require(isinstance(components, list) and components, path, "no components listed", "list every source-required component")
    return manifest


def validate_component(entry):
    require(isinstance(entry, dict), "manifest entry", "component must be an object", "fix the manifest")
    for field in ("name", "version", "kind", "license"):
        value = entry.get(field)
        require(isinstance(value, str) and value, "manifest entry", f"{field} is required", "fix the manifest")
    label = f"{entry['name']} {entry['version']} ({entry['kind']})"
    for field in ("name", "version"):
        value = entry[field]
        require(
            SAFE_COMPONENT_RE.match(value) and value not in (".", ".."),
            label,
            f"{field} {value!r} is not path-safe",
            "fix the manifest",
        )
    require(entry["kind"] in KINDS, label, f"unknown kind {entry['kind']!r}", f"use one of {sorted(KINDS)}")
    artifacts = entry.get("artifacts")
    require(isinstance(artifacts, list) and artifacts, label, "artifacts are required", "pin at least one source artifact")
    for artifact in artifacts:
        require(isinstance(artifact, dict), label, "artifact must be an object", "fix the manifest")
        url = artifact.get("url")
        digest = artifact.get("sha256")
        require(isinstance(url, str) and url, label, "artifact url is required", "pin the artifact URL")
        require(isinstance(digest, str) and SHA256_RE.match(digest), label, f"artifact sha256 {digest!r} is invalid", "pin the lowercase hex sha256")
    relink = entry.get("relink", False)
    require(isinstance(relink, bool), label, "relink must be a boolean", "fix the manifest")
    relink_artifacts = entry.get("relink_artifacts", [])
    require(isinstance(relink_artifacts, list), label, "relink_artifacts must be a list", "fix the manifest")
    require(relink or not relink_artifacts, label, "relink_artifacts set without relink true", "set relink true or drop relink_artifacts")
    if relink:
        require(relink_artifacts, label, "relink true needs relink_artifacts", "pin the prebuilt binaries or object files, or set relink false")
        for artifact in relink_artifacts:
            require(isinstance(artifact, dict), label, "relink artifact must be an object", "fix the manifest")
            url = artifact.get("url")
            digest = artifact.get("sha256")
            require(isinstance(url, str) and url, label, "relink artifact url is required", "pin the artifact URL")
            require(isinstance(digest, str) and SHA256_RE.match(digest), label, f"relink artifact sha256 {digest!r} is invalid", "pin the lowercase hex sha256")
    require(len(artifacts) == 1, label, f"{entry['kind']} components pin exactly one source artifact", "split multi-archive components or fold files into the .dsc stanza")
    return label


def is_license_name(name):
    upper = name.upper()
    return upper in LICENSE_NAMES or upper.startswith("LICENSE-")


def normalize_member(name):
    parts = [part for part in name.split("/") if part not in ("", ".")]
    return "/".join(parts)


def common_root(directories):
    """Longest directory prefix shared by every archive member."""
    root = []
    for segments in zip(*directories):
        if len(set(segments)) != 1:
            break
        root.append(segments[0])
    return root


def is_license_candidate(parts, root):
    """True for a license text at the archive root, in its common root, or at debian/copyright."""
    if ".." in parts or not is_license_name(parts[-1]):
        return False
    parent = parts[:-1]
    if len(parent) <= 1:
        return True
    if parent == root:
        return True
    return parts == root + ["debian", "copyright"]


def flat_license_name(member_path):
    """Flatten a member path into one bounded license file name."""
    flat = member_path.replace("/", "_")
    if len(flat) > 200:
        flat = flat[:180] + "-" + hashlib.sha256(member_path.encode("utf-8")).hexdigest()[:16]
    return flat


def license_members(path):
    """Return (member_path, text_bytes) for the license texts in a source archive."""
    if zipfile.is_zipfile(path):
        return zip_license_members(path)
    return tar_license_members(path)


def zip_license_members(path):
    members = []
    with zipfile.ZipFile(path) as archive:
        infos = [info for info in archive.infolist() if not info.is_dir()]
        paths = [normalize_member(info.filename) for info in infos]
        root = common_root([member.split("/")[:-1] for member in paths])
        for info, member_path in zip(infos, paths):
            if not is_license_candidate(member_path.split("/"), root):
                continue
            if not 0 < info.file_size <= LICENSE_MEMBER_MAX_BYTES:
                continue
            with archive.open(info) as handle:
                data = handle.read(LICENSE_MEMBER_MAX_BYTES + 1)
            if len(data) <= LICENSE_MEMBER_MAX_BYTES:
                members.append((member_path, data))
    return members


def tar_license_members(path):
    members = []
    with tarfile.open(path, mode="r:*") as archive:
        entries = [member for member in archive.getmembers() if member.isfile()]
        paths = [normalize_member(member.name) for member in entries]
        root = common_root([member.split("/")[:-1] for member in paths])
        for member, member_path in zip(entries, paths):
            if not is_license_candidate(member_path.split("/"), root):
                continue
            if not 0 < member.size <= LICENSE_MEMBER_MAX_BYTES:
                continue
            handle = archive.extractfile(member)
            if handle is None:
                continue
            data = handle.read(LICENSE_MEMBER_MAX_BYTES + 1)
            if len(data) <= LICENSE_MEMBER_MAX_BYTES:
                members.append((member_path, data))
    return members


def debian_copyright_member(patch_tar):
    try:
        with tarfile.open(patch_tar, mode="r:*") as archive:
            for member in archive.getmembers():
                if normalize_member(member.name) == "debian/copyright" and member.isfile():
                    if not 0 < member.size <= LICENSE_MEMBER_MAX_BYTES:
                        return None
                    handle = archive.extractfile(member)
                    return handle.read() if handle else None
    except tarfile.TarError:
        return None
    return None


def dsc_payload_lines(text):
    """Unwrap PGP clearsigned .dsc armor and undo dash-escaping."""
    lines = text.splitlines()
    if lines and lines[0].startswith("-----BEGIN PGP SIGNED MESSAGE-----"):
        index = 1
        while index < len(lines) and lines[index].strip():
            index += 1
        while index < len(lines) and not lines[index].strip():
            index += 1
        body = []
        for line in lines[index:]:
            if line.startswith("-----BEGIN PGP SIGNATURE-----"):
                break
            body.append(line[2:] if line.startswith("- ") else line)
        lines = body
    return lines


def parse_dsc(path, name, version, label):
    with open(path, "rb") as handle:
        raw = handle.read(DSC_MAX_BYTES + 1)
    require(len(raw) <= DSC_MAX_BYTES, label, ".dsc is implausibly large", "check the pin")
    text = raw.decode("utf-8", errors="strict")
    fields = {}
    lines = dsc_payload_lines(text)
    index = 0
    while index < len(lines) and lines[index].strip():
        line = lines[index]
        if ":" in line and not line.startswith((" ", "\t")):
            key, _, value = line.partition(":")
            fields[key.strip()] = value.strip()
        index += 1
    require(fields.get("Source") == name, label, f".dsc Source {fields.get('Source')!r} does not match manifest name", "fix the manifest pin")
    require(fields.get("Version") == version, label, f".dsc Version {fields.get('Version')!r} does not match manifest version", "fix the manifest pin")
    stanza_header = "Checksums-Sha256:"
    require(stanza_header in fields or any(line == stanza_header for line in lines), label, ".dsc lacks a Checksums-Sha256 stanza", "pin a source with sha256 checksums")
    referenced = []
    in_stanza = False
    for line in lines:
        if line == stanza_header:
            in_stanza = True
            continue
        if in_stanza:
            if not line.startswith(" "):
                break
            parts = line.strip().split(" ")
            require(len(parts) == 3, line, "malformed Checksums-Sha256 entry", "check the pin")
            digest, size, filename = parts
            require(bool(SHA256_RE.match(digest)), line, "malformed sha256 in .dsc", "check the pin")
            require(size.isdigit(), line, "malformed size in .dsc", "check the pin")
            require(
                filename
                and "\0" not in filename
                and "/" not in filename
                and "\\" not in filename
                and filename not in (".", ".."),
                line,
                f"referenced file {filename!r} is not a plain name",
                "check the pin",
            )
            referenced.append((digest, int(size), filename))
    require(referenced, label, "empty Checksums-Sha256 stanza", "pin a source with sha256 checksums")
    return referenced


def artifact_basename(url, fallback):
    tail = urllib.parse.unquote(urllib.parse.urlsplit(url).path.rsplit("/", 1)[-1])
    safe = re.sub(r"[^A-Za-z0-9._+~:-]", "_", tail)
    return safe if safe and not safe.startswith(".") else fallback


def assemble(manifest, out_path, work, max_bytes, epoch):
    release = manifest["release"]
    root = f"courier-third-party-source-{release}"
    staged = os.path.join(work, root)
    os.makedirs(staged)

    seen = set()
    rows = []
    for entry in manifest["components"]:
        label = validate_component(entry)
        key = (entry["kind"], entry["name"], entry["version"])
        require(key not in seen, label, "duplicate component", "merge the pins into one component")
        seen.add(key)

        component_dir = os.path.join(staged, "components", entry["kind"], entry["name"], entry["version"])
        licenses_dir = os.path.join(component_dir, "licenses")
        os.makedirs(licenses_dir)
        artifact = entry["artifacts"][0]
        staged_files = []
        staged_names = {}

        def reserve_stage_name(name, digest):
            """Claim a staged file name so that two pinned files cannot overwrite each other."""
            require(
                name not in RESERVED_STAGE_NAMES,
                label,
                f"file name {name!r} collides with a reserved directory name",
                "pin sources whose file names do not shadow the archive layout",
            )
            if name in staged_names:
                require(
                    staged_names[name] == digest,
                    label,
                    f"two different pinned files would be stored as {name!r}",
                    "pin sources whose file names are distinct",
                )
                return False
            staged_names[name] = digest
            return True

        if entry["kind"] == "debian":
            dsc_name = artifact_basename(artifact["url"], f"{entry['name']}_{entry['version']}.dsc")
            dsc_path = os.path.join(work, "entry.dsc")
            download(artifact["url"], dsc_path, artifact["sha256"], max_bytes, label=label)
            referenced = parse_dsc(dsc_path, entry["name"], entry["version"], label)
            dsc_staged = os.path.join(component_dir, dsc_name)
            reserve_stage_name(dsc_name, artifact["sha256"])
            shutil.copyfile(dsc_path, dsc_staged)
            staged_files.append(dsc_staged)
            base_dir = os.path.dirname(urllib.parse.urlsplit(artifact["url"]).path)
            texts = []
            # Patch tars first so Debian's debian/copyright wins over an upstream copy of the same path.
            for digest, size, filename in sorted(referenced, key=lambda item: 0 if DEBIAN_PATCH_TAR_RE.search(item[2]) else 1):
                if not reserve_stage_name(filename, digest):
                    continue
                dest = os.path.join(component_dir, filename)
                url = urllib.parse.urljoin(artifact["url"], f"{base_dir}/{filename}")
                download(url, dest, digest, max_bytes, size_expected=size, label=label)
                staged_files.append(dest)
                if DEBIAN_PATCH_TAR_RE.search(filename):
                    copyright_text = debian_copyright_member(dest)
                    if copyright_text is not None:
                        texts.append(("debian/copyright", copyright_text))
                elif DEBIAN_SOURCE_TAR_RE.search(filename):
                    texts.extend(license_members(dest))
            require(texts, label, "no copyright or license text in the pinned source", "pin a source that carries debian/copyright or a top-level license")
        else:
            fallback = f"{entry['name']}-{entry['version']}.bin"
            stored = artifact_basename(artifact["url"], fallback)
            reserve_stage_name(stored, artifact["sha256"])
            dest = os.path.join(component_dir, stored)
            download(artifact["url"], dest, artifact["sha256"], max_bytes, label=label)
            staged_files.append(dest)
            texts = license_members(dest)
            require(texts, label, "no license text in the pinned archive", "pin a source archive that carries its license at the top level")

        written_texts = set()
        for member_path, text in texts:
            flat = flat_license_name(member_path)
            if flat in written_texts:
                continue
            written_texts.add(flat)
            with open(os.path.join(licenses_dir, flat), "wb") as handle:
                handle.write(text)

        if entry.get("relink"):
            relink_dir = os.path.join(component_dir, "relinking")
            os.makedirs(relink_dir)
            for index, relink_artifact in enumerate(entry["relink_artifacts"]):
                stored = artifact_basename(relink_artifact["url"], f"{entry['name']}-{entry['version']}-relink-{index}")
                dest = os.path.join(relink_dir, f"{index}-{stored}")
                download(relink_artifact["url"], dest, relink_artifact["sha256"], max_bytes, label=label)
            note = (
                f"# Relinking materials for {entry['name']} {entry['version']}\n\n"
                f"License: {entry['license']}\n\n"
                f"The numbered files in this directory are the exact prebuilt binaries or object files\n"
                f"for {entry['name']} {entry['version']} as conveyed by Courier release {release}.\n"
                f"This component is conveyed under terms that require materials permitting re-linking:\n"
                f"build the complete corresponding source in ../, replace these files, and link your\n"
                f"work against them.\n"
            )
            with open(os.path.join(relink_dir, "RELINKING.md"), "w", encoding="utf-8") as handle:
                handle.write(note)

        rows.append((entry, [os.path.relpath(p, staged) for p in staged_files]))

    manifest_json = json.dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n"
    with open(os.path.join(staged, "manifest.json"), "w", encoding="utf-8") as handle:
        handle.write(manifest_json)

    readme = io.StringIO()
    readme.write(f"# Courier {release} third-party corresponding source\n\n")
    readme.write(
        "This archive carries the complete corresponding source, license texts, and\n"
        "copyright or notice materials for third-party components conveyed in the\n"
        f"Courier {release} images whose licenses require source delivery.\n"
        "It is separate from Courier's own AGPL-3.0-only corresponding source, published\n"
        f"as courier-source-<revision>.tar.gz on the same release. manifest.json pins the URL\n"
        "and sha256 of every source artifact; stored .dsc files pin the checksums of the\n"
        "Debian source files they reference.\n\n"
        "## Components\n\n"
    )
    for entry, files in rows:
        readme.write(f"- {entry['name']} {entry['version']} ({entry['kind']}, {entry['license']})\n")
        for name in files:
            readme.write(f"  - {name}\n")
        if entry.get("relink"):
            readme.write(f"  - relinking materials in components/{entry['kind']}/{entry['name']}/{entry['version']}/relinking/\n")
    readme.write(
        "\nRebuild byte-identically by re-running hack/package-third-party-source.py with\n"
        "the same manifest and SOURCE_DATE_EPOCH.\n"
    )
    with open(os.path.join(staged, "README.md"), "w", encoding="utf-8") as handle:
        handle.write(readme.getvalue())

    tmp_out = out_path + ".tmp"
    with open(tmp_out, "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz:
            with tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as archive:
                directory = tarfile.TarInfo(root)
                directory.type = tarfile.DIRTYPE
                directory.mode = 0o755
                directory.uid = directory.gid = 0
                directory.uname = directory.gname = ""
                directory.mtime = epoch
                directory.size = 0
                archive.addfile(directory)
                paths = []
                for current, dirs, names in os.walk(staged):
                    dirs.sort()
                    for name in sorted(names):
                        paths.append(os.path.join(current, name))
                for path in sorted(paths, key=lambda p: os.path.relpath(p, work)):
                    info = archive.gettarinfo(path, arcname=os.path.relpath(path, work))
                    info.mode = 0o644
                    info.uid = info.gid = 0
                    info.uname = info.gname = ""
                    info.mtime = epoch
                    with open(path, "rb") as handle:
                        archive.addfile(info, handle)
    os.replace(tmp_out, out_path)


def main(argv):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("manifest")
    parser.add_argument("output")
    args = parser.parse_args(argv)
    max_bytes = os.environ.get("COURIER_THIRD_PARTY_SOURCE_MAX_BYTES")
    try:
        max_bytes = int(max_bytes) if max_bytes else DEFAULT_MAX_BYTES
    except ValueError:
        parser.error("COURIER_THIRD_PARTY_SOURCE_MAX_BYTES must be an integer")
    epoch = os.environ.get("SOURCE_DATE_EPOCH")
    try:
        epoch = int(epoch) if epoch else 0
    except ValueError:
        parser.error("SOURCE_DATE_EPOCH must be an integer")
    os.makedirs(os.path.dirname(os.path.abspath(args.output)), exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="courier-third-party-source-") as work:
        try:
            manifest = load_manifest(args.manifest)
            assemble(manifest, args.output, work, max_bytes, epoch)
        except (Failure, UnicodeError, tarfile.TarError, zipfile.BadZipFile) as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
    print(f"wrote {args.output}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
