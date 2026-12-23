# Licensing and corresponding source

Courier is licensed under the GNU Affero General Public License, version 3 only (AGPL-3.0-only). Commercial and personal use are welcome under its terms. The license does not require submitting patches upstream.

## Historical and third-party rights

The previous Apache-2.0 license is preserved in [LICENSES/Apache-2.0.txt](../LICENSES/Apache-2.0.txt). Earlier valid grants remain in force; see [NOTICE](../NOTICE). Independent programs packaged with Courier and third-party code retain their own licenses and notices. The Courier image license label describes Courier, not every component of its base image or toolchain. The operator console vendors the shared Misospace design system from misospace/ui (AGPL-3.0-only, the same license as Courier). Its pinned upstream license text and provenance travel in `internal/console/static/vendor/misospace-ui/`; see [Misospace design system](./misospace-ui.md).

## Corresponding source

This section covers Courier's own source offer. The source of third-party components travels in a separate archive, described in the third-party source delivery section below.

The release workflow starts on the tag that release-please creates just before it saves the GitHub Release as a draft. A draft release triggers no workflow in GitHub Actions, so the tag push is the trigger. The workflow publishes a revision-named source archive before publishing images, and publishes the draft only after the redistribution asset verification passes; see Release asset publication below. A manual rerun must target a release tag rather than a branch. It contains the committed tree, build and installation definitions, and vendored Go build dependencies. The release manager and console binaries embed its URL. The console offers it at /source from every page; the read, contribution and metrics MCP HTTP APIs advertise it in a Link response header with rel="source". The image revision label also identifies the exact repository commit.

For a modified or locally built deployment, set COURIER_SOURCE_URL in both the manager and console environments to the actual no-charge corresponding-source archive. With Helm, use controllers.main.containers.main.env.COURIER_SOURCE_URL and controllers.console.containers.console.env.COURIER_SOURCE_URL. Override the URL for the corresponding deployed build, not upstream main. The console returns 503 instead of pretending to offer source when no valid URL is configured. The standalone metrics MCP binary is built separately from the release images; set COURIER_SOURCE_URL in its environment as well. Never include credentials in the source URL.

The coordinator and harness images include the exact Git source tarball used for their custom Git build, together with its COPYING notice, at /usr/share/doc/courier/third-party/git. The CI license-inventory job collects linked Go license reports and the image jobs produce SPDX SBOMs for all five image targets. The linked Go report is checked against reviewed permissive classifications (and Courier's own AGPL license) in CI and release builds. All Courier images also carry the vendor-preserved Go dependency license and notice files, Go toolchain LICENSE/PATENTS, and, where installed, the pinned mise/OpenCode license texts. The Go toolchain images also carry the license texts of the controller-gen and Helm binaries that they bake, at /usr/share/doc/courier/third-party/controller-gen and /usr/share/doc/courier/third-party/helm. Each of those two directories also carries a modules.txt file, a notices.txt file, and a modules tree. The modules.txt file lists the Go modules whose code is linked into that baked binary; it is read from the build info of that binary and cross-checked against the module resolution the tool's build list produces, so the two sets cannot drift apart. The notices.txt file lists the exact license and notice files each of those modules carries, and the modules tree holds those files. The Go image notice contract fails when a modules.txt or notices.txt file is missing or empty, when a module the module manifest lists carries none of the files the notice manifest records for it, when one of those files is missing or empty, when a recorded module or notice path is not a plain relative path inside that tool's own notice tree, when a recorded notice file is a symlink instead of a real file in that tree, or when the tool's own notice tree, one of its manifests, or its license file stands behind a symlinked component. The per-digest inventory reads the two manifests the same way: it reads neither a manifest that is a symlink nor one that lies behind a symlinked directory, and it fails the digest when it cannot read them. The per-digest inventory records each baked tool's module set next to its tool pins and binary digests. Image SBOMs remain inputs to manual redistribution review, not proof of compliance. The redistribution compliance gate below verifies these files and the SPDX inventory of every image.

The CI image-inventory job records every installed package, the exact Debian source version for each Debian package, and the notice files of each image digest. It reads the image's dpkg package database from /var/lib/dpkg/status or, for the distroless manager image, the per-package control files under /var/lib/dpkg/status.d. The job fails if an image carries no installed Debian package database, if a Debian package has no exact source version, if a required notice file is missing, or if an image carries no digest. The release workflow attaches the same inventory to the release that carries the published digests; see Release asset publication below.

Distributors must provide complete corresponding source and applicable notices as required by the licenses of the software they convey. Operators of modified Courier versions supporting remote network interaction must prominently offer the actual corresponding source to remote users, as required by AGPL section 13. An upstream repository link alone is not sufficient if it does not contain the modifications or other required corresponding source. Provide a no-charge, network-accessible source location for that deployed version, including required build and installation scripts. This does not require exposing secrets or unrelated services.

For local chart packaging, copy LICENSE, NOTICE and LICENSES/Apache-2.0.txt into the chart (as the release workflow does) before running helm package. Preserve the separate licenses of chart dependencies.

## Redistribution compliance gate

The gate program `hack/redistribution` verifies the third-party components in a Courier image. It reads the contract in `config/redistribution/requirements.json`. The contract covers the five image targets: manager, coordinator, coordinator-go, harness, and harness-go. Each target lists the components that need a notice, the components that need their source, and the evidence that proves the delivery.

An entry names one component or one scope. A component entry names a single component. A scope entry covers every package of that ecosystem in the SPDX inventory. The four scopes are debian, npm, golang, and other. A component entry that pins a version covers only packages of that version. An entry without a version pin covers any version.

Run the gate from the repository root:

```sh
go run ./hack/redistribution --requirements config/redistribution/requirements.json --target manager --sbom courier-manager.spdx.json --image courier:ci
```

The gate takes an SPDX file, an image, and a source manifest. It requires at least one of the three and exits 2 when none is given. Without an image, the gate reads the SPDX file alone. Without an SPDX file, the gate verifies the evidence files in the image alone. When the contract carries a third-party-source-archive obligation without an exception, the gate requires the manifest. It reports a violation when the manifest is missing.

The gate treats the GPL family, that is GPL, LGPL and AGPL, as copyleft. It treats every other license as notice-only.

The gate reads the license of every package in the SPDX file. A package with a copyleft license needs its source. Such a package must be covered by an entry that delivers the source. An entry that delivers a notice only does not cover that package. A package with a notice-only license must be covered by an entry of any obligation. A package that no entry covers fails the gate. An entry that records an exception covers the package, and the gate reports the exception as open. A package whose license is NOASSERTION never fails the gate. The gate also skips the Courier module itself, because the Courier source offer is a separate mechanism.

The gate writes one line per violation to standard error:

```text
target=manager component=git: the image does not carry /usr/share/doc/courier/third-party/git/COPYING; add the file to the image at /usr/share/doc/courier/third-party/git/COPYING
```

Every line names the target, the component, the problem, and the action that fixes it. The exit code is 0 when the gate finds no violation. It is 1 when the gate finds at least one violation. It is 2 when an input is wrong or when none of the three is given.

The CI workflow runs the gate in every image job. Each run follows the SPDX inventory step of that job. The release workflow runs the gate for the five published images after it verifies the published license files. When the repository carries a third-party source manifest, the workflow passes the manifest to the gate before the release assets publish. The gate proves the manifest against the published images for every third-party-source-archive obligation that records no exception, and it skips entries that record an exception. Every third-party source archive obligation records an exception today, so the proof validates only the manifest schema until curation removes those exceptions.

## Redistribution evidence

The contract records the evidence for every target. The gate extracts `/usr/share/doc/courier` from the image and verifies these paths:

- `/usr/share/doc/courier/third-party/go/go/LICENSE`
- `/usr/share/doc/courier/third-party/go/go/PATENTS`
- `/usr/share/doc/courier/third-party/go/modules/*`

The coordinator, coordinator-go, harness, and harness-go images carry these paths too:

- `/usr/share/doc/courier/third-party/opencode/*`
- `/usr/share/doc/courier/third-party/git/git-v2.47.3.tar.gz`
- `/usr/share/doc/courier/third-party/git/COPYING`
- `/usr/share/doc/courier/third-party/mise/LICENSE`

The contract pins the sha256 of the Git tarball. The gate fails when the file in the image carries a different digest. A path entry passes when the image carries that file and the file is not empty. A glob entry passes when the image carries at least one file that matches it and that file is not empty. An evidence path must stay under /usr/share/doc/courier. The gate rejects a path or a glob that contains a .. segment or a null byte. The gate resolves symlinks and reads only the resolved file. If the resolved file lies outside the extracted evidence, the gate reports a violation.

The CI workflow and the release workflow write an SPDX inventory of every image with the anchore/sbom-action. The gate reads that inventory to find the packages with a copyleft license.

## Remaining redistribution exceptions

The contract records every open exception with a reason and with the URL of the issue that tracks it.

The Debian OS package source is the first exception. Debian OS packages carry copyleft licenses. Their source arrives in the third-party corresponding-source archive. The release workflow publishes the per-digest inventory with each release, and the archive attaches when the repository carries a source manifest; see Release asset publication below.

The npm package set is the second exception. The npm packages of the pinned OpenCode build travel with their license and notice files in the image. The npm CLI of the node base image travels with that base image. The per-digest inventory of the npm set lands in issue #994.

The baked controller-gen and Helm licenses are the third exception. The license text of each binary reaches the image, and issue #1074 adds each binary's modules.txt and notices.txt files and the license and notice files of the Go modules linked into it. The gate still records an open exception for these two components. The per-digest inventory that ties these notices to each release digest lands in issue #994.

The components without a package manager identity are the fourth exception. The image notice contract in hack/verify-image-licenses.sh covers them. The per-digest inventory of them lands in issue #994.

The packages whose SPDX license is NOASSERTION are the fifth case. The gate counts them and lists up to twenty names in its summary. The gate never fails on these packages. A reviewer reads them by hand.

## Third-party source delivery

The third-party corresponding-source archive delivers the source of the components whose licenses require it. The archive is the planned mechanism for that delivery. No manifest exists yet; its curation is ongoing. The release workflow builds and attaches the archive when the repository carries a manifest, and the release-asset verification requires it in that case; see Release asset publication below. The archive is separate from Courier's own AGPL source archive. It never contains the Courier repository tree.

The script `hack/package-third-party-source.py` builds the archive. It reads a manifest and writes the archive. The manifest uses the schema `courier-third-party-source-manifest/v1`. It lists every component that needs source delivery. Each entry holds the name, the version, the kind, the license, and the pinned URL and sha256 of the source artifact.

When the gate runs with a manifest, it proves the manifest against every third-party-source-archive obligation in the contract that records no exception. A component entry must appear in the manifest with the same name and version. A scope entry must cover every copyleft package of its scope in the SPDX inventory that no component entry covers. Each of those packages must appear in the manifest with the same kind, name, and version. Without an SPDX file, the gate cannot prove the coverage of a scope entry and reports a violation; run the gate with the SPDX inventory of the image. A component entry does not need the SPDX file: the manifest must carry the named component.

The archive lays out each component in its own directory:

```text
components/<kind>/<name>/<version>/
```

The directory holds the pinned source artifacts. Its `licenses` subdirectory holds the license texts. Its `relinking` subdirectory holds the prebuilt objects for the components that need relinking. The archive root holds `manifest.json` and `README.md`.

The Debian source artifact is a `.dsc` file. The npm and Go source artifacts are source archives. Every artifact carries its license text.

## Release asset publication

Release-please saves every release as a draft, with `draft` and `force-tag-creation` set in `release-please-config.json` so the tag exists immediately and the next release still finds the previous one. The Release workflow runs when release-please creates that tag, because a draft release triggers no workflow: the run first waits for the draft to appear, then builds and pushes the five images, attaches the per-digest inventory and, when the repository carries a manifest, the third-party source archive to the draft through `hack/publish-release-assets.py`, verifies the assets, and publishes the draft only after the verification passes:

- `courier-image-inventory-<version>.json` — the per-digest inventory. The workflow pulls each of the five published images by its release tag, records the manifest digest the registry serves for it, extracts a per-image inventory document with `hack/inventory-image-packages.py`, and merges the five documents with `--require manager,coordinator,coordinator-go,harness,harness-go`. The merge records the declared build pins from the released revision's checkout, so the inventory carries the pins that release was built with. It also pins the snapshot.debian.org mapping to the release creation day, so a re-run of the same release reproduces the same asset. The merge stays the completeness gate: it fails with the package, the component, and the required action when an image's inventory is incomplete.
- `courier-third-party-source-<version>.tar.gz` — the third-party corresponding-source archive, built by `hack/package-third-party-source.py` from `config/third-party-source-manifest.json` in the released revision's checkout. The workflow attaches it only when that manifest exists and its `release` key names the release being published. A manifest keyed to another release stops the run before the workflow changes any release asset. Without a manifest the archive is not required, because the redistribution contract records the archive exceptions above.

An asset already on the release is left untouched when the regenerated content matches it, ignoring the inventory's `generated_at` stamp. An asset whose regenerated content differs is preserved and the run fails. Both assets are built, and every existing asset is reconciled against its regenerated content, before the first attach, so a build or reconciliation failure leaves the release's asset set unchanged. A failure after the first attach — the archive upload, or the verification that follows both uploads — can leave the inventory attached without the archive, or leave the attached assets unverified. The workflow refuses a full re-publish once the release carries an asset, so recover through the backfill: re-run the Release workflow with the `release_tag` input set to the published tag, which re-publishes the assets without rebuilding the images and reconciles the release against the regenerated assets to complete the set. Re-run the backfill with the `replace_assets` input set, which passes `--replace-assets` to the publisher, only after you confirm the correction is intended, so a historical tag that moved cannot silently overwrite published evidence. The workflow then runs `hack/verify-release-assets.py` against the live release, draft or published: it requires the inventory asset to parse, to cover all five image targets with a sha256 manifest digest that the entry's own repo digests carry, and to have passed its audit. It requires the archive asset whenever the manifest exists and its `release` key names the release. A manifest keyed to another release is a verification failure. Every failure names the target, the asset, the problem, and the action that fixes it.

The workflow also refuses a full re-publish when the release already carries an inventory or archive asset, because rebuilding the images would move the tags past the published evidence. Use the `release_tag` input to re-publish the assets for a published release, or remove the published assets first when the images must be rebuilt.

A draft release whose run failed recovers without moving published evidence. When the draft carries no redistribution asset, fix the cause and re-run the Release workflow against the tag with the `release_tag` input empty: the full re-publish rebuilds the images, re-attaches and verifies the assets, and publishes the draft. When the draft already carries an asset, the full re-publish refuses; re-run the backfill with the `release_tag` input set to the draft's tag to reconcile and complete the asset set. The backfill never changes the draft state of a release, so once the run is green you publish the draft yourself with `gh release edit <tag> --draft=false`.

For historical releases still being distributed, run the Release workflow from the default branch with the `release_tag` input set to the published tag. The `backfill-redistribution-assets` job checks the default branch out for the release tools, then checks the published tag out alongside it. The inventory reads its declared build pins from the tagged revision, so a historical asset never records current pins as its provenance, and the archive manifest, when the tagged revision carries one, comes from that revision and must be keyed to the release. The job pulls the images at that tag and runs the same publish and verification path; it never rebuilds or re-pushes images and never touches the Courier source archive. The first backfill of a tag that carries no inventory asset records the digest the registry serves at backfill time. If the tag moved after publication, that digest is not necessarily the release-time digest, and the new inventory asset becomes the tag's first digest receipt.
