# Misospace design system in the operator console

The console borrows the shared Misospace visual language from
[misospace/ui](https://github.com/misospace/ui). It vendors one pinned release
of that design system and serves the files from its own binary. The console
adds no frontend framework, no build step, no CDN, and no runtime fetch. The
design system is CSS and one small script, so the Go toolchain builds and
tests the console with no Node.js.

## What is vendored

The payload lives under
`internal/console/static/vendor/misospace-ui/` and ships inside the embedded
`static` tree:

| File | Purpose |
| --- | --- |
| `design/tokens.css` | `--ms-*` custom properties: colors for both themes, spacing, radii, control metrics, status colors. |
| `design/primitives.css` | `ms-*` classes: button, badge, card, input, table. |
| `design/theme.js` | Shared theme controller. It exposes `window.msTheme` and is the only theme preference and resolution writer. |
| `manifest.json` | Upstream manifest: SHA-256, SRI string, and byte size for every design file. |
| `PIN.json` | Courier's pin: exact version, consumer-pinned SHA-256 of the release tarball, and the vendored `LICENSE` digest. |
| `LICENSE` | AGPL-3.0-only text of misospace/ui at the pinned tag. |

The console's own `static/main.css` uses only these tokens and classes for
color. It carries local layout and app-specific states, and no palette of its
own. Dark mode comes from the `ms-dark` class that `design/theme.js` manages.

Only an allowlist of files is reachable over HTTP. `internal/console/server.go`
maps `staticAssets` to served paths: the console stylesheet,
`theme-controls.js`, and the three design files. `PIN.json`, `manifest.json`,
and `LICENSE` stay embedded but are never served. The console ships
`theme-controls.js` itself; it only calls `window.msTheme` to show and set the
preference. It stores no state of its own.

The console loads `design/theme.js` synchronously in the page `<head>`, before
the first paint, so the right theme renders immediately. Content Security
Policy stays `default-src 'self'`, so every script and stylesheet is a
same-origin file and no inline script exists. Theme preference lives in the
browser's `localStorage` under the shared key `misospace-ui-theme`. It is not
auth state: signing out does not clear it, and it never reaches the server.

## Pinning and integrity

The pin follows the upstream contract in
[docs/integration.md](https://github.com/misospace/ui/blob/main/docs/integration.md).
`PIN.json` records the exact version and its SHA-256 together, and every
download is checked against that consumer-pinned digest, never against the
release's own `.sha256` asset. At pin time you take the digest from the
release's `.sha256` asset and commit it in the same change as the version.
Upstream never changes a published release, so the pinned bytes stay valid.

## Update and verify commands

All three commands run from the repository root with the pinned Go toolchain.

Verify the checked-in tree offline, against `PIN.json` and `manifest.json`.
This is part of `mise run check`, so a drifted payload fails the checks:

```sh
go run ./cmd/msui-vendor verify
```

Re-anchor against the published release. This command downloads the pinned
tarball, verifies it against the consumer-pinned digest, and fails unless the
checked-in files are byte-identical to the bytes inside the tarball. Run it
when you audit a pin, because the offline verify alone cannot prove the tree
matches what upstream published:

```sh
go run ./cmd/msui-vendor reanchor
```

Update to a new release. Read the new digest from the release's `.sha256`
asset first, then pass version and digest together. The command first runs
the offline verify gate over the existing tree, so a drifted tree fails
before any download or write. It then downloads the canonical release URL,
verifies the tarball against the digest you supplied, verifies every file
against the manifest, and only then writes. On any mismatch it writes
nothing. It rewrites the design files, `manifest.json`, and `PIN.json`, and
it never touches `LICENSE`:

```sh
go run ./cmd/msui-vendor update --version X.Y.Z --digest <64-hex-sha256>
```

Commit the result as one deliberate change. Renovate can propose the version
bump; moving the digest stays part of the same PR.

## When shared functionality is missing

Do not fork or retune shared tokens locally. Missing tokens or primitives
belong in an upstream issue against misospace/ui. The console may keep
documented local exceptions only until upstream ships the replacement.
