// SPDX-License-Identifier: MIT OR Apache-2.0
//! Release archives for `ironcache upgrade`: downloaded (`--to` and `--from-url`, #394), or already on this
//! machine (`--binary`).
//!
//! What a release publishes is a TARBALL per platform and a signed `SHA256SUMS` over them. This checks the
//! tarball against the sums, extracts the binary, and hands it to the SAME verify -> SAVE-first -> swap ->
//! health-gate -> rollback flow a bare local binary runs (the orchestrator is unchanged; this just
//! materializes the binary + a sums locally, exactly as [`super::source`] describes).
//!
//! ## Why shell out to `curl` + `tar` (the posture)
//!
//! The documented upgrade posture (source.rs / verify.rs, the ADR-0017 rationale) is "static + musl +
//! cargo-deny": NO heavy HTTP framework (reqwest/hyper), NO new crypto crate. A from-scratch in-process
//! HTTPS client would need a public-root-cert crate (the tree has none; the console's client is
//! HTTP-only) plus ~300 lines of redirect/TLS/HTTP-1.1 parsing. Instead this uses the SYSTEM `curl`
//! (TLS against the OS trust store, redirects, and byte/time bounds, all battle-tested) and the SYSTEM
//! `tar` (gzip + untar) as BOUNDED subprocesses through [`super::proc::run_bounded`] -- the SAME
//! subprocess seam the `--version` probe already uses (its ETXTBSY retry was added anticipating exactly
//! this freshly-downloaded binary, proc.rs). Zero new Rust dependency; the "simple, kernel-only at
//! runtime" tenet is served, and curl/tar are on every server host the upgrade targets.
//!
//! ## The verify chain (what is trusted, and why)
//!
//! The release publishes `SHA256SUMS` over the TARBALLS (`sha256sum ironcache-*.tar.gz`, release.yml),
//! so the check HERE is the TARBALL's sha256 against that manifest, and the manifest's minisign signature
//! against the pinned key (#386): the SAME [`super::verify::MinisignVerifier`] the local flow uses. The
//! signature is what counts. `SHA256SUMS` comes over the same TLS channel as the tarball, and TLS
//! authenticates the SERVER, not the signer. Then the binary is extracted, and that verified state FORWARDED
//! to the downstream flow as a derived single-entry sums (its own sha256), so `verify -> probe -> swap` runs
//! unchanged.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use super::proc::{BoundedError, run_bounded};
use super::verify::{
    MinisignVerifier, PINNED_UPGRADE_PUBLIC_KEY, Sha256Verifier, Verifier, VerifyError,
    minisig_path,
};

/// The default cap on a fetched artifact: a release tarball is tens of MB; 512 MiB is generous
/// headroom that still refuses a runaway/hostile download. Overridable in [`FetchBounds`].
const DEFAULT_MAX_BYTES: u64 = 512 * 1024 * 1024;

/// The default per-fetch wall-clock bound (each of the tarball + the sums download). Generous for a
/// tens-of-MB artifact on a slow link, bounded so a stalled server cannot wedge the upgrade.
const DEFAULT_FETCH_TIMEOUT: Duration = Duration::from_secs(300);

/// The file name of the executable inside a release tarball (release.yml packages the bare binary).
const RELEASE_BINARY_NAME: &str = "ironcache";

/// Bounds + policy for a fetch: the byte cap, the per-download timeout, and whether to REQUIRE https.
/// The fields are PRIVATE and every public constructor sets `https_only = true`, so a caller can NEVER
/// build production bounds that permit a plaintext (downgradeable) fetch; only the in-crate tests
/// (which point `curl` at a loopback `http://` mock) build the http-permitting variant.
#[derive(Debug, Clone, Copy)]
pub struct FetchBounds {
    /// The maximum bytes any single download may produce (enforced by `curl --max-filesize` AND a
    /// post-download size check, so a chunked/lengthless response cannot smuggle past the cap).
    max_bytes: u64,
    /// The wall-clock bound on each download (`curl --max-time` AND the outer `run_bounded` deadline).
    timeout: Duration,
    /// Require the `https` scheme end to end (`curl --proto '=https'`), so no redirect downgrades to
    /// `http`. ALWAYS true for any public constructor; only a test builds the http-permitting form.
    https_only: bool,
}

impl FetchBounds {
    /// Production bounds with explicit caps; https is ALWAYS required (no plaintext downgrade).
    #[must_use]
    pub fn new(max_bytes: u64, timeout: Duration) -> Self {
        FetchBounds {
            max_bytes,
            timeout,
            https_only: true,
        }
    }
}

impl Default for FetchBounds {
    fn default() -> Self {
        FetchBounds::new(DEFAULT_MAX_BYTES, DEFAULT_FETCH_TIMEOUT)
    }
}

#[cfg(test)]
impl FetchBounds {
    /// TEST-ONLY bounds that PERMIT `http` (to reach the loopback mock server). Never compiled into a
    /// release build, so production genuinely cannot fetch over plaintext.
    fn insecure_for_test(max_bytes: u64, timeout: Duration) -> Self {
        FetchBounds {
            max_bytes,
            timeout,
            https_only: false,
        }
    }
}

/// A typed fetch failure (ERRORS.md: no stringly-typed errors). Every network / subprocess / parse
/// condition maps to a variant; none is a panic.
#[derive(Debug, thiserror::Error)]
pub enum FetchError {
    /// `curl` (or `tar`) could not be run, timed out, or exited non-zero.
    #[error("running {tool} for {what}: {detail}")]
    Subprocess {
        /// The external tool (`curl` / `tar`).
        tool: String,
        /// What it was doing (the URL being fetched / the tarball being extracted).
        what: String,
        /// The failure detail (exit status + captured stderr, or the bounded-run error).
        detail: String,
    },
    /// A download exceeded [`FetchBounds::max_bytes`].
    #[error("the download of {url} exceeded the {max_bytes}-byte cap ({actual} bytes)")]
    TooLarge {
        /// The URL that was too large.
        url: String,
        /// The configured cap.
        max_bytes: u64,
        /// The actual size seen on disk.
        actual: u64,
    },
    /// A supplied URL is not `https://` while [`FetchBounds::https_only`] is set.
    #[error("refusing the non-https URL {url} (https is required)")]
    NotHttps {
        /// The offending URL.
        url: String,
    },
    /// The tarball did not match its `SHA256SUMS` entry, or `SHA256SUMS` its signature.
    #[error("verifying the release archive: {0}")]
    Verify(#[from] VerifyError),
    /// The extracted tarball did not contain the expected `ironcache` binary.
    #[error("no `{name}` executable found in the extracted tarball {tarball}")]
    NoBinary {
        /// The binary name we looked for.
        name: String,
        /// The tarball we extracted.
        tarball: String,
    },
    /// A local filesystem operation (temp dir, write, read-back) failed.
    #[error("filesystem error during fetch ({what}): {detail}")]
    Io {
        /// The operation that failed.
        what: String,
        /// The IO error.
        detail: String,
    },
}

/// A self-cleaning temporary directory: created under the system temp dir with a unique name, and
/// REMOVED on drop. No `tempfile` crate (the no-new-dep posture); the unique name uses the pid +
/// thread id, matching the pattern the upgrade tests already use.
#[derive(Debug)]
pub struct TempDir {
    path: PathBuf,
}

impl TempDir {
    /// Create a fresh temp dir tagged `tag`. Errors if it cannot be created.
    fn new(tag: &str) -> Result<Self, FetchError> {
        let path = std::env::temp_dir().join(format!(
            "ic-upgrade-fetch-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        // A stale dir from a previous run with the same pid/thread is removed first. The new one has to be
        // new: what is checked and unpacked in here must not be in a folder that belongs to somebody else.
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir(&path).map_err(|e| FetchError::Io {
            what: format!("creating temp dir {}", path.display()),
            detail: e.to_string(),
        })?;
        Ok(TempDir { path })
    }

    /// The directory path.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        // Best-effort cleanup; a leaked temp dir on a crash is harmless and OS-reaped.
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// An unpacked release: the extracted binary + a derived single-entry `SHA256SUMS` that
/// vouches for it, both living under `_dir` (kept alive so the paths stay valid until the caller
/// finishes the upgrade). Feed `binary` + `sha256sums` straight into the local-file upgrade flow.
#[derive(Debug)]
pub struct Fetched {
    /// The extracted `ironcache` binary on disk.
    pub binary: PathBuf,
    /// A derived `<sha256>  ironcache` manifest for [`binary`], so the downstream `Sha256Verifier`
    /// (which keys on the binary basename) passes -- the tarball was already checked against its
    /// published `SHA256SUMS`, and that against its signature.
    pub sha256sums: PathBuf,
    /// The owning temp dir; dropping it deletes `binary` + `sha256sums`, so hold the whole
    /// [`Fetched`] until the upgrade run completes. Private (a drop guard, not read directly).
    _dir: TempDir,
}

/// Fetch + verify + extract a release from explicit URLs: download `tarball_url` and `sums_url`,
/// verify the tarball's sha256 against the downloaded `SHA256SUMS`, extract the `ironcache` binary,
/// and return it plus a derived per-binary manifest ([`Fetched`]).
///
/// `tarball_url`'s last path segment is used as the artifact name for the `SHA256SUMS` lookup (it must
/// match the manifest entry, e.g. `ironcache-2026.0622.1-linux-amd64-musl.tar.gz`).
///
/// # Errors
///
/// Returns a [`FetchError`] on a non-https URL (when required), a curl/tar failure, an over-cap
/// download, a tarball sha256 mismatch, a missing/invalid minisign signature (when a key is
/// pinned), or a missing binary in the archive.
pub fn fetch_release(
    tarball_url: &str,
    sums_url: &str,
    bounds: FetchBounds,
) -> Result<Fetched, FetchError> {
    // The production entry point authenticates against the PINNED key (#386) when one is committed;
    // `None` (the not-yet-activated state) skips the signature step, integrity-only.
    fetch_release_with_key(tarball_url, sums_url, bounds, PINNED_UPGRADE_PUBLIC_KEY)
}

/// [`fetch_release`] with an explicit pinned-key parameter (separated so the pinned/authenticated
/// path is testable while the compile-time [`PINNED_UPGRADE_PUBLIC_KEY`] is still `None`).
fn fetch_release_with_key(
    tarball_url: &str,
    sums_url: &str,
    bounds: FetchBounds,
    pinned_pubkey: Option<&str>,
) -> Result<Fetched, FetchError> {
    let dir = TempDir::new("release")?;
    let asset_name = url_basename(tarball_url).ok_or_else(|| FetchError::Io {
        what: "deriving the artifact name".to_owned(),
        detail: format!("the URL {tarball_url} has no path segment to name the artifact"),
    })?;

    // Download the tarball, the manifest and, with a pinned key, the signature that the release publishes
    // next to SHA256SUMS (bounded, https-enforced). FAIL-CLOSED: without its signature a release is no good.
    let tarball = dir.path().join(&asset_name);
    fetch_url(tarball_url, &tarball, bounds)?;
    let sums = dir.path().join("SHA256SUMS");
    fetch_url(sums_url, &sums, bounds)?;
    if pinned_pubkey.is_some() {
        let signature = dir.path().join("SHA256SUMS.minisig");
        let url = format!("{sums_url}.minisig");
        let fetched = fetch_url(&url, &signature, bounds);
        fetched.map_err(|why| no_signature(url, why))?;
    }
    unpack(dir, &tarball, &sums, bounds, pinned_pubkey)
}

/// The signature at `path` can't be had.
fn no_signature(path: String, why: FetchError) -> FetchError {
    let detail = match why {
        FetchError::Subprocess { detail, .. } | FetchError::Io { detail, .. } => detail,
        other => other.to_string(),
    };
    VerifyError::ReadSignature { path, detail }.into()
}

/// Whether `path` is named like a release archive, and not a bare binary.
#[must_use]
pub fn is_release_archive(path: &Path) -> bool {
    path.to_string_lossy().ends_with(".tar.gz")
}

/// The same as [`fetch_release`] for a release that is already on this machine: `tarball`, under the name it
/// was published with, and `sha256sums` with its signature next to it (`<sha256sums>.minisig`).
///
/// # Errors
///
/// Returns a [`FetchError`] if the signature is missing or not made with the pinned key, if `tarball` is not
/// what `sha256sums` says, or if there is no binary in it.
pub fn unpack_release(
    tarball: &Path,
    sha256sums: &Path,
    bounds: FetchBounds,
) -> Result<Fetched, FetchError> {
    unpack_release_with_key(tarball, sha256sums, bounds, PINNED_UPGRADE_PUBLIC_KEY)
}

/// [`unpack_release`] with an explicit pinned key, like [`fetch_release_with_key`].
fn unpack_release_with_key(
    tarball: &Path,
    sha256sums: &Path,
    bounds: FetchBounds,
    pinned_pubkey: Option<&str>,
) -> Result<Fetched, FetchError> {
    let dir = TempDir::new("release")?;
    // Copies of our own: what is checked is what gets unpacked, whoever can write to the originals.
    let copy = |from: &Path, name: &std::ffi::OsStr| {
        let to = dir.path().join(name);
        std::fs::copy(from, &to).map_err(|e| FetchError::Io {
            what: format!("copying {}", from.display()),
            detail: e.to_string(),
        })?;
        Ok::<PathBuf, FetchError>(to)
    };
    let archive = copy(tarball, tarball.file_name().unwrap_or_default())?;
    let sums = copy(sha256sums, "SHA256SUMS".as_ref())?;
    if pinned_pubkey.is_some() {
        let signature = minisig_path(sha256sums);
        let copied = copy(&signature, "SHA256SUMS.minisig".as_ref());
        copied.map_err(|why| no_signature(signature.display().to_string(), why))?;
    }
    unpack(dir, &archive, &sums, bounds, pinned_pubkey)
}

/// Verify `tarball` and extract its binary. All the files are in `dir`.
fn unpack(
    dir: TempDir,
    tarball: &Path,
    sums: &Path,
    bounds: FetchBounds,
    pinned_pubkey: Option<&str>,
) -> Result<Fetched, FetchError> {
    // 1. With a pinned key: the manifest is signed with it, and lists these bytes under this name. Without one
    //    (no key is committed): only the second half.
    let name = tarball.file_name().unwrap_or_default().to_string_lossy();
    match pinned_pubkey {
        Some(key) => MinisignVerifier::new(key)?.verify(tarball, &name, sums)?,
        None => Sha256Verifier.verify(tarball, &name, sums)?,
    }

    // 2. Extract the binary from the (now-verified) tarball.
    let extract_dir = dir.path().join("extracted");
    std::fs::create_dir_all(&extract_dir).map_err(|e| FetchError::Io {
        what: format!("creating {}", extract_dir.display()),
        detail: e.to_string(),
    })?;
    extract_tarball(tarball, &extract_dir, bounds)?;
    let binary =
        find_binary(&extract_dir, RELEASE_BINARY_NAME).ok_or_else(|| FetchError::NoBinary {
            name: RELEASE_BINARY_NAME.to_owned(),
            tarball: tarball.display().to_string(),
        })?;

    // 3. FORWARD the verified state: write a single-entry manifest over the extracted binary so the
    //    downstream verify -> probe -> swap flow runs unchanged (the tarball was checked in step 1).
    let bin_bytes = std::fs::read(&binary).map_err(|e| FetchError::Io {
        what: format!("reading the extracted binary {}", binary.display()),
        detail: e.to_string(),
    })?;
    let digest = ironcache_config::sha256_hex(&bin_bytes);
    let derived_sums = dir.path().join("BINARY_SHA256SUMS");
    std::fs::write(&derived_sums, format!("{digest}  {RELEASE_BINARY_NAME}\n")).map_err(|e| {
        FetchError::Io {
            what: format!("writing the derived manifest {}", derived_sums.display()),
            detail: e.to_string(),
        }
    })?;

    Ok(Fetched {
        binary,
        sha256sums: derived_sums,
        _dir: dir,
    })
}

/// Download `url` to `dest` with `curl`, bounded by size, time, and (optionally) the https scheme.
/// A non-zero curl exit, a timeout, or an over-cap file is a typed [`FetchError`].
fn fetch_url(url: &str, dest: &Path, bounds: FetchBounds) -> Result<(), FetchError> {
    if bounds.https_only && !is_https(url) {
        return Err(FetchError::NotHttps {
            url: url.to_owned(),
        });
    }
    let max_secs = bounds.timeout.as_secs().max(1).to_string();
    let max_filesize = bounds.max_bytes.to_string();
    let dest_str = dest.to_string_lossy().into_owned();
    let argv = build_curl_argv(url, &dest_str, &max_secs, &max_filesize, bounds.https_only);
    // The outer bound is generous over --max-time so curl reports its own (nicer) timeout first.
    let outer = bounds.timeout + Duration::from_secs(30);
    let out = run_bounded(Command::new("curl").args(argv), outer)
        .map_err(|e| subprocess_err("curl", url, &e))?;
    if !out.status.success() {
        return Err(FetchError::Subprocess {
            tool: "curl".to_owned(),
            what: url.to_owned(),
            detail: format!(
                "exit {}: {}",
                out.status
                    .code()
                    .map_or_else(|| "signal".to_owned(), |c| c.to_string()),
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        });
    }
    // Defense in depth: enforce the cap on the bytes actually written (a chunked/lengthless response
    // can slip past curl's Content-Length-based --max-filesize).
    let size = std::fs::metadata(dest)
        .map_err(|e| FetchError::Io {
            what: format!("stat {}", dest.display()),
            detail: e.to_string(),
        })?
        .len();
    if size > bounds.max_bytes {
        let _ = std::fs::remove_file(dest);
        return Err(FetchError::TooLarge {
            url: url.to_owned(),
            max_bytes: bounds.max_bytes,
            actual: size,
        });
    }
    Ok(())
}

/// Build the `curl` argument vector for a bounded download. Separated as a PURE function so the
/// SECURITY-relevant flags are unit-tested without spawning curl: `--fail` (non-2xx -> non-zero exit),
/// `--location` (follow the GitHub -> CDN redirect), `--max-time`/`--max-filesize` (bounds), and -- when
/// https_only -- BOTH `--proto '=https'` (initial scheme) AND `--proto-redir '=https'` (REDIRECT
/// targets). Pinning `--proto-redir` matters: its default varies across curl versions, and GitHub
/// downloads ALWAYS redirect, so without it a 3xx could downgrade the transfer to plaintext.
fn build_curl_argv(
    url: &str,
    dest: &str,
    max_secs: &str,
    max_filesize: &str,
    https_only: bool,
) -> Vec<String> {
    let mut a: Vec<String> = vec![
        "--fail".into(),
        "--location".into(),
        "--silent".into(),
        "--show-error".into(),
        "--max-time".into(),
        max_secs.into(),
        "--max-filesize".into(),
        max_filesize.into(),
    ];
    if https_only {
        a.push("--proto".into());
        a.push("=https".into());
        a.push("--proto-redir".into());
        a.push("=https".into());
    }
    a.push("--output".into());
    a.push(dest.into());
    a.push(url.into());
    a
}

/// The ceiling on total EXTRACTED bytes (defense in depth vs a gzip decompression bomb). A real
/// release tarball extracts to a ~tens-of-MB binary; 1 GiB is far above any legitimate release and
/// well below a bomb's target. The tarball is ALREADY verified against the published `SHA256SUMS`
/// before extraction, so its contents are exactly the published release (a bomb would require a
/// COMPROMISED release, which the #386 signature anchor defends against, not this layer) -- this cap
/// is a belt-and-suspenders bound against an anomalously large archive.
const MAX_EXTRACTED_BYTES: u64 = 1024 * 1024 * 1024;

/// Extract `tarball` (a `.tar.gz`) into `dest` with the system `tar`, bounded in time (`run_bounded`)
/// and, after the fact, in total extracted size ([`MAX_EXTRACTED_BYTES`]). A tar failure or an
/// over-cap extraction is a typed [`FetchError`].
fn extract_tarball(tarball: &Path, dest: &Path, bounds: FetchBounds) -> Result<(), FetchError> {
    let tarball_str = tarball.to_string_lossy().into_owned();
    let dest_str = dest.to_string_lossy().into_owned();
    let args = ["-xzf", &tarball_str, "-C", &dest_str];
    let out = run_bounded(Command::new("tar").args(args), bounds.timeout)
        .map_err(|e| subprocess_err("tar", &tarball_str, &e))?;
    if !out.status.success() {
        return Err(FetchError::Subprocess {
            tool: "tar".to_owned(),
            what: tarball_str,
            detail: format!(
                "exit {}: {}",
                out.status
                    .code()
                    .map_or_else(|| "signal".to_owned(), |c| c.to_string()),
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        });
    }
    // Defense in depth: refuse an archive that extracted to more than the ceiling (the caller's temp
    // dir is dropped on this error, cleaning up the partial extraction).
    let extracted = dir_size(dest);
    if extracted > MAX_EXTRACTED_BYTES {
        return Err(FetchError::TooLarge {
            url: tarball_str,
            max_bytes: MAX_EXTRACTED_BYTES,
            actual: extracted,
        });
    }
    Ok(())
}

/// The total size in bytes of all regular files under `root` (best-effort: an unreadable dir/entry is
/// skipped, so the cap check errs toward under-counting rather than aborting). Used to bound extraction.
fn dir_size(root: &Path) -> u64 {
    let mut total: u64 = 0;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(ty) = entry.file_type() else {
                continue;
            };
            if ty.is_dir() {
                stack.push(entry.path());
            } else if ty.is_file() {
                if let Ok(meta) = entry.metadata() {
                    total = total.saturating_add(meta.len());
                }
            }
        }
    }
    total
}

/// Recursively find a regular file named `name` under `root` (the release tarball may place the
/// binary at the archive root or in a versioned subdir, so search rather than assume the layout).
/// A single unreadable directory or entry is SKIPPED (not fatal): otherwise one odd permission on a
/// sibling path would abort the whole search and mask a binary that is actually present, misreported
/// downstream as [`FetchError::NoBinary`]. Returns the first match, or `None` if none is found.
fn find_binary(root: &Path, name: &str) -> Option<PathBuf> {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        // Skip a directory we cannot read rather than aborting the entire search.
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            // Skip an entry whose type we cannot stat rather than aborting.
            let Ok(ty) = entry.file_type() else {
                continue;
            };
            if ty.is_dir() {
                stack.push(path);
            } else if ty.is_file() && entry.file_name().to_str() == Some(name) {
                return Some(path);
            }
        }
    }
    None
}

/// The last path segment of a URL (its artifact name), ignoring any `?query`/`#fragment`. `None` for
/// a URL that ends in `/` or has no path.
fn url_basename(url: &str) -> Option<String> {
    let no_frag = url.split('#').next().unwrap_or(url);
    let no_query = no_frag.split('?').next().unwrap_or(no_frag);
    let seg = no_query.rsplit('/').next().unwrap_or("");
    if seg.is_empty() {
        None
    } else {
        Some(seg.to_owned())
    }
}

/// Whether `url` uses the `https` scheme (case-insensitive).
fn is_https(url: &str) -> bool {
    let lower = url
        .get(0..8)
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    lower == "https://"
}

/// Map a [`BoundedError`] (spawn/timeout/wait) into a [`FetchError::Subprocess`].
fn subprocess_err(tool: &str, what: &str, e: &BoundedError) -> FetchError {
    FetchError::Subprocess {
        tool: tool.to_owned(),
        what: what.to_owned(),
        detail: e.to_string(),
    }
}

// ---------------------------------------------------------------------------
// GitHub release resolution for `ironcache upgrade --to <version|latest>` (#394).
//
// Turns a `--to` spec into the `(tarball_url, sha256sums_url)` that `fetch_release` downloads. The
// `latest` case resolves the tag via GitHub's `releases/latest` REDIRECT (curl's `--write-out
// %{url_effective}`) rather than the JSON API, so there is no token, no JSON parse, and no new
// dependency. release.yml names assets `ironcache-<version>-<plat>.tar.gz`; rolling releases (the
// `latest` channel) tag == version, formal releases tag == `v<version>`.
// ---------------------------------------------------------------------------

/// The default GitHub repo the upgrade fetches from (overridable with `--repo`).
pub const DEFAULT_UPGRADE_REPO: &str = "ELares/IronCache";

/// The release-asset platform tag for THIS binary's build target, or `None` when the platform has
/// no published release asset. `cfg!` resolves at COMPILE time to the target this binary was built
/// for, so a musl amd64 build reports `linux-amd64-musl`; the strings mirror release.yml's
/// `matrix.plat`. The release ships Linux musl/glibc on amd64/arm64 only (upgrade targets Linux
/// servers), so a macOS/other build returns `None` and `--to` reports "no asset for this platform".
#[must_use]
pub fn target_plat() -> Option<&'static str> {
    if cfg!(all(
        target_os = "linux",
        target_arch = "x86_64",
        target_env = "musl"
    )) {
        Some("linux-amd64-musl")
    } else if cfg!(all(
        target_os = "linux",
        target_arch = "aarch64",
        target_env = "musl"
    )) {
        Some("linux-arm64-musl")
    } else if cfg!(all(
        target_os = "linux",
        target_arch = "x86_64",
        target_env = "gnu"
    )) {
        Some("linux-amd64-glibc")
    } else if cfg!(all(
        target_os = "linux",
        target_arch = "aarch64",
        target_env = "gnu"
    )) {
        Some("linux-arm64-glibc")
    } else {
        None
    }
}

/// The `(tarball_url, sha256sums_url)` for `version` published under `tag` in `repo`, for `plat`.
/// Pure, so the URL shape is unit-tested. `tag` and `version` are separate because a formal release
/// tags `vX.Y.Z` while its asset is named `...-X.Y.Z-...` (rolling releases have tag == version).
#[must_use]
pub fn github_release_urls(repo: &str, tag: &str, version: &str, plat: &str) -> (String, String) {
    let base = format!("https://github.com/{repo}/releases/download/{tag}");
    (
        format!("{base}/ironcache-{version}-{plat}.tar.gz"),
        format!("{base}/SHA256SUMS"),
    )
}

/// The version implied by a release `tag`: the tag minus any leading `v` (a formal `vX.Y.Z` -> the
/// `X.Y.Z` in the asset name; a rolling `YYYY.MMDD.N` tag is already the version).
#[must_use]
pub fn version_from_tag(tag: &str) -> &str {
    tag.strip_prefix('v').unwrap_or(tag)
}

/// Resolve the LATEST release tag by following GitHub's `releases/latest` redirect to
/// `.../releases/tag/<tag>` and reading the effective URL's last segment. A HEAD request (no body),
/// bounded + https-only, so there is no API token, no rate-limited JSON, and no new dependency.
///
/// # Errors
///
/// Returns a [`FetchError`] on a curl failure or an unparseable effective URL.
pub fn resolve_latest_tag(repo: &str, bounds: FetchBounds) -> Result<String, FetchError> {
    let url = format!("https://github.com/{repo}/releases/latest");
    let effective = curl_effective_url(&url, bounds)?;
    url_basename(&effective).ok_or_else(|| FetchError::Io {
        what: "resolving the latest release tag".to_owned(),
        detail: format!("no tag segment in the resolved URL {effective}"),
    })
}

/// HEAD-follow `url` and return the FINAL (post-redirect) URL via curl's `--write-out
/// %{url_effective}`. Bounded + https-only (same guards as [`fetch_url`]).
fn curl_effective_url(url: &str, bounds: FetchBounds) -> Result<String, FetchError> {
    if bounds.https_only && !is_https(url) {
        return Err(FetchError::NotHttps {
            url: url.to_owned(),
        });
    }
    let max_secs = bounds.timeout.as_secs().max(1).to_string();
    let mut args: Vec<String> = vec![
        "--fail".into(),
        "--silent".into(),
        "--show-error".into(),
        "--location".into(),
        "--head".into(),
        "--output".into(),
        "/dev/null".into(),
        "--max-time".into(),
        max_secs,
        "--write-out".into(),
        "%{url_effective}".into(),
    ];
    if bounds.https_only {
        args.push("--proto".into());
        args.push("=https".into());
        args.push("--proto-redir".into());
        args.push("=https".into());
    }
    args.push(url.into());
    let outer = bounds.timeout + Duration::from_secs(30);
    let out = run_bounded(Command::new("curl").args(args), outer)
        .map_err(|e| subprocess_err("curl", url, &e))?;
    if !out.status.success() {
        return Err(FetchError::Subprocess {
            tool: "curl".to_owned(),
            what: url.to_owned(),
            detail: format!(
                "exit {}: {}",
                out.status
                    .code()
                    .map_or_else(|| "signal".to_owned(), |c| c.to_string()),
                String::from_utf8_lossy(&out.stderr).trim()
            ),
        });
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;

    // ---- A tiny loopback HTTP/1.1 server, so the fetch is tested end-to-end WITHOUT the network. ----

    /// One canned route: the response body for an exact request path, or a 302 redirect to another
    /// path. The server serves each connection once (Connection: close) from a fixed route table.
    struct Route {
        path: String,
        body: Vec<u8>,
        redirect_to: Option<String>,
    }

    /// Spawn a loopback HTTP server serving `routes`; returns its `host:port` base and the join
    /// handle. It answers `n = routes-worth` sequential connections then exits (each test drives a
    /// known number of GETs).
    fn spawn_http(routes: Vec<Route>, conns: usize) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().unwrap();
        let base = format!("127.0.0.1:{}", addr.port());
        let handle = thread::spawn(move || {
            for _ in 0..conns {
                let Ok((stream, _)) = listener.accept() else {
                    break;
                };
                serve_one(stream, &routes);
            }
        });
        (base, handle)
    }

    /// Read the request line, match its path against the route table, and write the canned response.
    fn serve_one(mut stream: TcpStream, routes: &[Route]) {
        let mut buf = [0u8; 4096];
        let n = stream.read(&mut buf).unwrap_or(0);
        let req = String::from_utf8_lossy(&buf[..n]);
        let path = req
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .unwrap_or("/")
            .to_owned();
        let route = routes.iter().find(|r| r.path == path);
        let resp = match route {
            Some(r) if r.redirect_to.is_some() => {
                let loc = r.redirect_to.as_ref().unwrap();
                format!("HTTP/1.1 302 Found\r\nLocation: {loc}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .into_bytes()
            }
            Some(r) => {
                let mut head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    r.body.len()
                )
                .into_bytes();
                head.extend_from_slice(&r.body);
                head
            }
            None => {
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
            }
        };
        let _ = stream.write_all(&resp);
        let _ = stream.flush();
    }

    /// Test bounds: http allowed (loopback mock), small cap, short timeout.
    fn test_bounds() -> FetchBounds {
        FetchBounds::insecure_for_test(10 * 1024 * 1024, Duration::from_secs(20))
    }

    fn have_tool(tool: &str) -> bool {
        std::process::Command::new(tool)
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }

    /// Build a real `.tar.gz` containing an `ironcache` script, returning its path + the tempdir.
    fn make_release_tarball(tag: &str, binary_body: &[u8]) -> (PathBuf, TempDir) {
        let dir = TempDir::new(tag).unwrap();
        let stage = dir.path().join("stage");
        std::fs::create_dir_all(&stage).unwrap();
        std::fs::write(stage.join("ironcache"), binary_body).unwrap();
        let tarball = dir.path().join("ironcache-9.9.9-test.tar.gz");
        let out = std::process::Command::new("tar")
            .args([
                "-czf",
                tarball.to_str().unwrap(),
                "-C",
                stage.to_str().unwrap(),
                "ironcache",
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "tar -czf failed: {out:?}");
        (tarball, dir)
    }

    #[test]
    fn url_basename_extracts_the_asset_name() {
        assert_eq!(
            url_basename("https://x/releases/download/v1/ironcache-1-linux.tar.gz").as_deref(),
            Some("ironcache-1-linux.tar.gz")
        );
        assert_eq!(
            url_basename("https://x/a.tar.gz?token=abc#f").as_deref(),
            Some("a.tar.gz")
        );
        assert_eq!(url_basename("https://x/dir/"), None);
    }

    #[test]
    fn curl_argv_pins_https_on_the_initial_scheme_and_redirects() {
        // The SECURITY-critical flags: under https_only, BOTH --proto and --proto-redir must pin
        // `=https`, so a GitHub -> CDN 3xx cannot downgrade the transfer to plaintext.
        let argv = build_curl_argv("https://x/a.tar.gz", "/tmp/out", "300", "999", true);
        let joined = argv.join(" ");
        assert!(
            argv.iter().any(|a| a == "--fail"),
            "curl must fail on non-2xx: {joined}"
        );
        assert!(
            argv.iter().any(|a| a == "--location"),
            "curl must follow redirects: {joined}"
        );
        // Both proto guards present, each followed by `=https`.
        for flag in ["--proto", "--proto-redir"] {
            let idx = argv
                .iter()
                .position(|a| a == flag)
                .unwrap_or_else(|| panic!("missing {flag}: {joined}"));
            assert_eq!(
                argv.get(idx + 1).map(String::as_str),
                Some("=https"),
                "{flag} must pin =https"
            );
        }
        // The byte + time caps are passed through.
        assert!(
            argv.iter().any(|a| a == "--max-filesize"),
            "byte cap: {joined}"
        );
        assert!(argv.iter().any(|a| a == "--max-time"), "time cap: {joined}");
        // Without https_only (tests only), the proto guards are absent so a loopback http mock works.
        let insecure = build_curl_argv("http://127.0.0.1/x", "/tmp/out", "20", "999", false);
        assert!(
            !insecure.iter().any(|a| a == "--proto"),
            "no proto guard when not https_only"
        );
    }

    #[test]
    fn github_release_urls_match_the_release_asset_naming() {
        // The URL shape must match release.yml: ironcache-<version>-<plat>.tar.gz + SHA256SUMS, under
        // releases/download/<tag>.
        let (tarball, sums) = github_release_urls(
            "ELares/IronCache",
            "2026.0701.1",
            "2026.0701.1",
            "linux-amd64-musl",
        );
        assert_eq!(
            tarball,
            "https://github.com/ELares/IronCache/releases/download/2026.0701.1/ironcache-2026.0701.1-linux-amd64-musl.tar.gz"
        );
        assert_eq!(
            sums,
            "https://github.com/ELares/IronCache/releases/download/2026.0701.1/SHA256SUMS"
        );
        // A formal v-tag: the tag keeps the `v`, the asset uses the bare version.
        let (tarball_v, _) = github_release_urls("o/r", "v1.2.3", "1.2.3", "linux-arm64-glibc");
        assert!(tarball_v.ends_with("/download/v1.2.3/ironcache-1.2.3-linux-arm64-glibc.tar.gz"));
    }

    #[test]
    fn version_from_tag_strips_a_leading_v() {
        assert_eq!(version_from_tag("v1.2.3"), "1.2.3");
        assert_eq!(version_from_tag("2026.0701.1"), "2026.0701.1"); // rolling tag == version
        assert_eq!(version_from_tag("v2026.0701.1"), "2026.0701.1");
    }

    #[test]
    fn target_plat_is_none_or_a_known_release_plat() {
        // Platform-agnostic invariant (the value differs per CI target): it is either None (no
        // published asset, e.g. macOS) or exactly one of the four release.yml plats.
        let known = [
            "linux-amd64-musl",
            "linux-arm64-musl",
            "linux-amd64-glibc",
            "linux-arm64-glibc",
        ];
        match target_plat() {
            None => {}
            Some(p) => assert!(known.contains(&p), "unexpected plat {p}"),
        }
    }

    #[test]
    fn curl_effective_url_follows_redirect_to_the_release_tag() {
        // The `--to latest` resolver follows releases/latest -> releases/tag/<tag>; assert the
        // effective URL is the redirect TARGET and its last segment is the tag.
        if !have_tool("curl") {
            return;
        }
        let routes = vec![
            Route {
                path: "/o/r/releases/latest".to_owned(),
                body: vec![],
                redirect_to: Some("/o/r/releases/tag/2026.0701.1".to_owned()),
            },
            Route {
                path: "/o/r/releases/tag/2026.0701.1".to_owned(),
                body: vec![], // 200 Content-Length: 0, so the HEAD request is clean.
                redirect_to: None,
            },
        ];
        let (base, handle) = spawn_http(routes, 2);
        let eff = curl_effective_url(&format!("http://{base}/o/r/releases/latest"), test_bounds())
            .expect("resolves the effective url");
        assert!(
            eff.ends_with("/o/r/releases/tag/2026.0701.1"),
            "effective url: {eff}"
        );
        assert_eq!(
            url_basename(&eff).as_deref(),
            Some("2026.0701.1"),
            "the tag is the last segment"
        );
        handle.join().unwrap();
    }

    #[test]
    fn https_only_rejects_http() {
        let dir = TempDir::new("https").unwrap();
        let err = fetch_url(
            "http://example.com/x",
            &dir.path().join("x"),
            FetchBounds::default(), // https_only = true
        )
        .expect_err("http must be rejected under https_only");
        assert!(matches!(err, FetchError::NotHttps { .. }), "{err:?}");
    }

    #[test]
    fn fetch_url_downloads_and_follows_redirects() {
        if !have_tool("curl") {
            println!("skipping: curl not available");
            return;
        }
        let body = b"the-tarball-bytes".to_vec();
        let routes = vec![
            Route {
                path: "/redirect".to_owned(),
                body: vec![],
                redirect_to: Some("/final".to_owned()),
            },
            Route {
                path: "/final".to_owned(),
                body: body.clone(),
                redirect_to: None,
            },
        ];
        let (base, handle) = spawn_http(routes, 2);
        let dir = TempDir::new("dl").unwrap();
        let dest = dir.path().join("out");
        fetch_url(&format!("http://{base}/redirect"), &dest, test_bounds())
            .expect("fetch follows 302");
        assert_eq!(
            std::fs::read(&dest).unwrap(),
            body,
            "got the redirected body"
        );
        handle.join().unwrap();
    }

    #[test]
    fn fetch_url_over_cap_is_rejected() {
        if !have_tool("curl") {
            return;
        }
        let body = vec![b'x'; 4096];
        let routes = vec![Route {
            path: "/big".to_owned(),
            body,
            redirect_to: None,
        }];
        let (base, handle) = spawn_http(routes, 1);
        let dir = TempDir::new("big").unwrap();
        let dest = dir.path().join("out");
        // A cap (100) smaller than the 4096-byte body.
        let bounds = FetchBounds::insecure_for_test(100, Duration::from_secs(20));
        let err =
            fetch_url(&format!("http://{base}/big"), &dest, bounds).expect_err("over cap errors");
        assert!(
            matches!(
                err,
                FetchError::TooLarge { .. } | FetchError::Subprocess { .. }
            ),
            "{err:?}"
        );
        handle.join().unwrap();
    }

    #[test]
    fn dir_size_sums_regular_files_recursively() {
        // The extraction size-cap helper: sums file bytes across nested dirs (a bomb would blow past
        // MAX_EXTRACTED_BYTES; a real release stays tiny).
        let dir = TempDir::new("dirsize").unwrap();
        std::fs::write(dir.path().join("a"), b"12345").unwrap(); // 5
        let sub = dir.path().join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(sub.join("b"), b"6789").unwrap(); // 4
        assert_eq!(dir_size(dir.path()), 9, "5 + 4 across the tree");
    }

    #[test]
    fn extract_finds_the_binary() {
        if !have_tool("tar") {
            return;
        }
        let (tarball, _dir) = make_release_tarball("extract", b"#!/bin/sh\necho hi\n");
        let out = TempDir::new("out").unwrap();
        extract_tarball(&tarball, out.path(), test_bounds()).expect("extract");
        let bin = find_binary(out.path(), "ironcache").expect("finds ironcache");
        assert_eq!(std::fs::read(&bin).unwrap(), b"#!/bin/sh\necho hi\n");
    }

    #[test]
    fn fetch_release_end_to_end_verifies_and_extracts() {
        if !have_tool("curl") || !have_tool("tar") {
            return;
        }
        // A real tarball + a SHA256SUMS that vouches for it.
        let (tarball, _dir) = make_release_tarball("e2e", b"#!/bin/sh\necho 'ironcache 9.9.9'\n");
        let tarball_bytes = std::fs::read(&tarball).unwrap();
        let asset = "ironcache-9.9.9-test.tar.gz";
        let digest = ironcache_config::sha256_hex(&tarball_bytes);
        let sums_body = format!("{digest}  {asset}\n").into_bytes();
        let routes = vec![
            Route {
                path: format!("/{asset}"),
                body: tarball_bytes,
                redirect_to: None,
            },
            Route {
                path: "/SHA256SUMS".to_owned(),
                body: sums_body,
                redirect_to: None,
            },
        ];
        let (base, handle) = spawn_http(routes, 2);
        // Exercise the integrity-only fetch/extract path explicitly (key = None). The AUTHENTICITY
        // path (with a pinned key + a real signature) is covered by the `pinned_fetch_*` tests; the
        // public `fetch_release` now carries the production `PINNED_UPGRADE_PUBLIC_KEY`, which cannot
        // be unit-signed here (its private half is not in the repo).
        let fetched = fetch_release_with_key(
            &format!("http://{base}/{asset}"),
            &format!("http://{base}/SHA256SUMS"),
            test_bounds(),
            None,
        )
        .expect("fetch + verify + extract");
        // The extracted binary is present, and the derived manifest vouches for it.
        let bin_bytes = std::fs::read(&fetched.binary).unwrap();
        assert_eq!(bin_bytes, b"#!/bin/sh\necho 'ironcache 9.9.9'\n");
        Sha256Verifier
            .verify(&fetched.binary, "ironcache", &fetched.sha256sums)
            .expect("the derived manifest vouches for the extracted binary");
        handle.join().unwrap();
    }

    #[test]
    fn fetch_release_rejects_a_tampered_tarball() {
        if !have_tool("curl") || !have_tool("tar") {
            return;
        }
        // The SHA256SUMS vouches for DIFFERENT bytes than the tarball actually served -> reject.
        let (tarball, _dir) = make_release_tarball("tamper", b"real-bytes");
        let tarball_bytes = std::fs::read(&tarball).unwrap();
        let asset = "ironcache-9.9.9-test.tar.gz";
        let wrong_digest = ironcache_config::sha256_hex(b"some-other-bytes");
        let sums_body = format!("{wrong_digest}  {asset}\n").into_bytes();
        let routes = vec![
            Route {
                path: format!("/{asset}"),
                body: tarball_bytes,
                redirect_to: None,
            },
            Route {
                path: "/SHA256SUMS".to_owned(),
                body: sums_body,
                redirect_to: None,
            },
        ];
        let (base, handle) = spawn_http(routes, 2);
        // Integrity-only path (key = None): this asserts the sha256 mismatch is what rejects. The
        // pinned-key authenticity rejections are covered by the `pinned_fetch_*` tests.
        let err = fetch_release_with_key(
            &format!("http://{base}/{asset}"),
            &format!("http://{base}/SHA256SUMS"),
            test_bounds(),
            None,
        )
        .expect_err("a tarball whose sha256 does not match the manifest must be rejected");
        assert!(matches!(err, FetchError::Verify(_)), "{err:?}");
        handle.join().unwrap();
    }

    // ---- The PINNED-KEY (authenticated) fetch path (#386): a REAL rsign2-signed release. ----

    /// The rsign2 0.6.6 test public key (same as upgrade::minisign's vectors).
    const PIN_PUBKEY: &str = "RWREdimvfA8cGa5MTkLinjCO6dktAfbzHcG7vGO4cCDAtilnBR+mUBvY";
    /// A REAL 153-byte `.tar.gz` (containing an `ironcache` script) captured byte-for-byte, whose
    /// sha256 is the entry in [`PIN_SUMS`]; [`PIN_MINISIG`] is a genuine rsign2 signature over
    /// [`PIN_SUMS`]. Together they form a complete signed release the mock server serves.
    const PIN_TARBALL_HEX: &str = "1f8b080009ae456a0003edd2c10ac2300c06e09df71471de5dd2752b3e4e2d\
        8116ca86ad43f0e9adc204413c59bce4ebe1bf84f20712d2323beb3c37f520e2a4353cd24ce3338b2d0b4d40a352\
        3428834480a4cd400d60c54e2f6bbed854aaf08dcf6be0186de2fc61eeea99e3977fde97824a6d7f6ebfeb4f61ee\
        b36fd9f905bab0dd031c0fe575edbf0b0a2184a8e20e48add4a800080000";
    const PIN_SUMS: &str = "e1f12676776622a47532d8adce6f5aef869ec67b9634dacdfc569af40b511625  ironcache-9.9.9-test.tar.gz\n";
    const PIN_MINISIG: &str = "untrusted comment: signature from rsign secret key\n\
        RUREdimvfA8cGUGi0WUkaHMCWQrbhI14/+lPUctVZWIPKP9lxdJbNTdBGxOu2KG6kFCoB+/C7XWyOv2pS7GhMlyu/JN2XD3NSAc=\n\
        trusted comment: fetch e2e\n\
        Ax7MKp23gwkpCheedEjhMeQ1W7+MY3JyRyWs+G/91d7vvIp/sGT63gzDDM1H+9qvx3eJLzznkF6kyoEMeGFnCQ==\n";

    fn hex_bytes(hex: &str) -> Vec<u8> {
        let clean: String = hex.chars().filter(|c| !c.is_whitespace()).collect();
        clean
            .as_bytes()
            .chunks(2)
            .map(|p| u8::from_str_radix(std::str::from_utf8(p).unwrap(), 16).unwrap())
            .collect()
    }

    /// The route table for a signed release: the tarball, the manifest, and (optionally) the
    /// detached signature.
    fn pinned_routes(with_sig: bool, sums_body: &str) -> Vec<Route> {
        let mut routes = vec![
            Route {
                path: "/ironcache-9.9.9-test.tar.gz".to_owned(),
                body: hex_bytes(PIN_TARBALL_HEX),
                redirect_to: None,
            },
            Route {
                path: "/SHA256SUMS".to_owned(),
                body: sums_body.as_bytes().to_vec(),
                redirect_to: None,
            },
        ];
        if with_sig {
            routes.push(Route {
                path: "/SHA256SUMS.minisig".to_owned(),
                body: PIN_MINISIG.as_bytes().to_vec(),
                redirect_to: None,
            });
        }
        routes
    }

    #[test]
    fn pinned_fetch_verifies_a_genuinely_signed_release() {
        if !have_tool("curl") || !have_tool("tar") {
            return;
        }
        let (base, handle) = spawn_http(pinned_routes(true, PIN_SUMS), 3);
        let fetched = fetch_release_with_key(
            &format!("http://{base}/ironcache-9.9.9-test.tar.gz"),
            &format!("http://{base}/SHA256SUMS"),
            test_bounds(),
            Some(PIN_PUBKEY),
        )
        .expect("a genuinely signed release fetches + authenticates + extracts");
        assert!(fetched.binary.exists(), "the binary was extracted");
        handle.join().unwrap();
    }

    #[test]
    fn a_release_on_this_machine_is_checked_like_a_downloaded_one() {
        if !have_tool("tar") {
            return;
        }
        let dir = TempDir::new("local").unwrap();
        let archive = dir.path().join("ironcache-9.9.9-test.tar.gz");
        std::fs::write(&archive, hex_bytes(PIN_TARBALL_HEX)).unwrap();
        let sums = dir.path().join("SHA256SUMS");
        std::fs::write(&sums, PIN_SUMS).unwrap();
        let unpack = || unpack_release_with_key(&archive, &sums, test_bounds(), Some(PIN_PUBKEY));

        // The signature has to be next to the manifest.
        let signature = dir.path().join("SHA256SUMS.minisig");
        let missing = unpack().expect_err("no signature").to_string();
        let says = format!("no signature can be read at {} (", signature.display());
        assert!(missing.contains(&says), "{missing}");
        std::fs::write(&signature, PIN_MINISIG).unwrap();
        let unpacked = unpack().expect("a signed release");
        assert!(unpacked.binary.exists());
        // The key of a real release did not sign this one.
        let other_key = unpack_release(&archive, &sums, test_bounds()).expect_err("another key");
        assert!(
            matches!(other_key, FetchError::Verify(VerifyError::Signature(_))),
            "{other_key:?}"
        );

        std::fs::write(&archive, b"something else").unwrap();
        let changed = unpack().expect_err("not the published archive");
        assert!(
            matches!(changed, FetchError::Verify(VerifyError::Mismatch { .. })),
            "{changed:?}"
        );
    }

    #[test]
    fn pinned_fetch_rejects_a_missing_signature_fail_closed() {
        if !have_tool("curl") || !have_tool("tar") {
            return;
        }
        // The server has NO /SHA256SUMS.minisig route (404): with a pinned key the fetch must abort.
        let (base, handle) = spawn_http(pinned_routes(false, PIN_SUMS), 3);
        let err = fetch_release_with_key(
            &format!("http://{base}/ironcache-9.9.9-test.tar.gz"),
            &format!("http://{base}/SHA256SUMS"),
            test_bounds(),
            Some(PIN_PUBKEY),
        )
        .expect_err("with a pinned key, a release without a signature must be rejected");
        assert!(
            matches!(err, FetchError::Verify(VerifyError::ReadSignature { .. })),
            "{err:?}"
        );
        let says =
            format!("no signature can be read at http://{base}/SHA256SUMS.minisig (exit 22: ");
        assert!(err.to_string().contains(&says), "{err}");
        handle.join().unwrap();
    }

    #[test]
    fn pinned_fetch_rejects_an_unsigned_manifest_alteration() {
        if !have_tool("curl") || !have_tool("tar") {
            return;
        }
        // Serve a SHA256SUMS whose bytes differ from what was signed (an extra trailing comment line
        // keeps the tarball's integrity entry intact, so the SIGNATURE layer is what rejects it).
        let altered = format!("{PIN_SUMS}# attacker appended line\n");
        let (base, handle) = spawn_http(pinned_routes(true, &altered), 3);
        let err = fetch_release_with_key(
            &format!("http://{base}/ironcache-9.9.9-test.tar.gz"),
            &format!("http://{base}/SHA256SUMS"),
            test_bounds(),
            Some(PIN_PUBKEY),
        )
        .expect_err("manifest bytes that differ from what was signed must fail authenticity");
        assert!(
            matches!(err, FetchError::Verify(VerifyError::Signature(_))),
            "{err:?}"
        );
        handle.join().unwrap();
    }
}
