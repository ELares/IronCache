// SPDX-License-Identifier: MIT OR Apache-2.0
//! `ironcache upgrade`: put a new version in the place of the one that runs, and go back if it does not run as it
//! should (docs/design/UPGRADE.md).
//!
//! An operator runs this command on the machine of the server. The server has no part in it: the command talks to it as
//! any client does, and has systemd restart it (which is no `fork` of the server, invariant 4).
//!
//! 1. Get the new program ([`source`], [`fetch`]), put it next to the old one ([`swap`]), and check it there ([`verify`]):
//!    its checksum, the signature of the checksums, and that it runs on this machine.
//! 2. Look at the server that runs ([`health`]), and ask the operator. Nobody has noticed anything so far, and what can't
//!    work should have come to light by now.
//! 3. Hold up the writes ([`pause`]), so that nothing gets lost that a client was told is done.
//! 4. Have the server save ([`save`]).
//! 5. Swap the programs. The old one stays next to the new one.
//! 6. Restart the unit ([`service`]).
//! 7. See whether the new version runs, and is well ([`health`]). If not, put the old program back.
//! 8. See whether it has loaded what the old one has saved. If not, nobody touches it: another restart could cost more.
//!
//! However this ends, the old server gets back what was taken from it if it is still there: its writes, and its save
//! policy. That goes for Ctrl-C and a lost SSH session, too ([`stop`]).
//!
//! A server can also be replaced while it runs, without any of this ([`crate::live_upgrade`]).

pub mod fetch;
pub mod health;
pub mod minisign;
pub mod pause;
pub mod proc;
pub mod save;
pub mod service;
pub mod source;
pub mod stop;
pub mod swap;
pub mod verify;

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::client::{AskError, Server};
use health::{HealthProbe, HealthTarget, LoopbackProbe, Running};
use ironcache_runtime::lock_file::LockFile;
use pause::{LoopbackPauser, PauseTarget, Pauser};
use save::{LoopbackSaver, SaveError, SaveTarget, Saver};
use service::{ServiceError, ServiceManager, SystemdManager};
use source::{BinarySource, LocalFile};
use stop::Stop;
use swap::{Staged, SwapError};
use verify::{MinisignVerifier, Sha256Verifier, Verifier, VerifyError};

/// A server may take so many times as long to load its data as it may take to save it (`--save-timeout`), and that does not
/// count as time in which it is not well. Where we have measured it, loading took up to 4 times as long as saving.
const LOADING_PER_SAVE: u32 = 10;

/// What to upgrade, and how. `cli::UpgradeArgs` has the defaults.
#[allow(clippy::struct_excessive_bools)] // One for each switch of the command, and they have nothing to do with each other.
#[derive(Debug, Clone)]
pub struct UpgradeArgs {
    /// The new program.
    pub binary: PathBuf,
    /// The `SHA256SUMS` of its release, with an entry for the name of that file.
    pub sha256sums: PathBuf,
    /// The program that is replaced: the one that the unit runs. Its `.new` and `.old` are next to it.
    pub target: PathBuf,
    /// The systemd unit of the server.
    pub unit: String,
    /// Where the server answers for `/readyz`: its `--metrics-addr`.
    pub readyz_addr: String,
    /// Where the server serves its clients.
    pub server: Server,
    /// How long the new server may take until it is ready, besides the time in which it loads its data.
    pub health_timeout: Duration,
    /// How long the old server may take for the SAVE before the upgrade is called off.
    pub save_timeout: Duration,
    /// Leave the new program in its place even if it does not run as it should.
    pub no_rollback: bool,
    /// Do not ask the operator. It is also all right if the server cannot save, because it has no `data_dir`, or if the
    /// version is the one that is installed already.
    pub yes: bool,
    /// Install the version that is installed already once more.
    pub allow_same: bool,
    /// Do not hold up the writes. What the old server still acknowledges after its SAVE is lost then.
    pub no_freeze: bool,
    /// Restart the server even if it is prepared for live upgrades.
    pub restart: bool,
}

/// Why there is no new version. In every case but the last two that are about the new one ([`Self::HealthGate`],
/// [`Self::NoData`]) the old program has never left its place.
#[derive(Debug, thiserror::Error)]
pub enum UpgradeError {
    /// There is no new program.
    #[error("resolving the new binary: {0}")]
    Source(#[from] source::SourceError),
    /// The new program is not what it should be: its checksum or a signature is wrong, or it does not run.
    #[error("verifying the new binary: {0}")]
    Verify(#[from] VerifyError),
    /// Somebody else upgrades the same program. Each of the two would take the files of the other one for its own.
    #[error(
        "another upgrade of {} is at work. Wait until it has ended. Nothing was changed",
        target.display()
    )]
    Busy {
        /// The program.
        target: PathBuf,
    },
    /// The new program could not be put next to the old one.
    #[error("the new binary can't be installed. Nothing was changed: {0}")]
    Stage(SwapError),
    /// This version is installed already, which is probably a mistake.
    #[error(
        "the new binary reports version {version}, which is already installed; \
         pass --allow-same (or --yes) to re-install the same version"
    )]
    SameVersion {
        /// The version of both programs.
        version: String,
    },
    /// The server that runs has to come from another file.
    #[error(
        "there is no program at {} (--target). It has to be the file that the server runs, and \
         `systemctl show --property=ExecStart {unit}` says which one that is. Nothing was changed",
        target.display()
    )]
    NoTarget {
        /// Where it should be.
        target: PathBuf,
        /// The unit of the server.
        unit: String,
    },
    /// Nobody answers for `/readyz`, so nobody could say whether the new version is ready.
    #[error(
        "there is no /readyz at {addr}, so nobody could say whether the new version is ready. \
         --readyz-addr has to be the `--metrics-addr` in the unit's ExecStart. Nothing was changed: \
         {reason}"
    )]
    ReadyzPreflight {
        /// Where it should be.
        addr: String,
        /// What is there.
        reason: String,
    },
    /// It is another server that would say whether the new version is ready.
    #[error(
        "the server at {address} is process {process_id}, but the /readyz at {readyz_addr} is that \
         of process {other}. --readyz-addr has to be the `--metrics-addr` in the unit's ExecStart. \
         Nothing was changed"
    )]
    OtherReadyz {
        /// Where the server serves its clients.
        address: String,
        /// The number of its process.
        process_id: u32,
        /// `--readyz-addr`.
        readyz_addr: String,
        /// The number of the process there.
        other: u32,
    },
    /// The server does not say who it is, so nobody could say whether the new version runs.
    #[error("the running server does not answer `INFO`. Nothing was changed: {0}")]
    NoInfo(AskError),
    /// Whoever has prepared a server for live upgrades does not want it to stop for one.
    #[error(
        "the server at {address} has a handoff_socket, so it can be upgraded without a restart, but \
         not by this command. \"Live upgrade\" in docs/UPGRADE.md says how. If a restart is all \
         right, add --restart. Nothing was changed"
    )]
    Live {
        /// Where the server serves its clients.
        address: String,
    },
    /// To restart this unit would not restart the server, but do something else that nobody wants.
    #[error(
        "the server at {address} does not belong to the unit {unit}. --unit has to be the one that \
         runs it, and `systemctl status {process_id}` says which one that is. Nothing was changed"
    )]
    OtherUnit {
        /// Where the server serves its clients.
        address: String,
        /// The number of its process.
        process_id: u32,
        /// The unit.
        unit: String,
    },
    /// systemd can't be asked, so it could not restart the server either.
    #[error(
        "nobody can say whether the server belongs to the unit {unit}. Nothing was changed: {why}"
    )]
    NoSystemd {
        /// The unit.
        unit: String,
        /// Why not.
        why: ServiceError,
    },
    /// The operator said no.
    #[error("upgrade aborted by the operator at the confirm prompt")]
    Aborted,
    /// The writes could not be held up, so some might be lost.
    #[error("the lossless write-freeze failed: {0}")]
    Freeze(#[source] AskError),
    /// The server has no `data_dir`, so a restart would lose all data.
    #[error(
        "SAVE-first could not confirm a persisted snapshot ({reason}); the restart would lose \
         in-memory data. Configure a data_dir (persistence), or pass --yes to accept the loss"
    )]
    NoPersistence {
        /// How we know.
        reason: String,
    },
    /// The server could not save, or we do not know whether it has. Not even `--yes` goes on then.
    #[error("SAVE-first failed: {source}{unfreeze}")]
    Save {
        /// What went wrong.
        #[source]
        source: SaveError,
        /// Whether the server has got everything back, see [`release`].
        unfreeze: String,
    },
    /// A signal has come, while there was still time to stop.
    #[error("called off by a signal. Nothing was changed{unfreeze}")]
    Stopped {
        /// As in [`Self::Save`].
        unfreeze: String,
    },
    /// The programs could not be swapped.
    #[error("swapping the binary: {why}{unfreeze}")]
    Swap {
        /// What went wrong.
        why: SwapError,
        /// As in [`Self::Save`].
        unfreeze: String,
    },
    /// The new version does not run, or it is not well.
    #[error("the new version does not run as it should: {reason}{rollback}")]
    HealthGate {
        /// What is wrong.
        reason: String,
        /// What runs instead, see [`go_back`].
        rollback: String,
    },
    /// The new version runs, but it has not loaded what the old one has saved. That is still there, and the old version need
    /// not find more: the unit gives both of them the same folder.
    #[error(
        "the new version runs, but {reason}. It was left as it is, because the next restart may \
         save over something that is still there. \"If data is missing\" in docs/UPGRADE.md says what \
         to do"
    )]
    NoData {
        /// What is wrong, see [`HealthTarget::is_missing`].
        reason: String,
    },
    /// The file with the password cannot be read.
    #[error("reading --auth-file {path}: {source}")]
    AuthFile {
        /// The file.
        path: PathBuf,
        /// What went wrong.
        #[source]
        source: std::io::Error,
    },
}

/// Those that do the work. The tests have made-up ones.
pub struct UpgradeDeps<S, V, M, P, Sv, Pz>
where
    S: BinarySource,
    V: Verifier,
    M: ServiceManager,
    P: HealthProbe,
    Sv: Saver,
    Pz: Pauser,
{
    /// Knows the new program.
    pub source: S,
    /// Checks it.
    pub verifier: V,
    /// Restarts the server.
    pub service: M,
    /// Says which server runs, and whether it is well.
    pub probe: P,
    /// Has the server save.
    pub saver: Sv,
    /// Holds up the writes.
    pub pauser: Pz,
    /// Whether the operator has changed their mind.
    pub stop: Stop,
}

/// The new version runs.
#[derive(Debug, Clone)]
pub struct UpgradeOutcome {
    /// Its version.
    pub installed_version: String,
    /// The version of the program that was replaced, if that could say one. It is kept, with `.old` at the end of its name.
    pub previous_version: Option<String>,
    /// Whether the old server has saved everything. (With `--yes` it need not have a `data_dir`.)
    pub save_confirmed: bool,
    /// How many keys the old server had in the end.
    pub keys_before: u64,
    /// How many keys the new version had when it was ready. Those whose time was up in between are gone.
    pub keys: u64,
}

/// Do an upgrade, with the signature of the release's `SHA256SUMS` checked if this program knows a key for that
/// ([`verify::PINNED_UPGRADE_PUBLIC_KEY`]).
///
/// # Errors
/// See [`UpgradeError`].
pub fn run(args: &UpgradeArgs) -> Result<UpgradeOutcome, UpgradeError> {
    match verify::PINNED_UPGRADE_PUBLIC_KEY {
        Some(key) => run_with_verifier(args, MinisignVerifier::new(key)?),
        None => run_with_verifier(args, Sha256Verifier),
    }
}

/// The same for a program out of a release archive. [`fetch`] has checked the signature when it unpacked that. The
/// `SHA256SUMS` that it has written for the program itself has none.
///
/// # Errors
/// See [`UpgradeError`].
pub fn run_integrity_only(args: &UpgradeArgs) -> Result<UpgradeOutcome, UpgradeError> {
    run_with_verifier(args, Sha256Verifier)
}

fn run_with_verifier<V: Verifier>(
    args: &UpgradeArgs,
    verifier: V,
) -> Result<UpgradeOutcome, UpgradeError> {
    let deps = UpgradeDeps {
        source: LocalFile::new(args.binary.clone()),
        verifier,
        service: SystemdManager::new(args.save_timeout),
        probe: LoopbackProbe,
        saver: LoopbackSaver,
        pauser: LoopbackPauser,
        stop: Stop::on_signals(),
    };
    run_with(args, deps, &mut StderrConfirm)
}

/// Asks the operator.
pub trait Confirm {
    /// Whether to go on with what `summary` describes.
    fn confirm(&mut self, summary: &str) -> bool;
}

/// Asks on the terminal. Without one the answer is no, so scripts need `--yes`.
pub struct StderrConfirm;

impl Confirm for StderrConfirm {
    fn confirm(&mut self, summary: &str) -> bool {
        use std::io::Write as _;
        let mut err = std::io::stderr();
        let _ = writeln!(err, "{summary}");
        let _ = write!(err, "Proceed with the upgrade? [y/N]: ");
        let _ = err.flush();
        let mut line = String::new();
        match std::io::stdin().read_line(&mut line) {
            Ok(_) => {
                let ans = line.trim().to_ascii_lowercase();
                ans == "y" || ans == "yes"
            }
            Err(_) => false,
        }
    }
}

/// Do an upgrade with these `deps`: the steps of the module docs.
///
/// # Errors
/// See [`UpgradeError`].
pub fn run_with<S, V, M, P, Sv, Pz>(
    args: &UpgradeArgs,
    deps: UpgradeDeps<S, V, M, P, Sv, Pz>,
    confirm: &mut dyn Confirm,
) -> Result<UpgradeOutcome, UpgradeError>
where
    S: BinarySource,
    V: Verifier,
    M: ServiceManager,
    P: HealthProbe,
    Sv: Saver,
    Pz: Pauser,
{
    let UpgradeDeps {
        source,
        verifier,
        service,
        probe,
        saver,
        pauser,
        stop,
    } = deps;

    // Until the last step is done, and that may be to go back.
    let _only_one = keep_others_away(&args.target)?;
    let resolved = source.resolve()?;
    tracing::info!(
        binary = %resolved.path.display(),
        name = %resolved.name,
        "upgrade: resolved the new binary"
    );
    stop.begin([swap::new_path, swap::lock_path].map(|path| path(&args.target)));
    let (staged, versions) = check_programs(&verifier, &resolved, args)?;
    let before = look_at_the_server(&probe, &service, args)?;
    let unit_limit = service.memory_limit(before.process_id());
    ask_the_operator(args, &versions, &before, unit_limit, confirm)?;

    if !stop.may_hold_up() {
        let unfreeze = String::new();
        return Err(UpgradeError::Stopped { unfreeze });
    }
    let (last_save, held) = freeze_and_save(&pauser, &saver, args, &stop)?;
    // Nobody changes anything any more.
    let before = probe.who_runs(&args.server).unwrap_or(before);
    if !stop.may_swap() {
        let unfreeze = release(&pauser, &saver, &held);
        return Err(UpgradeError::Stopped { unfreeze });
    }
    if let Err(why) = staged.put_in_place() {
        let unfreeze = release(&pauser, &saver, &held);
        return Err(UpgradeError::Swap { why, unfreeze });
    }
    tracing::info!(target = %args.target.display(), "upgrade: atomic swap complete (.old retained)");

    let keys_before = before.data().keys;
    let new = HealthTarget {
        readyz_addr: args.readyz_addr.clone(),
        server: args.server.clone(),
        before: Some(before),
        version: Some(versions.new.clone()),
        may_load: args.save_timeout.saturating_mul(LOADING_PER_SAVE),
        last_save,
    };
    let runs = match restart(&service, &probe, args, &new) {
        Ok(runs) => runs,
        Err(reason) => {
            tracing::error!(%reason, "upgrade: the new version does not run as it should");
            let runs = probe.who_runs(&args.server).ok();
            let has_gone_on = matches!(
                (&runs, &new.before), (Some(runs), Some(before)) if runs.is_same_process(before)
            );
            let mut rollback = if args.no_rollback {
                " (--no-rollback: the new binary is left in place)".to_owned()
            } else {
                go_back(&service, &probe, args, &new, runs, has_gone_on)
            };
            // This comes last: if the old server ends only now, it must not save on its way out.
            let given_back = release(&pauser, &saver, &held);
            if has_gone_on {
                rollback.push_str(&given_back);
            }
            return Err(UpgradeError::HealthGate { reason, rollback });
        }
    };
    if let Some(reason) = new.is_missing(&runs) {
        return Err(UpgradeError::NoData { reason });
    }
    let keys = runs.data().keys;
    tracing::info!(version = %versions.new, keys_before, keys, "upgrade: the new version runs, and is well");
    Ok(UpgradeOutcome {
        installed_version: versions.new,
        previous_version: versions.installed,
        save_confirmed: last_save.is_some(),
        keys_before,
        keys,
    })
}

/// As long as the result exists, nobody else can upgrade this program. If it can't be locked, this one goes on all the same.
fn keep_others_away(target: &Path) -> Result<Option<LockFile>, UpgradeError> {
    match LockFile::take(&swap::lock_path(target)) {
        Ok(Some(lock)) => Ok(Some(lock)),
        Ok(None) => Err(UpgradeError::Busy {
            target: target.to_owned(),
        }),
        Err(why) => {
            tracing::warn!(
                target = %target.display(),
                %why,
                "upgrade: the program can't be locked, so nobody will notice if another upgrade is at work, too"
            );
            Ok(None)
        }
    }
}

/// What the programs say about themselves.
struct Versions {
    new: String,
    /// That of the one at `--target`, if it says one.
    installed: Option<String>,
}

/// Whether there is a program that can be replaced, and the new one is what it should be. That one is next to it then.
fn check_programs<V: Verifier>(
    verifier: &V,
    resolved: &source::ResolvedBinary,
    args: &UpgradeArgs,
) -> Result<(Staged, Versions), UpgradeError> {
    swap::refuse_symlink(&args.target).map_err(UpgradeError::Stage)?;
    if !args.target.is_file() {
        return Err(UpgradeError::NoTarget {
            target: args.target.clone(),
            unit: args.unit.clone(),
        });
    }
    let staged = Staged::new(&resolved.path, &args.target).map_err(UpgradeError::Stage)?;
    verifier.verify(staged.path(), &resolved.name, &args.sha256sums)?;
    tracing::info!(name = %resolved.name, "upgrade: sha256 verified against SHA256SUMS");
    staged.approve().map_err(UpgradeError::Stage)?;
    // This also shows that it runs on this machine.
    let new = verify::probe_binary_version(staged.path())?;
    let installed = match verify::probe_binary_version(&args.target) {
        Ok(version) => Some(version),
        Err(e) => {
            tracing::warn!(
                target = %args.target.display(),
                error = %e,
                "upgrade: the EXISTING target binary is present but did not report a version \
                 (corrupt / incompatible?); proceeding, but the same-version guard cannot apply"
            );
            None
        }
    };
    tracing::info!(
        target_version = %new,
        current_version = installed.as_deref().unwrap_or("(unknown)"),
        "upgrade: version sanity"
    );
    if installed.as_ref() == Some(&new) && !args.allow_same && !args.yes {
        return Err(UpgradeError::SameVersion { version: new });
    }
    Ok((staged, Versions { new, installed }))
}

/// Which server runs, whether we could see that a new one is well, and whether we can restart it.
fn look_at_the_server<P: HealthProbe, M: ServiceManager>(
    probe: &P,
    service: &M,
    args: &UpgradeArgs,
) -> Result<Running, UpgradeError> {
    let no_readyz = |e: health::ProbeError| UpgradeError::ReadyzPreflight {
        addr: args.readyz_addr.clone(),
        reason: e.to_string(),
    };
    let answers = probe.preflight(&args.readyz_addr).map_err(no_readyz)?;
    let runs = probe.who_runs(&args.server).map_err(UpgradeError::NoInfo)?;
    let (unit, process_id) = (args.unit.clone(), runs.process_id());
    let address = args.server.address.clone();
    if let Some(other) = answers.filter(|other| *other != process_id) {
        let readyz_addr = args.readyz_addr.clone();
        return Err(UpgradeError::OtherReadyz {
            address,
            process_id,
            readyz_addr,
            other,
        });
    }
    if runs.is_prepared_for_live_upgrades() && !args.restart {
        return Err(UpgradeError::Live { address });
    }
    match service.has_process(&unit, process_id) {
        Ok(true) => Ok(runs),
        Ok(false) => Err(UpgradeError::OtherUnit {
            address,
            process_id,
            unit,
        }),
        Err(why) => Err(UpgradeError::NoSystemd { unit, why }),
    }
}

/// Ask whether to go on, unless `--yes` was given.
fn ask_the_operator(
    args: &UpgradeArgs,
    versions: &Versions,
    before: &Running,
    unit_limit: Option<u64>,
    confirm: &mut dyn Confirm,
) -> Result<(), UpgradeError> {
    let installed = versions.installed.as_deref();
    let mut warnings = String::new();
    let mut warn = |text: &str| {
        tracing::warn!("upgrade: {text}");
        warnings.extend(["\n  WARNING: ", text]);
    };
    // It may be right all the same: somebody may have replaced the file, and not restarted the server.
    if let Some(version) = before.version().filter(|own| installed != Some(own)) {
        warn(&format!(
            "the server that runs says that its version is {version}, so it may run another file \
             than this target"
        ));
    }
    if let Some((used, limit)) = before.data().takes_too_much() {
        warn(&format!(
            "the server that runs takes {used} bytes of memory, although its maxmemory is {limit}. \
             Releases up to 0.1.0 do not count everything. The new version does, so it removes keys \
             when it loads them, or refuses writes. First set maxmemory to a tenth more than what \
             the server takes (docs/UPGRADE.md, check 7)"
        ));
    }
    if let Some((used, limit)) = before.data().takes_too_much_for(unit_limit) {
        warn(&format!(
            "the server that runs takes {used} bytes of memory, and has no maxmemory. The new version \
             keeps to 70 % of what its unit can have, which is {limit}, so it removes keys when it \
             loads them, or refuses writes. First raise MemoryMax= of the unit, or set maxmemory \
             (docs/UPGRADE.md, check 7)"
        ));
    }
    if args.yes {
        return Ok(());
    }
    let summary = format!(
        "ironcache upgrade:\n  target  = {}\n  unit    = {}\n  from    = {}\n  to      = {}\n  \
         rollback= {}{warnings}",
        args.target.display(),
        args.unit,
        installed.unwrap_or("(unknown)"),
        versions.new,
        if args.no_rollback {
            "DISABLED (--no-rollback)"
        } else {
            "auto (restores the prior binary on a failed health gate)"
        },
    );
    if confirm.confirm(&summary) {
        Ok(())
    } else {
        Err(UpgradeError::Aborted)
    }
}

/// What the old server has to do without until the restart ends it. If it does not, it gets it back ([`release`]).
struct Held {
    /// Whether its writes are held up.
    frozen: bool,
    ptarget: PauseTarget,
    starget: SaveTarget,
    /// Its save policy, if it had one.
    save_policy: Option<String>,
}

/// Hold up the writes, and then have the server save, so that the snapshot has everything that a client was told is done.
/// Returns when it was saved, if it was. If this fails, the server has got everything back.
fn freeze_and_save<Pz: Pauser, Sv: Saver>(
    pauser: &Pz,
    saver: &Sv,
    args: &UpgradeArgs,
    stop: &Stop,
) -> Result<(Option<i64>, Held), UpgradeError> {
    let mut held = Held {
        frozen: false,
        ptarget: PauseTarget {
            server: args.server.clone(),
            window_ms: pause::derive_pause_window(args.save_timeout, args.health_timeout),
        },
        starget: SaveTarget {
            server: args.server.clone(),
            save_timeout: args.save_timeout,
            stop: stop.clone(),
        },
        save_policy: None,
    };
    if args.no_freeze {
        tracing::warn!(
            "upgrade: --no-freeze: skipping the lossless write-freeze; proceeding SAVE-first only \
             (a write acked between the SAVE and the restart could be lost)"
        );
    } else {
        pauser.freeze(&held.ptarget).map_err(UpgradeError::Freeze)?;
        held.frozen = true;
        tracing::info!(
            window_ms = held.ptarget.window_ms,
            "upgrade: write-freeze engaged (CLIENT PAUSE WRITE); in-flight writes drained"
        );
    }
    match save_everything(saver, args, &mut held) {
        Ok(last_save) => Ok((last_save, held)),
        Err(e) => {
            let unfreeze = release(pauser, saver, &held);
            Err(match e {
                UpgradeError::Save {
                    source: SaveError::Stopped,
                    ..
                } => UpgradeError::Stopped { unfreeze },
                UpgradeError::Save { source, .. } => UpgradeError::Save { source, unfreeze },
                other => other,
            })
        }
    }
}

/// Have the server save, and return when that was, or `None` if it can't save and need not. After that it must not touch the
/// snapshot any more, least of all when it is stopped ([`save`]).
fn save_everything<Sv: Saver>(
    saver: &Sv,
    args: &UpgradeArgs,
    held: &mut Held,
) -> Result<Option<i64>, UpgradeError> {
    let failed = |source| UpgradeError::Save {
        source,
        unfreeze: String::new(),
    };
    match saver.save_first(&held.starget).map_err(failed)? {
        save::SaveOutcome::Confirmed { last_save } => {
            tracing::info!(
                last_save,
                "upgrade: SAVE-first confirmed (LASTSAVE advanced)"
            );
            held.save_policy = saver.stop_saves(&held.starget).map_err(failed)?;
            if let Some(policy) = &held.save_policy {
                tracing::info!(
                    %policy,
                    "upgrade: switched off the old server's save policy, so that it does not save \
                     again when it is stopped"
                );
            }
            Ok(Some(last_save))
        }
        save::SaveOutcome::NoPersistence { reason } if args.yes => {
            tracing::warn!(
                %reason,
                "upgrade: persistence is NOT configured; proceeding under --yes, the restart WILL \
                 LOSE in-memory data"
            );
            Ok(None)
        }
        save::SaveOutcome::NoPersistence { reason } => Err(UpgradeError::NoPersistence { reason }),
    }
}

/// Give the old server back what was taken from it: its save policy, and then its writes, so that it saves again before
/// the first new write. If it is gone, that does not work, and does not matter. Returns what the operator has to know, to
/// be put behind an error message.
fn release<Pz: Pauser, Sv: Saver>(pauser: &Pz, saver: &Sv, held: &Held) -> String {
    let mut note = String::new();
    if let Some(policy) = &held.save_policy {
        match saver.resume_saves(&held.starget, policy) {
            Ok(()) => tracing::info!(%policy, "upgrade: the save policy is back in force"),
            Err(e) => {
                tracing::error!(
                    error = %e,
                    %policy,
                    "upgrade: could not put the server's save policy back (the old process may have \
                     already died, which is harmless); if it is still alive it does NOT save on its \
                     own any more"
                );
                note = format!(
                    " (WARNING: the save policy could not be put back: {e}; if the old process is \
                     still alive, run CONFIG SET save \"{policy}\")"
                );
            }
        }
    }
    if held.frozen {
        note.push_str(&unfreeze(pauser, &held.ptarget));
    }
    note
}

/// Let the writes go on, for [`release`]. If that fails, they do so by themselves after a while.
fn unfreeze<Pz: Pauser>(pauser: &Pz, ptarget: &PauseTarget) -> String {
    match pauser.unfreeze(ptarget) {
        Ok(()) => {
            tracing::info!("upgrade: the write-freeze is lifted (CLIENT UNPAUSE), writes go on");
            " (the write-freeze was lifted: CLIENT UNPAUSE issued)".to_owned()
        }
        Err(e) => {
            tracing::error!(
                error = %e,
                window_ms = ptarget.window_ms,
                "upgrade: the write-freeze could not be lifted, CLIENT UNPAUSE failed (the old \
                 process may have already died, which is harmless); the pause window will \
                 self-expire if the old process is still alive"
            );
            format!(
                " (WARNING: the write-freeze could not be lifted: {e}; if the old process is still \
                 alive, writes resume when the {}ms pause window expires)",
                ptarget.window_ms
            )
        }
    }
}

/// Restart the unit, and wait until the server that should run is well. Returns what it said then, or why it is not well.
fn restart<M: ServiceManager, P: HealthProbe>(
    service: &M,
    probe: &P,
    args: &UpgradeArgs,
    target: &HealthTarget,
) -> Result<Running, String> {
    match service.restart(&args.unit) {
        Ok(()) => tracing::info!(unit = %args.unit, "upgrade: restart issued"),
        // It may have worked, and the server will show it.
        Err(e @ ServiceError::Timeout { .. }) => {
            tracing::warn!(unit = %args.unit, error = %e, "upgrade: restart issued");
        }
        Err(e) => return Err(format!("the restart of unit {} failed: {e}", args.unit)),
    }
    let gate = probe.gate(target, args.health_timeout);
    gate.map_err(|e| e.to_string())
}

/// The `new` version does not run as it should. Put the old program back, and see to it that a server runs. `runs` is the
/// one that runs now, and `has_gone_on` says whether that is the old one, which was not restarted. Returns what has become
/// of it, to be put behind an error message.
fn go_back<M: ServiceManager, P: HealthProbe>(
    service: &M,
    probe: &P,
    args: &UpgradeArgs,
    new: &HealthTarget,
    runs: Option<Running>,
    has_gone_on: bool,
) -> String {
    tracing::warn!(target = %args.target.display(), "upgrade: auto-rolling back to the prior binary");
    if let Err(e) = swap::rollback(&args.target) {
        return format!(
            " (ROLLBACK FAILED restoring the prior binary: {e}; manual intervention required)"
        );
    }
    if has_gone_on {
        return " (rolled back the binary; the old server has been running all the time)"
            .to_owned();
    }
    let is_new = |runs: &Running| {
        let version = new.version.as_ref();
        version.is_none_or(|version| runs.may_be(version))
    };
    if runs.as_ref().is_some_and(|runs| !is_new(runs)) {
        // It does not come from this file, so there is no reason to restart it once more.
        return " (rolled back the binary; the server that runs was left alone)".to_owned();
    }
    let old = HealthTarget {
        before: runs,
        version: None,
        ..new.clone()
    };
    match restart(service, probe, args, &old) {
        Ok(runs) => match old.is_missing(&runs) {
            None => " (auto-rolled back to the prior binary, which is back and healthy)".to_owned(),
            Some(why) => format!(
                " (auto-rolled back to the prior binary, which runs, but {why}: \"If data is \
                 missing\" in docs/UPGRADE.md says what to do)"
            ),
        },
        Err(why) => format!(
            " (rolled back the binary, but that does not run as it should, either: {why}; manual \
             intervention required)"
        ),
    }
}

/// Read an optional auth password from a file (keeps the secret out of argv / logs). Trims a single
/// trailing newline (the common `echo "pw" > file` form). Returns `Ok(None)` when `path` is `None`.
///
/// # Errors
///
/// Returns [`UpgradeError::AuthFile`] when the file cannot be read.
pub fn read_auth_file(path: Option<&Path>) -> Result<Option<String>, UpgradeError> {
    match path {
        None => Ok(None),
        Some(p) => {
            let raw = std::fs::read_to_string(p).map_err(|source| UpgradeError::AuthFile {
                path: p.to_path_buf(),
                source,
            })?;
            // Trim only trailing newlines/CR so a password with intentional spaces is preserved.
            let pw = raw.trim_end_matches(['\n', '\r']).to_owned();
            Ok(if pw.is_empty() { None } else { Some(pw) })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::upgrade::source::{ResolvedBinary, SourceError};
    use crate::upgrade::swap::old_path;
    use std::cell::{Cell, RefCell};
    use std::fs::Permissions;
    use std::os::unix::fs::PermissionsExt as _;

    /// A server on a machine with systemd. Nothing of it is real but the files of the programs, each of which is a script
    /// that says its version.
    struct Machine {
        dir: PathBuf,
        /// What the unit runs.
        unit_runs: PathBuf,
        /// The steps that go wrong.
        fails: &'static str,
        /// This version runs, but it is not well.
        broken: Cell<&'static str>,
        /// What a server says about its data after a restart. Before that it has a thousand keys, saved at 100. The last
        /// ones come shortly before nobody can write any more.
        finds: &'static str,
        /// How much memory it takes.
        memory: u64,
        /// Its own limit.
        maxmemory: u64,
        /// The limit that systemd has set.
        unit_limit: Option<u64>,
        /// During this step a signal comes.
        signal_during: &'static str,
        stop: Stop,
        /// Whether the server has a `data_dir`.
        saves: bool,
        /// The number of the process and its version, if there is one.
        process: RefCell<Option<(u32, String)>>,
        starts: Cell<u32>,
        is_frozen: Cell<bool>,
        has_policy: Cell<bool>,
        /// While the operator is asked, somebody puts another program where the new one came from.
        source_changes: bool,
        /// What was done to the server.
        steps: RefCell<Vec<&'static str>>,
        /// What the operator was asked. They say yes unless it "confirm" fails.
        asked: RefCell<String>,
    }

    impl Machine {
        /// Version 1.0.0 is installed and runs. In `fails` the words are separated by commas.
        fn new(name: &str, fails: &'static str) -> Self {
            let name = format!("ic-upgrade-machine-{name}-{}", std::process::id());
            let dir = std::env::temp_dir().join(name);
            std::fs::remove_dir_all(&dir).ok();
            std::fs::create_dir_all(&dir).unwrap();
            let machine = Self {
                unit_runs: dir.join("ironcache"),
                fails,
                broken: Cell::new(""),
                finds: "rdb_last_save_time:100\ndb0:keys=998,expires=0\n",
                memory: 1_000,
                maxmemory: 1_000,
                unit_limit: None,
                signal_during: "",
                stop: Stop::default(),
                saves: true,
                process: RefCell::new(None),
                starts: Cell::new(0),
                is_frozen: Cell::new(false),
                has_policy: Cell::new(true),
                source_changes: false,
                steps: RefCell::default(),
                asked: RefCell::default(),
                dir,
            };
            machine.install("ironcache", "1.0.0");
            machine.install("new", "2.0.0");
            machine.start();
            machine
        }

        fn install(&self, file: &str, version: &str) {
            let path = self.dir.join(file);
            std::fs::write(&path, format!("#!/bin/sh\necho ironcache {version}\n")).unwrap();
            std::fs::set_permissions(&path, Permissions::from_mode(0o755)).unwrap();
        }

        fn start(&self) {
            self.starts.set(self.starts.get() + 1);
            let version = verify::probe_binary_version(&self.unit_runs).unwrap();
            *self.process.borrow_mut() = Some((self.starts.get(), version));
            self.is_frozen.set(false);
            self.has_policy.set(true);
        }

        /// Do this. `Err` if it goes wrong here.
        fn step(&self, step: &'static str) -> Result<(), String> {
            self.steps.borrow_mut().push(step);
            assert!(self.lock().is_none(), "nobody else can begin meanwhile");
            if step == self.signal_during {
                let ends_at_once = self.stop.ask("SIGINT");
                assert!(!ends_at_once);
            }
            self.may(step)
        }

        fn may(&self, step: &str) -> Result<(), String> {
            if self.fails.split(", ").any(|one| one == step) {
                Err(format!("no {step}"))
            } else {
                Ok(())
            }
        }

        fn upgrade(
            &self,
            change: impl FnOnce(&mut UpgradeArgs),
        ) -> Result<UpgradeOutcome, UpgradeError> {
            let mut args = UpgradeArgs {
                binary: self.dir.join("new"),
                sha256sums: self.dir.join("SHA256SUMS"),
                target: self.dir.join("ironcache"),
                unit: "ironcache".to_owned(),
                readyz_addr: "127.0.0.1:1".to_owned(),
                server: Server::at("127.0.0.1:1"),
                health_timeout: Duration::from_secs(30),
                save_timeout: Duration::from_secs(60),
                no_rollback: false,
                yes: false,
                allow_same: false,
                no_freeze: false,
                restart: false,
            };
            change(&mut args);
            let deps = UpgradeDeps {
                source: self,
                verifier: self,
                service: self,
                probe: self,
                saver: self,
                pauser: self,
                stop: self.stop.clone(),
            };
            let upgraded = run_with(&args, deps, &mut { self });
            // This one has removed its own, and not that of another one.
            let is_busy = matches!(upgraded, Err(UpgradeError::Busy { .. }));
            assert_eq!(swap::lock_path(&args.target).exists(), is_busy);
            upgraded
        }

        /// What an upgrade does first.
        fn lock(&self) -> Option<LockFile> {
            LockFile::take(&swap::lock_path(&self.dir.join("ironcache"))).unwrap()
        }

        /// The version of the program with this name.
        fn installed(&self, file: &str) -> String {
            verify::probe_binary_version(&self.dir.join(file)).unwrap()
        }

        /// What was done, and what has become of it.
        fn after(&self) -> String {
            let steps = self.steps.borrow().join(", ");
            let runs = self.process.borrow().as_ref().map_or_else(
                || "nothing runs".to_owned(),
                |(_, version)| format!("{version} runs"),
            );
            let writes = if self.is_frozen.get() {
                ", but no writes"
            } else {
                ""
            };
            let saves = if self.has_policy.get() {
                ""
            } else {
                ", but no saves"
            };
            format!(
                "{steps}: {} is installed, {runs}{writes}{saves}",
                self.installed("ironcache")
            )
        }
    }

    impl Drop for Machine {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.dir).ok();
        }
    }

    impl BinarySource for &Machine {
        fn resolve(&self) -> Result<ResolvedBinary, SourceError> {
            Ok(ResolvedBinary {
                path: self.dir.join("new"),
                name: "new".to_owned(),
            })
        }
    }

    impl Verifier for &Machine {
        fn verify(&self, program: &Path, name: &str, sums: &Path) -> Result<(), VerifyError> {
            assert_eq!((name, sums), ("new", &*self.dir.join("SHA256SUMS")));
            // This is the one that will be installed.
            assert_eq!(program, self.dir.join("ironcache.new"));
            self.may("checksum")
                .map_err(|detail| VerifyError::VersionProbe {
                    path: name.to_owned(),
                    detail,
                })
        }
    }

    impl Confirm for &Machine {
        fn confirm(&mut self, summary: &str) -> bool {
            summary.clone_into(&mut self.asked.borrow_mut());
            if self.source_changes {
                self.install("new", "3.0.0");
            }
            if self.signal_during == "confirm" {
                let ends_at_once = self.stop.ask("SIGINT");
                assert!(ends_at_once);
            }
            self.may("confirm").is_ok()
        }
    }

    impl HealthProbe for &Machine {
        fn preflight(&self, readyz_addr: &str) -> Result<Option<u32>, health::ProbeError> {
            assert_eq!(readyz_addr, "127.0.0.1:1");
            self.may("readyz").map_err(health::ProbeError)?;
            let number = self.process.borrow().as_ref().map(|(number, _)| *number);
            Ok(if self.may("its own readyz").is_ok() {
                number
            } else {
                Some(7)
            })
        }

        fn who_runs(&self, _: &Server) -> Result<Running, AskError> {
            self.may("info").map_err(AskError::Refused)?;
            let Some((number, version)) = &*self.process.borrow() else {
                return Err(AskError::Refused("nobody is there".to_owned()));
            };
            let data = match (number, self.is_frozen.get()) {
                (1, false) => {
                    "rdb_last_save_time:0\ndb0:keys=900,expires=0\ndb1:keys=90,expires=0\n"
                }
                (1, true) => {
                    "rdb_last_save_time:100\ndb0:keys=900,expires=0\ndb1:keys=100,expires=0\n"
                }
                _ => self.finds,
            };
            let info = format!(
                "process_id:{number}\nrun_id:0\nironcache_version:{version}\nused_memory:{}\n\
                 maxmemory:{}\n{data}",
                self.memory, self.maxmemory
            );
            Ok(Running::new(&info).unwrap())
        }

        fn gate(&self, target: &HealthTarget, _: Duration) -> Result<Running, health::ProbeError> {
            assert_eq!(target.may_load, Duration::from_secs(600));
            let error = |why: &str| Err(health::ProbeError(why.to_owned()));
            let Ok(runs) = self.who_runs(&target.server) else {
                return error("nobody is there");
            };
            if target
                .before
                .as_ref()
                .is_some_and(|it| it.is_same_process(&runs))
            {
                return error("not restarted");
            }
            if target.version.as_ref().is_some_and(|it| !runs.may_be(it)) {
                return error("another version");
            }
            if runs.version() == Some(self.broken.get()) {
                return error("not ready");
            }
            Ok(runs)
        }
    }

    impl ServiceManager for &Machine {
        fn has_process(&self, unit: &str, process_id: u32) -> Result<bool, ServiceError> {
            let (tool, detail) = ("systemctl".to_owned(), "not found".to_owned());
            if self.may("systemctl").is_err() {
                return Err(ServiceError::Spawn { tool, detail });
            }
            let runs = self.process.borrow().as_ref().map(|(number, _)| *number);
            assert_eq!(runs, Some(process_id));
            // There may be another program with the name `systemctl`, which knows only how to restart something.
            Ok(unit == "ironcache" || self.may("show").is_err())
        }

        fn memory_limit(&self, _: u32) -> Option<u64> {
            self.unit_limit
        }

        fn restart(&self, unit: &str) -> Result<(), ServiceError> {
            let (tool, status) = ("systemctl".to_owned(), "1".to_owned());
            if let Err(stderr) = self.step("restart") {
                return Err(ServiceError::CommandFailed {
                    tool,
                    status,
                    stderr,
                });
            }
            // The unit of another server.
            if unit != "ironcache" {
                return Ok(());
            }
            let timeout = Duration::from_secs(120);
            // The second one is too much for systemd. Meanwhile, the new version has got well.
            if self.starts.get() == 2 && self.may("second restart").is_err() {
                self.broken.set("");
                return Err(ServiceError::Timeout { tool, timeout });
            }
            *self.process.borrow_mut() = None;
            let version = verify::probe_binary_version(&self.unit_runs).unwrap();
            if let Err(stderr) = self.may(&format!("start {version}")) {
                return Err(ServiceError::CommandFailed {
                    tool,
                    status,
                    stderr,
                });
            }
            self.start();
            self.may("end")
                .map_err(|_| ServiceError::Timeout { tool, timeout })
        }
    }

    impl Saver for &Machine {
        fn save_first(&self, target: &SaveTarget) -> Result<save::SaveOutcome, SaveError> {
            self.step("save").map_err(SaveError::Failed)?;
            let mut context = std::task::Context::from_waker(std::task::Waker::noop());
            if std::pin::pin!(target.stop.asked())
                .poll(&mut context)
                .is_ready()
            {
                return Err(SaveError::Stopped);
            }
            Ok(if self.saves {
                save::SaveOutcome::Confirmed { last_save: 100 }
            } else {
                let reason = "no data_dir".to_owned();
                save::SaveOutcome::NoPersistence { reason }
            })
        }

        fn stop_saves(&self, _: &SaveTarget) -> Result<Option<String>, SaveError> {
            self.step("stop saves").map_err(SaveError::Failed)?;
            self.has_policy.set(false);
            Ok(Some("900 1".to_owned()))
        }

        fn resume_saves(&self, _: &SaveTarget, policy: &str) -> Result<(), SaveError> {
            assert_eq!(policy, "900 1");
            self.step("resume saves").map_err(SaveError::Failed)?;
            self.has_policy.set(true);
            Ok(())
        }
    }

    impl Pauser for &Machine {
        fn freeze(&self, target: &PauseTarget) -> Result<(), AskError> {
            assert_eq!(target.window_ms, 100_000);
            self.step("freeze").map_err(AskError::Refused)?;
            self.is_frozen.set(true);
            Ok(())
        }

        fn unfreeze(&self, _: &PauseTarget) -> Result<(), AskError> {
            self.step("unfreeze").map_err(AskError::Refused)?;
            self.is_frozen.set(false);
            Ok(())
        }
    }

    #[test]
    fn a_good_version_is_installed() {
        let machine = Machine::new("good", "");
        let done = machine.upgrade(|_| ()).unwrap();
        assert_eq!(done.installed_version, "2.0.0");
        assert_eq!(done.previous_version.as_deref(), Some("1.0.0"));
        assert!(done.save_confirmed);
        assert_eq!((done.keys_before, done.keys), (1_000, 998));
        assert_eq!(
            machine.after(),
            "freeze, save, stop saves, restart: 2.0.0 is installed, 2.0.0 runs"
        );
        assert_eq!(machine.installed("ironcache.old"), "1.0.0");
        let asked = machine.asked.borrow();
        assert!(
            asked.contains("from    = 1.0.0\n  to      = 2.0.0\n"),
            "{asked}"
        );
        assert!(!asked.contains("WARNING"), "{asked}");

        // What was checked is what is installed. That it can't be run where it came from does not matter.
        let mut machine = Machine::new("changes", "");
        machine.source_changes = true;
        let no_program = Permissions::from_mode(0o600);
        std::fs::set_permissions(machine.dir.join("new"), no_program).unwrap();
        machine.upgrade(|_| ()).unwrap();
        assert_eq!(machine.installed("ironcache"), "2.0.0");

        // systemctl does not come back, but it has done its work.
        let machine = Machine::new("late", "end");
        machine.upgrade(|_| ()).unwrap();
        let machine = Machine::new("nofreeze", "freeze");
        machine.upgrade(|args| args.no_freeze = true).unwrap();
        assert_eq!(
            machine.after(),
            "save, stop saves, restart: 2.0.0 is installed, 2.0.0 runs"
        );
    }

    /// Ctrl-C, for example.
    #[test]
    fn a_signal_stops_the_upgrade_until_the_programs_are_swapped() {
        for (step, steps) in [
            ("freeze", "freeze, save, unfreeze"),
            ("save", "freeze, save, unfreeze"),
            (
                "stop saves",
                "freeze, save, stop saves, resume saves, unfreeze",
            ),
        ] {
            let mut machine = Machine::new("signal", "");
            machine.signal_during = step;
            let stopped = machine.upgrade(|_| ()).unwrap_err();
            assert_eq!(
                stopped.to_string(),
                "called off by a signal. Nothing was changed (the write-freeze was lifted: CLIENT \
                 UNPAUSE issued)"
            );
            let after = format!("{steps}: 1.0.0 is installed, 1.0.0 runs");
            assert_eq!(machine.after(), after);
            assert!(!machine.dir.join("ironcache.new").exists());
        }

        // This one ends the process, but not before the operator can say yes.
        let mut machine = Machine::new("signal", "");
        machine.signal_during = "confirm";
        let stopped = machine.upgrade(|_| ()).unwrap_err().to_string();
        assert_eq!(stopped, "called off by a signal. Nothing was changed");
        assert_eq!(machine.after(), ": 1.0.0 is installed, 1.0.0 runs");

        // In the end the command has to see it through.
        let mut machine = Machine::new("signal", "");
        machine.signal_during = "restart";
        machine.upgrade(|_| ()).unwrap();
        assert_eq!(
            machine.after(),
            "freeze, save, stop saves, restart: 2.0.0 is installed, 2.0.0 runs"
        );
    }

    /// What can be found out without touching the server is found out first.
    #[test]
    fn nothing_is_done_if_something_is_wrong_from_the_start() {
        for (fails, why) in [
            ("checksum", "could not check"),
            ("readyz", "there is no /readyz at 127.0.0.1:1"),
            (
                "its own readyz",
                "127.0.0.1:1 is process 1, but the /readyz at 127.0.0.1:1 is that of process 7. ",
            ),
            ("info", "does not answer `INFO`"),
            (
                "systemctl",
                "belongs to the unit ironcache. Nothing was changed: could not run systemctl: not found",
            ),
            ("confirm", "aborted by the operator"),
        ] {
            let machine = Machine::new("start", fails);
            let refused = machine.upgrade(|_| ()).unwrap_err().to_string();
            let is_right =
                refused.contains(why) || (fails == "checksum" && refused.contains("no checksum"));
            assert!(is_right, "{refused}");
            assert_eq!(
                machine.after(),
                ": 1.0.0 is installed, 1.0.0 runs",
                "{fails}"
            );
            assert!(!machine.dir.join("ironcache.old").exists());
            assert!(!machine.dir.join("ironcache.new").exists());
        }

        // This unit is another server's, or nobody's.
        let machine = Machine::new("unit", "");
        let refused = machine.upgrade(|args| args.unit = "other".to_owned());
        assert_eq!(
            refused.unwrap_err().to_string(),
            "the server at 127.0.0.1:1 does not belong to the unit other. --unit has to be the one \
             that runs it, and `systemctl status 1` says which one that is. Nothing was changed"
        );
        assert_eq!(machine.after(), ": 1.0.0 is installed, 1.0.0 runs");
        assert_eq!(*machine.asked.borrow(), "", "there is nothing to ask");

        // No room for the new program, or no right to put it there.
        let machine = Machine::new("noroom", "");
        std::fs::create_dir(machine.dir.join("ironcache.new")).unwrap();
        let refused = machine.upgrade(|_| ()).unwrap_err().to_string();
        assert!(
            refused.contains("Nothing was changed: copying"),
            "{refused}"
        );
        assert_eq!(machine.after(), ": 1.0.0 is installed, 1.0.0 runs");

        let machine = Machine::new("target", "");
        let refused = machine.upgrade(|args| args.target = machine.dir.join("other"));
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("there is no program at"), "{refused}");
        assert!(refused.contains("ExecStart ironcache"), "{refused}");
        assert!(!machine.dir.join("other").exists());
        let refused = machine.upgrade(|args| args.target.clone_from(&machine.dir));
        assert!(
            matches!(refused, Err(UpgradeError::NoTarget { .. })),
            "a folder"
        );
        std::os::unix::fs::symlink(machine.dir.join("ironcache"), machine.dir.join("link"))
            .unwrap();
        let refused = machine.upgrade(|args| args.target = machine.dir.join("link"));
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("is a symlink"), "{refused}");
        assert_eq!(machine.after(), ": 1.0.0 is installed, 1.0.0 runs");
    }

    /// Each would install the file that the other one has not checked yet, and keep the new version as the last good one.
    #[test]
    fn of_two_upgrades_one_has_to_wait() {
        let machine = Machine::new("two", "");
        let other = machine.lock().unwrap();
        machine.install("ironcache.new", "1.5.0");
        let refused = machine.upgrade(|_| ()).unwrap_err().to_string();
        let expected = format!(
            "another upgrade of {} is at work",
            machine.dir.join("ironcache").display()
        );
        assert!(refused.starts_with(&expected), "{refused}");
        assert_eq!(machine.after(), ": 1.0.0 is installed, 1.0.0 runs");
        assert_eq!(machine.installed("ironcache.new"), "1.5.0");
        drop(other);
        machine.upgrade(|_| ()).unwrap();
        assert_eq!(machine.installed("ironcache.old"), "1.0.0");
    }

    #[test]
    fn the_same_version_is_installed_only_on_request() {
        let machine = Machine::new("same", "");
        machine.install("new", "1.0.0");
        let refused = machine.upgrade(|_| ()).unwrap_err();
        assert!(matches!(&refused, UpgradeError::SameVersion { version } if version == "1.0.0"));
        assert_eq!(machine.after(), ": 1.0.0 is installed, 1.0.0 runs");
        machine.upgrade(|args| args.allow_same = true).unwrap();
        assert!(machine.asked.borrow().contains("to      = 1.0.0"));
        machine.asked.borrow_mut().clear();
        machine.upgrade(|args| args.yes = true).unwrap();
        assert_eq!(*machine.asked.borrow(), "", "--yes");

        // If it does not run this time, the last version that was different comes back.
        let machine = Machine::new("again", "");
        machine.upgrade(|_| ()).unwrap();
        machine.broken.set("2.0.0");
        let failed = machine.upgrade(|args| args.allow_same = true).unwrap_err();
        assert!(failed.to_string().contains("back and healthy"), "{failed}");
        assert_eq!(machine.installed("ironcache"), "1.0.0");
        assert_eq!(machine.installed("ironcache.old"), "1.0.0");

        // It may well be another version, but the program does not say so.
        let machine = Machine::new("noversion", "");
        std::fs::write(machine.dir.join("ironcache"), "#!/bin/sh\nexit 1\n").unwrap();
        let done = machine.upgrade(|_| ()).unwrap();
        assert_eq!(done.previous_version, None);
        assert!(machine.asked.borrow().contains("from    = (unknown)"));
    }

    /// Until the restart the old server only has to get back what was taken from it.
    #[test]
    fn a_server_that_is_not_replaced_gets_everything_back() {
        const SAME: &str = "1.0.0 is installed, 1.0.0 runs";
        for (fails, why, steps) in [
            (
                "freeze",
                "the lossless write-freeze failed: no freeze",
                "freeze",
            ),
            (
                "save",
                "could not save: no save (the write-freeze was lifted: CLIENT UNPAUSE issued)",
                "freeze, save, unfreeze",
            ),
            // It would save once more when it is stopped, so it is not stopped.
            (
                "stop saves",
                "no stop saves (the write-freeze was lifted: CLIENT UNPAUSE issued)",
                "freeze, save, stop saves, unfreeze",
            ),
        ] {
            let machine = Machine::new("back", fails);
            // Nobody can wish to go on without a snapshot that could be made.
            let refused = machine
                .upgrade(|args| args.yes = true)
                .unwrap_err()
                .to_string();
            assert!(refused.ends_with(why), "{refused}");
            assert_eq!(machine.after(), format!("{steps}: {SAME}"));
        }

        let machine = Machine::new("noswap", "");
        std::fs::create_dir(machine.dir.join("ironcache.old")).unwrap();
        let refused = machine.upgrade(|_| ()).unwrap_err();
        assert!(matches!(refused, UpgradeError::Swap { .. }), "{refused}");
        assert!(
            refused.to_string().contains("CLIENT UNPAUSE issued"),
            "{refused}"
        );
        let steps = "freeze, save, stop saves, resume saves, unfreeze";
        assert_eq!(machine.after(), format!("{steps}: {SAME}"));

        assert!(!machine.dir.join("ironcache.new").exists());

        let machine = Machine::new("noswapnofreeze", "");
        std::fs::create_dir(machine.dir.join("ironcache.old")).unwrap();
        machine.upgrade(|args| args.no_freeze = true).unwrap_err();
        assert_eq!(
            machine.after(),
            format!("save, stop saves, resume saves: {SAME}")
        );
    }

    /// An old release can take more than its `maxmemory`. The new version removes what is too much.
    #[test]
    fn the_operator_hears_of_a_limit_that_is_too_small() {
        for (memory, is_too_much) in [(1_000, false), (1_300, true)] {
            let mut machine = Machine::new("memory", "");
            machine.memory = memory;
            machine.upgrade(|_| ()).unwrap();
            let asked = machine.asked.borrow();
            let warning = "\n  WARNING: the server that runs takes 1300 bytes of memory, although \
                           its maxmemory is 1000. ";
            assert_eq!(asked.contains(warning), is_too_much, "{asked}");
            let warnings = asked.matches("WARNING").count();
            assert_eq!(warnings, usize::from(is_too_much), "{asked}");
        }
        // Without a maxmemory it is the limit of the unit that counts, or 70 % of it.
        for (maxmemory, unit_limit, is_too_much) in [
            (0, None, false),
            (0, Some(2_000), false),
            (0, Some(1_800), true),
            (1_300, Some(1_800), false),
        ] {
            let mut machine = Machine::new("memory", "");
            (machine.memory, machine.maxmemory) = (1_300, maxmemory);
            machine.unit_limit = unit_limit;
            machine.upgrade(|_| ()).unwrap();
            let asked = machine.asked.borrow();
            let warning = "\n  WARNING: the server that runs takes 1300 bytes of memory, and has no \
                           maxmemory. The new version keeps to 70 % of what its unit can have, which \
                           is 1260, ";
            assert_eq!(asked.contains(warning), is_too_much, "{asked}");
            let warnings = asked.matches("WARNING").count();
            assert_eq!(warnings, usize::from(is_too_much), "{asked}");
        }
        // Nobody is asked, but it is in the log.
        let mut machine = Machine::new("memory", "");
        machine.memory = 1_300;
        let (done, log) = crate::test_log::log_of(|| machine.upgrade(|args| args.yes = true));
        done.unwrap();
        assert_eq!(*machine.asked.borrow(), "");
        assert!(log.contains("takes 1300 bytes of memory"), "{log}");
    }

    #[test]
    fn without_a_data_dir_it_needs_a_yes() {
        let mut machine = Machine::new("nodata", "");
        machine.saves = false;
        let refused = machine.upgrade(|_| ()).unwrap_err();
        assert!(
            matches!(refused, UpgradeError::NoPersistence { .. }),
            "{refused}"
        );
        let after = "freeze, save, unfreeze: 1.0.0 is installed, 1.0.0 runs";
        assert_eq!(machine.after(), after);
        machine.steps.borrow_mut().clear();
        let done = machine.upgrade(|args| args.yes = true).unwrap();
        assert!(!done.save_confirmed);
        let after = "freeze, save, restart: 2.0.0 is installed, 2.0.0 runs";
        assert_eq!(machine.after(), after);
    }

    /// Somebody may have changed the unit since the old server was started, or a volume is not there any more.
    #[test]
    fn a_new_version_without_the_data_is_no_success() {
        for (finds, why) in [
            (
                "rdb_last_save_time:0\n",
                "it has found no snapshot in its data_dir",
            ),
            (
                "rdb_last_save_time:40\ndb0:keys=1000,expires=0\n",
                "the snapshot in its data_dir is 60 s older than the last one",
            ),
            (
                "rdb_last_save_time:100\nsnapshot_load_status:incomplete\n",
                "it could not load all of its snapshot, and its log says why",
            ),
        ] {
            let mut machine = Machine::new("nodata", "");
            machine.finds = finds;
            let failed = machine.upgrade(|_| ()).unwrap_err().to_string();
            let begin = format!("the new version runs, but {why}. It was left as it is, ");
            assert!(failed.starts_with(&begin), "{failed}");
            assert_eq!(
                machine.after(),
                "freeze, save, stop saves, restart: 2.0.0 is installed, 2.0.0 runs"
            );
            assert_eq!(machine.installed("ironcache.old"), "1.0.0");

            // The old version may not find it any more, either.
            let mut machine = Machine::new("nodata", "");
            machine.finds = finds;
            machine.broken.set("2.0.0");
            let failed = machine.upgrade(|_| ()).unwrap_err().to_string();
            assert!(
                failed.contains(&format!("which runs, but {why}: ")),
                "{failed}"
            );

            // There was nothing to save, and the operator knows that.
            let mut machine = Machine::new("nodata", "");
            machine.finds = finds;
            machine.saves = false;
            machine.upgrade(|args| args.yes = true).unwrap();
        }
    }

    /// Whatever goes wrong with the restart: afterwards the old version runs, and lacks nothing.
    #[test]
    fn a_new_version_that_does_not_run_is_taken_back() {
        const HELD: &str = "freeze, save, stop saves, restart";
        const SAME: &str = "resume saves, unfreeze: 1.0.0 is installed, 1.0.0 runs";
        let gone_on = "(rolled back the binary; the old server has been running all the time) (the \
                       write-freeze was lifted: CLIENT UNPAUSE issued)";
        let is_back = "(auto-rolled back to the prior binary, which is back and healthy)";

        // Nobody may restart it, or there is no such unit.
        let machine = Machine::new("restart", "restart");
        let failed = machine.upgrade(|_| ()).unwrap_err().to_string();
        let why = "the restart of unit ironcache failed: systemctl failed (status 1): no restart";
        assert!(failed.ends_with(&format!("{why} {gone_on}")), "{failed}");
        assert_eq!(machine.after(), format!("{HELD}, {SAME}"));

        // This unit is another server's, and nobody could know that before.
        let machine = Machine::new("unit", "show");
        let failed = machine.upgrade(|args| args.unit = "other".to_owned());
        let failed = failed.unwrap_err().to_string();
        assert!(
            failed.ends_with(&format!("not restarted {gone_on}")),
            "{failed}"
        );
        assert_eq!(machine.after(), format!("{HELD}, {SAME}"));

        // The new version does not start at all, or never gets well.
        let machine = Machine::new("nostart", "start 2.0.0");
        let failed = machine.upgrade(|_| ()).unwrap_err().to_string();
        assert!(
            failed.ends_with(&format!("no start 2.0.0 {is_back}")),
            "{failed}"
        );
        assert_eq!(machine.after(), format!("{HELD}, restart, {SAME}"));
        let machine = Machine::new("broken", "");
        machine.broken.set("2.0.0");
        let failed = machine.upgrade(|_| ()).unwrap_err().to_string();
        assert!(
            failed.ends_with(&format!("not ready {is_back}")),
            "{failed}"
        );
        assert_eq!(machine.after(), format!("{HELD}, restart, {SAME}"));
        assert_eq!(machine.installed("ironcache.old"), "1.0.0");

        // It is still the new one that runs, however well.
        let machine = Machine::new("stays", "second restart");
        machine.broken.set("2.0.0");
        let failed = machine.upgrade(|_| ()).unwrap_err().to_string();
        let why = "does not run as it should, either: not restarted; manual intervention required)";
        assert!(failed.ends_with(why), "{failed}");

        // Not even the old one starts any more.
        let machine = Machine::new("neither", "start 2.0.0, start 1.0.0");
        let failed = machine.upgrade(|_| ()).unwrap_err().to_string();
        assert!(
            failed.contains("does not run as it should, either: the restart"),
            "{failed}"
        );
        assert!(failed.contains("no start 1.0.0"), "{failed}");
        assert_eq!(machine.installed("ironcache"), "1.0.0");
        assert!(machine.process.borrow().is_none());
    }

    /// The unit runs another file. The old version is restarted then, and nobody could tell without asking it.
    #[test]
    fn a_target_that_the_unit_does_not_run_is_found_out() {
        let mut machine = Machine::new("other", "");
        machine.unit_runs = machine.dir.join("elsewhere");
        machine.install("elsewhere", "0.9.0");
        machine.start();
        let failed = machine.upgrade(|_| ()).unwrap_err().to_string();
        let why = "another version (rolled back the binary; the server that runs was left alone)";
        assert!(failed.ends_with(why), "{failed}");
        let asked = machine.asked.borrow();
        assert!(asked.contains("WARNING: the server that runs says that its version is 0.9.0"));
        assert_eq!(
            machine.after(),
            "freeze, save, stop saves, restart, resume saves, unfreeze: 1.0.0 is installed, 0.9.0 runs"
        );
    }

    #[test]
    fn the_new_program_can_be_left_in_its_place() {
        let machine = Machine::new("keep", "");
        machine.broken.set("2.0.0");
        let failed = machine.upgrade(|args| args.no_rollback = true);
        let failed = failed.unwrap_err().to_string();
        assert!(failed.ends_with("not ready (--no-rollback: the new binary is left in place)"));
        let steps = "freeze, save, stop saves, restart, resume saves, unfreeze";
        assert_eq!(
            machine.after(),
            format!("{steps}: 2.0.0 is installed, 2.0.0 runs")
        );
        assert!(old_path(&machine.dir.join("ironcache")).exists());
        assert!(machine.asked.borrow().contains("rollback= DISABLED"));
    }

    /// If the server can't get everything back, the operator has to know what to do.
    #[test]
    fn what_could_not_be_given_back_is_said() {
        let machine = Machine::new("lost", "restart, resume saves, unfreeze");
        let failed = machine.upgrade(|_| ()).unwrap_err().to_string();
        assert!(
            failed.contains("run CONFIG SET save \"900 1\")"),
            "{failed}"
        );
        assert!(
            failed.contains("writes resume when the 100000ms pause window expires"),
            "{failed}"
        );
    }

    #[test]
    fn the_password_is_the_first_line_of_its_file() {
        let machine = Machine::new("auth", "");
        let file = machine.dir.join("password");
        for (text, password) in [
            ("s3cr3t\n", Some("s3cr3t")),
            (" with spaces \r\n", Some(" with spaces ")),
            ("\n", None),
        ] {
            std::fs::write(&file, text).unwrap();
            assert_eq!(read_auth_file(Some(&file)).unwrap().as_deref(), password);
        }
        assert_eq!(read_auth_file(None).unwrap(), None);
        let missing = read_auth_file(Some(&machine.dir.join("nope")));
        assert!(matches!(missing, Err(UpgradeError::AuthFile { .. })));
    }
}
