// SPDX-License-Identifier: MIT OR Apache-2.0
//! How the old process of a live upgrade starts the new one, and when it does not even try.

use std::ffi::{OsStr, OsString};
use std::fs::Permissions;
use std::io;
use std::net::TcpListener;
use std::os::fd::{AsRawFd as _, OwnedFd};
use std::os::unix::ffi::OsStrExt as _;
use std::os::unix::fs::{FileTypeExt as _, PermissionsExt as _};
use std::os::unix::net::{UnixDatagram, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::Duration;

use ironcache_runtime::folder_lock::FolderLock;
use ironcache_runtime::ignored_signal::while_ignoring;
use ironcache_runtime::tokio_rt::HANDOFF_LISTEN_FD_ENV;
use ironcache_server::dispatch::ServerContext;
use tokio::io::AsyncReadExt as _;
use tokio::net::UnixListener;
use tokio::signal::unix::SignalKind;
use tokio::time::timeout;

use super::wire::introduced;

/// The new process says which shard a connection is for as soon as it has opened it.
const INTRODUCTION: Duration = Duration::from_secs(1);

/// What this process was started with. A live upgrade starts the same again, and what it gets is the program that is
/// there by then.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Program {
    pub(super) path: PathBuf,
    pub(super) args: Vec<OsString>,
}

impl Program {
    /// This is only right at the start of the process: when another program has taken the place of this one, the
    /// system does not know any more where it was.
    ///
    /// `None`: the file of the program cannot be found.
    #[must_use]
    pub fn of_this_process() -> Option<Self> {
        let mut args = std::env::args_os();
        let name = args.next();
        let path = name
            .and_then(|name| find(&name, std::env::var_os("PATH").as_deref()))
            .or_else(|| std::env::current_exe().ok())?;
        Some(Program {
            path,
            args: args.collect(),
        })
    }
}

/// The file that a shell starts for `name`. It may be a link, and that is why the name is better than what the system
/// knows about this process: the link may lead to another version later.
fn find(name: &OsStr, path: Option<&OsStr>) -> Option<PathBuf> {
    let is_program = |file: &PathBuf| {
        file.metadata()
            .is_ok_and(|file| file.is_file() && file.permissions().mode() & 0o111 != 0)
    };
    let file = if name.as_bytes().contains(&b'/') {
        Some(PathBuf::from(name)).filter(is_program)
    } else {
        std::env::split_paths(path?)
            .map(|dir| dir.join(name))
            .find(is_program)
    };
    std::path::absolute(file?).ok()
}

/// Where the socket belongs and what to start, if a live upgrade is possible.
///
/// # Errors
///
/// Why it is not.
pub(super) fn check<'a>(
    ctx: &'a ServerContext,
    program: Option<&'a Program>,
) -> Result<(&'a Path, &'a Program), String> {
    let socket = ctx.boot.handoff_socket.as_deref();
    let socket = socket.ok_or("handoff_socket is not set")?;
    if let Some(why) = super::obstacle(&ctx.boot) {
        return Err(why.to_owned());
    }
    let program = program.ok_or("the file of this program cannot be found")?;
    if let Some(why) = Surroundings::look().obstacle() {
        return Err(why);
    }
    let memory = &ctx.process_memory;
    let used = memory.used_memory().max(memory.counted());
    let resident = memory.used_memory_rss().max(used);
    let free = available_memory();
    let limit = ironcache_config::cgroup_memory_limit_bytes();
    match memory_obstacle(used, resident, free, limit) {
        Some(why) => Err(why),
        None => Ok((socket, program)),
    }
}

/// Who watches over this process.
#[derive(Debug, Default)]
struct Surroundings {
    pid: u32,
    /// The process that has started this one, or took its place.
    parent: u32,
    /// The name of that, if this process may know it.
    parent_name: Option<String>,
    /// The first process of the systemd unit that this one belongs to (`SYSTEMD_EXEC_PID`, since version 248).
    first_of_unit: Option<u32>,
    /// Whether this process was started in a systemd unit, by whomever.
    in_unit: bool,
    /// Whether systemd listens to what this process says about the unit.
    can_tell: bool,
}

impl Surroundings {
    fn look() -> Self {
        let parent = std::os::unix::process::parent_id();
        let name = std::fs::read_to_string(format!("/proc/{parent}/comm")).ok();
        let first_of_unit = std::env::var("SYSTEMD_EXEC_PID").ok();
        Surroundings {
            pid: std::process::id(),
            parent,
            parent_name: name.map(|name| name.trim_end().to_owned()),
            first_of_unit: first_of_unit.and_then(|pid| pid.parse().ok()),
            in_unit: std::env::var_os("INVOCATION_ID").is_some(),
            can_tell: systemds_socket().is_some(),
        }
    }

    /// Why the new process could not go on after the end of this one, or not alone.
    fn obstacle(&self) -> Option<String> {
        // The first process of a container that sees those of another one has a parent that it cannot see.
        if self.pid == 1 || self.parent == 0 {
            return Some(
                "this is the main process of a container, which ends together with it".into(),
            );
        }
        let name = self.parent_name.as_deref().unwrap_or_default();
        if ends_or_starts_again(self.parent, name) {
            return Some(format!(
                "when this process ends, the one that has started it ({name}) ends too, or starts another one"
            ));
        }
        let is_main = match self.first_of_unit {
            Some(first) => first == self.pid,
            None => self.in_unit && self.parent == 1,
        };
        (is_main && !self.can_tell).then(|| {
            "systemd would end the new process together with this one; the unit needs NotifyAccess=main"
                .into()
        })
    }
}

/// Whether the process `pid` is one that waits for the end of what it has started.
fn ends_or_starts_again(pid: u32, name: &str) -> bool {
    const FIRST_OF_A_CONTAINER: [&str; 8] = [
        "tini",
        "docker-init",
        "dumb-init",
        "catatonit",
        "sh",
        "bash",
        "dash",
        "ash",
    ];
    const ANYWHERE: [&str; 4] = ["supervisord", "runsv", "supervise", "s6-supervise"];
    (pid == 1 && FIRST_OF_A_CONTAINER.contains(&name)) || ANYWHERE.contains(&name)
}

/// How many bytes programs can still get on this machine, if Linux says that (`/proc/meminfo`).
fn available_memory() -> Option<u64> {
    let says = std::fs::read_to_string("/proc/meminfo").ok()?;
    let mut lines = says.lines();
    // "MemAvailable:   12345678 kB"
    let available = lines.find_map(|line| line.strip_prefix("MemAvailable:"))?;
    let kilobytes: u64 = available.split_whitespace().next()?.parse().ok()?;
    kilobytes.checked_mul(1024)
}

/// Whether there is not enough memory for the data in two processes. This one has `used` bytes, and with everything
/// that it does not need at the moment it is `resident`. The machine has `free` bytes left, and all processes of the
/// container together can have `limit`. What nobody knows is no obstacle.
fn memory_obstacle(
    used: u64,
    resident: u64,
    free: Option<u64>,
    limit: Option<u64>,
) -> Option<String> {
    // The new process has buffers, and memory gets lost in between. This one has a list of what changes, and copies
    // the few tables that change while they are on their way.
    let needed = used + used / 4 + (64 << 20);
    let below_limit = limit.map(|limit| limit.saturating_sub(resident));
    let room = free.into_iter().chain(below_limit).min()?;
    (needed > room).then(|| {
        format!(
            "not enough memory: the new process needs about {} MB, and there are {} MB",
            needed >> 20,
            room >> 20
        )
    })
}

/// The socket that the new process connects to. Its file goes away with this.
#[derive(Debug)]
pub(super) struct Door {
    listener: UnixListener,
    path: PathBuf,
}

impl Door {
    /// Open it at `path`. This has to be called in a tokio runtime.
    pub(super) fn open(path: &Path) -> Result<Self, String> {
        let problem = |e: io::Error| format!("cannot open the socket {}: {e}", path.display());
        // A process that has crashed may have left one there.
        if path
            .symlink_metadata()
            .is_ok_and(|file| file.file_type().is_socket())
        {
            std::fs::remove_file(path).map_err(problem)?;
        }
        let door = Door {
            listener: UnixListener::bind(path).map_err(problem)?,
            path: path.to_owned(),
        };
        std::fs::set_permissions(path, Permissions::from_mode(0o600)).map_err(problem)?;
        Ok(door)
    }

    /// Wait for the connections of all `shards` shards of the new process `pid`. They get everything, so nobody else
    /// may have one.
    pub(super) async fn connections(
        &self,
        pid: u32,
        shards: usize,
    ) -> Result<Vec<UnixStream>, String> {
        let problem = |e: io::Error| format!("cannot connect to the new process: {e}");
        let mut connections: Vec<Option<UnixStream>> = Vec::new();
        connections.resize_with(shards, || None);
        while connections.iter().any(Option::is_none) {
            let (mut stream, _) = self.listener.accept().await.map_err(problem)?;
            let peer = stream.peer_cred().ok().and_then(|peer| peer.pid());
            if peer.is_some_and(|peer| u32::try_from(peer) != Ok(pid)) {
                tracing::warn!(peer, "ironcache: live upgrade: refused another process");
                continue;
            }
            let mut introduction = [0; 8];
            let read = timeout(INTRODUCTION, stream.read_exact(&mut introduction)).await;
            let shard = match read {
                Ok(Ok(_)) => introduced(introduction),
                _ => None,
            };
            let place = shard.and_then(|shard| connections.get_mut(shard as usize));
            let Some(place) = place.filter(|place| place.is_none()) else {
                return Err("the new process does not say what this one expects".into());
            };
            let stream = stream.into_std().map_err(problem)?;
            stream.set_nonblocking(false).map_err(problem)?;
            *place = Some(stream);
        }
        Ok(connections.into_iter().flatten().collect())
    }
}

impl Drop for Door {
    fn drop(&mut self) {
        // If it is still there it does no harm.
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Start `program`, which is to take over from this process. It finds this one at `socket`, and `listener` is its
/// standard input. It reads the configuration again, but the number of shards stays what it is. The `data_dir` belongs
/// to both of them as long as both are there.
pub(super) fn launch(
    program: &Program,
    socket: &Path,
    shards: usize,
    listener: TcpListener,
    data_dir: Option<&FolderLock>,
) -> Result<Child, String> {
    let mut command = Command::new(&program.path);
    command
        .args(&program.args)
        .env("IRONCACHE_HANDOFF_ROLE", "receiver")
        .env("IRONCACHE_HANDOFF_SOCKET", socket)
        .env(HANDOFF_LISTEN_FD_ENV, "0")
        .env("IRONCACHE_SHARDS", shards.to_string())
        .stdin(OwnedFd::from(listener));
    let lent = data_dir.map(FolderLock::lend).transpose();
    let lent = lent.map_err(|e| format!("cannot hand over the data_dir: {e}"))?;
    if let Some(lock) = &lent {
        command.env(DATA_DIR_LOCK_ENV, lock.as_raw_fd().to_string());
    }
    // `systemctl kill` sends the signal to all processes of a service, and the new one is one of them by then. It would
    // be ended by it before it can handle it.
    let trigger = SignalKind::user_defined1().as_raw_value();
    let new = while_ignoring(trigger, || command.spawn()).and_then(|new| new);
    new.map_err(|e| format!("cannot start {}: {e}", program.path.display()))
}

/// The number under which the old process has lent the lock of its `data_dir` to the new one.
const DATA_DIR_LOCK_ENV: &str = "IRONCACHE_HANDOFF_DATA_DIR_LOCK";

/// The lock of the `data_dir` of the old process, which has started this one.
pub(crate) fn lent_data_dir() -> Option<FolderLock> {
    let number = std::env::var(DATA_DIR_LOCK_ENV).ok()?;
    FolderLock::lent(number.parse().ok()?)
}

/// Where systemd wants to hear something about this service, if there is one and it does.
fn systemds_socket() -> Option<OsString> {
    std::env::var_os("NOTIFY_SOCKET").filter(|socket| !socket.is_empty())
}

/// Tell systemd something about this service (see sd_notify(3)). If it does not want to know, this does nothing.
pub(super) fn tell_systemd(message: &str) -> Result<(), String> {
    let Some(socket) = systemds_socket() else {
        return Ok(());
    };
    send_datagram(&socket, message.as_bytes())
        .map_err(|e| format!("cannot tell systemd about the new process: {e}"))
}

fn send_datagram(socket: &OsStr, message: &[u8]) -> io::Result<()> {
    let from = UnixDatagram::unbound()?;
    from.set_write_timeout(Some(Duration::from_secs(1)))?;
    #[cfg(target_os = "linux")]
    if let Some(name) = socket.as_bytes().strip_prefix(b"@") {
        use std::os::linux::net::SocketAddrExt as _;
        let address = std::os::unix::net::SocketAddr::from_abstract_name(name)?;
        return from.send_to_addr(message, &address).map(drop);
    }
    from.send_to(message, socket).map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live_upgrade::is_prepared;
    use crate::live_upgrade::wire::introduction;
    use crate::test_support::context_of;
    use ironcache_config::{ClusterMode, Config};
    use std::io::{Read as _, Write as _};

    /// A new folder for one test. Its path is short enough for a unix socket.
    fn folder(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ic-start-{name}-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn it_finds_the_program_that_a_shell_would_start() {
        let dir = folder("find");
        let (one, two) = (dir.join("one"), dir.join("two"));
        std::fs::create_dir_all(one.join("folder")).unwrap();
        std::fs::create_dir_all(&two).unwrap();
        let file = |path: PathBuf, mode| {
            std::fs::write(&path, "").unwrap();
            std::fs::set_permissions(&path, Permissions::from_mode(mode)).unwrap();
            path
        };
        let no_program = file(one.join("server"), 0o644);
        let program = file(two.join("server"), 0o755);

        let path = std::env::join_paths([&one, &two]).unwrap();
        let in_path = |name: &str| find(OsStr::new(name), Some(&path));
        assert_eq!(in_path("server").as_ref(), Some(&program));
        assert_eq!(in_path("folder"), None);
        assert_eq!(in_path("missing"), None);
        assert_eq!(find(OsStr::new("server"), None), None);

        // With a slash in it, it is a path.
        assert_eq!(find(program.as_os_str(), None).as_ref(), Some(&program));
        assert_eq!(find(no_program.as_os_str(), Some(&path)), None);
        assert_eq!(find(one.as_os_str(), Some(&path)), None);
        let depth = std::env::current_dir().unwrap().components().count() - 1;
        let from_root = program.strip_prefix("/").unwrap();
        let relative = PathBuf::from("../".repeat(depth)).join(from_root);
        let found = find(relative.as_os_str(), None).unwrap();
        assert!(found.is_absolute(), "it may be used somewhere else");
        let real = |path: &Path| path.canonicalize().unwrap();
        assert_eq!(real(&found), real(&program));

        // It is still the same link when that leads to another version.
        let link = dir.join("link");
        std::os::unix::fs::symlink(&program, &link).unwrap();
        assert_eq!(find(link.as_os_str(), None), Some(link));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn it_starts_what_this_process_was_started_with() {
        let program = Program::of_this_process().unwrap();
        assert!(program.path.is_absolute());
        let args: Vec<OsString> = std::env::args_os().skip(1).collect();
        assert_eq!(program.args, args);
    }

    #[test]
    fn it_is_not_possible_with_every_configuration() {
        let program = Program {
            path: "/bin/ironcache".into(),
            args: Vec::new(),
        };
        let why = |boot: Config, program: Option<&Program>| {
            let ctx = context_of(boot);
            check(&ctx, program).unwrap_err()
        };
        let with_socket = || Config {
            handoff_socket: Some("/run/ironcache/handoff.sock".into()),
            ..Config::default()
        };
        assert!(why(Config::default(), Some(&program)).contains("handoff_socket is not set"));
        assert!(why(with_socket(), None).contains("cannot be found"));
        // `ironcache upgrade` hears whether it is worth trying.
        assert!(!is_prepared(&Config::default()));
        assert!(is_prepared(&with_socket()));
        for (cluster_mode, name) in [
            (ClusterMode::ShardOwners, "shard-owners"),
            (ClusterMode::Raft, "raft"),
        ] {
            let config = Config {
                cluster_enabled: true,
                cluster_mode,
                ..with_socket()
            };
            assert!(!is_prepared(&config));
            let why = why(config, Some(&program));
            assert!(why.contains(name), "{why}");
        }
    }

    #[test]
    fn it_is_not_possible_where_the_new_process_would_be_ended() {
        let alone = || Surroundings {
            pid: 500,
            parent: 400,
            ..Surroundings::default()
        };
        let child_of = |parent, name: &str| Surroundings {
            parent,
            parent_name: Some(name.to_owned()),
            ..alone()
        };
        let main_of_unit = || Surroundings {
            first_of_unit: Some(500),
            in_unit: true,
            ..child_of(1, "systemd")
        };
        for fine in [
            alone(),
            child_of(400, "bash"),
            child_of(1, "systemd"),
            // Something in a unit that has started this one.
            Surroundings {
                first_of_unit: Some(400),
                in_unit: true,
                ..child_of(400, "runner")
            },
            // The same after a live upgrade, when that has ended.
            Surroundings {
                first_of_unit: Some(400),
                in_unit: true,
                ..child_of(1, "systemd")
            },
            Surroundings {
                can_tell: true,
                ..main_of_unit()
            },
        ] {
            assert_eq!(fine.obstacle(), None, "{fine:?}");
        }
        let in_container = Surroundings {
            pid: 1,
            parent: 0,
            ..alone()
        };
        let beside_container = Surroundings {
            parent: 0,
            ..alone()
        };
        let old_systemd = Surroundings {
            first_of_unit: None,
            ..main_of_unit()
        };
        for (surroundings, why) in [
            (in_container, "main process of a container"),
            (beside_container, "main process of a container"),
            (child_of(1, "tini"), "(tini)"),
            (child_of(1, "sh"), "(sh)"),
            (child_of(400, "supervisord"), "(supervisord)"),
            (main_of_unit(), "NotifyAccess=main"),
            (old_systemd, "NotifyAccess=main"),
        ] {
            let found = surroundings.obstacle().unwrap_or_default();
            assert!(found.contains(why), "{surroundings:?}: {found}");
        }
    }

    #[test]
    fn there_has_to_be_room_for_the_data_twice() {
        // With 100 MB of data it needs 100 + 25 + 64 MB. This process has 150 MB.
        let is_possible = |free: Option<u64>, limit: Option<u64>| {
            let bytes = |mb| mb << 20;
            let (free, limit) = (free.map(bytes), limit.map(bytes));
            memory_obstacle(bytes(100), bytes(150), free, limit).is_none()
        };
        assert!(is_possible(None, None), "nobody knows");
        assert!(is_possible(Some(189), None));
        assert!(!is_possible(Some(188), None));
        assert!(is_possible(None, Some(150 + 189)));
        assert!(!is_possible(None, Some(150 + 188)));
        assert!(!is_possible(None, Some(100)));
        assert!(is_possible(Some(1_000), Some(1_000)));
        assert!(!is_possible(Some(1_000), Some(200)));
        assert!(!is_possible(Some(100), Some(1_000)));
        assert_eq!(available_memory().is_some(), cfg!(target_os = "linux"));
        let why = memory_obstacle(100 << 20, 0, Some(70 << 20), None).unwrap();
        assert!(why.contains("about 189 MB, and there are 70 MB"), "{why}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_socket_is_there_only_for_a_live_upgrade() {
        let dir = folder("door");
        let path = dir.join("socket");
        // A process that has crashed has left one there.
        drop(std::os::unix::net::UnixListener::bind(&path).unwrap());
        assert!(path.exists());
        let door = Door::open(&path).unwrap();
        let mode = path.metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "it is nobody else's business");
        drop(door);
        assert!(!path.exists());

        // Something else that is there does not get lost.
        std::fs::write(&path, "important").unwrap();
        let error = Door::open(&path).unwrap_err();
        assert!(error.contains("cannot open the socket"), "{error}");
        assert_eq!(std::fs::read(&path).unwrap(), b"important");
        assert!(Door::open(&dir.join("missing/socket")).is_err());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Connect to `path` like a shard of the new process, which says this first.
    fn knock(path: &Path, first: [u8; 8]) -> UnixStream {
        let mut stream = UnixStream::connect(path).unwrap();
        stream.write_all(&first).unwrap();
        stream
    }

    #[tokio::test(flavor = "current_thread")]
    async fn every_shard_gets_its_own_connection() {
        let dir = folder("shards");
        let path = dir.join("socket");
        let door = Door::open(&path).unwrap();
        // They can come in any order.
        let mut theirs = [2, 0, 1].map(|shard| (shard, knock(&path, introduction(shard))));
        let ours = door.connections(std::process::id(), 3).await.unwrap();
        assert_eq!(ours.len(), 3);
        for (shard, stream) in &mut theirs {
            stream.write_all(&shard.to_le_bytes()).unwrap();
        }
        for (shard, mut stream) in ours.into_iter().enumerate() {
            let mut bytes = [0; 4];
            stream.read_exact(&mut bytes).unwrap();
            assert_eq!(u32::from_le_bytes(bytes) as usize, shard);
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn what_does_not_behave_like_the_new_process_gets_nothing() {
        let dir = folder("others");
        let path = dir.join("socket");
        let me = std::process::id();
        for wrong in [introduction(1), introduction(2), *b"GET / HT"] {
            let door = Door::open(&path).unwrap();
            let _first = knock(&path, introduction(1));
            let _second = knock(&path, wrong);
            let error = door.connections(me, 2).await.unwrap_err();
            assert!(error.contains("does not say"), "{error}");
        }

        // It does not say anything.
        let door = Door::open(&path).unwrap();
        let _silent = UnixStream::connect(&path).unwrap();
        assert!(door.connections(me, 1).await.is_err());

        // Another process has no chance, and does no harm.
        let mut stranger = knock(&path, introduction(0));
        let waiting = door.connections(me + 1, 1);
        let is_waiting = timeout(Duration::from_millis(100), waiting).await.is_err();
        assert!(is_waiting, "it still waits for the right one");
        assert!(matches!(stranger.read(&mut [0]), Ok(0) | Err(_)));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn the_new_process_gets_told_what_it_is() {
        let dir = folder("launch");
        let out = dir.join("out");
        let script = r#"echo "$1, $IRONCACHE_HANDOFF_ROLE, $IRONCACHE_HANDOFF_SOCKET, \
$IRONCACHE_HANDOFF_LISTEN_FD, $IRONCACHE_SHARDS, ${IRONCACHE_HANDOFF_DATA_DIR_LOCK:-no lock}" > "$0""#;
        let args = ["-c", script, out.to_str().unwrap(), "an argument"];
        let program = Program {
            path: "/bin/sh".into(),
            args: args.map(OsString::from).to_vec(),
        };
        let port = || TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = Path::new("/run/the socket");
        let mut new = launch(&program, socket, 3, port(), None).unwrap();
        assert!(new.wait().unwrap().success());
        let said = std::fs::read_to_string(&out).unwrap();
        let expected = "an argument, receiver, /run/the socket, 0, 3, no lock\n";
        assert_eq!(said, expected);

        let missing = Program {
            path: dir.join("missing"),
            args: Vec::new(),
        };
        let error = launch(&missing, socket, 3, port(), None).unwrap_err();
        assert!(error.contains("cannot start"), "{error}");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn systemd_gets_the_message() {
        let dir = folder("notify");
        let path = dir.join("socket");
        let systemd = UnixDatagram::bind(&path).unwrap();
        send_datagram(path.as_os_str(), b"MAINPID=7").unwrap();
        let mut bytes = [0; 100];
        let count = systemd.recv(&mut bytes).unwrap();
        assert_eq!(&bytes[..count], b"MAINPID=7");
        drop(systemd);
        assert!(send_datagram(path.as_os_str(), b"MAINPID=7").is_err());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// Such a socket has a name, but no file. In the variable it begins with an `@`.
    #[cfg(target_os = "linux")]
    #[test]
    fn systemd_can_have_an_abstract_socket() {
        use std::os::linux::net::SocketAddrExt as _;
        let name = format!("ic-start-{}", std::process::id());
        let address = std::os::unix::net::SocketAddr::from_abstract_name(&name).unwrap();
        let systemd = UnixDatagram::bind_addr(&address).unwrap();
        send_datagram(OsStr::new(&format!("@{name}")), b"STATUS=").unwrap();
        let mut bytes = [0; 100];
        let count = systemd.recv(&mut bytes).unwrap();
        assert_eq!(&bytes[..count], b"STATUS=");
    }
}
