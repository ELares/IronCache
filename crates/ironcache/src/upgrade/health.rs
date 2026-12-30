// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which server runs, and whether it is well: what `ironcache upgrade` looks at before it touches the server, and after
//! the restart (docs/design/UPGRADE.md, "Post-swap stabilization probe").
//!
//! After the restart there has to be a server that
//!
//! 1. is **another process** than before. If `--unit` is not the unit of this server, `systemctl restart` works, and
//!    the old server goes on.
//! 2. is **the new version**. If the unit runs another file than `--target`, the old version starts again.
//! 3. is **ready**: `/readyz` says 200. Before it has loaded its data, it says 503 ([`READYZ`]).
//! 4. **stays** like that for [`STABILIZATION_WINDOW`]. If it crashes and is started again, that is another process.
//!
//! All of this has to happen in time, or the old version comes back. The time in which the server loads its data does not
//! count ([`HealthTarget::may_load`]): it depends on the data, and the old version would need it as well.
//!
//! A server is also ready if it has found nothing to load. So it says which data it has ([`Data`]).

use std::io;
use std::time::Duration;

use ironcache_config::{MAXMEMORY_AUTO_FRACTION, derive_maxmemory_from_cgroup};
use ironcache_env::{Clock as _, Monotonic, SystemEnv};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use crate::client::{AskError, Connection, Server, within};
use crate::metrics_http::{LOADING, PROCESS_ID};

/// How long to wait between two looks at the server.
const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// How long one question may take, with the connection, so that one that hangs does not use up all the time.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(3);

/// How long the new server has to be well before it counts as good.
pub const STABILIZATION_WINDOW: Duration = Duration::from_secs(5);

/// Whether the server is ready, except that a replica may still be copying its primary: how long that takes says nothing
/// about the new version. A server that does not know this difference ignores what comes after the question mark.
const READYZ: &str = "/readyz?exclude=copy";

/// What `INFO` says about the version of a build that has none. Up to one of July 2026 all of them said that, also 0.1.0.
const NO_VERSION: &str = "0.0.0";

/// A server that runs, by what it says in `INFO`.
#[derive(Debug, Clone)]
pub struct Running {
    /// Another process has another one, except in a container.
    process_id: u32,
    /// This one is different there. (0.1.0 has the same at every start.)
    run_id: String,
    /// `None` if it does not say one, see [`NO_VERSION`].
    version: Option<String>,
    /// See [`Self::is_prepared_for_live_upgrades`].
    is_prepared: bool,
    data: Data,
}

/// What a server says about its data in `INFO`. What it does not say is 0.
#[derive(Debug, Clone, Default)]
pub struct Data {
    /// How many keys there are, in all databases.
    pub keys: u64,
    /// When it has saved last, in seconds since 1970, or 0 if it never has. Of a server that has just been started, this is
    /// when the snapshot was saved that it has loaded.
    last_save: i64,
    /// Whether it could not load a part of that snapshot.
    is_incomplete: bool,
    /// How much memory it takes, in bytes.
    used_memory: u64,
    /// How much it may take. 0 is no limit.
    maxmemory: u64,
}

impl Data {
    /// How much memory it takes, and how much it may take, in bytes, if that is clearly less. Releases up to 0.1.0 only
    /// counted the keys and values, and none of what it takes to store them.
    #[must_use]
    pub fn takes_too_much(&self) -> Option<(u64, u64)> {
        let (used, limit) = (self.used_memory, self.maxmemory);
        // A server that counts everything can also be a little above its limit for a moment.
        let is_clear = limit > 0 && used > limit.saturating_add(limit / 20);
        is_clear.then_some((used, limit))
    }

    /// How much memory it takes, and what the new version will keep to, in bytes, if that is less. That one goes by what its
    /// unit can have (`unit_limit`) if there is no `maxmemory`, and releases up to 0.1.0 do not.
    #[must_use]
    pub fn takes_too_much_for(&self, unit_limit: Option<u64>) -> Option<(u64, u64)> {
        let (used, own) = (self.used_memory, self.maxmemory);
        let limit = derive_maxmemory_from_cgroup(own, unit_limit, MAXMEMORY_AUTO_FRACTION);
        (own == 0 && limit > 0 && used > limit).then_some((used, limit))
    }
}

impl Running {
    /// From the reply to `INFO`. `None` if that is not the reply of an IronCache server.
    #[must_use]
    pub fn new(info: &str) -> Option<Self> {
        let field = |name: &str| {
            let mut lines = info.lines();
            lines.find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
        };
        let number = |name: &str| field(name).and_then(|number| number.parse().ok());
        // `db0:keys=1000,expires=0,avg_ttl=0`
        let keys = info.lines().filter_map(|line| {
            let (_, keys) = line.strip_prefix("db")?.split_once(":keys=")?;
            keys.split(',').next()?.parse::<u64>().ok()
        });
        let version = field("ironcache_version")?;
        Some(Self {
            process_id: field("process_id")?.parse().ok()?,
            run_id: field("run_id")?.to_owned(),
            version: (version != NO_VERSION).then(|| version.to_owned()),
            is_prepared: field("live_upgrade_enabled") == Some("1"),
            data: Data {
                keys: keys.fold(0, u64::saturating_add),
                last_save: field("rdb_last_save_time")
                    .and_then(|time| time.parse().ok())
                    .unwrap_or(0),
                is_incomplete: field("snapshot_load_status") == Some("incomplete"),
                used_memory: number("used_memory").unwrap_or(0),
                maxmemory: number("maxmemory").unwrap_or(0),
            },
        })
    }

    /// What it has said about its data.
    #[must_use]
    pub fn data(&self) -> &Data {
        &self.data
    }

    /// Whether a new version could take its place without a restart ([`crate::live_upgrade`]).
    #[must_use]
    pub fn is_prepared_for_live_upgrades(&self) -> bool {
        self.is_prepared
    }

    /// The number of its process.
    #[must_use]
    pub fn process_id(&self) -> u32 {
        self.process_id
    }

    /// Its version, if it says one.
    #[must_use]
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Whether this may be the program that says `version` when it is started with `--version`.
    #[must_use]
    pub fn may_be(&self, version: &str) -> bool {
        match self.version() {
            Some(own) => own == version,
            // The other builds that do not say it have no signature, so that nobody can install them.
            None => version == "0.1.0" || version == NO_VERSION,
        }
    }

    /// Whether it has been running since `other` was seen.
    #[must_use]
    pub fn is_same_process(&self, other: &Self) -> bool {
        self.process_id == other.process_id && self.run_id == other.run_id
    }
}

/// What has to run after the restart.
#[derive(Debug, Clone)]
pub struct HealthTarget {
    /// `host:port` of the metrics endpoint, which answers for `/readyz`.
    pub readyz_addr: String,
    /// Where the server serves its clients.
    pub server: Server,
    /// The server that ran before the restart, if there was one.
    pub before: Option<Running>,
    /// The version that has to run, or `None` if any will do.
    pub version: Option<String>,
    /// So much of the time in which it loads its data does not count. (One that hangs has to come to an end, too.)
    pub may_load: Duration,
    /// When the data was saved that it has to load, in seconds since 1970, if there is any.
    pub last_save: Option<i64>,
}

impl HealthTarget {
    /// The server is well. What is wrong with the data that it has loaded, if that is not what it should be?
    #[must_use]
    pub fn is_missing(&self, runs: &Running) -> Option<String> {
        let data = runs.data();
        // It may have saved again by now.
        let older = self.last_save?.saturating_sub(data.last_save);
        if data.is_incomplete {
            Some("it could not load all of its snapshot, and its log says why".to_owned())
        } else if older > 0 && data.last_save == 0 {
            Some("it has found no snapshot in its data_dir".to_owned())
        } else {
            let text =
                || format!("the snapshot in its data_dir is {older} s older than the last one");
            (older > 0).then(text)
        }
    }
}

/// Why a look has found no server that is ready.
#[derive(Debug)]
enum NotReady {
    /// Nobody is there. It has not begun yet, or it has ended.
    Gone(String),
    /// It is loading its data.
    Loading(String),
    /// Anything else.
    Other(String),
}

impl NotReady {
    fn why(self) -> String {
        match self {
            Self::Gone(why) | Self::Loading(why) | Self::Other(why) => why,
        }
    }
}

impl From<String> for NotReady {
    fn from(why: String) -> Self {
        Self::Other(why)
    }
}

/// Why a server is not the one that should run, or not well.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ProbeError(pub String);

/// The looks at the server. (The tests of the upgrade have a made-up one.)
pub trait HealthProbe {
    /// Whether a server answers for `/readyz` at this address, ready or not, and which process that is, if it says so. If
    /// there is none, or something else (the port for the clients), the new version could never pass, however good it is.
    ///
    /// # Errors
    /// If there is no `/readyz`.
    fn preflight(&self, readyz_addr: &str) -> Result<Option<u32>, ProbeError>;

    /// Which server runs now.
    ///
    /// # Errors
    /// If there is none, or if it does not let us in.
    fn who_runs(&self, server: &Server) -> Result<Running, AskError>;

    /// Wait until the server that should run is well, which may take as long as `budget`, not counting the time in which it
    /// loads its data, and see whether it stays like that. Returns what it said when it was well for the first time: it has
    /// hardly had the time to save anything since it was started.
    ///
    /// # Errors
    /// If it does not get there.
    fn gate(&self, target: &HealthTarget, budget: Duration) -> Result<Running, ProbeError>;
}

/// Asks the real server.
pub struct LoopbackProbe;

impl HealthProbe for LoopbackProbe {
    fn preflight(&self, readyz_addr: &str) -> Result<Option<u32>, ProbeError> {
        run(async {
            let answer = attempt("/readyz", ask_readyz(readyz_addr)).await;
            answer.map_or_else(|e| Err(ProbeError(e.why())), |readyz| Ok(readyz.process_id))
        })
    }

    fn who_runs(&self, server: &Server) -> Result<Running, AskError> {
        within(ATTEMPT_TIMEOUT, ask_who_runs(server))
    }

    fn gate(&self, target: &HealthTarget, budget: Duration) -> Result<Running, ProbeError> {
        run(async {
            let env = SystemEnv::new();
            let mut watch = Watch {
                target,
                budget,
                start: env.now(),
                loading: Duration::ZERO,
                seen_loading: None,
                well: None,
            };
            loop {
                let looked = look(target).await;
                if let Some(end) = watch.note(looked, env.now()) {
                    return end.map_err(ProbeError);
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        })
    }
}

/// Do this in a runtime of its own: a command has no other one.
fn run<T>(work: impl Future<Output = Result<T, ProbeError>>) -> Result<T, ProbeError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| ProbeError(format!("no runtime: {e}")))?;
    let result = runtime.block_on(work);
    // This does not wait for a look-up of a name that hangs.
    runtime.shutdown_background();
    result
}

/// What [`HealthProbe::gate`] has seen so far.
struct Watch<'a> {
    target: &'a HealthTarget,
    budget: Duration,
    start: Monotonic,
    /// For how long it has been loading its data.
    loading: Duration,
    /// When the last look was, if it was loading then.
    seen_loading: Option<Monotonic>,
    /// The server that is well, as it was when that began, and since when.
    well: Option<(Running, Monotonic)>,
}

impl Watch<'_> {
    /// `looked` is the server, if it is ready, or why it is not. Returns how this ends, as soon as that is clear.
    fn note(
        &mut self,
        looked: Result<Running, NotReady>,
        now: Monotonic,
    ) -> Option<Result<Running, String>> {
        let waited = now.saturating_duration_since(self.start);
        let looked = self.note_loading(looked, now);
        let counts = waited.saturating_sub(self.loading.min(self.target.may_load));
        let HealthTarget {
            before, version, ..
        } = self.target;
        // Waiting changes nothing about the first two. (They have some time all the same, to be sure.)
        let (why, limit) = match looked {
            Ok(server) if before.as_ref().is_some_and(|it| it.is_same_process(&server)) => (
                "the server was not restarted: the same process still answers. --unit has to be the \
                 unit of the server at --resp-addr"
                    .to_owned(),
                STABILIZATION_WINDOW,
            ),
            Ok(server) if version.as_ref().is_some_and(|it| !server.may_be(it)) => (
                format!(
                    "the server says that its version is {}. --target has to be the file that the \
                     unit runs",
                    server.version().unwrap_or(NO_VERSION)
                ),
                STABILIZATION_WINDOW,
            ),
            Ok(server) => {
                // Whoever is well in time gets the rest of the time that it needs, but only once.
                let (first, since) = match self.well.take() {
                    Some((first, since)) if first.is_same_process(&server) => (first, since),
                    Some(_) if counts >= self.budget => {
                        return Some(Err("the server does not stay up".to_owned()));
                    }
                    _ => (server, now),
                };
                if now.saturating_duration_since(since) >= STABILIZATION_WINDOW {
                    return Some(Ok(first));
                }
                self.well = Some((first, since));
                return None;
            }
            Err(why) => (why, self.budget),
        };
        self.well = None;
        let is_over = counts >= limit;
        is_over.then(|| Err(format!("after {} s: {why}", waited.as_secs())))
    }

    /// Whether the server is `loading` its data, and for how long it has been doing that.
    fn note_loading(
        &mut self,
        looked: Result<Running, NotReady>,
        now: Monotonic,
    ) -> Result<Running, String> {
        let before = self.seen_loading.take();
        match looked {
            Err(NotReady::Loading(why)) => {
                if let Some(before) = before {
                    self.loading += now.saturating_duration_since(before);
                } else {
                    tracing::info!(
                        up_to_secs = self.target.may_load.as_secs(),
                        "upgrade: the server is loading its data; this time does not count"
                    );
                }
                self.seen_loading = Some(now);
                Err(why)
            }
            // It was no use. A version that crashes each time must not go on like that for ever.
            Err(NotReady::Gone(why)) => {
                self.loading = Duration::ZERO;
                Err(before.map_or(why, |_| {
                    "the server has ended while it was loading its data".to_owned()
                }))
            }
            Err(NotReady::Other(why)) => Err(why),
            Ok(server) => Ok(server),
        }
    }
}

/// One look: the server that runs, if it is ready, or why it is not.
async fn look(target: &HealthTarget) -> Result<Running, NotReady> {
    let readyz = attempt("/readyz", ask_readyz(&target.readyz_addr)).await?;
    let Readyz { code, body, .. } = readyz;
    if code != 200 {
        let why = format!("/readyz says {code}: {body}");
        return Err(if body.contains(LOADING) {
            NotReady::Loading(why)
        } else {
            NotReady::Other(why)
        });
    }
    let server = &target.server;
    let who = async {
        let server = ask_who_runs(server).await;
        server.map_err(|e| NotReady::Other(format!("INFO: {e}")))
    };
    let runs = attempt("INFO", who).await?;
    match readyz.process_id {
        Some(other) if other != runs.process_id => Err(NotReady::Other(format!(
            "the server is process {}, but at --readyz-addr there is process {other}",
            runs.process_id
        ))),
        _ => Ok(runs),
    }
}

/// Ask this, and give up after [`ATTEMPT_TIMEOUT`].
async fn attempt<T>(
    what: &str,
    question: impl Future<Output = Result<T, NotReady>>,
) -> Result<T, NotReady> {
    let answer = tokio::time::timeout(ATTEMPT_TIMEOUT, question).await;
    answer.unwrap_or_else(|_late| {
        Err(format!("{what}: there was no answer within {ATTEMPT_TIMEOUT:?}").into())
    })
}

async fn ask_who_runs(server: &Server) -> Result<Running, AskError> {
    let mut connection = Connection::open(server).await?;
    // 0.1.0 can't answer for some of the sections, only for one or for all of them.
    let info = connection.ask(&["INFO"]).await?;
    Ok(Running::new(&info).ok_or_else(|| {
        io::Error::other("this INFO does not say which process and which version it is")
    })?)
}

/// The answer to `GET /readyz`.
struct Readyz {
    /// 200 or 503.
    code: u16,
    /// The text that comes with it.
    body: String,
    /// Which process answers, if it says that. Releases up to 0.1.0 do not.
    process_id: Option<u32>,
}

async fn ask_readyz(addr: &str) -> Result<Readyz, NotReady> {
    let raw = http_get(addr, READYZ).await?;
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    // As much as is good for a message.
    let begin = |text: &str| -> String {
        let line = text.lines().next().unwrap_or_default();
        line.chars().take(80).collect()
    };
    match status_code(head) {
        Some(code @ (200 | 503)) => Ok(Readyz {
            code,
            body: begin(body),
            process_id: head.lines().find_map(|line| {
                let (name, value) = line.split_once(':')?;
                let is_it = name.eq_ignore_ascii_case(PROCESS_ID);
                is_it.then(|| value.trim().parse().ok())?
            }),
        }),
        _ => Err(format!("this is no answer for /readyz: {:?}", begin(head)).into()),
    }
}

/// The code in the first line of an HTTP answer, `HTTP/1.1 200 OK`.
fn status_code(head: &str) -> Option<u16> {
    let mut words = head.lines().next()?.split_whitespace();
    words.next().filter(|word| word.starts_with("HTTP/"))?;
    words.next()?.parse().ok()
}

/// The whole answer to `GET <path>`, or as much of it as anybody needs.
async fn http_get(addr: &str, path: &str) -> Result<Vec<u8>, NotReady> {
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .map_err(|e| NotReady::Gone(format!("no connection to {addr}: {e}")))?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    let exchange = async {
        stream.write_all(request.as_bytes()).await?;
        let mut answer = Vec::new();
        let mut beginning = stream.take(16 * 1024);
        beginning.read_to_end(&mut answer).await?;
        Ok(answer)
    };
    exchange
        .await
        .map_err(|e: io::Error| format!("{addr}: {e}").into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read as _, Write as _};
    use std::net::{TcpListener, TcpStream};

    /// Of what `INFO` of 0.1.0 says, the parts that matter here, and some others.
    const INFO_010: &str = "# Server\r\nredis_version:7.4.0\r\nironcache_version:0.0.0\r\n\
        redis_mode:standalone\r\nos:linux\r\narch_bits:64\r\nprocess_id:24543\r\n\
        run_id:0000000000000000000000000000000000000000\r\ntcp_port:6379\r\n\r\n\
        # Memory\r\nused_memory:10585760\r\nused_memory_human:10.10M\r\n\
        maxmemory:8388608\r\nmaxmemory_policy:allkeys-lru\r\n\r\n\
        # Persistence\r\nrdb_last_save_time:1798582643\r\npersistence_enabled:1\r\n\r\n\
        # Keyspace\r\ndb0:keys=1100,expires=0,avg_ttl=0\r\ndb12:keys=10,expires=0,avg_ttl=0\r\n";

    fn running(process: u32, version: &str) -> Running {
        let info = format!("ironcache_version:{version}\r\nprocess_id:{process}\r\nrun_id:ab\r\n");
        Running::new(&info).unwrap()
    }

    #[test]
    fn info_says_which_process_and_which_version_it_is() {
        let of_010 = Running::new(INFO_010).unwrap();
        assert_eq!(of_010.version(), None);
        assert!(of_010.may_be("0.1.0") && of_010.may_be("0.0.0"));
        assert!(!of_010.may_be("2026.1227.1"));

        let new = running(7, "2026.1227.1");
        assert_eq!(new.version(), Some("2026.1227.1"));
        assert!(new.may_be("2026.1227.1"));
        assert!(!new.may_be("2026.1227.10") && !new.may_be("0.1.0"));

        // The same version, started again: with another number, or, in a container, another run_id.
        let other_number = Running::new(&INFO_010.replace("24543", "24544")).unwrap();
        let other_run = Running::new(&INFO_010.replace("run_id:0", "run_id:1")).unwrap();
        assert!(of_010.is_same_process(&Running::new(INFO_010).unwrap()));
        assert!(!of_010.is_same_process(&other_number));
        assert!(!of_010.is_same_process(&other_run));

        // Redis has no version of ours.
        for missing in ["ironcache_version", "process_id", "run_id"] {
            assert!(Running::new(&INFO_010.replace(missing, "x")).is_none());
        }
    }

    #[test]
    fn info_says_which_data_a_server_has() {
        let data = |info: &str| Running::new(info).unwrap().data;
        assert_eq!(data(INFO_010).keys, 1_110);
        assert_eq!(running(7, "1.0.0").data.keys, 0, "it says nothing");

        let missing = |info: &str, last_save| {
            let target = HealthTarget {
                readyz_addr: String::new(),
                server: Server::at(""),
                before: None,
                version: None,
                may_load: Duration::ZERO,
                last_save,
            };
            target.is_missing(&Running::new(info).unwrap())
        };
        let saved = Some(1_798_582_643);
        // It has loaded the last snapshot, or has saved another one since then.
        for time in ["1798582643", "1798582644"] {
            let info = INFO_010.replace("1798582643", time);
            assert_eq!(missing(&info, saved), None);
        }
        let old = INFO_010.replace("1798582643", "1798582600");
        let none = INFO_010.replace("1798582643", "0");
        let part = INFO_010.replace("persistence_enabled:1", "snapshot_load_status:incomplete");
        for (info, why) in [
            (
                &*old,
                "the snapshot in its data_dir is 43 s older than the last one",
            ),
            (&none, "it has found no snapshot in its data_dir"),
            (
                &part,
                "it could not load all of its snapshot, and its log says why",
            ),
        ] {
            assert_eq!(missing(info, saved).as_deref(), Some(why));
            assert_eq!(missing(info, None), None, "there was nothing to load");
        }
        let whole = part.replace("incomplete", "ok");
        assert_eq!(missing(&whole, saved), None);
    }

    #[test]
    fn a_server_may_be_a_little_above_its_limit() {
        let limit = "maxmemory:8388608";
        let too_much = |maxmemory: &str| {
            let info = INFO_010.replace(limit, maxmemory);
            Running::new(&info).unwrap().data.takes_too_much()
        };
        assert_eq!(too_much(limit), Some((10_585_760, 8_388_608)));
        assert_eq!(
            too_much("maxmemory:10000000"),
            Some((10_585_760, 10_000_000))
        );
        for enough in [
            "maxmemory:10100000",
            "maxmemory:20000000",
            "maxmemory:0",
            "x:0",
        ] {
            assert_eq!(too_much(enough), None, "{enough}");
        }
    }

    /// What each of these looks, which are a second apart, leads to: nothing yet (`.`), success (`+`), or an error.
    /// `-` is no server, `L` one that is loading its data, for which it has 6 seconds, `~` one that is not ready for another
    /// reason, `N` process N with the new version, and `oN` process N with the old one. Process 1 was there before the
    /// restart.
    fn ends(budget: u64, looks: &str) -> String {
        let target = HealthTarget {
            readyz_addr: String::new(),
            server: Server::at(""),
            before: Some(running(1, "1.0.0")),
            version: Some("2.0.0".to_owned()),
            may_load: Duration::from_secs(6),
            last_save: None,
        };
        let second = |count| Monotonic::from_since_origin(Duration::from_secs(count));
        let mut watch = Watch {
            target: &target,
            budget: Duration::from_secs(budget),
            start: second(100),
            loading: Duration::ZERO,
            seen_loading: None,
            well: None,
        };
        let mut said = String::new();
        for (look, count) in looks.split(' ').zip(100..) {
            let looked = match (look, look.strip_prefix('o')) {
                ("-", _) => Err(NotReady::Gone("down".to_owned())),
                ("L", _) => Err(NotReady::Loading("loading".to_owned())),
                ("~", _) => Err(NotReady::Other("no leader".to_owned())),
                (_, Some(process)) => Ok(running(process.parse().unwrap(), "1.0.0")),
                (process, None) => Ok(running(process.parse().unwrap(), "2.0.0")),
            };
            match watch.note(looked, second(count)) {
                None => said.push('.'),
                Some(Ok(_server)) => return said + "+",
                Some(Err(why)) => return said + &why,
            }
        }
        said
    }

    /// Later it may have saved, and then it does not show any more what it has loaded.
    #[test]
    fn what_a_server_says_first_is_what_counts() {
        let target = HealthTarget {
            readyz_addr: String::new(),
            server: Server::at(""),
            before: Some(running(1, "1.0.0")),
            version: None,
            may_load: Duration::ZERO,
            last_save: None,
        };
        let start = Monotonic::ZERO;
        let mut watch = Watch {
            target: &target,
            budget: Duration::from_secs(30),
            start,
            loading: Duration::ZERO,
            seen_loading: None,
            well: None,
        };
        let mut keys = None;
        // The third second has another process.
        for (process, second) in [2, 2, 3, 3, 3, 3, 3, 3].into_iter().zip(0..) {
            assert!(keys.is_none());
            let mut server = running(process, "2.0.0");
            server.data.keys = second;
            let now = start.saturating_add(Duration::from_secs(second));
            let end = watch.note(Ok(server), now);
            keys = end.map(|server| server.unwrap().data.keys);
        }
        assert_eq!(keys, Some(2));
    }

    #[test]
    fn only_a_server_that_stays_up_is_well() {
        // Five seconds at a stretch.
        assert_eq!(ends(30, "2 2 2 2 2 2"), ".....+");
        assert_eq!(ends(30, "- - 2 2 2 2 2 2"), ".......+");
        // It was not ready in between, or it was started again.
        assert_eq!(ends(30, "2 2 2 - 2 2 2 2 2 2"), ".........+");
        assert_eq!(ends(30, "2 2 2 3 3 3 3 3 3"), "........+");
        // It has 3 seconds to get well, and the time that it needs then is its own.
        assert_eq!(ends(3, "- - - -"), "...after 3 s: down");
        assert_eq!(ends(3, "- - 2 2 2 2 2 2"), ".......+");
        assert_eq!(ends(3, "- - 2 2 2 -"), ".....after 5 s: down");
        assert_eq!(ends(3, "2 3 4 5 6"), "...the server does not stay up");
        assert_eq!(ends(3, "- - 2 2 3"), "....the server does not stay up");
    }

    #[test]
    fn the_time_for_loading_does_not_count() {
        // Neither while it is loading, nor afterwards.
        assert_eq!(ends(3, "- L L L L L L ~ 2 2 2 2 2 2"), ".............+");
        assert_eq!(ends(3, "- L L L L L L ~ ~"), "........after 8 s: no leader");
        let no_stay = ".......the server does not stay up";
        assert_eq!(ends(3, "L L L L L 2 3 4"), no_stay);
        // What lies between two stretches of loading is none.
        assert_eq!(ends(3, "L ~ ~ L"), "...after 3 s: loading");
        // It has to come to an end.
        assert_eq!(
            ends(3, "L L L L L L L L L L"),
            ".........after 9 s: loading"
        );
        // It crashes, and is started again. That is not one server that takes its time.
        let crashed = "the server has ended while it was loading its data";
        assert_eq!(ends(3, "L L L L -"), format!("....after 4 s: {crashed}"));
        assert_eq!(ends(5, "L L - L L -"), format!(".....after 5 s: {crashed}"));
        assert_eq!(ends(4, "L L - - ~"), "....after 4 s: no leader");
        // The first one was stopped by somebody, and the second one is good.
        assert_eq!(ends(5, "L L - L L L L 2 2 2 2 2 2"), "............+");
    }

    #[test]
    fn a_wrong_unit_or_target_is_found_out() {
        let not_restarted = "after 5 s: the server was not restarted: the same process still \
            answers. --unit has to be the unit of the server at --resp-addr";
        assert_eq!(
            ends(30, "o1 o1 o1 o1 o1 o1"),
            format!(".....{not_restarted}")
        );
        // The old one may take a moment to end.
        assert_eq!(ends(30, "o1 o1 - 2 2 2 2 2 2"), "........+");
        let other_version = "after 5 s: the server says that its version is 1.0.0. --target has to \
            be the file that the unit runs";
        assert_eq!(
            ends(30, "o1 - o2 o2 o2 o2"),
            format!(".....{other_version}")
        );

        // Without these two questions, any server that is well will do.
        let mut target = HealthTarget {
            readyz_addr: String::new(),
            server: Server::at(""),
            before: None,
            version: None,
            may_load: Duration::ZERO,
            last_save: None,
        };
        let start = Monotonic::from_since_origin(Duration::from_secs(100));
        let mut end = |looked: &Running, version: Option<&str>| {
            target.version = version.map(str::to_owned);
            let mut watch = Watch {
                target: &target,
                budget: Duration::from_secs(30),
                start,
                loading: Duration::ZERO,
                seen_loading: None,
                well: None,
            };
            let later = start.saturating_add(STABILIZATION_WINDOW);
            assert!(watch.note(Ok(looked.clone()), start).is_none());
            watch.note(Ok(looked.clone()), later).unwrap()
        };
        assert!(end(&running(1, "1.0.0"), None).is_ok());
        // 0.1.0 does not say its version.
        let of_010 = Running::new(INFO_010).unwrap();
        assert!(end(&of_010, Some("0.1.0")).is_ok());
        let refused = end(&of_010, Some("2.0.0")).unwrap_err();
        assert!(refused.contains("its version is 0.0.0"), "{refused}");
    }

    /// What the next client asks. It gets `reply`.
    fn answer(listener: &TcpListener, reply: &str) -> String {
        let (mut client, _): (TcpStream, _) = listener.accept().unwrap();
        let mut request = [0; 1_024];
        let length = client.read(&mut request).unwrap();
        client.write_all(reply.as_bytes()).unwrap();
        String::from_utf8_lossy(&request[..length]).into_owned()
    }

    /// Otherwise the new version could never pass, however good it is.
    #[test]
    fn the_address_of_readyz_has_to_be_right() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let long = "x".repeat(1_000);
        for (reply, refused) in [
            ("HTTP/1.1 200 OK\r\n\r\nOK\n", None),
            ("HTTP/1.1 503 Service Unavailable\r\n\r\n", None),
            (
                "HTTP/1.1 404 Not Found\r\n\r\n",
                Some("HTTP/1.1 404 Not Found"),
            ),
            // The number has to be the code.
            ("HTTP/1.1 500 not 200\r\n\r\n", Some("HTTP/1.1 500 not 200")),
            ("X-Answer: 200\r\n\r\n", Some("X-Answer: 200")),
            // The port for the clients.
            ("-ERR no\r\n-ERR no\r\n", Some("-ERR no")),
            ("", Some("")),
            (&long, Some(&long[..80])),
        ] {
            let looked = std::thread::scope(|scope| {
                scope.spawn(|| answer(&listener, reply));
                LoopbackProbe.preflight(&addr)
            });
            let expected = refused.map(|line| format!("this is no answer for /readyz: {line:?}"));
            assert_eq!(looked.err().map(|e| e.to_string()), expected);
        }
        // Releases up to 0.1.0 do not say which process it is.
        for (head, process) in [
            ("HTTP/1.1 503 No\r\nContent-Length: 7", None),
            ("HTTP/1.1 200 OK\r\nx-ironcache-process-id:70", Some(70)),
            ("HTTP/1.1 200 OK\r\nX-IronCache-Process-Id: x", None),
        ] {
            let looked = std::thread::scope(|scope| {
                scope.spawn(|| answer(&listener, &format!("{head}\r\n\r\n{PROCESS_ID}: 8")));
                LoopbackProbe.preflight(&addr)
            });
            assert_eq!(looked.unwrap(), process, "{head}");
        }
        drop(listener);
        let refused = LoopbackProbe.preflight(&addr).unwrap_err().to_string();
        assert!(refused.contains("no connection to"), "{refused}");
    }

    #[test]
    fn a_look_asks_whether_the_server_is_ready_and_then_who_it_is() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let target = HealthTarget {
            readyz_addr: addr.clone(),
            server: Server::at(&addr),
            before: None,
            version: None,
            may_load: Duration::ZERO,
            last_save: None,
        };
        let look = |replies: &[&str]| {
            std::thread::scope(|scope| {
                let asked = scope.spawn(|| {
                    let mut asked = replies.iter().map(|reply| answer(&listener, reply));
                    asked.by_ref().collect::<String>()
                });
                let looked = run(async { Ok(look(&target).await) }).unwrap();
                (looked, asked.join().unwrap())
            })
        };
        let refusal = |looked: Result<Running, NotReady>| format!("{:?}", looked.unwrap_err());
        let ready = "HTTP/1.1 200 OK\r\n\r\nOK\n";
        // This is what all versions say.
        let loading = "HTTP/1.1 503 No\r\n\r\nnot ready: load-on-boot incomplete\n";
        let electing = "HTTP/1.1 503 No\r\n\r\nnot ready: raft: no leader recognized\n";
        // A replica that is still copying its primary is as good as any other server.
        let get = "GET /readyz?exclude=copy HTTP/1.1\r\n";

        let (looked, asked) = look(&[loading]);
        let why = r#"Loading("/readyz says 503: not ready: load-on-boot incomplete")"#;
        assert_eq!(refusal(looked), why);
        assert!(asked.starts_with(get), "{asked}");
        let (looked, _) = look(&[electing]);
        let why = r#"Other("/readyz says 503: not ready: raft: no leader recognized")"#;
        assert_eq!(refusal(looked), why);

        let info = format!("${}\r\n{INFO_010}\r\n", INFO_010.len());
        let (looked, asked) = look(&[ready, &info]);
        assert!(looked.unwrap().may_be("0.1.0"));
        assert!(asked.starts_with(get), "{asked}");
        assert!(asked.ends_with("*1\r\n$4\r\nINFO\r\n"), "{asked}");

        // Is that the `/readyz` of this server?
        for (process, why) in [
            (24_543, None),
            (
                24_544,
                Some(
                    "Other(\"the server is process 24543, but at --readyz-addr there is process \
                     24544\")",
                ),
            ),
        ] {
            let ready = format!("HTTP/1.1 200 OK\r\n{PROCESS_ID}: {process}\r\n\r\nOK\n");
            let (looked, _) = look(&[&ready, &info]);
            let refused = looked.err().map(|why| format!("{why:?}"));
            assert_eq!(refused.as_deref(), why);
        }

        let (looked, _) = look(&[ready, "-NOPERM no\r\n"]);
        assert_eq!(refusal(looked), r#"Other("INFO: NOPERM no")"#);
        let (looked, _) = look(&[ready, "+OK\r\n"]);
        let why = r#"Other("INFO: this INFO does not say which process and which version it is")"#;
        assert_eq!(refusal(looked), why);

        drop(listener);
        let looked = run(async { Ok(super::look(&target).await) }).unwrap();
        let why = refusal(looked);
        assert!(why.starts_with(r#"Gone("no connection to "#), "{why}");
    }

    /// Nobody may wait for ever, least of all while the clients of the old server can't write.
    #[test]
    fn a_question_without_an_answer_ends() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let env = SystemEnv::new();
        let start = env.now();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let refused = LoopbackProbe.who_runs(&Server::at(&addr)).unwrap_err();
                assert_eq!(refused.to_string(), "there was no answer within 3s");
            });
            let refused = LoopbackProbe.preflight(&addr).unwrap_err().to_string();
            assert_eq!(refused, "/readyz: there was no answer within 3s");
        });
        let took = env.now().saturating_duration_since(start);
        assert!(took < ATTEMPT_TIMEOUT * 3, "{took:?}");
    }
}
