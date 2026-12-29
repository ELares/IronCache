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

use std::io;
use std::time::Duration;

use ironcache_env::{Clock as _, Monotonic, SystemEnv};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use crate::client::{AskError, Connection, Server, within};
use crate::metrics_http::LOADING;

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
}

impl Running {
    /// From the reply to `INFO server`. `None` if that is not the reply of an IronCache server.
    #[must_use]
    pub fn new(info: &str) -> Option<Self> {
        let field = |name: &str| {
            let mut lines = info.lines();
            lines.find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
        };
        let version = field("ironcache_version")?;
        Some(Self {
            process_id: field("process_id")?.parse().ok()?,
            run_id: field("run_id")?.to_owned(),
            version: (version != NO_VERSION).then(|| version.to_owned()),
        })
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
    /// Whether a server answers for `/readyz` at this address, ready or not. If there is none, or something else (the port
    /// for the clients), the new version could never pass, however good it is.
    ///
    /// # Errors
    /// If there is no `/readyz`.
    fn preflight(&self, readyz_addr: &str) -> Result<(), ProbeError>;

    /// Which server runs now.
    ///
    /// # Errors
    /// If there is none, or if it does not let us in.
    fn who_runs(&self, server: &Server) -> Result<Running, AskError>;

    /// Wait until the server that should run is well, which may take as long as `budget`, not counting the time in which it
    /// loads its data, and see whether it stays like that.
    ///
    /// # Errors
    /// If it does not get there.
    fn gate(&self, target: &HealthTarget, budget: Duration) -> Result<(), ProbeError>;
}

/// Asks the real server.
pub struct LoopbackProbe;

impl HealthProbe for LoopbackProbe {
    fn preflight(&self, readyz_addr: &str) -> Result<(), ProbeError> {
        run(async {
            let answer = attempt("/readyz", ask_readyz(readyz_addr)).await;
            answer.map_or_else(|e| Err(ProbeError(e.why())), |_ready_or_not| Ok(()))
        })
    }

    fn who_runs(&self, server: &Server) -> Result<Running, AskError> {
        within(ATTEMPT_TIMEOUT, ask_who_runs(server))
    }

    fn gate(&self, target: &HealthTarget, budget: Duration) -> Result<(), ProbeError> {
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
    /// The server that is well, and since when.
    well: Option<(Running, Monotonic)>,
}

impl Watch<'_> {
    /// `looked` is the server, if it is ready, or why it is not. Returns how this ends, as soon as that is clear.
    fn note(
        &mut self,
        looked: Result<Running, NotReady>,
        now: Monotonic,
    ) -> Option<Result<(), String>> {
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
                let since = match &self.well {
                    Some((one, since)) if one.is_same_process(&server) => *since,
                    Some(_) if counts >= self.budget => {
                        return Some(Err("the server does not stay up".to_owned()));
                    }
                    _ => now,
                };
                self.well = Some((server, since));
                let is_stable = now.saturating_duration_since(since) >= STABILIZATION_WINDOW;
                return is_stable.then_some(Ok(()));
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
    let (code, body) = attempt("/readyz", ask_readyz(&target.readyz_addr)).await?;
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
    attempt("INFO", who).await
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
    let info = connection.ask(&["INFO", "server"]).await?;
    Ok(Running::new(&info).ok_or_else(|| {
        io::Error::other("this INFO does not say which process and which version it is")
    })?)
}

/// `GET /readyz`: the status code, which is 200 or 503, and the text that comes with it.
async fn ask_readyz(addr: &str) -> Result<(u16, String), NotReady> {
    let raw = http_get(addr, READYZ).await?;
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    // As much as is good for a message.
    let begin = |text: &str| -> String {
        let line = text.lines().next().unwrap_or_default();
        line.chars().take(80).collect()
    };
    match status_code(head) {
        Some(code @ (200 | 503)) => Ok((code, begin(body))),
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

    /// What `INFO server` of 0.1.0 begins with.
    const INFO_010: &str = "# Server\r\nredis_version:7.4.0\r\nironcache_version:0.0.0\r\n\
        redis_mode:standalone\r\nos:linux\r\narch_bits:64\r\nprocess_id:24543\r\n\
        run_id:0000000000000000000000000000000000000000\r\ntcp_port:6379\r\n";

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
                Some(Ok(())) => return said + "+",
                Some(Err(why)) => return said + &why,
            }
        }
        said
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
            assert_eq!(watch.note(Ok(looked.clone()), start), None);
            watch.note(Ok(looked.clone()), later).unwrap()
        };
        assert_eq!(end(&running(1, "1.0.0"), None), Ok(()));
        // 0.1.0 does not say its version.
        let of_010 = Running::new(INFO_010).unwrap();
        assert_eq!(end(&of_010, Some("0.1.0")), Ok(()));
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
        assert!(
            asked.ends_with("*2\r\n$4\r\nINFO\r\n$6\r\nserver\r\n"),
            "{asked}"
        );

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
