// SPDX-License-Identifier: MIT OR Apache-2.0
//! The old process of a live upgrade: what the main thread does.
//!
//! It starts the new process, and tells the shards what comes next. They send the data ([`super::send`]). If anything
//! goes wrong before the new process serves, this one ends it, and goes on as if nothing had happened.

use std::convert::Infallible;
use std::io;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::pin::pin;
use std::process::{Child, ExitStatus};
use std::sync::Arc;
use std::time::Duration;

use ironcache_env::{Clock as _, SystemEnv};
use ironcache_runtime::bootstrap::AcceptGate;
use ironcache_server::dispatch::ServerContext;
use tokio::sync::{mpsc, watch};
use tokio::time::{interval, sleep, timeout};

use super::memory::Watch;
use super::oom;
use super::send::{Phase, Task, open_line};
use super::start::{self, Door, Program};
use super::wire;
use crate::coordinator::{Inbox, ShardWork};
use crate::persist::{PersistState, SaveGuard, wait_to_begin_save};
use crate::serve::{BootHandles, Signals};

/// While the main thread waits, it looks this often whether it still makes sense.
const LOOK: Duration = Duration::from_millis(10);

/// How often what has changed is sent, before the server takes no more writes.
const ROUNDS: usize = 10;

/// What takes a round no longer than that, the server can do without writes.
const SHORT: Duration = Duration::from_millis(20);

/// Why there is no upgrade, if nobody has said more about it.
const GONE: &str = "the new process is gone";

/// If a shard only knows that its connection is closed, another one may know why. It has this long to say so.
const BETTER_REASON: Duration = Duration::from_millis(200);

/// How long things may take.
#[derive(Debug, Clone, Copy)]
struct Limits {
    /// The start of the new process, until all its shards are there.
    start: Duration,
    /// Nothing at all happens, although not everything is sent yet.
    standstill: Duration,
    /// The time without writes, until the new process has everything.
    outage: Duration,
    /// After that, until it has taken over.
    takeover: Duration,
    /// The end of a process that was killed, and for the shards to go on as before.
    end: Duration,
}

const LIMITS: Limits = Limits {
    start: Duration::from_secs(30),
    standstill: Duration::from_secs(300),
    outage: Duration::from_secs(10),
    takeover: Duration::from_secs(30),
    end: Duration::from_secs(10),
};

/// Start `program`, and let it take over from this process. Then this one ends. So this only returns if there was no
/// upgrade, and then the server goes on as before.
pub fn run(server: &BootHandles, program: Option<&Program>, signals: &mut Signals) {
    tracing::info!("ironcache: SIGUSR1 -> live upgrade");
    let Err(why) = signals.run_unless_stopped(|stopped| upgrade(server, program, stopped));
    tracing::error!(%why, "ironcache: no live upgrade, this process goes on as before");
}

async fn upgrade(
    server: &BootHandles,
    program: Option<&Program>,
    stopped: watch::Receiver<bool>,
) -> Result<Infallible, String> {
    let ctx = &server.ctx;
    let (socket, program) = start::check(ctx, program)?;
    let mut host = Host {
        limits: LIMITS,
        persist: server.persist.clone(),
        stopped,
        memory: Arc::new(Watch::new(ctx.shards)),
        new: None,
    };
    let latch = host.keep_the_data_dir_free().await?;
    // This does not matter to systemd, but if it cannot get it, it does not get either later which process is the
    // right one.
    start::tell_systemd("STATUS=")?;

    let door = Door::open(socket)?;
    let listener = server.set.listener();
    let listener = listener.map_err(|e| format!("cannot hand over the port: {e}"))?;
    let new = start::launch(program, socket, ctx.shards, listener, server.set.data_dir())?;
    tracing::info!(
        pid = new.id(),
        "ironcache: live upgrade: started the new process"
    );
    host.new = Some(new);
    let mut shards = Shards::new(ctx.shards, &host.memory);
    let handed_over = host
        .hand_over(ctx, &server.inbox, &server.accept_gate, door, &mut shards)
        .await;
    let Err(why) = handed_over else {
        end_this_process(ctx, &shards).await;
    };
    let ended = host.call_off(&mut shards, &server.accept_gate).await;
    drop(latch);
    Err(match ended {
        Some(status) => format!("{why} (it has ended by itself: {status})"),
        None => why,
    })
}

/// The new process has everything, and it serves as soon as it hears that this one does not any more.
async fn end_this_process(ctx: &ServerContext, shards: &Shards) -> ! {
    oom::goes_first();
    // When a process ends, the system takes its memory back first, and closes its connections after that. That can be
    // seconds. So they are closed now, and the clients can go to the new process.
    let close_all = || {
        for client in ctx.clients.snapshot() {
            client.kill();
        }
    };
    close_all();
    shards.hang_up();
    let all_gone = async {
        while !ctx.clients.is_empty() {
            sleep(LOOK).await;
            // One may have come in at the last moment.
            close_all();
        }
    };
    let _ = timeout(Duration::from_secs(1), all_gone).await;
    tracing::info!("ironcache: the new process has taken over -> exit 0");
    std::process::exit(0)
}

/// What the main thread keeps an eye on.
struct Host {
    limits: Limits,
    persist: Option<Arc<PersistState>>,
    /// Whether somebody wants to stop the server.
    stopped: watch::Receiver<bool>,
    memory: Arc<Watch>,
    /// The new process, as long as there is one.
    new: Option<Child>,
}

impl Host {
    /// Wait until all data is loaded and no save is running. Then none can begin until the guard is dropped, so that
    /// the data dir belongs to the new process.
    async fn keep_the_data_dir_free(&mut self) -> Result<Option<SaveGuard>, String> {
        let Some(persist) = self.persist.clone() else {
            return Ok(None);
        };
        let is_loaded = async {
            while persist.is_loading() {
                sleep(LOOK).await;
            }
        };
        self.wait(is_loaded, || None).await?;
        let mut latch = persist.try_begin_save();
        if latch.is_none() {
            tracing::info!("ironcache: live upgrade: a save has to come to its end first");
            let is_over = wait_to_begin_save(&persist, Duration::MAX);
            latch = self.wait(is_over, || None).await?;
        }
        // The new process does not know of the problem.
        let mut snapshots = persist.snapshots();
        let set_aside = snapshots.set_aside_if_damaged();
        persist.count_set_aside(&snapshots);
        set_aside.map_err(|e| e.to_string())?;
        Ok(latch)
    }

    /// Everything from the start of the new process until it has taken over. This process has only to end after that.
    async fn hand_over(
        &mut self,
        ctx: &ServerContext,
        inbox: &Inbox,
        gate: &AcceptGate,
        door: Door,
        shards: &mut Shards,
    ) -> Result<(), String> {
        let pid = self.new.as_ref().map_or(0, Child::id);
        let is_late = after(
            self.limits.start,
            "the new process has not connected in time",
        );
        let begin = async {
            let lines = door.connections(pid, ctx.shards).await?;
            shards.begin(ctx, inbox, lines).await
        };
        self.wait(begin, is_late).await??;
        drop(door);
        self.send_everything(shards, gate).await?;
        // It may have crashed right after its last word.
        if self.new_has_ended().is_some() {
            return Err(GONE.into());
        }
        start::tell_systemd(&format!("MAINPID={pid}"))
    }

    /// Have the shards send everything, and tell the new process to take over.
    async fn send_everything(
        &mut self,
        shards: &mut Shards,
        gate: &AcceptGate,
    ) -> Result<(), String> {
        let clock = SystemEnv::new();
        let Limits {
            standstill,
            outage,
            takeover,
            ..
        } = self.limits;
        let memory = Arc::clone(&self.memory);
        let start = clock.now();
        self.wait(shards.all_done(), stands_still(standstill, &memory))
            .await??;
        // As long as this gets shorter, so does the time without writes.
        let mut before = Duration::MAX;
        for _ in 0..ROUNDS {
            let begin = clock.now();
            shards.phases.send_replace(Phase::Round);
            self.wait(shards.all_done(), stands_still(standstill, &memory))
                .await??;
            let took = clock.now().saturating_duration_since(begin);
            if took <= SHORT || took > before / 2 {
                break;
            }
            before = took;
        }
        let last_round = clock.now();
        gate.close();
        shards.phases.send_replace(Phase::LastRound);
        let is_late = after(outage, "the rest of the data has taken too long");
        self.wait(shards.all_done(), is_late).await??;
        shards.phases.send_replace(Phase::Commit);
        let is_late = after(takeover, "the new process has not taken over in time");
        self.wait(shards.all_done(), is_late).await??;
        let ms_since = |time| clock.now().saturating_duration_since(time).as_millis() as u64;
        tracing::info!(
            bytes = memory.moved(),
            took_ms = ms_since(start),
            without_writes_ms = ms_since(last_round),
            "ironcache: live upgrade: the new process has everything"
        );
        Ok(())
    }

    /// Wait for `work`. It is given up if there can't be an upgrade any more, or if `is_late` says why this has taken
    /// too long.
    async fn wait<T>(
        &mut self,
        work: impl Future<Output = T>,
        mut is_late: impl FnMut() -> Option<String>,
    ) -> Result<T, String> {
        let mut work = pin!(work);
        let mut look = interval(LOOK);
        loop {
            tokio::select! {
                biased;
                done = &mut work => return Ok(done),
                _ = look.tick() => {}
            }
            // `SHUTDOWN` waits until it can save.
            let shutdown = |persist: &Arc<PersistState>| persist.final_save.is_waiting();
            if *self.stopped.borrow() || self.persist.as_ref().is_some_and(shutdown) {
                return Err("somebody wants to stop the server".into());
            }
            if self.new_has_ended().is_some() {
                // It has probably told one of the shards why, and they are about to pass it on.
                let told = timeout(Duration::from_secs(1), work).await;
                return told.map_err(|_| GONE.into());
            }
            self.memory.is_enough()?;
            if let Some(why) = is_late() {
                return Err(why);
            }
        }
    }

    /// How the new process has ended, if it has.
    fn new_has_ended(&mut self) -> Option<ExitStatus> {
        self.new.as_mut()?.try_wait().ok()?
    }

    /// End the new process, if there still is one, and have everything here as it was before. Returns how it has ended
    /// if it did that by itself.
    async fn call_off(&mut self, shards: &mut Shards, gate: &AcceptGate) -> Option<ExitStatus> {
        let has_given_away = *shards.phases.borrow() == Phase::Commit;
        let mut ended = None;
        if has_given_away {
            // It may be about to serve. Never two of them!
            ended = self.end_the_new_one().await;
        }
        shards.hang_up();
        shards.phases.send_replace(Phase::CalledOff);
        gate.open();
        if timeout(self.limits.end, shards.all_out()).await.is_err() {
            tracing::error!("ironcache: live upgrade: not every shard has got over it yet");
        }
        if !has_given_away {
            ended = self.end_the_new_one().await;
        }
        if let Some(persist) = &self.persist {
            if let Err(e) = persist.snapshots().take_back() {
                tracing::warn!(error = %e, "ironcache: cannot read the manifest of the snapshot");
            }
            // It may be the one of the new process now, and the shards only know what has changed since the
            // last one of this process.
            persist.force_needs_base();
        }
        ended
    }

    /// Kill the new process, unless it has ended by itself. Then this returns how.
    async fn end_the_new_one(&mut self) -> Option<ExitStatus> {
        // If its connections are gone it needs a moment until it is gone, too.
        sleep(LOOK).await;
        let ended = self.new_has_ended();
        let mut new = self.new.take()?;
        if ended.is_some() {
            return ended;
        }
        let killed = new.kill();
        let is_gone = async {
            while matches!(new.try_wait(), Ok(None)) {
                sleep(LOOK).await;
            }
        };
        // What was killed does not do anything any more, also if the system cannot remove it yet.
        if killed.is_err() || timeout(self.limits.end, is_gone).await.is_err() {
            tracing::error!("ironcache: live upgrade: the new process does not go away");
        }
        None
    }
}

/// Says `why` once this much time has passed.
fn after(limit: Duration, why: &str) -> impl FnMut() -> Option<String> {
    let clock = SystemEnv::new();
    let start = clock.now();
    move || (clock.now().saturating_duration_since(start) > limit).then(|| why.to_owned())
}

/// Says so once nothing has gone to the new process or come from it for this long.
fn stands_still(limit: Duration, memory: &Watch) -> impl FnMut() -> Option<String> {
    let clock = SystemEnv::new();
    let mut last = (memory.moved(), clock.now());
    move || {
        let moved = memory.moved();
        let now = clock.now();
        if moved != last.0 {
            last = (moved, now);
        }
        let is_late = now.saturating_duration_since(last.1) > limit;
        is_late.then(|| format!("nothing has happened for {} seconds", limit.as_secs()))
    }
}

/// What the main thread has to do with the shards.
struct Shards {
    count: usize,
    phases: watch::Sender<Phase>,
    /// See [`Task`].
    reports: mpsc::UnboundedReceiver<Result<(), String>>,
    memory: Arc<Watch>,
    /// The connections to the new process, to close them.
    lines: Vec<UnixStream>,
}

impl Shards {
    fn new(count: usize, memory: &Arc<Watch>) -> Self {
        Shards {
            count,
            phases: watch::Sender::new(Phase::Copy),
            reports: mpsc::unbounded_channel().1,
            memory: Arc::clone(memory),
            lines: Vec::new(),
        }
    }

    /// Have every shard begin, each with its own one of the `lines`.
    async fn begin(
        &mut self,
        ctx: &ServerContext,
        inbox: &Inbox,
        lines: Vec<UnixStream>,
    ) -> Result<(), String> {
        let (report, reports) = mpsc::unbounded_channel();
        self.reports = reports;
        for (shard, line) in lines.into_iter().enumerate() {
            let problem = |e: io::Error| format!("shard {shard} cannot begin: {e}");
            self.lines.push(line.try_clone().map_err(problem)?);
            let memory = Arc::clone(&self.memory);
            let line = open_line(shard, line, memory, &ctx.boot.persist_cpu).map_err(problem)?;
            let task = Task::new(shard, line, self.phases.subscribe(), report.clone());
            if !inbox.send(shard, ShardWork::LiveUpgrade(task)).await {
                return Err(format!("shard {shard} is gone"));
            }
        }
        Ok(())
    }

    /// Wait until every shard has done what the phase is about.
    async fn all_done(&mut self) -> Result<(), String> {
        for _ in 0..self.count {
            let report = self.reports.recv().await;
            if let Err(why) = report.unwrap_or_else(|| Err("the shards are gone".into())) {
                return Err(self.better_reason(why).await);
            }
        }
        Ok(())
    }

    /// A new process that gives up tells one of the shards why, and then it closes all connections. So if `why` is
    /// only that, another shard may know more.
    async fn better_reason(&mut self, why: String) -> String {
        if !why.ends_with(wire::CLOSED) {
            return why;
        }
        let told = async {
            while let Some(report) = self.reports.recv().await {
                let other = report.err().filter(|other| !other.ends_with(wire::CLOSED));
                if other.is_some() {
                    return other;
                }
            }
            None
        };
        timeout(BETTER_REASON, told)
            .await
            .ok()
            .flatten()
            .unwrap_or(why)
    }

    /// Wait until every shard is as it was before.
    async fn all_out(&mut self) {
        while self.reports.recv().await.is_some() {}
    }

    /// Close the connections. Whoever waits for the new process hears that at once.
    fn hang_up(&self) {
        for line in &self.lines {
            // They may be closed already.
            let _ = line.shutdown(Shutdown::Both);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live_upgrade::memory::tests::{unlimited, with_left};
    use crate::live_upgrade::wire::{Answer, Message, Question, Reader};
    use crate::serve::run_server_observed;
    use crate::test_support::test_config;
    use ironcache_config::Config;
    use std::io::{BufRead as _, BufReader, Read as _, Write as _};
    use std::net::TcpStream;
    use std::path::PathBuf;
    use std::process::Command;
    use std::sync::atomic::{AtomicU64, Ordering};

    const SHARDS: usize = 2;

    /// A server that runs in this process, and has a data dir.
    struct Server {
        port: u16,
        dir: PathBuf,
        handles: BootHandles,
        /// This tells its main thread that somebody wants to stop it.
        stop: watch::Sender<bool>,
    }

    impl Server {
        fn start(name: &str) -> Self {
            let name = format!("ic-old-{name}-{}", std::process::id());
            let dir = std::env::temp_dir().join(name);
            std::fs::remove_dir_all(&dir).ok();
            std::fs::create_dir_all(&dir).unwrap();
            let port = ironcache_runtime::test_ports::free_port();
            let config = Config {
                data_dir: Some(dir.join("data")),
                handoff_socket: Some(dir.join("socket")),
                ..test_config(port, SHARDS)
            };
            Server {
                port,
                dir,
                handles: run_server_observed(&config, None, None).unwrap(),
                stop: watch::Sender::new(false),
            }
        }

        fn connect(&self) -> Client {
            let stream = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
            let client = Client(BufReader::new(stream));
            client.wait_at_most(Duration::from_secs(20));
            client
        }

        /// The main thread of the server. It is patient.
        fn host(&self) -> Host {
            let long = Duration::from_secs(60);
            Host {
                limits: Limits {
                    start: long,
                    standstill: long,
                    outage: long,
                    takeover: long,
                    end: long,
                },
                persist: self.handles.persist.clone(),
                stopped: self.stop.subscribe(),
                memory: unlimited(),
                new: None,
            }
        }

        /// Send everything to a new process, and then call the upgrade off anyway. The first shard of the new process
        /// is always done with everything. The second one is not done with a question if `is_done` says no: then it does
        /// not answer any more. Returns how it went, and how the new process has ended if it did that by itself.
        async fn try_upgrade(
            &self,
            mut host: Host,
            is_done: impl FnMut(&Question, &UnixStream) -> bool + Send + 'static,
        ) -> (Result<(), String>, Option<ExitStatus>) {
            let (first, first_link) = UnixStream::pair().unwrap();
            let (second, second_link) = UnixStream::pair().unwrap();
            let new = [
                std::thread::spawn(move || play(&first_link, |_, _| true)),
                std::thread::spawn(move || play(&second_link, is_done)),
            ];
            let BootHandles {
                ctx,
                inbox,
                accept_gate,
                ..
            } = &self.handles;
            let mut shards = Shards::new(SHARDS, &host.memory);
            let begun = shards.begin(ctx, inbox, vec![first, second]).await;
            begun.unwrap();
            let sent = host.send_everything(&mut shards, accept_gate).await;
            let ended = host.call_off(&mut shards, accept_gate).await;
            for shard in new {
                shard.join().unwrap();
            }
            (sent, ended)
        }

        /// It serves everybody, and it can save.
        fn is_as_before(&self) {
            for key in ["a", "b", "c", "d"] {
                assert_eq!(self.connect().ask(&format!("SET {key} 1")), "+OK");
            }
            assert_eq!(self.connect().ask("SAVE"), "+OK");
        }

        fn end(self) {
            self.handles.set.shutdown_and_join().unwrap();
            std::fs::remove_dir_all(&self.dir).ok();
        }
    }

    struct Client(BufReader<TcpStream>);

    impl Client {
        fn wait_at_most(&self, limit: Duration) {
            self.0.get_ref().set_read_timeout(Some(limit)).unwrap();
        }

        fn send(&mut self, command: &str) {
            let command = format!("{command}\r\n");
            self.0.get_mut().write_all(command.as_bytes()).unwrap();
        }

        /// The next line of the replies.
        fn line(&mut self) -> io::Result<String> {
            let mut line = String::new();
            self.0.read_line(&mut line)?;
            Ok(line.trim_end().to_owned())
        }

        fn ask(&mut self, command: &str) -> String {
            self.send(command);
            self.line().unwrap()
        }
    }

    /// Do what a shard of the new process has to do, as long as it `is_done` with the questions.
    fn play(link: &UnixStream, mut is_done: impl FnMut(&Question, &UnixStream) -> bool) {
        let mut reader = Reader::new(link);
        if reader.greeting().is_err() {
            // Another shard was faster, and with what it said it is all over already.
            return;
        }
        while Answer::Done.write(&mut &*link).is_ok() {
            let question = loop {
                match reader.message() {
                    Ok(Message::Put(..) | Message::Gone(..) | Message::Emptied(_)) => {}
                    Ok(Message::Stage) => break Question::Stage,
                    Ok(Message::Cutover) => break Question::Cutover,
                    Ok(Message::Commit) => break Question::Commit,
                    Err(_) => return,
                }
            };
            if !is_done(&question, link) {
                return;
            }
        }
    }

    /// A process that does nothing.
    fn idle_process() -> Child {
        Command::new("sleep").arg("60").spawn().unwrap()
    }

    /// Send a signal to a process. Returns whether there is one.
    fn kill(signal: &str, pid: u32) -> bool {
        let mut kill = Command::new("kill");
        let sent = kill.args([signal, &pid.to_string()]).output();
        sent.unwrap().status.success()
    }

    /// What can be wrong with a new process.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Problem {
        Hangs,
        TakesAll,
        GivesUp,
        Crashes,
    }

    #[tokio::test(flavor = "current_thread")]
    async fn whatever_goes_wrong_the_server_goes_on_as_before() {
        let server = Server::start("problems");
        let short = Duration::from_millis(300);
        for (when, problem, why) in [
            (Question::Stage, Problem::Hangs, "nothing has happened"),
            (Question::Cutover, Problem::Hangs, "has taken too long"),
            (Question::Commit, Problem::Hangs, "has not taken over"),
            (Question::Stage, Problem::TakesAll, "20 of 1000 MB are left"),
            (
                Question::Cutover,
                Problem::TakesAll,
                "20 of 1000 MB are left",
            ),
            (
                Question::Commit,
                Problem::TakesAll,
                "20 of 1000 MB are left",
            ),
            (Question::Stage, Problem::GivesUp, "says: no room"),
            (Question::Cutover, Problem::GivesUp, "says: no room"),
            (Question::Commit, Problem::GivesUp, "says: no room"),
            (Question::Stage, Problem::Crashes, "closed the connection"),
            (Question::Cutover, Problem::Crashes, "closed the connection"),
            (Question::Commit, Problem::Crashes, "closed the connection"),
        ] {
            let case = format!("{problem:?} at {when:?}");
            let mut host = server.host();
            if problem == Problem::Hangs {
                match when {
                    Question::Stage => host.limits.standstill = short,
                    Question::Cutover => host.limits.outage = short,
                    _ => host.limits.takeover = short,
                }
            }
            let left = Arc::new(AtomicU64::new(500));
            host.memory = with_left(1_000, &left);
            let new = idle_process();
            let pid = new.id();
            host.new = Some(new);
            let is_done = move |question: &Question, mut link: &UnixStream| {
                if *question != when {
                    return true;
                }
                match problem {
                    Problem::Hangs | Problem::TakesAll => {
                        if problem == Problem::TakesAll {
                            left.store(20, Ordering::Relaxed);
                        }
                        // This comes to an end when the old process closes the connection.
                        let _ = link.read(&mut [0]);
                        // If the new one might have begun to serve, it must be gone before the old one goes on.
                        assert!(when != Question::Commit || !kill("-0", pid));
                    }
                    Problem::GivesUp => {
                        let _ = Answer::Failed("no room").write(&mut link);
                    }
                    Problem::Crashes => assert!(kill("-9", pid)),
                }
                false
            };
            let (sent, ended) = server.try_upgrade(host, is_done).await;
            let error = sent.unwrap_err();
            assert!(error.contains(why), "{case}: {error}");
            assert_eq!(ended.is_some(), problem == Problem::Crashes, "{case}");
            assert!(!kill("-0", pid), "{case}: the new process is still there");
            server.is_as_before();
        }
        server.end();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_reason_comes_from_the_shard_that_knows_it() {
        let mut shards = Shards::new(3, &unlimited());
        let (report, reports) = mpsc::unbounded_channel();
        shards.reports = reports;
        let closed = |shard: usize| Err(format!("shard {shard}: {}", wire::CLOSED));
        let told = Err("shard 0: the new process says: no room".to_owned());
        for said in [Ok(()), closed(2), Ok(()), closed(1), told.clone()] {
            report.send(said).unwrap();
        }
        assert_eq!(shards.all_done().await, told);
        // Nobody knows more this time.
        report.send(closed(1)).unwrap();
        assert_eq!(shards.all_done().await, closed(1));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn nobody_can_write_while_the_new_process_takes_over() {
        let server = Server::start("outage");
        let mut client = server.connect();
        for key in ["a", "b"] {
            assert_eq!(client.ask(&format!("SET {key} 1")), "+OK");
        }
        let mut other = server.connect();
        assert_eq!(other.ask("PING"), "+PONG");
        let port = server.port;
        let (keep, kept) = std::sync::mpsc::channel();
        let is_done = move |question: &Question, _: &UnixStream| {
            if *question == Question::Commit {
                for key in ["a", "b"] {
                    let reply = client.ask(&format!("SET {key} 2"));
                    assert!(reply.starts_with("-LOADING"), "{reply}");
                    assert_eq!(client.ask(&format!("GET {key}")), "$1");
                    assert_eq!(client.line().unwrap(), "1");
                }
                // Whoever comes now is not turned away, but nobody has time for them yet.
                let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
                let mut late = Client(BufReader::new(stream));
                late.send("PING");
                late.wait_at_most(Duration::from_millis(200));
                assert!(late.line().is_err());
                keep.send(late).unwrap();
            }
            true
        };
        let mut host = server.host();
        host.new = Some(idle_process());
        let (sent, ended) = server.try_upgrade(host, is_done).await;
        assert_eq!((sent, ended), (Ok(()), None));

        let mut late = kept.recv().unwrap();
        late.wait_at_most(Duration::from_secs(20));
        assert_eq!(late.line().unwrap(), "+PONG");
        assert_eq!(other.ask("SET a 3"), "+OK");
        drop((late, other));
        server.is_as_before();
        server.end();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_new_process_that_says_that_it_is_at_work_is_not_too_slow() {
        let server = Server::start("slow");
        let mut is_first = true;
        let is_done = move |_: &Question, mut link: &UnixStream| {
            if std::mem::take(&mut is_first) {
                for _ in 0..25 {
                    std::thread::sleep(Duration::from_millis(100));
                    Answer::Busy.write(&mut link).unwrap();
                }
            }
            true
        };
        let mut host = server.host();
        host.new = Some(idle_process());
        host.limits.standstill = Duration::from_secs(1);
        let (sent, _) = server.try_upgrade(host, is_done).await;
        assert_eq!(sent, Ok(()));
        server.end();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_program_that_does_not_connect_is_ended() {
        let server = Server::start("programs");
        let shell = |script: &str| Program {
            path: "/bin/sh".into(),
            args: vec!["-c".into(), script.into()],
        };
        let missing = Program {
            path: server.dir.join("missing"),
            args: Vec::new(),
        };
        let fail_with = async |program: &Program| {
            let stopped = server.stop.subscribe();
            let ended = upgrade(&server.handles, Some(program), stopped).await;
            assert!(!server.dir.join("socket").exists());
            ended.unwrap_err()
        };
        let why = fail_with(&missing).await;
        assert!(why.contains("cannot start"), "{why}");
        let why = fail_with(&shell("exit 3")).await;
        let expected = format!("{GONE} (it has ended by itself: exit status: 3)");
        assert_eq!(why, expected);
        server.is_as_before();

        // Its process id is in this file.
        let file = server.dir.join("pid");
        let hangs = shell(&format!("echo $$ > {}; exec sleep 60", file.display()));
        let stop = async {
            let is_there = |pid: String| pid.ends_with('\n');
            while !std::fs::read_to_string(&file).is_ok_and(is_there) {
                sleep(LOOK).await;
            }
            server.stop.send_replace(true);
        };
        let (why, ()) = tokio::join!(fail_with(&hangs), stop);
        assert!(why.contains("wants to stop the server"), "{why}");
        let pid = std::fs::read_to_string(&file).unwrap();
        assert!(!kill("-0", pid.trim().parse().unwrap()));
        server.is_as_before();
        server.end();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_save_that_is_running_comes_to_its_end_first() {
        let server = Server::start("save");
        let persist = server.handles.persist.clone().unwrap();
        let save = persist.try_begin_save().unwrap();
        let mut host = server.host();
        {
            let mut free = pin!(host.keep_the_data_dir_free());
            let is_early = timeout(LOOK * 5, &mut free).await.is_ok();
            assert!(!is_early, "it is not over yet");
            drop(save);
            let latch = free.await.unwrap();
            assert!(latch.is_some());
            assert!(persist.try_begin_save().is_none(), "no other one now");
        }
        let save = persist.try_begin_save().unwrap();
        server.stop.send_replace(true);
        let why = host.keep_the_data_dir_free().await.unwrap_err();
        assert!(why.contains("wants to stop the server"), "{why}");
        drop(save);
        server.end();
    }
}
