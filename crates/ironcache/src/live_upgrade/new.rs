// SPDX-License-Identifier: MIT OR Apache-2.0
//! The new process of a live upgrade, until it serves.
//!
//! Every shard gets its data before it does anything else, so all of that happens on the thread of the shard, and
//! just blocks it. If something goes wrong the process ends: the old one is still there, and has everything.

use std::io::{self, Read as _, Write as _};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use std::time::Duration;

use ironcache_config::Config;
use ironcache_env::{Clock as _, SystemEnv};
use ironcache_runtime::bootstrap::AcceptGate;
use ironcache_server::dispatch::ServerContext;
use ironcache_storage::{Keyspace as _, Store as _, UnixMillis};
use tokio::sync::watch;

use super::oom;
use super::save::{ShardSave, TakeoverSave};
use super::wire::{Answer, Message, Reader, Setting, introduction};
use crate::persist::PersistState;
use crate::serve::ShardStoreImpl;

/// While a shard writes its files, the old process hears from it this often.
const SIGN_OF_LIFE: Duration = Duration::from_secs(1);

/// The old process ends as soon as it has heard that this one is ready. This is how long this one waits for that.
const END_OF_THE_OLD: Duration = Duration::from_secs(10);

/// How far a new process is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// It gets the data. The old one serves.
    Arriving,
    /// It ends, and the old one goes on.
    GivenUp,
    /// The old one has told it to take over. There is no way back.
    Committed,
    /// It serves.
    Done,
}

/// What the shards and the main thread of a new process have in common until it serves.
#[derive(Debug)]
pub struct Arrival {
    /// Where the old process waits.
    socket: PathBuf,
    /// Everything that comes after the data is done by all shards together.
    meeting: Barrier,
    /// Closed until this process serves.
    gate: AcceptGate,
    save: Option<TakeoverSave>,
    /// What [`oom::goes_first`] has returned.
    oom_before: Option<String>,
    state: watch::Sender<State>,
}

impl Arrival {
    /// Prepare it, before the shards are there. `None`: this is not a new process of a live upgrade.
    ///
    /// # Errors
    ///
    /// There is a data dir, and it cannot be used.
    pub fn begin(
        config: &Config,
        persist: Option<&Arc<PersistState>>,
        gate: &AcceptGate,
    ) -> Result<Option<Arc<Self>>, String> {
        let Some(socket) = config.handoff_socket.clone() else {
            return Ok(None);
        };
        if !super::is_new_process(config) {
            return Ok(None);
        }
        let save = persist.map(TakeoverSave::begin).transpose()?;
        Ok(Some(Arc::new(Arrival {
            socket,
            meeting: Barrier::new(config.shards.max(1)),
            gate: gate.clone(),
            save,
            oom_before: oom::goes_first(),
            state: watch::channel(State::Arriving).0,
        })))
    }

    /// Get the data of `shard` from the old process, and take over from it, together with all the other shards.
    /// This is the first thing that the shard does, and it blocks its thread.
    ///
    /// It only returns if this process serves now. If anything goes wrong, the process ends.
    pub fn take_over(&self, ctx: &ServerContext, shard: usize) {
        let number = shard as u32;
        let link = match connect(&self.socket, number) {
            Ok(link) => link,
            Err(e) => {
                let socket = self.socket.display();
                self.give_up(shard, &format!("cannot connect to {socket}: {e}"));
            }
        };
        {
            let store = crate::coordinator::this_shards_store(ctx);
            let mut store = store.borrow_mut();
            let save = self.save.as_ref().map(|save| save.of_shard(number));
            if let Err(why) = receive(&link, &mut store, &super::settings(ctx), save) {
                // The old process logs it, too.
                let _ = Answer::Failed(&why).write(&mut &link);
                self.give_up(shard, &why);
            }
        }

        // Every shard has been told to take over once all of them are here.
        if self.meeting.wait().is_leader() {
            if !self.step(State::Arriving, State::Committed) {
                // The main thread was faster: this process was told to stop.
                std::process::exit(1);
            }
            if let Some(save) = &self.save {
                save.commit(UnixMillis(SystemEnv::new().now_unix_millis()));
            }
            if let Some(before) = &self.oom_before {
                oom::is_needed(before);
            }
        }
        self.meeting.wait();
        // Whether the old process still gets that does not matter. It does not serve any more, and if it does not
        // want this one to do so, it ends it. So if it is gone, that is because it has crashed.
        let _ = Answer::Done.write(&mut &link);
        wait_for_the_end(&link);
        if self.meeting.wait().is_leader() {
            self.gate.open();
            self.step(State::Committed, State::Done);
            tracing::info!("ironcache: this process has taken over from the old one");
        }
    }

    /// Wait until this process serves. That is for the main thread, which hears by `stopped` if somebody wants to
    /// stop the server meanwhile. If it does not serve by then it never will, and the process ends here.
    pub async fn wait(&self, mut stopped: watch::Receiver<bool>) {
        let mut state = self.state.subscribe();
        let is_unwanted = tokio::select! {
            biased;
            _ = state.wait_for(|state| *state == State::Done) => false,
            _ = stopped.wait_for(|stopped| *stopped) => true,
        };
        if is_unwanted {
            if self.step(State::Arriving, State::GivenUp) {
                tracing::info!("ironcache: told to stop before this process has taken over");
                std::process::exit(1);
            }
            let _ = state.wait_for(|state| *state == State::Done).await;
        }
        // There is nobody else on this thread who could be in a hurry.
        if let Some(save) = &self.save {
            save.end();
        }
    }

    /// Go from one state to another. Returns whether that was possible.
    fn step(&self, from: State, to: State) -> bool {
        self.state.send_if_modified(|state| {
            let is_there = *state == from;
            if is_there {
                *state = to;
            }
            is_there
        })
    }

    /// End the process, because something is wrong with `shard`. The other shards can't go on without it.
    fn give_up(&self, shard: usize, why: &str) -> ! {
        // One of them is enough in the log: if the old process ends this, that is news for all of them.
        if self.step(State::Arriving, State::GivenUp) {
            tracing::error!(
                shard,
                %why,
                "ironcache: this process cannot take over, and ends; the old one goes on"
            );
        }
        std::process::exit(1)
    }
}

/// Open the connection for the data of `shard`.
fn connect(socket: &std::path::Path, shard: u32) -> io::Result<UnixStream> {
    let mut link = UnixStream::connect(socket)?;
    link.write_all(&introduction(shard))?;
    Ok(link)
}

/// Put everything that the old process sends into `store`, and into files if there is a `save`. This ends when it
/// tells this process to take over.
///
/// # Errors
///
/// Why this process cannot do that.
pub(super) fn receive(
    link: &UnixStream,
    store: &mut ShardStoreImpl,
    ours: &[Setting],
    mut save: Option<ShardSave<'_>>,
) -> Result<(), String> {
    let clock = SystemEnv::new();
    let now = || UnixMillis(clock.now_unix_millis());
    let answer = |answer: Answer<'_>| {
        let written = answer.write(&mut &*link);
        written.map_err(|e| format!("cannot answer the old process: {e}"))
    };
    let mut reader = Reader::new(link);
    must_be_the_same(&reader.greeting()?, ours)?;
    answer(Answer::Done)?;
    loop {
        let is_last = match reader.message()? {
            Message::Put(db, object) => {
                store.insert_object(db, object);
                continue;
            }
            Message::Gone(db, key) => {
                store.delete(db, &key, now());
                continue;
            }
            Message::Emptied(db) => {
                store.flush_db(db);
                continue;
            }
            Message::Stage => false,
            Message::Cutover => true,
            Message::Commit => {
                if let Some(save) = save {
                    save.end(store);
                }
                return Ok(());
            }
        };
        if let Some(save) = &mut save {
            let mut heard = clock.now();
            save.save(store, is_last, now(), || {
                let time = clock.now();
                if time.saturating_duration_since(heard) >= SIGN_OF_LIFE {
                    heard = time;
                    // If this fails, so does the answer.
                    let _ = answer(Answer::Busy);
                }
            })?;
        }
        answer(Answer::Done)?;
    }
}

/// Compare the settings of the old process with `ours`.
fn must_be_the_same(theirs: &[Setting], ours: &[Setting]) -> Result<(), String> {
    for (name, ours) in ours {
        let theirs = theirs.iter().find(|(theirs, _)| theirs == name);
        let theirs = theirs.map_or("unknown", |(_, value)| value.as_str());
        if theirs != ours {
            return Err(format!(
                "\"{name}\" is {theirs} in the old process and {ours} in this one, and only a restart can \
                 change that"
            ));
        }
    }
    Ok(())
}

/// Wait until the old process has let go of the connection. From then on it does not answer anybody any more.
fn wait_for_the_end(mut link: &UnixStream) {
    let ended = link
        .set_read_timeout(Some(END_OF_THE_OLD))
        .and_then(|()| link.read(&mut [0]));
    if let Err(e) = ended {
        // Any other error means that it is gone.
        if matches!(
            e.kind(),
            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
        ) {
            tracing::warn!("ironcache: the old process does not end; this one serves anyway");
        }
    }
}
