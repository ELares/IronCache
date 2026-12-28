// SPDX-License-Identifier: MIT OR Apache-2.0
//! For tests that want to know what is written into the log.

use std::io::{Result, Write};
use std::sync::{Arc, Mutex};

use tracing::subscriber::DefaultGuard;

/// What a thread has written into the log ([`begin_log`]).
#[derive(Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<u8>>>);

impl Log {
    pub(crate) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
}

/// From now on until the guard is dropped, the log gets what this thread writes.
pub(crate) fn begin_log() -> (DefaultGuard, Log) {
    let log = Log::default();
    let writer = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .finish();
    (tracing::subscriber::set_default(subscriber), log)
}

/// Do this, and return with its result what it has written into the log. What other threads write is not in there.
pub(crate) fn log_of<T>(work: impl FnOnce() -> T) -> (T, String) {
    let (_guard, log) = begin_log();
    let result = work();
    (result, log.text())
}
