// SPDX-License-Identifier: MIT OR Apache-2.0
//! Signals that reach a program before it can handle them.

use std::io;
use std::os::raw::c_int;
use std::{mem, ptr};

/// Do `work` while this process ignores `signal`. A program that it starts meanwhile ignores the signal, too, until it
/// has a handler of its own. Without this, a signal that comes before that would end the program.
///
/// If this process has a handler for the signal, it has it again afterwards. Signals that came meanwhile are gone.
///
/// # Errors
///
/// There is no such signal, or it cannot be ignored. Then `work` is not done.
pub fn while_ignoring<T>(signal: c_int, work: impl FnOnce() -> T) -> io::Result<T> {
    // SAFETY: this is a C struct, and all zeros are valid: no flags, and no other signals held back.
    let mut ignored: libc::sigaction = unsafe { mem::zeroed() };
    ignored.sa_sigaction = libc::SIG_IGN;
    let mut before = ignored;
    // SAFETY: both structs are valid for the whole call.
    if unsafe { libc::sigaction(signal, &raw const ignored, &raw mut before) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let _before = Before { signal, before };
    Ok(work())
}

/// What this process does with a signal. It does it again when this goes away.
struct Before {
    signal: c_int,
    before: libc::sigaction,
}

impl Drop for Before {
    fn drop(&mut self) {
        // SAFETY: the struct is valid for the whole call, and it is what the system itself has said about this signal.
        // So a handler in it is one that was there before.
        unsafe { libc::sigaction(self.signal, &raw const self.before, ptr::null_mut()) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt as _;
    use std::process::{Command, ExitStatus};
    use std::sync::atomic::{AtomicU32, Ordering};

    static HEARD: AtomicU32 = AtomicU32::new(0);

    extern "C" fn hear(_: c_int) {
        HEARD.fetch_add(1, Ordering::Relaxed);
    }

    /// A program that gets the signal as soon as it has been started.
    fn program() -> ExitStatus {
        Command::new("/bin/sh")
            .args(["-c", "kill -USR2 $$; exit 7"])
            .status()
            .unwrap()
    }

    #[test]
    fn a_program_that_is_started_ignores_the_signal_and_this_process_only_for_that_time() {
        let handler: extern "C" fn(c_int) = hear;
        // SAFETY: the handler only adds to a number, which is allowed at any time.
        unsafe { libc::signal(libc::SIGUSR2, handler as libc::sighandler_t) };
        // SAFETY: this only takes a number. The process has a handler for the signal, or ignores it.
        let send = || unsafe { libc::raise(libc::SIGUSR2) };

        send();
        assert_eq!(HEARD.load(Ordering::Relaxed), 1);
        assert_eq!(program().signal(), Some(libc::SIGUSR2));
        let how = while_ignoring(libc::SIGUSR2, || {
            send();
            program()
        });
        assert_eq!(how.unwrap().code(), Some(7));
        assert_eq!(HEARD.load(Ordering::Relaxed), 1);

        send();
        assert_eq!(HEARD.load(Ordering::Relaxed), 2);
        assert_eq!(program().signal(), Some(libc::SIGUSR2));
        let not_done = while_ignoring(libc::SIGKILL, || panic!("nobody can ignore this"));
        assert!(not_done.is_err());
    }
}
