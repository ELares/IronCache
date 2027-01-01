// SPDX-License-Identifier: MIT OR Apache-2.0
//! How much processor time this process has used.

use core::time::Duration;

/// How long the processors have worked for this process since its start: in its own code, and in the system for it. All of its
/// threads count, also those that have ended. Zero if the system does not say.
#[must_use]
pub fn cpu_time() -> (Duration, Duration) {
    #[cfg(unix)]
    {
        // SAFETY: all of it are numbers, and `getrusage` only writes to the `rusage` that it gets a pointer to.
        let used = unsafe {
            let mut used: libc::rusage = core::mem::zeroed();
            // It only fails if it is asked for something that it does not know. Then these are still zeros.
            libc::getrusage(libc::RUSAGE_SELF, &raw mut used);
            used
        };
        let time = |part: libc::timeval| {
            Duration::new(part.tv_sec as u64, 0)
                .saturating_add(Duration::from_micros(part.tv_usec as u64))
        };
        (time(used.ru_utime), time(used.ru_stime))
    }
    #[cfg(not(unix))]
    (Duration::ZERO, Duration::ZERO)
}

#[cfg(all(test, unix))]
mod tests {
    use super::cpu_time;
    use core::time::Duration;
    use std::io::Read as _;

    /// Whether work in this program counts as its own, and work that the system does for it as that of the system.
    #[test]
    fn work_counts_where_it_is_done() {
        let used_by = |mut work: Box<dyn FnMut()>| {
            let before = cpu_time();
            let mut used = (Duration::ZERO, Duration::ZERO);
            while used.0 + used.1 < Duration::from_millis(200) {
                work();
                let now = cpu_time();
                used = (now.0.abs_diff(before.0), now.1.abs_diff(before.1));
            }
            used
        };
        let mut number = 1_u64;
        let (user, system) = used_by(Box::new(move || {
            for _ in 0..100_000 {
                number = std::hint::black_box(number.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 1);
            }
        }));
        assert!(user > system * 2, "{user:?} {system:?}");

        // Nearly all of the work is that the system fills so many bytes with zeros.
        let mut zeros = std::fs::File::open("/dev/zero").unwrap();
        let mut place = vec![0; 1 << 20];
        let (user, system) = used_by(Box::new(move || zeros.read_exact(&mut place).unwrap()));
        assert!(system > user * 2, "{user:?} {system:?}");
    }
}
