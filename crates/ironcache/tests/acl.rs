// SPDX-License-Identifier: MIT OR Apache-2.0
//! End-to-end ACL tests (#106): boot the REAL server over real sockets and drive the wire to
//! prove the production ACL model -- named users, per-command + per-key authorization, the
//! default-user backward-compatibility posture, `AUTH <user> <pass>`, the `ACL` admin family, and
//! the aclfile load/save round trip.
//!
//! These assert the value the ACL engine adds end-to-end (not just the unit level): an ACL-governed
//! user `+get ~k:*` can GET `k:1` but is `-NOPERM` on SET and on a foreign key; the default user
//! (no requirepass, no aclfile) keeps full access byte-identical; the legacy `AUTH <pass>` path
//! still works; `-@dangerous` blocks FLUSHALL/CONFIG/SHUTDOWN while GET/SET still run; a disabled
//! user cannot AUTH; and an aclfile survives a SAVE -> reboot -> the user is back.

use ironcache::test_support::{
    run_server_for_test, run_server_with_aclfile_for_test, run_server_with_auth_for_test,
};
use ironcache_runtime::test_ports::free_port;
use std::future::Future;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

// jemalloc as this test binary's global allocator, mirroring the server binary.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

ironcache::also_with_io_uring!(
    a_listener_is_disconnected_when_it_loses_its_channel_or_its_user,
    a_waiting_client_gets_nothing_its_user_may_no_longer_have,
    a_new_user_of_the_same_name_does_not_inherit_the_connections_of_the_old_one,
    a_listener_gets_nothing_that_is_published_after_it_lost_the_channel,
);

/// Connect with a few short retries (the shards bind asynchronously after `run_server`).
async fn connect_retry(port: u16) -> TcpStream {
    for _ in 0..50 {
        if let Ok(s) = TcpStream::connect(("127.0.0.1", port)).await {
            let _ = s.set_nodelay(true);
            return s;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("server never came up on port {port}");
}

/// Encode a RESP2 command array from string args.
fn encode_args(args: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
    }
    out
}

/// Send one command and read ONE socket read of the reply as a String. The ACL replies here are
/// small (a status line, a short error, a few-element array), so a single read captures them.
async fn cmd(client: &mut TcpStream, args: &[&str]) -> String {
    client.write_all(&encode_args(args)).await.unwrap();
    read(client).await
}

/// ONE socket read, as text; empty when the server closed the connection.
async fn read(client: &mut TcpStream) -> String {
    let mut buf = [0u8; 4096];
    let n = tokio::time::timeout(Duration::from_secs(10), client.read(&mut buf))
        .await
        .expect("nothing arrived in time")
        .unwrap();
    String::from_utf8_lossy(&buf[..n]).into_owned()
}

/// Run `test` on a server that has these `users` (the text of its aclfile) and this `requirepass`.
fn with_server<F: Future<Output = ()>>(
    shards: usize,
    users: &str,
    requirepass: Option<&str>,
    test: impl FnOnce(u16) -> F,
) {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let aclfile = std::env::temp_dir().join(format!("ironcache-acl-{port}.acl"));
        std::fs::write(&aclfile, users).unwrap();
        let server = ironcache::serve::run_server(&ironcache_config::Config {
            port,
            shards,
            aclfile: Some(aclfile.clone()),
            requirepass: requirepass.map(|p| ironcache_config::sha256_hex(p.as_bytes())),
            ..ironcache_config::Config::default()
        })
        .unwrap();
        test(port).await;
        server.shutdown_and_join().unwrap();
        let _ = std::fs::remove_file(&aclfile);
    });
}

/// A connection that is logged in as `user` with the password `pw`.
/// Read replies until one ends in `end`, all of a pipeline for example.
async fn read_until(client: &mut TcpStream, end: &str) -> String {
    let mut all = String::new();
    while !all.ends_with(end) {
        let more = read(client).await;
        assert!(!more.is_empty(), "closed after {all:?}, before {end:?}");
        all += &more;
    }
    all
}

async fn login(port: u16, user: &str) -> TcpStream {
    let mut c = connect_retry(port).await;
    assert_eq!(cmd(&mut c, &["AUTH", user, "pw"]).await, "+OK\r\n");
    c
}

/// Send `line` (words separated by spaces) and check how the reply starts.
async fn expect(client: &mut TcpStream, line: &str, start: &str) {
    let words: Vec<&str> = line.split(' ').collect();
    let reply = cmd(client, &words).await;
    assert!(reply.starts_with(start), "{line}: {reply:?}");
}

fn rt() -> (tokio::runtime::Runtime, tokio::task::LocalSet) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let local = tokio::task::LocalSet::new();
    (rt, local)
}

/// (1) A NON-DEFAULT user `+get ~k:*` can GET `k:1`, but is `-NOPERM` on SET (command denied) and
/// `-NOPERM` on GET of a foreign key `other:1` (key denied). Proves BOTH the per-command and the
/// per-key check fire over the wire, and that a read it IS allowed still works. Single shard so the
/// keys are home-owned and the reply is clean.
#[test]
fn nondefault_user_command_and_key_enforcement() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        // default (no requirepass, no aclfile) has full access: create the narrowed app user.
        assert_eq!(
            cmd(
                &mut c,
                &["ACL", "SETUSER", "app", "on", ">pw", "~k:*", "+get"]
            )
            .await,
            "+OK\r\n"
        );

        // Authenticate AS app on a fresh connection (so the cached identity is the narrowed user).
        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "app", "pw"]).await, "+OK\r\n");

        // GET k:1 is allowed (command +get AND key ~k:*) -> nil (empty keyspace).
        assert_eq!(cmd(&mut a, &["GET", "k:1"]).await, "$-1\r\n");

        // SET is NOT granted -> NOPERM command.
        let set = cmd(&mut a, &["SET", "k:1", "v"]).await;
        assert!(
            set.starts_with("-NOPERM") && set.contains("run the 'set' command"),
            "SET must be NOPERM (command denied), got {set:?}"
        );

        // GET of a key OUTSIDE ~k:* -> NOPERM key (command is allowed, the key is not).
        let other = cmd(&mut a, &["GET", "other:1"]).await;
        assert!(
            other.starts_with("-NOPERM") && other.contains("access a key"),
            "GET other:1 must be NOPERM (key denied), got {other:?}"
        );

        // It may only GET, so it cannot even ask who it is. A subcommand is called by its full name.
        let acl_self = cmd(&mut a, &["ACL", "WHOAMI"]).await;
        assert!(
            acl_self.starts_with("-NOPERM") && acl_self.contains("run the 'acl|whoami' command"),
            "app must be NOPERM on ACL WHOAMI, got {acl_self:?}"
        );

        // The default (admin) connection sees the narrowed user via WHOAMI of its own identity.
        assert_eq!(cmd(&mut c, &["ACL", "WHOAMI"]).await, "$7\r\ndefault\r\n");

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (2) DEFAULT user with NO requirepass + NO aclfile = byte-identical legacy posture: every
/// connection is the implicit all-permissive default with full access, ACL is inactive, and a bare
/// `AUTH x` against the password-less default replies the Redis `ERR ... no password is set` (NOT a
/// silent success). WHOAMI is `default`.
#[test]
fn default_no_config_is_byte_identical_full_access() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        // Full access with no AUTH at all (byte-identical to today).
        assert_eq!(cmd(&mut c, &["SET", "k", "v"]).await, "+OK\r\n");
        assert_eq!(cmd(&mut c, &["GET", "k"]).await, "$1\r\nv\r\n");
        assert_eq!(cmd(&mut c, &["FLUSHALL"]).await, "+OK\r\n");
        assert_eq!(cmd(&mut c, &["ACL", "WHOAMI"]).await, "$7\r\ndefault\r\n");

        // A bare AUTH against the password-less default is the Redis-faithful ERR (NOT a silent
        // success): "AUTH <password> called without any password configured for the default user".
        let auth = cmd(&mut c, &["AUTH", "anything"]).await;
        assert!(
            auth.starts_with("-ERR") && auth.contains("without any password configured"),
            "AUTH on a password-less default must be the no-password ERR, got {auth:?}"
        );

        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (3) LEGACY requirepass compatibility: with a `requirepass` set, `AUTH <pass>` authenticates the
/// default user with full access (the single-password path), and a wrong password is `-WRONGPASS`.
#[test]
fn requirepass_auth_compat_full_access() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_with_auth_for_test(port, 1, "s3cr3t");
        let mut c = connect_retry(port).await;

        // Unauthenticated keyed command -> NOAUTH (the existing gate).
        let pre = cmd(&mut c, &["GET", "k"]).await;
        assert!(
            pre.starts_with("-NOAUTH"),
            "unauth GET must be NOAUTH, got {pre:?}"
        );

        // Wrong password -> WRONGPASS.
        let wrong = cmd(&mut c, &["AUTH", "nope"]).await;
        assert!(
            wrong.starts_with("-WRONGPASS"),
            "bad AUTH must be WRONGPASS, got {wrong:?}"
        );

        // AUTH <pass> -> +OK, full access (default user with the password).
        assert_eq!(cmd(&mut c, &["AUTH", "s3cr3t"]).await, "+OK\r\n");
        assert_eq!(cmd(&mut c, &["SET", "k", "v"]).await, "+OK\r\n");
        assert_eq!(cmd(&mut c, &["GET", "k"]).await, "$1\r\nv\r\n");
        assert_eq!(cmd(&mut c, &["FLUSHALL"]).await, "+OK\r\n");

        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (4) `-@dangerous` carve-out over the wire: a user `+@all -@dangerous` can GET/SET but is NOPERM
/// on FLUSHALL / CONFIG / SHUTDOWN (the dangerous class), proving category enforcement AND that the
/// dangerous SHUTDOWN cannot exit the process from a locked-down user.
#[test]
fn dangerous_category_blocked_over_the_wire() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL",
                    "SETUSER",
                    "ops",
                    "on",
                    "nopass",
                    "~*",
                    "+@all",
                    "-@dangerous"
                ]
            )
            .await,
            "+OK\r\n"
        );

        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "ops", "x"]).await, "+OK\r\n");

        // Allowed: GET/SET.
        assert_eq!(cmd(&mut a, &["SET", "k", "v"]).await, "+OK\r\n");
        assert_eq!(cmd(&mut a, &["GET", "k"]).await, "$1\r\nv\r\n");

        // Denied (dangerous): FLUSHALL, CONFIG, SHUTDOWN.
        for danger in [
            vec!["FLUSHALL"],
            vec!["CONFIG", "GET", "maxmemory"],
            vec!["SHUTDOWN", "NOSAVE"],
        ] {
            let reply = cmd(&mut a, &danger).await;
            assert!(
                reply.starts_with("-NOPERM"),
                "{danger:?} must be NOPERM (@dangerous), got {reply:?}"
            );
        }

        // The server is still up (the locked-down SHUTDOWN did NOT exit it): the control
        // connection still serves.
        assert_eq!(cmd(&mut c, &["PING"]).await, "+PONG\r\n");

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (12) SORT/SORT_RO BY/GET external-key dereference gate (redis#10106). A `BY pat` with `*` or a
/// non-`#` `GET pat` reads keys that are NOT in the command key-spec, so the per-key ACL check
/// cannot see them. Redis 7.0 denies such a SORT unless the user has FULL key-read (allkeys). A
/// user scoped to `~ids*` (NOT allkeys): plain `SORT ids` / `SORT ids ALPHA` / `SORT ids BY nosort`
/// (no `*`) / `SORT ids GET #` are ALLOWED (no external deref); `SORT ids BY weight_*` and
/// `SORT ids GET data_*` are DENIED `-NOPERM ... access a key`. An allkeys (`~*`) user: all
/// ALLOWED. Covers both SORT and SORT_RO.
#[test]
fn sort_by_get_external_key_deref_gated_on_allkeys() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        // Seed a source list the scoped user is allowed to read (`ids` matches `~ids*`).
        assert_eq!(cmd(&mut c, &["RPUSH", "ids", "1", "2"]).await, ":2\r\n");

        // A user scoped to `~ids*` (NOT allkeys) with +sort +sort_ro.
        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL", "SETUSER", "sorter", "on", ">pw", "~ids*", "+sort", "+sort_ro"
                ]
            )
            .await,
            "+OK\r\n"
        );

        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "sorter", "pw"]).await, "+OK\r\n");

        // ALLOWED (no external-key deref): plain SORT, ALPHA, `BY nosort` (no `*`), `GET #`.
        for ok in [
            vec!["SORT", "ids"],
            vec!["SORT", "ids", "ALPHA"],
            vec!["SORT", "ids", "BY", "nosort"],
            vec!["SORT", "ids", "GET", "#"],
            vec!["SORT_RO", "ids"],
            vec!["SORT_RO", "ids", "BY", "nosort"],
            vec!["SORT_RO", "ids", "GET", "#"],
        ] {
            let reply = cmd(&mut a, &ok).await;
            assert!(
                reply.starts_with('*'),
                "{ok:?} must be ALLOWED (no external deref), got {reply:?}"
            );
        }

        // DENIED (BY/GET dereferences an external key the user is not allkeys for).
        for deny in [
            vec!["SORT", "ids", "BY", "weight_*"],
            vec!["SORT", "ids", "GET", "data_*"],
            vec!["SORT", "ids", "BY", "weight_*", "GET", "data_*->f"],
            vec!["SORT_RO", "ids", "BY", "weight_*"],
            vec!["SORT_RO", "ids", "GET", "data_*"],
        ] {
            let reply = cmd(&mut a, &deny).await;
            assert!(
                reply.starts_with("-NOPERM") && reply.contains("access a key"),
                "{deny:?} must be NOPERM (external-key deref under non-allkeys), got {reply:?}"
            );
        }

        // An ALLKEYS user (`~*`) may run the dereferencing forms (full key-read permission).
        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL", "SETUSER", "all", "on", ">pw", "~*", "+sort", "+sort_ro"
                ]
            )
            .await,
            "+OK\r\n"
        );
        let mut k = connect_retry(port).await;
        assert_eq!(cmd(&mut k, &["AUTH", "all", "pw"]).await, "+OK\r\n");
        for ok in [
            vec!["SORT", "ids", "BY", "weight_*"],
            vec!["SORT", "ids", "GET", "data_*"],
            vec!["SORT_RO", "ids", "GET", "data_*"],
        ] {
            let reply = cmd(&mut k, &ok).await;
            assert!(
                reply.starts_with('*'),
                "allkeys user must run {ok:?}, got {reply:?}"
            );
        }

        drop(k);
        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (13) ACL-OFF (no requirepass, no aclfile): the implicit default is allkeys, so SORT BY/GET runs
/// unchanged -- the deref gate is byte-identical when ACL is inactive.
#[test]
fn sort_by_get_deref_acl_off_unaffected() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        assert_eq!(cmd(&mut c, &["RPUSH", "ids", "1", "2"]).await, ":2\r\n");

        // No ACL configured -> the default connection is allkeys: the dereferencing forms run.
        for ok in [
            vec!["SORT", "ids", "BY", "weight_*"],
            vec!["SORT", "ids", "GET", "data_*"],
            vec!["SORT_RO", "ids", "GET", "data_*"],
        ] {
            let reply = cmd(&mut c, &ok).await;
            assert!(
                reply.starts_with('*'),
                "ACL-off (allkeys default) must run {ok:?}, got {reply:?}"
            );
        }

        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (14) SORT_RO is `@dangerous` (parity with Redis, which marks both SORT and SORT_RO dangerous):
/// a `+@all -@dangerous` user can GET/SET but is NOPERM on BOTH SORT and SORT_RO.
#[test]
fn sort_ro_is_dangerous() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL",
                    "SETUSER",
                    "ops",
                    "on",
                    "nopass",
                    "~*",
                    "+@all",
                    "-@dangerous"
                ]
            )
            .await,
            "+OK\r\n"
        );

        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "ops", "x"]).await, "+OK\r\n");

        // Both SORT and SORT_RO are @dangerous -> NOPERM (command denied).
        for danger in [vec!["SORT", "k"], vec!["SORT_RO", "k"]] {
            let reply = cmd(&mut a, &danger).await;
            assert!(
                reply.starts_with("-NOPERM") && reply.contains("command"),
                "{danger:?} must be NOPERM (@dangerous), got {reply:?}"
            );
        }

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (5) A DISABLED (`off`) user cannot AUTH: the AUTH attempt is `-WRONGPASS` (never revealing the
/// user is merely disabled). Re-enabling it (`on`) lets it AUTH.
#[test]
fn disabled_user_cannot_auth() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        assert_eq!(
            cmd(
                &mut c,
                &["ACL", "SETUSER", "svc", "off", ">pw", "~*", "+@all"]
            )
            .await,
            "+OK\r\n"
        );

        let mut a = connect_retry(port).await;
        let off = cmd(&mut a, &["AUTH", "svc", "pw"]).await;
        assert!(
            off.starts_with("-WRONGPASS"),
            "disabled user AUTH must be WRONGPASS, got {off:?}"
        );

        // Enable it; now AUTH works.
        assert_eq!(
            cmd(&mut c, &["ACL", "SETUSER", "svc", "on"]).await,
            "+OK\r\n"
        );
        assert_eq!(cmd(&mut a, &["AUTH", "svc", "pw"]).await, "+OK\r\n");

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (6) `ACL SETUSER` / `GETUSER` / `DELUSER` round trip over the wire, plus `USERS` reflecting the
/// add and remove, and the `default` user being undeletable.
#[test]
fn setuser_getuser_deluser_round_trip() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        assert_eq!(
            cmd(
                &mut c,
                &["ACL", "SETUSER", "app", "on", ">pw", "~k:*", "+get"]
            )
            .await,
            "+OK\r\n"
        );

        // GETUSER returns a map (flags, passwords, commands, keys, channels, selectors).
        let getuser = cmd(&mut c, &["ACL", "GETUSER", "app"]).await;
        assert!(
            getuser.starts_with('*') && getuser.contains("commands"),
            "GETUSER app must be a populated map-array, got {getuser:?}"
        );
        // GETUSER of an absent user is null.
        assert_eq!(cmd(&mut c, &["ACL", "GETUSER", "nope"]).await, "$-1\r\n");

        // USERS lists default + app.
        let users = cmd(&mut c, &["ACL", "USERS"]).await;
        assert!(
            users.contains("app") && users.contains("default"),
            "USERS must list app + default, got {users:?}"
        );

        // DELUSER removes app.
        assert_eq!(cmd(&mut c, &["ACL", "DELUSER", "app"]).await, ":1\r\n");

        // DELUSER default is refused.
        let del_default = cmd(&mut c, &["ACL", "DELUSER", "default"]).await;
        assert!(
            del_default.starts_with("-ERR") && del_default.contains("cannot be removed"),
            "DELUSER default must error, got {del_default:?}"
        );

        // An unknown subcommand is rejected.
        let bogus = cmd(&mut c, &["ACL", "NOPE"]).await;
        assert_eq!(bogus, "-ERR unknown subcommand 'NOPE'. Try ACL HELP.\r\n");

        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (7) ACLFILE round trip: boot with an aclfile holding a narrowed `app` user (and an all-
/// permissive default), prove the user was LOADED at boot (it can AUTH + is enforced), then add a
/// SECOND user live, `ACL SAVE` to the file, REBOOT the server pointed at the same file, and prove
/// BOTH users are back (the save persisted, the reload restored).
#[test]
fn aclfile_boot_load_save_reboot_round_trip() {
    let (r, local) = rt();
    local.block_on(&r, async {
        // A temp aclfile seeded with default + a narrowed app user.
        let dir = std::env::temp_dir().join(format!("ironcache-acl-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let aclfile = dir.join("users.acl");
        std::fs::write(
            &aclfile,
            "user default on nopass ~* &* +@all\nuser app on >pw ~app:* +get\n",
        )
        .unwrap();

        // Boot 1: the aclfile is loaded at boot.
        let port = free_port();
        let server = run_server_with_aclfile_for_test(port, 1, aclfile.clone());
        let mut c = connect_retry(port).await;

        // app was LOADED: it can AUTH and is enforced (+get ~app:*).
        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "app", "pw"]).await, "+OK\r\n");
        assert_eq!(cmd(&mut a, &["GET", "app:1"]).await, "$-1\r\n");
        let denied = cmd(&mut a, &["SET", "app:1", "v"]).await;
        assert!(
            denied.starts_with("-NOPERM"),
            "loaded app must be enforced, got {denied:?}"
        );
        drop(a);

        // Add a SECOND user live, then SAVE the registry to the aclfile.
        assert_eq!(
            cmd(
                &mut c,
                &["ACL", "SETUSER", "ops", "on", ">pw2", "~*", "+@all"]
            )
            .await,
            "+OK\r\n"
        );
        assert_eq!(cmd(&mut c, &["ACL", "SAVE"]).await, "+OK\r\n");

        drop(c);
        server.shutdown_and_join().unwrap();

        // The saved file must hold ops as a #digest (never the plaintext pw2).
        let saved = std::fs::read_to_string(&aclfile).unwrap();
        assert!(
            saved.contains("user ops"),
            "SAVE must persist ops, got {saved:?}"
        );
        assert!(
            !saved.contains("pw2"),
            "SAVE must NOT persist a plaintext password"
        );

        // Boot 2: a fresh server on the SAME aclfile must restore BOTH users.
        let port2 = free_port();
        let server2 = run_server_with_aclfile_for_test(port2, 1, aclfile.clone());
        let mut a2 = connect_retry(port2).await;
        assert_eq!(cmd(&mut a2, &["AUTH", "app", "pw"]).await, "+OK\r\n");
        drop(a2);
        let mut o2 = connect_retry(port2).await;
        assert_eq!(cmd(&mut o2, &["AUTH", "ops", "pw2"]).await, "+OK\r\n");
        // ops is +@all ~* -> full access.
        assert_eq!(cmd(&mut o2, &["SET", "any", "v"]).await, "+OK\r\n");

        drop(o2);
        server2.shutdown_and_join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// (8) F1 LIVE REVOCATION via `ACL SETUSER`: a connection authed as `app` (`+@all`) runs SET fine,
/// then an EXTERNAL `ACL SETUSER app -set` REVOKES that command. The app connection's VERY NEXT SET
/// must be `-NOPERM` immediately (the live revocation), where before the fix it stayed allowed until
/// the connection re-AUTHed or disconnected (fail-open).
#[test]
fn mid_session_setuser_revokes_live() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        assert_eq!(
            cmd(
                &mut c,
                &["ACL", "SETUSER", "app", "on", ">pw", "~*", "+@all"]
            )
            .await,
            "+OK\r\n"
        );

        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "app", "pw"]).await, "+OK\r\n");
        // SET works under +@all.
        assert_eq!(cmd(&mut a, &["SET", "k", "v"]).await, "+OK\r\n");

        // External revocation of SET on the control connection.
        assert_eq!(
            cmd(&mut c, &["ACL", "SETUSER", "app", "-set"]).await,
            "+OK\r\n"
        );

        // The app connection's NEXT SET is now NOPERM (revocation took effect live, no reconnect).
        let denied = cmd(&mut a, &["SET", "k", "v2"]).await;
        assert!(
            denied.starts_with("-NOPERM") && denied.contains("run the 'set' command"),
            "mid-session SETUSER -set must revoke live, got {denied:?}"
        );
        // A still-granted command (GET) keeps working: only SET was revoked.
        assert_eq!(cmd(&mut a, &["GET", "k"]).await, "$1\r\nv\r\n");

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (9) F1 LIVE REVOCATION via `ACL DELUSER`: a connection authed as `app`, then an external `ACL
/// DELUSER app` deletes the identity. The app connection is closed at once, as Redis kills the clients of
/// a deleted user. If one of its commands is there already, that does not run.
#[test]
fn mid_session_deluser_rejects_live() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        expect(&mut c, "ACL SETUSER app on >pw ~* +@all", "+OK").await;
        let mut a = login(port, "app").await;
        expect(&mut a, "GET k", "$-1").await;

        // External DELUSER on the control connection. The app connection does not have to send anything
        // to find out.
        expect(&mut c, "ACL DELUSER app", ":1").await;
        assert_eq!(read(&mut a).await, "");

        // Here the next command is there before the server gets to close the connection.
        expect(&mut c, "ACL SETUSER app on >pw ~* +@all", "+OK").await;
        let mut a = login(port, "app").await;
        let mut both = encode_args(&["ACL", "DELUSER", "app"]);
        both.extend(encode_args(&["SET", "k", "v"]));
        a.write_all(&both).await.unwrap();
        read_until(&mut a, ":1\r\n-NOAUTH Authentication required.\r\n").await;
        assert_eq!(read(&mut a).await, "");

        // The server itself is still up (the control connection still serves).
        expect(&mut c, "GET k", "$-1").await;

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (10) F1 DEFAULT-USER restricted mid-session: a no-requirepass connection is the all-permissive
/// implicit default (full access). An external `ACL SETUSER default -@dangerous` must take effect on
/// it LIVE -- its next FLUSHALL is denied -- even though it never AUTHed (it is still the `default`
/// identity, so the re-resolve picks up the new restriction). A still-permitted GET/SET keeps working.
#[test]
fn mid_session_default_restricted_live() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        // The connection has full access as the implicit default (never AUTHed).
        assert_eq!(cmd(&mut c, &["SET", "k", "v"]).await, "+OK\r\n");
        assert_eq!(cmd(&mut c, &["FLUSHALL"]).await, "+OK\r\n");

        // A SECOND connection narrows the default user (this could be the same admin in practice).
        let mut admin = connect_retry(port).await;
        assert_eq!(
            cmd(&mut admin, &["ACL", "SETUSER", "default", "-@dangerous"]).await,
            "+OK\r\n"
        );

        // The FIRST connection's next FLUSHALL is now denied live (it picked up the restriction by
        // re-resolving the `default` identity), while GET/SET still work.
        assert_eq!(cmd(&mut c, &["SET", "k", "v"]).await, "+OK\r\n");
        let denied = cmd(&mut c, &["FLUSHALL"]).await;
        assert!(
            denied.starts_with("-NOPERM"),
            "mid-session SETUSER default -@dangerous must restrict the live default, got {denied:?}"
        );

        drop(c);
        drop(admin);
        server.shutdown_and_join().unwrap();
    });
}

/// (11) F1 EXEC-TIME re-check: a permission revoked BETWEEN `MULTI` and `EXEC` (external `ACL
/// SETUSER`) is enforced at EXEC replay -- the now-forbidden command in the queued batch comes back
/// NOPERM in the EXEC array, while a still-permitted command in the same batch runs. Closes the
/// MULTI/EXEC revocation race.
#[test]
fn mid_session_setuser_rechecked_at_exec() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        assert_eq!(
            cmd(
                &mut c,
                &["ACL", "SETUSER", "app", "on", ">pw", "~*", "+@all"]
            )
            .await,
            "+OK\r\n"
        );

        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "app", "pw"]).await, "+OK\r\n");

        // Open a transaction and queue GET (read) + SET (write), both currently allowed.
        assert_eq!(cmd(&mut a, &["MULTI"]).await, "+OK\r\n");
        assert_eq!(cmd(&mut a, &["GET", "k"]).await, "+QUEUED\r\n");
        assert_eq!(cmd(&mut a, &["SET", "k", "v"]).await, "+QUEUED\r\n");

        // BETWEEN MULTI and EXEC, revoke SET externally.
        assert_eq!(
            cmd(&mut c, &["ACL", "SETUSER", "app", "-set"]).await,
            "+OK\r\n"
        );

        // EXEC re-checks ACL per queued command: GET still returns (nil), SET is NOPERM.
        let exec = cmd(&mut a, &["EXEC"]).await;
        assert!(
            exec.starts_with("*2\r\n"),
            "EXEC must return a 2-element array, got {exec:?}"
        );
        assert!(
            exec.contains("$-1\r\n"),
            "the GET element must still return nil, got {exec:?}"
        );
        assert!(
            exec.contains("-NOPERM") && exec.contains("run the 'set' command"),
            "the SET element must be NOPERM (revoked between MULTI and EXEC), got {exec:?}"
        );

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// The same when the commands of the transaction run on several shards, or on one other than the
/// client's own. They count as refused, and the others as commands that have run.
#[test]
fn rights_lost_before_exec_are_lost_on_every_shard() {
    let users = "user default on nopass ~* &* +@all\nuser app on >pw ~* &* +@all\n";
    with_server(4, users, None, |port| async move {
        let mut admin = connect_retry(port).await;
        for n in 0..8 {
            let mut app = login(port, "app").await;
            for keys in [vec!["a", "b", "c", "d"], vec!["a"]] {
                expect(&mut admin, "ACL SETUSER app ~* +set", "+OK").await;
                expect(&mut admin, "CONFIG RESETSTAT", "+OK").await;
                expect(&mut app, "MULTI", "+OK").await;
                for key in &keys {
                    expect(&mut app, &format!("SET {key} v"), "+QUEUED").await;
                    expect(&mut app, &format!("EXISTS {key}"), "+QUEUED").await;
                }
                let rule = ["-set", "resetkeys"][n % 2];
                expect(&mut admin, &format!("ACL SETUSER app {rule}"), "+OK").await;
                let exec = cmd(&mut app, &["EXEC"]).await;
                let (denied, found) = (exec.matches("-NOPERM").count(), exec.matches(":0").count());
                let commands = keys.len();
                let expected = [(commands, commands), (2 * commands, 0)][n % 2];
                assert_eq!((denied, found), expected, "{exec:?}");
                expect(&mut admin, "DBSIZE", ":0").await;
                let stats = cmd(&mut admin, &["INFO", "commandstats"]).await;
                let figures = |name: &str| {
                    let mut lines = stats.lines();
                    let line = lines.find_map(|line| line.strip_prefix(name)).unwrap();
                    let figures = line.split(',').map(|part| part.split_once('=').unwrap());
                    let figures = figures.filter(|(name, _)| name.ends_with("calls"));
                    figures.map(|(_, figure)| figure.parse().unwrap()).collect()
                };
                // How many have run, were refused, and have failed.
                let set: Vec<usize> = figures("cmdstat_set:");
                assert_eq!(set, [0, commands, 0], "{stats}");
                let exists: Vec<usize> = figures("cmdstat_exists:");
                assert_eq!(exists, [found, commands - found, 0], "{stats}");
            }
        }
    });
}

/// (14) PER-SUBCOMMAND ACL for CLUSTER (Redis 7 `+cluster|slots`): a user granted the read-only
/// cluster-introspection subcommands but `-@dangerous` can run CLUSTER SLOTS / SHARDS / NODES (the
/// ACL layer allows them -- NOT `-NOPERM`) yet is `-NOPERM` on every CLUSTER mutator (ADDSLOTS /
/// MEET / SETSLOT), and the NOPERM names the `cluster|<sub>` pair. The ACL check fires BEFORE the
/// handler, so the allowed reads need not succeed at the handler (this single node has cluster
/// support disabled); the assertion is purely "the ACL did/didn't deny".
#[test]
fn cluster_subcommand_acl_allows_reads_denies_mutators() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        // svc: the exact rule string from the feature spec.
        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL",
                    "SETUSER",
                    "svc",
                    "on",
                    "nopass",
                    "~*",
                    "resetchannels",
                    "+@read",
                    "+@write",
                    "+@connection",
                    "+@transaction",
                    "-@dangerous",
                    "+cluster|slots",
                    "+cluster|shards",
                    "+cluster|nodes",
                ]
            )
            .await,
            "+OK\r\n"
        );

        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "svc", "x"]).await, "+OK\r\n");

        // The granted read subcommands are NOT denied by ACL (reply is whatever the handler gives,
        // never `-NOPERM`). Case-insensitive: `cluster slots`, `CLUSTER Slots` enforce identically.
        for read in [
            vec!["CLUSTER", "SLOTS"],
            vec!["CLUSTER", "SHARDS"],
            vec!["CLUSTER", "NODES"],
            vec!["cluster", "slots"],
            vec!["CLUSTER", "Slots"],
        ] {
            let reply = cmd(&mut a, &read).await;
            assert!(
                !reply.starts_with("-NOPERM"),
                "{read:?} must be allowed by ACL (not NOPERM), got {reply:?}"
            );
        }

        // Every CLUSTER mutator is NOPERM, and the message names `cluster|<sub>`.
        for (mutator, token) in [
            (vec!["CLUSTER", "ADDSLOTS", "0"], "cluster|addslots"),
            (vec!["CLUSTER", "MEET", "127.0.0.1", "7000"], "cluster|meet"),
            (vec!["CLUSTER", "SETSLOT", "0", "STABLE"], "cluster|setslot"),
        ] {
            let reply = cmd(&mut a, &mutator).await;
            assert!(
                reply.starts_with("-NOPERM") && reply.contains(token),
                "{mutator:?} must be NOPERM naming {token:?}, got {reply:?}"
            );
        }

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (15) `+@all -@dangerous` CLUSTER parity (Redis 7): the carve-out leaves the read subcommand
/// (CLUSTER SLOTS, `@slow` only) RUNNABLE but denies the mutator (CLUSTER ADDSLOTS, `@admin` +
/// `@dangerous`). A bare `+cluster` user, by contrast, can run BOTH (a whole-command grant covers
/// every subcommand, Redis parity).
#[test]
fn cluster_all_minus_dangerous_and_bare_grant() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        // ops: +@all -@dangerous.
        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL",
                    "SETUSER",
                    "ops",
                    "on",
                    "nopass",
                    "~*",
                    "+@all",
                    "-@dangerous"
                ]
            )
            .await,
            "+OK\r\n"
        );
        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "ops", "x"]).await, "+OK\r\n");
        // CLUSTER SLOTS allowed (not NOPERM); CLUSTER ADDSLOTS denied.
        assert!(
            !cmd(&mut a, &["CLUSTER", "SLOTS"])
                .await
                .starts_with("-NOPERM")
        );
        let denied = cmd(&mut a, &["CLUSTER", "ADDSLOTS", "0"]).await;
        assert!(
            denied.starts_with("-NOPERM") && denied.contains("cluster|addslots"),
            "+@all -@dangerous must be NOPERM on CLUSTER ADDSLOTS, got {denied:?}"
        );

        // svc: a bare `+cluster` whole-command grant -> reads AND mutators both pass ACL.
        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL", "SETUSER", "svc", "on", "nopass", "~*", "-@all", "+cluster"
                ]
            )
            .await,
            "+OK\r\n"
        );
        let mut b = connect_retry(port).await;
        assert_eq!(cmd(&mut b, &["AUTH", "svc", "x"]).await, "+OK\r\n");
        assert!(
            !cmd(&mut b, &["CLUSTER", "SLOTS"])
                .await
                .starts_with("-NOPERM")
        );
        assert!(
            !cmd(&mut b, &["CLUSTER", "ADDSLOTS", "0"])
                .await
                .starts_with("-NOPERM"),
            "a bare +cluster grant must allow the mutator too (Redis parity)"
        );

        drop(a);
        drop(b);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (16) ACLFILE round trip with a `+cluster|slots` rule: boot with an aclfile that grants the
/// subcommand, prove it is enforced (CLUSTER SLOTS allowed, CLUSTER ADDSLOTS NOPERM), `ACL SAVE`,
/// REBOOT on the same file, and prove the rule survived (the `+cluster|slots` line persisted and
/// re-loaded with identical enforcement).
#[test]
fn cluster_subcommand_aclfile_round_trip() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let dir = std::env::temp_dir().join(format!("ironcache-aclsub-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let aclfile = dir.join("users.acl");
        std::fs::write(
            &aclfile,
            "user default on nopass ~* &* +@all\n\
             user svc on nopass ~* resetchannels -@all +@connection +cluster|slots\n",
        )
        .unwrap();

        let port = free_port();
        let server = run_server_with_aclfile_for_test(port, 1, aclfile.clone());
        let mut c = connect_retry(port).await;
        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "svc", "x"]).await, "+OK\r\n");
        assert!(
            !cmd(&mut a, &["CLUSTER", "SLOTS"])
                .await
                .starts_with("-NOPERM")
        );
        let denied = cmd(&mut a, &["CLUSTER", "ADDSLOTS", "0"]).await;
        assert!(
            denied.starts_with("-NOPERM") && denied.contains("cluster|addslots"),
            "loaded svc must be NOPERM on CLUSTER ADDSLOTS, got {denied:?}"
        );
        drop(a);

        // SAVE, reboot on the same file.
        assert_eq!(cmd(&mut c, &["ACL", "SAVE"]).await, "+OK\r\n");
        drop(c);
        server.shutdown_and_join().unwrap();

        let saved = std::fs::read_to_string(&aclfile).unwrap();
        assert!(
            saved.contains("+cluster|slots"),
            "SAVE must persist the subcommand rule, got {saved:?}"
        );

        let port2 = free_port();
        let server2 = run_server_with_aclfile_for_test(port2, 1, aclfile.clone());
        let mut a2 = connect_retry(port2).await;
        assert_eq!(cmd(&mut a2, &["AUTH", "svc", "x"]).await, "+OK\r\n");
        assert!(
            !cmd(&mut a2, &["CLUSTER", "SLOTS"])
                .await
                .starts_with("-NOPERM")
        );
        let denied2 = cmd(&mut a2, &["CLUSTER", "ADDSLOTS", "0"]).await;
        assert!(
            denied2.starts_with("-NOPERM") && denied2.contains("cluster|addslots"),
            "reloaded svc must still be NOPERM on CLUSTER ADDSLOTS, got {denied2:?}"
        );

        drop(a2);
        server2.shutdown_and_join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// (17) PER-SUBCOMMAND ACL for CONFIG + CLIENT (read-only monitoring user). A user
/// `-@dangerous +config|get +client|info +client|list` (dangerous denied FIRST, the read halves
/// re-granted -- last-match-wins) can run CONFIG GET, CLIENT INFO, and CLIENT LIST, but is `-NOPERM`
/// on CONFIG SET and on CLIENT KILL / PAUSE, with the NOPERM naming the `cmd|sub` pair. CLIENT LIST
/// is informational yet `@dangerous` in Redis (it leaks every client), so the EXPLICIT `+client|list`
/// is what re-allows it. Case-insensitive.
#[test]
fn config_client_subcommand_acl_allows_reads_denies_mutators() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL",
                    "SETUSER",
                    "mon",
                    "on",
                    "nopass",
                    "resetchannels",
                    "-@dangerous",
                    "+config|get",
                    "+client|info",
                    "+client|list",
                ]
            )
            .await,
            "+OK\r\n"
        );

        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "mon", "x"]).await, "+OK\r\n");

        // Granted reads are NOT denied by ACL (the handler runs; cluster mode is irrelevant here).
        // Case-insensitive: `config get` / `CONFIG Get` enforce identically.
        for read in [
            vec!["CONFIG", "GET", "maxmemory"],
            vec!["config", "get", "maxmemory"],
            vec!["CONFIG", "Get", "maxmemory"],
            vec!["CLIENT", "INFO"],
            vec!["CLIENT", "LIST"],
            vec!["client", "list"],
        ] {
            let reply = cmd(&mut a, &read).await;
            assert!(
                !reply.starts_with("-NOPERM"),
                "{read:?} must be allowed by ACL (not NOPERM), got {reply:?}"
            );
        }

        // Mutators / ungranted subs are NOPERM, naming `cmd|sub`.
        for (op, token) in [
            (vec!["CONFIG", "SET", "maxmemory", "100mb"], "config|set"),
            (vec!["CONFIG", "REWRITE"], "config|rewrite"),
            (vec!["CLIENT", "KILL", "ID", "999999"], "client|kill"),
            (vec!["CLIENT", "PAUSE", "1"], "client|pause"),
        ] {
            let reply = cmd(&mut a, &op).await;
            assert!(
                reply.starts_with("-NOPERM") && reply.contains(token),
                "{op:?} must be NOPERM naming {token:?}, got {reply:?}"
            );
        }

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (18) `+@all -@dangerous` CONFIG/CLIENT parity (Redis 7), proving each container's split is per
/// Redis tags. CONFIG: EVERY operative subcommand is `@dangerous`, so CONFIG GET *and* SET are
/// NOPERM, while CONFIG HELP (`@slow` only) is allowed. CLIENT: the reads (INFO/ID, not dangerous)
/// are allowed while the privileged controls (LIST/KILL, `@admin`+`@dangerous`) are NOPERM.
#[test]
fn config_client_all_minus_dangerous_split() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL",
                    "SETUSER",
                    "ops",
                    "on",
                    "nopass",
                    "~*",
                    "+@all",
                    "-@dangerous"
                ]
            )
            .await,
            "+OK\r\n"
        );
        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "ops", "x"]).await, "+OK\r\n");

        // CONFIG: GET is @dangerous -> NOPERM even though it is "a read"; HELP (@slow) is allowed.
        let cfg_get = cmd(&mut a, &["CONFIG", "GET", "maxmemory"]).await;
        assert!(
            cfg_get.starts_with("-NOPERM") && cfg_get.contains("config|get"),
            "+@all -@dangerous must deny CONFIG GET (it is @dangerous), got {cfg_get:?}"
        );
        assert!(
            !cmd(&mut a, &["CONFIG", "HELP"])
                .await
                .starts_with("-NOPERM"),
            "CONFIG HELP (@slow only) must be allowed under -@dangerous"
        );

        // CLIENT: the reads survive, the privileged controls are denied.
        assert!(
            !cmd(&mut a, &["CLIENT", "INFO"])
                .await
                .starts_with("-NOPERM")
        );
        assert!(!cmd(&mut a, &["CLIENT", "ID"]).await.starts_with("-NOPERM"));
        let cl_list = cmd(&mut a, &["CLIENT", "LIST"]).await;
        assert!(
            cl_list.starts_with("-NOPERM") && cl_list.contains("client|list"),
            "+@all -@dangerous must deny CLIENT LIST (@dangerous), got {cl_list:?}"
        );
        let cl_kill = cmd(&mut a, &["CLIENT", "KILL", "ID", "1"]).await;
        assert!(
            cl_kill.starts_with("-NOPERM") && cl_kill.contains("client|kill"),
            "+@all -@dangerous must deny CLIENT KILL, got {cl_kill:?}"
        );

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (19) Bare `+config` / `+client` whole-command grants cover EVERY subcommand (Redis parity): a
/// `-@all +config` user runs CONFIG GET *and* CONFIG SET; a `-@all +client` user runs CLIENT INFO
/// *and* CLIENT KILL. (None is `-NOPERM`; a container grant is not narrowed by the subcommand table.)
#[test]
fn config_client_bare_grant_allows_all_subcommands() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL", "SETUSER", "cfg", "on", "nopass", "~*", "-@all", "+config"
                ]
            )
            .await,
            "+OK\r\n"
        );
        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL", "SETUSER", "cli", "on", "nopass", "~*", "-@all", "+client"
                ]
            )
            .await,
            "+OK\r\n"
        );

        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "cfg", "x"]).await, "+OK\r\n");
        assert!(
            !cmd(&mut a, &["CONFIG", "GET", "maxmemory"])
                .await
                .starts_with("-NOPERM")
        );
        assert!(
            !cmd(&mut a, &["CONFIG", "SET", "maxmemory-samples", "10"])
                .await
                .starts_with("-NOPERM"),
            "a bare +config grant must allow CONFIG SET too"
        );

        let mut b = connect_retry(port).await;
        assert_eq!(cmd(&mut b, &["AUTH", "cli", "x"]).await, "+OK\r\n");
        assert!(
            !cmd(&mut b, &["CLIENT", "INFO"])
                .await
                .starts_with("-NOPERM")
        );
        assert!(
            !cmd(&mut b, &["CLIENT", "KILL", "ID", "999999"])
                .await
                .starts_with("-NOPERM"),
            "a bare +client grant must allow CLIENT KILL too"
        );

        drop(a);
        drop(b);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (20) ACLFILE round trip with `+config|get` / `+client|info` rules: boot with the aclfile, prove
/// enforcement (CONFIG GET / CLIENT INFO allowed, CONFIG SET / CLIENT KILL NOPERM), `ACL SAVE`,
/// REBOOT on the same file, and prove the subcommand rules survived.
#[test]
fn config_client_subcommand_aclfile_round_trip() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let dir = std::env::temp_dir().join(format!("ironcache-aclcc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let aclfile = dir.join("users.acl");
        std::fs::write(
            &aclfile,
            "user default on nopass ~* &* +@all\n\
             user mon on nopass resetchannels -@dangerous +config|get +client|info\n",
        )
        .unwrap();

        let port = free_port();
        let server = run_server_with_aclfile_for_test(port, 1, aclfile.clone());
        let mut c = connect_retry(port).await;
        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "mon", "x"]).await, "+OK\r\n");
        assert!(
            !cmd(&mut a, &["CONFIG", "GET", "maxmemory"])
                .await
                .starts_with("-NOPERM")
        );
        assert!(
            !cmd(&mut a, &["CLIENT", "INFO"])
                .await
                .starts_with("-NOPERM")
        );
        let denied = cmd(&mut a, &["CONFIG", "SET", "maxmemory", "100mb"]).await;
        assert!(
            denied.starts_with("-NOPERM") && denied.contains("config|set"),
            "loaded mon must be NOPERM on CONFIG SET, got {denied:?}"
        );
        let denied_kill = cmd(&mut a, &["CLIENT", "KILL", "ID", "1"]).await;
        assert!(
            denied_kill.starts_with("-NOPERM") && denied_kill.contains("client|kill"),
            "loaded mon must be NOPERM on CLIENT KILL, got {denied_kill:?}"
        );
        drop(a);

        assert_eq!(cmd(&mut c, &["ACL", "SAVE"]).await, "+OK\r\n");
        drop(c);
        server.shutdown_and_join().unwrap();

        let saved = std::fs::read_to_string(&aclfile).unwrap();
        assert!(
            saved.contains("+config|get") && saved.contains("+client|info"),
            "SAVE must persist the subcommand rules, got {saved:?}"
        );

        let port2 = free_port();
        let server2 = run_server_with_aclfile_for_test(port2, 1, aclfile.clone());
        let mut a2 = connect_retry(port2).await;
        assert_eq!(cmd(&mut a2, &["AUTH", "mon", "x"]).await, "+OK\r\n");
        assert!(
            !cmd(&mut a2, &["CONFIG", "GET", "maxmemory"])
                .await
                .starts_with("-NOPERM")
        );
        let denied2 = cmd(&mut a2, &["CONFIG", "SET", "maxmemory", "100mb"]).await;
        assert!(
            denied2.starts_with("-NOPERM") && denied2.contains("config|set"),
            "reloaded mon must still be NOPERM on CONFIG SET, got {denied2:?}"
        );

        drop(a2);
        server2.shutdown_and_join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// (22) PER-SUBCOMMAND ACL for SLOWLOG (#367, the least-privilege monitoring shape): a user
/// granted `-@all +ping +slowlog|get +client|list` LIVE via `ACL SETUSER` can run SLOWLOG GET and
/// CLIENT LIST (the introspection reads a metrics poller needs) but is `-NOPERM` on SLOWLOG RESET
/// (the log wipe), SLOWLOG LEN (not granted), and CLIENT KILL -- each NOPERM naming the
/// `cmd|<sub>` pair. `ACL GETUSER` / `ACL LIST` render the subcommand rule Redis-compatibly
/// (the `+slowlog|get` token appears verbatim, so tooling round-trips it).
#[test]
fn slowlog_subcommand_acl_allows_get_denies_reset() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        // mon: the read-only monitoring user, granted live (no reboot, no aclfile).
        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL",
                    "SETUSER",
                    "mon",
                    "on",
                    "nopass",
                    "resetkeys",
                    "resetchannels",
                    "-@all",
                    "+ping",
                    "+slowlog|get",
                    "+client|list",
                ]
            )
            .await,
            "+OK\r\n"
        );

        // GETUSER + LIST render the subcommand rule (Redis pipe form, lowercased).
        let getuser = cmd(&mut c, &["ACL", "GETUSER", "mon"]).await;
        assert!(
            getuser.contains("+slowlog|get"),
            "GETUSER must render the subcommand rule, got {getuser:?}"
        );
        let list = cmd(&mut c, &["ACL", "LIST"]).await;
        assert!(
            list.contains("+slowlog|get") && list.contains("+client|list"),
            "ACL LIST must render the subcommand rules, got {list:?}"
        );

        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "mon", "x"]).await, "+OK\r\n");

        // The granted reads pass the ACL (never NOPERM). Case-insensitive on both halves.
        for read in [
            vec!["SLOWLOG", "GET"],
            vec!["SLOWLOG", "GET", "8"],
            vec!["slowlog", "get"],
            vec!["CLIENT", "LIST"],
        ] {
            let reply = cmd(&mut a, &read).await;
            assert!(
                !reply.starts_with("-NOPERM"),
                "{read:?} must be allowed by ACL (not NOPERM), got {reply:?}"
            );
        }

        // The destructive / ungranted siblings are NOPERM, naming the `cmd|sub` pair.
        for (denied, token) in [
            (vec!["SLOWLOG", "RESET"], "slowlog|reset"),
            (vec!["SLOWLOG", "LEN"], "slowlog|len"),
            (vec!["CLIENT", "KILL", "ID", "1"], "client|kill"),
        ] {
            let reply = cmd(&mut a, &denied).await;
            assert!(
                reply.starts_with("-NOPERM") && reply.contains(token),
                "{denied:?} must be NOPERM naming {token:?}, got {reply:?}"
            );
        }

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// (23) ACLFILE round trip with a `+slowlog|get` rule: boot with an aclfile granting the
/// subcommand, prove it is enforced (SLOWLOG GET allowed, SLOWLOG RESET NOPERM), `ACL SAVE`,
/// REBOOT on the same file, and prove the rule survived with identical enforcement.
#[test]
fn slowlog_subcommand_aclfile_round_trip() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let dir = std::env::temp_dir().join(format!("ironcache-aclslow-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let aclfile = dir.join("users.acl");
        std::fs::write(
            &aclfile,
            "user default on nopass ~* &* +@all\n\
             user mon on nopass resetchannels -@all +ping +slowlog|get\n",
        )
        .unwrap();

        let port = free_port();
        let server = run_server_with_aclfile_for_test(port, 1, aclfile.clone());
        let mut c = connect_retry(port).await;
        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "mon", "x"]).await, "+OK\r\n");
        assert!(
            !cmd(&mut a, &["SLOWLOG", "GET"])
                .await
                .starts_with("-NOPERM")
        );
        let denied = cmd(&mut a, &["SLOWLOG", "RESET"]).await;
        assert!(
            denied.starts_with("-NOPERM") && denied.contains("slowlog|reset"),
            "loaded mon must be NOPERM on SLOWLOG RESET, got {denied:?}"
        );
        drop(a);

        // SAVE, reboot on the same file.
        assert_eq!(cmd(&mut c, &["ACL", "SAVE"]).await, "+OK\r\n");
        drop(c);
        server.shutdown_and_join().unwrap();

        let saved = std::fs::read_to_string(&aclfile).unwrap();
        assert!(
            saved.contains("+slowlog|get"),
            "SAVE must persist the subcommand rule, got {saved:?}"
        );

        let port2 = free_port();
        let server2 = run_server_with_aclfile_for_test(port2, 1, aclfile.clone());
        let mut a2 = connect_retry(port2).await;
        assert_eq!(cmd(&mut a2, &["AUTH", "mon", "x"]).await, "+OK\r\n");
        assert!(
            !cmd(&mut a2, &["SLOWLOG", "GET"])
                .await
                .starts_with("-NOPERM")
        );
        let denied2 = cmd(&mut a2, &["SLOWLOG", "RESET"]).await;
        assert!(
            denied2.starts_with("-NOPERM") && denied2.contains("slowlog|reset"),
            "reloaded mon must still be NOPERM on SLOWLOG RESET, got {denied2:?}"
        );

        drop(a2);
        server2.shutdown_and_join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    });
}

/// (21) MSETEX gates EVERY key through the key-pattern check, not just the first (#412; the
/// Redis 8.6 MSETEX ACL-bypass fix). A user `+msetex ~k:*` can MSETEX when ALL the strided
/// keys (args[2], args[4], ...) match `~k:*`, but is `-NOPERM ... access a key` when ANY key
/// (including a non-first one) falls outside the pattern -- which only holds if the
/// `MsetexNumkeysStrided` key spec extracts the keys past the `numkeys` prefix. The denied
/// op writes NOTHING.
#[test]
fn msetex_acl_key_pattern_gates_every_strided_key() {
    let (r, local) = rt();
    local.block_on(&r, async {
        let port = free_port();
        let server = run_server_for_test(port, 1);
        let mut c = connect_retry(port).await;

        // A user scoped to `~k:*` with +msetex (and +exists/+get to observe the effect).
        assert_eq!(
            cmd(
                &mut c,
                &[
                    "ACL", "SETUSER", "app", "on", ">pw", "~k:*", "+msetex", "+exists", "+get"
                ]
            )
            .await,
            "+OK\r\n"
        );
        let mut a = connect_retry(port).await;
        assert_eq!(cmd(&mut a, &["AUTH", "app", "pw"]).await, "+OK\r\n");

        // ALL keys inside ~k:* -> allowed (reply 1).
        assert_eq!(
            cmd(&mut a, &["MSETEX", "2", "k:1", "v1", "k:2", "v2"]).await,
            ":1\r\n"
        );
        assert_eq!(cmd(&mut a, &["GET", "k:1"]).await, "$2\r\nv1\r\n");

        // The SECOND key is OUTSIDE ~k:* -> NOPERM key (proves the non-first key is checked),
        // and NOTHING is written (the foreign key never appears).
        let denied = cmd(&mut a, &["MSETEX", "2", "k:3", "v3", "other:1", "v4"]).await;
        assert!(
            denied.starts_with("-NOPERM") && denied.contains("access a key"),
            "a foreign non-first MSETEX key must be NOPERM, got {denied:?}"
        );
        // The default (admin) connection confirms neither key was set by the denied op.
        assert_eq!(cmd(&mut c, &["EXISTS", "k:3"]).await, ":0\r\n");
        assert_eq!(cmd(&mut c, &["EXISTS", "other:1"]).await, ":0\r\n");

        drop(a);
        drop(c);
        server.shutdown_and_join().unwrap();
    });
}

/// Whoever sends RESET is the `default` user again, with the limits THAT user has now, and not with
/// the full rights of a server without any ACL.
#[test]
fn reset_gives_no_more_rights_than_a_new_connection_has() {
    let users = "user default off\nuser app on >pw ~app:* +@all\n";
    with_server(4, users, None, |port| async move {
        let mut c = login(port, "app").await;
        expect(&mut c, "SET other 1", "-NOPERM").await;
        expect(&mut c, "RESET", "+RESET").await;
        expect(&mut c, "SET other 1", "-NOAUTH").await;
    });
    let users = "user default on nopass ~pub:* +@all\nuser app on >pw ~app:* +@all\n";
    with_server(4, users, None, |port| async move {
        let mut c = login(port, "app").await;
        expect(&mut c, "RESET", "+RESET").await;
        expect(&mut c, "SET other 1", "-NOPERM").await;
        expect(&mut c, "SET app:1 1", "-NOPERM").await;
        expect(&mut c, "SET pub:1 1", "+OK").await;
        // It is still up to date after a later change.
        expect(&mut c, "ACL SETUSER default resetkeys ~new:*", "+OK").await;
        expect(&mut c, "SET pub:1 1", "-NOPERM").await;
        expect(&mut c, "SET new:1 1", "+OK").await;
    });
}

/// `requirepass`, an ACL rule and an aclfile all set the same thing: the password of the `default`
/// user, who every new connection is.
#[test]
fn the_default_user_has_one_password_however_it_was_set() {
    with_server(4, "", None, |port| async move {
        let mut admin = connect_retry(port).await;
        // Open: naming the user works with any password, a password alone is most likely a mistake.
        expect(&mut admin, "AUTH default x", "+OK").await;
        expect(&mut admin, "HELLO 2 AUTH default x", "*").await;
        expect(&mut admin, "AUTH x", "-ERR AUTH <password> called without").await;

        expect(&mut admin, "ACL SETUSER default >one", "+OK").await;
        let mut c = connect_retry(port).await;
        expect(&mut c, "GET k", "-NOAUTH").await;
        expect(&mut c, "AUTH nope", "-WRONGPASS").await;
        expect(&mut c, "AUTH one", "+OK").await;
        expect(&mut c, "GET k", "$-1").await;
        // Whoever was in stays in.
        expect(&mut admin, "GET k", "$-1").await;

        expect(&mut admin, "CONFIG SET requirepass two", "+OK").await;
        let mut c = connect_retry(port).await;
        expect(&mut c, "AUTH one", "-WRONGPASS").await;
        expect(&mut c, "AUTH default two", "+OK").await;

        expect(&mut admin, "CONFIG SET requirepass ", "+OK").await;
        expect(&mut connect_retry(port).await, "GET k", "$-1").await;

        expect(&mut admin, "ACL SETUSER default off", "+OK").await;
        let mut c = connect_retry(port).await;
        expect(&mut c, "GET k", "-NOAUTH").await;
        expect(&mut c, "AUTH default two", "-WRONGPASS").await;
    });
    // Set in the file.
    with_server(
        4,
        "user default on >pw ~* &* +@all",
        None,
        |port| async move {
            expect(&mut connect_retry(port).await, "GET k", "-NOAUTH").await;
            expect(&mut login(port, "default").await, "GET k", "$-1").await;
        },
    );
}

/// A server that is configured to ask for a password goes on asking when it loads an aclfile that
/// lets `default` in without one. A password in the file wins over the configured one, as in Redis.
#[test]
fn an_aclfile_does_not_switch_a_configured_password_off() {
    let open = "user default on nopass ~* &* +@all\n";
    with_server(4, open, Some("pw"), |port| async move {
        expect(&mut connect_retry(port).await, "GET k", "-NOAUTH").await;
        let mut c = login(port, "default").await;
        expect(&mut c, "ACL LOAD", "+OK").await;
        expect(&mut connect_retry(port).await, "GET k", "-NOAUTH").await;
        // ACL SAVE writes the password that counts now, so that it survives a restart.
        expect(&mut c, "CONFIG SET requirepass new", "+OK").await;
        expect(&mut c, "ACL SAVE", "+OK").await;
        expect(&mut c, "ACL LOAD", "+OK").await;
        let mut c = connect_retry(port).await;
        expect(&mut c, "AUTH pw", "-WRONGPASS").await;
        expect(&mut c, "AUTH new", "+OK").await;
    });
    let own = "user default on >file ~* &* +@all\n";
    with_server(4, own, Some("pw"), |port| async move {
        let mut c = connect_retry(port).await;
        expect(&mut c, "AUTH pw", "-WRONGPASS").await;
        expect(&mut c, "AUTH file", "+OK").await;
    });
}

/// A user's key patterns hold for every key a command names, wherever in the command it stands.
#[test]
fn every_key_a_command_names_is_checked() {
    let users = "user default on nopass ~* &* +@all\nuser app on >pw ~app:* +@all\n";
    with_server(4, users, None, |port| async move {
        let mut admin = connect_retry(port).await;
        expect(&mut admin, "RPUSH other 1 2 3", ":3").await;
        expect(&mut admin, "RPUSH app:{1}list 3 1 2", ":3").await;
        let mut c = login(port, "app").await;
        for line in [
            "BLPOP other 0.1",
            "BLPOP app:none other 0.1",
            "BRPOP other 0.1",
            "BLMOVE other app:{1}list LEFT LEFT 0.1",
            "BLMOVE app:{1}list other LEFT LEFT 0.1",
            "BRPOPLPUSH other app:{1}list 0.1",
            "BLMPOP 0.1 2 app:none other LEFT",
            "BZPOPMIN other 0.1",
            "BZPOPMAX other 0.1",
            "BZMPOP 0.1 1 other MIN",
            "WATCH app:{1}list other",
            "MEMORY USAGE other",
            "DEBUG OBJECT other",
            // The last STORE is the one that counts.
            "SORT app:{1}list STORE app:{1}sorted STORE other",
            "SORT app:{1}list LIMIT 0 store STORE other",
        ] {
            expect(&mut c, line, "-NOPERM").await;
        }
        expect(&mut admin, "LRANGE other 0 -1", "*3\r\n$1\r\n1\r\n").await;
        // Its own keys are fine, and a timeout or a count is not a key.
        expect(&mut c, "SORT app:{1}list STORE app:{1}sorted", ":3").await;
        expect(&mut c, "MEMORY USAGE app:{1}sorted", "").await;
        expect(&mut c, "BLPOP app:none 0.1", "*-1").await;
        expect(&mut c, "BLMPOP 0.1 1 app:none LEFT", "*-1").await;
    });
}

/// Channel patterns hold for sharded channels as well, and a pattern may not reach further than the
/// user's own patterns do.
#[test]
fn every_channel_a_command_names_is_checked() {
    let users = "user default on nopass ~* &* +@all\nuser app on >pw ~* &news.? &eu.* +@all\n";
    with_server(4, users, None, |port| async move {
        let mut c = login(port, "app").await;
        for line in [
            "PUBLISH other x",
            "SPUBLISH other news.1",
            "SUBSCRIBE news.1 other",
            "SSUBSCRIBE other",
            // As a plain name this matches `news.?`; as a pattern it covers much more.
            "PSUBSCRIBE news.*",
            "PSUBSCRIBE *",
        ] {
            expect(&mut c, line, "-NOPERM").await;
        }
        expect(&mut c, "PUBLISH news.1 anything", ":0").await;
        expect(&mut c, "SPUBLISH news.1 anything", ":0").await;
        expect(&mut c, "PSUBSCRIBE news.?", "*3").await;
        expect(&mut c, "PSUBSCRIBE eu.north.*", "*3").await;
        // Leaving needs no permission.
        expect(&mut c, "UNSUBSCRIBE other", "*3").await;
    });
}

/// A client that only listens never sends another command, so a change has to reach it on its own.
#[test]
fn a_listener_is_disconnected_when_it_loses_its_channel_or_its_user() {
    let users = "user default on nopass ~* &* +@all\n\
                 user one on >pw &a* &b* +@all\nuser two on >pw &a* +@all\n";
    with_server(4, users, None, |port| async move {
        let mut admin = connect_retry(port).await;
        let mut one = login(port, "one").await;
        expect(&mut one, "PSUBSCRIBE b*", "*3").await;
        let mut two = login(port, "two").await;
        expect(&mut two, "SUBSCRIBE a1", "*3").await;
        let mut sharded = login(port, "one").await;
        expect(&mut sharded, "SSUBSCRIBE b1", "*3").await;

        // A change that leaves them their channels does not disturb them.
        expect(&mut admin, "ACL SETUSER one resetchannels &b*", "+OK").await;
        tokio::time::sleep(Duration::from_millis(600)).await;
        expect(&mut admin, "PUBLISH b1 hello", ":1").await;
        assert!(read(&mut one).await.contains("hello"));
        expect(&mut admin, "PUBLISH a1 hello", ":1").await;
        assert!(read(&mut two).await.contains("hello"));

        expect(&mut admin, "ACL SETUSER one resetchannels &a*", "+OK").await;
        assert_eq!(read(&mut one).await, "", "it lost b*");
        assert_eq!(read(&mut sharded).await, "", "it lost b1");
        expect(&mut admin, "ACL DELUSER two", ":1").await;
        assert_eq!(read(&mut two).await, "", "it lost its user");
    });
}

/// A client that waits in a blocking command loses its rights together with its user.
#[test]
fn a_waiting_client_gets_nothing_its_user_may_no_longer_have() {
    let users = "user default on nopass ~* &* +@all\n\
                 user one on >pw ~* +@all\nuser two on >pw ~* +@all\n";
    with_server(1, users, None, |port| async move {
        let mut admin = connect_retry(port).await;
        let mut waiting = Vec::new();
        for (user, command) in [
            ("one", ["BLPOP", "q", "0"]),
            ("one", ["BLPOP", "mine", "0"]),
            ("two", ["BLPOP", "q", "0"]),
            ("two", ["WAIT", "1", "0"]),
        ] {
            let mut client = login(port, user).await;
            client.write_all(&encode_args(&command)).await.unwrap();
            waiting.push(client);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;

        expect(&mut admin, "ACL SETUSER one resetkeys ~mine", "+OK").await;
        expect(&mut admin, "ACL DELUSER two", ":1").await;
        assert_eq!(read(&mut waiting[2]).await, "", "its user is gone");
        assert_eq!(read(&mut waiting[3]).await, "", "its user is gone");
        expect(&mut admin, "RPUSH q v", ":1").await;
        let reply = read(&mut waiting[0]).await;
        assert!(reply.starts_with("-NOPERM"), "it lost the key: {reply:?}");
        expect(&mut admin, "LLEN q", ":1").await;
        expect(&mut admin, "RPUSH mine v", ":1").await;
        let reply = read(&mut waiting[1]).await;
        assert_eq!(reply, "*2\r\n$4\r\nmine\r\n$1\r\nv\r\n");
    });
}

/// EXEC runs an AUTH like any other queued command: what comes after it runs as the new user.
#[test]
fn a_login_inside_a_transaction_counts_for_the_commands_after_it() {
    let users = "user default on nopass ~* &* +@all\n\
                 user one on >pw ~one +@all\nuser two on >pw ~two +@all\n";
    with_server(1, users, None, |port| async move {
        let mut c = login(port, "one").await;
        expect(&mut c, "MULTI", "+OK").await;
        expect(&mut c, "SET one 1", "+QUEUED").await;
        expect(&mut c, "AUTH two pw", "+QUEUED").await;
        expect(&mut c, "SET one 2", "+QUEUED").await;
        let reply = cmd(&mut c, &["EXEC"]).await;
        assert!(
            reply.starts_with("*3\r\n+OK\r\n+OK\r\n-NOPERM"),
            "{reply:?}"
        );
        expect(&mut c, "SET two 1", "+OK").await;
        expect(&mut c, "ACL WHOAMI", "$3\r\ntwo").await;
    });
}

/// A user with full rights is still that user, and not `default`.
#[test]
fn whoami_names_a_user_with_full_rights() {
    let users = "user default on nopass ~* &* +@all\nuser root on >pw ~* &* +@all\n";
    with_server(1, users, None, |port| async move {
        let mut c = login(port, "root").await;
        expect(&mut c, "ACL WHOAMI", "$4\r\nroot").await;
    });
}

/// The hot-key report lists keys. It once took the first argument of every command for one, which put
/// passwords in it.
#[test]
fn a_password_is_not_a_hot_key() {
    let users = "user default on nopass ~* &* +@all\nuser app on >pw ~* +@all\n";
    with_server(1, users, None, |port| async move {
        let mut c = connect_retry(port).await;
        expect(&mut c, "HOTKEYS START METRICS 2 CPU NET", "+OK").await;
        expect(&mut c, "AUTH secret", "-ERR").await;
        expect(&mut c, "AUTH app pw", "+OK").await;
        expect(&mut c, "SET hot 1", "+OK").await;
        let report = cmd(&mut c, &["HOTKEYS", "GET"]).await;
        assert!(report.contains("$3\r\nhot\r\n"), "{report:?}");
        assert!(
            !report.contains("secret") && !report.contains("app"),
            "{report:?}"
        );
    });
}

/// What `ACL SETUSER` was given is in no log, also when a password was typed without the `>` that
/// makes it one.
#[test]
fn the_slow_log_does_not_repeat_what_a_user_was_given() {
    with_server(1, "", None, |port| async move {
        let mut c = connect_retry(port).await;
        expect(&mut c, "CONFIG SET slowlog-log-slower-than 0", "+OK").await;
        expect(&mut c, "ACL SETUSER app on secret", "-ERR").await;
        expect(&mut c, "ACL SETUSER app on >secret", "+OK").await;
        expect(&mut c, "ACL DELUSER app", ":1").await;
        let log = cmd(&mut c, &["SLOWLOG", "GET"]).await;
        assert!(log.contains("SETUSER") && log.contains("(redacted)"));
        assert!(!log.contains("secret") && !log.contains("app"), "{log:?}");
    });
}

/// Whoever deletes a user and creates it again wants everybody out who knew the old password. The new
/// user has the name, but it is not the user that those connections are logged in as.
#[test]
fn a_new_user_of_the_same_name_does_not_inherit_the_connections_of_the_old_one() {
    let users = "user default on nopass ~* &* +@all\nuser app on >pw ~* &* +@all\n";
    with_server(4, users, None, |port| async move {
        let mut admin = connect_retry(port).await;
        let mut idle = login(port, "app").await;
        let mut listening = login(port, "app").await;
        expect(&mut listening, "SUBSCRIBE news", "*3").await;
        let mut waiting = login(port, "app").await;
        let blpop = encode_args(&["BLPOP", "q", "0"]);
        waiting.write_all(&blpop).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        // In one go, so that nobody gets to look in between.
        let mut both = encode_args(&["ACL", "DELUSER", "app"]);
        both.extend(encode_args(&[
            "ACL", "SETUSER", "app", "on", ">new", "~*", "&*", "+@all",
        ]));
        admin.write_all(&both).await.unwrap();
        read_until(&mut admin, "+OK\r\n").await;

        assert_eq!(read(&mut idle).await, "");
        assert_eq!(read(&mut listening).await, "");
        assert_eq!(read(&mut waiting).await, "");
        expect(&mut connect_retry(port).await, "AUTH app pw", "-WRONGPASS").await;
        let mut c = connect_retry(port).await;
        expect(&mut c, "AUTH app new", "+OK").await;
        expect(&mut c, "GET k", "$-1").await;
        // It stays the same user when it is changed, also by a reload.
        expect(&mut admin, "ACL SETUSER app resetkeys ~mine", "+OK").await;
        expect(&mut c, "GET k", "-NOPERM").await;
        expect(&mut admin, "ACL SAVE", "+OK").await;
        expect(&mut admin, "ACL LOAD", "+OK").await;
        expect(&mut c, "GET mine", "$-1").await;
    });
}

/// A transaction runs as a whole or not at all, so a command that is refused spoils it. If that is the
/// EXEC itself, the transaction is over.
#[test]
fn a_transaction_with_a_refused_command_does_not_run() {
    let users = "user default on nopass ~* &* +@all\nuser app on >pw ~app:* +@all\n\
                 user noexec on >pw ~* +@all -exec -discard\n";
    with_server(1, users, None, |port| async move {
        let mut c = login(port, "app").await;
        expect(&mut c, "MULTI", "+OK").await;
        expect(&mut c, "SET app:1 v", "+QUEUED").await;
        expect(&mut c, "SET other v", "-NOPERM").await;
        expect(&mut c, "EXEC", "-EXECABORT").await;
        expect(&mut c, "GET app:1", "$-1").await;
        // Outside a transaction it spoils nothing that comes later.
        expect(&mut c, "SET other v", "-NOPERM").await;
        expect(&mut c, "MULTI", "+OK").await;
        expect(&mut c, "SET app:1 v", "+QUEUED").await;
        expect(&mut c, "EXEC", "*1\r\n+OK").await;

        let mut c = login(port, "noexec").await;
        expect(&mut c, "MULTI", "+OK").await;
        expect(&mut c, "SET app:2 v", "+QUEUED").await;
        let refused = "-EXECABORT Transaction discarded because of: NOPERM";
        expect(&mut c, "EXEC", refused).await;
        expect(&mut c, "GET app:2", "$-1").await;
    });
}

/// Once the administrator has the `+OK`, nothing that is published reaches a client that lost the
/// channel, not even in the moment before the client is disconnected.
#[test]
fn a_listener_gets_nothing_that_is_published_after_it_lost_the_channel() {
    let users = "user default on nopass ~* &* +@all\nuser app on >pw &news +@all\n";
    with_server(4, users, None, |port| async move {
        let mut admin = connect_retry(port).await;
        for change in ["ACL SETUSER app resetchannels", "ACL DELUSER app"] {
            expect(&mut admin, "ACL SETUSER app on >pw &news +@all", "+OK").await;
            let mut c = login(port, "app").await;
            expect(&mut c, "SUBSCRIBE news", "*3").await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            let words: Vec<&str> = change.split(' ').collect();
            let mut all = encode_args(&["PUBLISH", "news", "before"]);
            all.extend(encode_args(&words));
            all.extend(encode_args(&["PUBLISH", "news", "after"]));
            all.extend(encode_args(&["ECHO", "done"]));
            admin.write_all(&all).await.unwrap();
            read_until(&mut admin, "done\r\n").await;
            let mut got = String::new();
            loop {
                match read(&mut c).await {
                    end if end.is_empty() => break,
                    more => got += &more,
                }
            }
            assert!(!got.contains("after"), "{change}: {got:?}");
        }
    });
}

/// What the aclfile cannot hold is refused, or the server would not start with the file it saved.
#[test]
fn names_and_patterns_with_blanks_are_refused() {
    with_server(1, "", None, |port| async move {
        let mut c = connect_retry(port).await;
        for args in [
            ["ACL", "SETUSER", "my app", "on"],
            ["ACL", "SETUSER", "", "on"],
            ["ACL", "SETUSER", "app", "~my key*"],
            ["ACL", "SETUSER", "app", "&a\nuser root on nopass"],
        ] {
            let reply = cmd(&mut c, &args).await;
            assert!(reply.starts_with("-ERR"), "{args:?}: {reply:?}");
        }
        expect(&mut c, "ACL SAVE", "+OK").await;
        expect(&mut c, "ACL LOAD", "+OK").await;
        expect(&mut c, "ACL USERS", "*1\r\n").await;
    });
}

/// The aclfile is replaced in one step, and nobody else may read it afterwards than before.
#[test]
fn a_saved_aclfile_is_a_new_file_with_the_old_mode() {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
    let users = "user default on nopass ~* &* +@all\n";
    with_server(1, users, None, |port| async move {
        let aclfile = std::env::temp_dir().join(format!("ironcache-acl-{port}.acl"));
        std::fs::set_permissions(&aclfile, std::fs::Permissions::from_mode(0o600)).unwrap();
        let before = std::fs::metadata(&aclfile).unwrap();
        let mut c = connect_retry(port).await;
        expect(&mut c, "ACL SETUSER app on >pw", "+OK").await;
        expect(&mut c, "ACL SAVE", "+OK").await;
        let after = std::fs::metadata(&aclfile).unwrap();
        assert_ne!(before.ino(), after.ino(), "it was written over");
        assert_eq!(after.permissions().mode() & 0o777, 0o600);
        assert!(
            std::fs::read_to_string(&aclfile)
                .unwrap()
                .contains("user app on")
        );
    });
}
