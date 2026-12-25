// SPDX-License-Identifier: MIT OR Apache-2.0
//! The `ACL` command family (#106): WHOAMI / LIST / USERS / GETUSER / SETUSER / DELUSER /
//! CAT / GENPASS / SAVE / LOAD / HELP.
//!
//! These run in the SERVE layer (like CONFIG / persistence) because they mutate the shared
//! [`crate::acl::AclState`] registry and SAVE/LOAD do file I/O. The handler is PURE w.r.t.
//! time (no clock); GENPASS draws from [`Env::fill_secret`], the part of the determinism seam
//! that is meant for secrets (ADR-0003).
//!
//! `SETUSER` knows the rules `on`/`off`/`>pw`/`<pw`/`#hash`/`!hash`/`nopass`/`resetpass`/`~pat`/
//! `allkeys`/`resetkeys`/`&pat`/`allchannels`/`resetchannels`/`+cmd`/`-cmd`/`+cmd|sub`/`-cmd|sub`/
//! `+@cat`/`-@cat`/`allcommands`/`nocommands`/`reset`. Not there yet: `ACL LOG`, `ACL DRYRUN`, selectors
//! (`(...)`) and keys that may only be read or only be written (`%R~`/`%W~`).
//!
//! Who may use which subcommand is said in [`crate::subcommands`], as in Redis: `WHOAMI`, `CAT`, `GENPASS`
//! and `HELP` are for everybody, the others for those who are in `@admin` and `@dangerous`.

use crate::acl::categories::names_in;
use crate::acl::{AclState, Category, DEFAULT_USER, fits_aclfile};
use crate::cmd_util::parse_i64;
use crate::subcommands::{help, no_such, split, syntax_error};
use bytes::Bytes;
use ironcache_env::Env;
use ironcache_protocol::{ErrorReply, Request, Value};

/// The result of an `ACL` command that may need to PERSIST the registry to the aclfile.
/// `ACL SAVE` returns [`AclSideEffect::Save`] so the serve layer (which owns the aclfile
/// path + does the I/O) writes the file; everything else is [`AclSideEffect::None`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AclSideEffect {
    /// No file side effect.
    None,
    /// `ACL SAVE`: the serve layer should write [`AclState::serialize_aclfile`] to the configured
    /// aclfile, then reply the carried `reply` (`+OK` on success, or an error if no aclfile is
    /// configured / the write fails -- the serve layer maps the I/O outcome).
    Save,
    /// `ACL LOAD`: the serve layer should read the configured aclfile and call
    /// [`AclState::load_users`]; the reply is produced there.
    Load,
}

/// Dispatch an `ACL <subcommand> [args...]`. `acl` is the shared registry, `whoami` is the
/// CURRENT connection's username (for WHOAMI), and `env` is the determinism seam (for GENPASS).
/// Returns the reply plus any file side effect the serve layer must perform (SAVE/LOAD). Pure
/// w.r.t. time.
pub fn dispatch_acl(
    acl: &AclState,
    whoami: &str,
    env: &mut impl Env,
    req: &Request,
) -> (Value, AclSideEffect) {
    let (sub, args) = split(req);
    let reply = match (sub.as_slice(), args) {
        (b"WHOAMI", []) => Value::bulk_str(whoami),
        (b"LIST", []) => list_of(acl.list_lines().iter().map(String::as_str)),
        (b"USERS", []) => list_of(acl.user_names().iter().map(String::as_str)),
        (b"CAT", []) => list_of(Category::all().iter().map(|c| c.name())),
        (b"CAT", [category]) => acl_cat(category),
        (b"GENPASS", []) => acl_genpass(env, 256),
        (b"GENPASS", [bits]) => match parse_i64(bits) {
            Some(bits) => acl_genpass(env, bits),
            None => Value::error(ErrorReply::not_an_integer()),
        },
        (b"GETUSER", [name]) => acl_getuser(acl, name),
        (b"SETUSER", [name, rules @ ..]) => acl_setuser(acl, name, rules),
        (b"DELUSER", names) => acl_deluser(acl, names),
        (b"SAVE", []) => return (Value::ok(), AclSideEffect::Save),
        (b"LOAD", []) => return (Value::ok(), AclSideEffect::Load),
        (b"HELP", []) => acl_help(),
        (b"CAT" | b"GENPASS", _) => Value::error(syntax_error(req)),
        _ => Value::error(no_such(req)),
    };
    (reply, AclSideEffect::None)
}

fn list_of<'a>(items: impl Iterator<Item = &'a str>) -> Value {
    Value::Array(Some(items.map(Value::bulk_str).collect()))
}

/// `ACL CAT <category>`: the commands in it, and the subcommands (`config|get`).
fn acl_cat(name: &[u8]) -> Value {
    if let Some(category) = Category::from_name(&String::from_utf8_lossy(name)) {
        list_of(names_in(category).iter().map(String::as_str))
    } else {
        let name = String::from_utf8_lossy(&name[..name.len().min(128)]);
        Value::error(ErrorReply::err(format!("Unknown category '{name}'")))
    }
}

/// `ACL GENPASS [bits]`: a random hex secret of `bits` bits (default 256) from the operating
/// system's random source. `bits` must be 1..=4096 (Redis bound); the hex length is `ceil(bits/4)`
/// characters. PURE w.r.t. time.
fn acl_genpass(env: &mut impl Env, bits: i64) -> Value {
    use std::fmt::Write as _;
    if !(1..=4096).contains(&bits) {
        return Value::error(ErrorReply::err(
            "ACL GENPASS argument must be the number of bits for the output password, \
             a positive number up to 4096",
        ));
    }
    // One hex char encodes 4 bits; round up.
    let hex_len = (bits as usize).div_ceil(4);
    let mut secret = vec![0u8; hex_len.div_ceil(2)];
    if let Err(e) = env.fill_secret(&mut secret) {
        return Value::error(ErrorReply::err(format!(
            "the system's random source is not available: {e}"
        )));
    }
    let mut out = String::with_capacity(secret.len() * 2);
    for byte in secret {
        // `write!` to a String cannot fail, so the Result is intentionally discarded.
        let _ = write!(out, "{byte:02x}");
    }
    out.truncate(hex_len);
    Value::bulk_str(&out)
}

/// `ACL GETUSER <name>`: the user's flags + passwords + commands + keys + channels + selectors (there
/// are none), or null when no such user.
fn acl_getuser(acl: &AclState, name: &[u8]) -> Value {
    let Some(user) = acl.get_user(&String::from_utf8_lossy(name)) else {
        return Value::Null;
    };
    let mut flags = vec![Value::bulk_str(if user.enabled { "on" } else { "off" })];
    if user.nopass {
        flags.push(Value::bulk_str("nopass"));
    }
    let passwords = user.passwords.iter().map(|d| Value::bulk_str(d)).collect();
    Value::Map(vec![
        (Value::bulk_str("flags"), Value::Set(flags)),
        (Value::bulk_str("passwords"), Value::Array(Some(passwords))),
        (
            Value::bulk_str("commands"),
            Value::bulk_str(&user.commands.describe()),
        ),
        (
            Value::bulk_str("keys"),
            Value::bulk_str(&user.keys.describe()),
        ),
        (
            Value::bulk_str("channels"),
            Value::bulk_str(&user.channels.describe()),
        ),
        (Value::bulk_str("selectors"), Value::Array(Some(Vec::new()))),
    ])
}

/// `ACL SETUSER <name> <rules...>`: create / modify the user atomically. A parse error
/// replies the Redis-style modifier error (with the password REDACTED) and changes nothing.
fn acl_setuser(acl: &AclState, name: &[u8], rules: &[Bytes]) -> Value {
    let name = String::from_utf8_lossy(name);
    if name.is_empty() || !fits_aclfile(&name) {
        return Value::error(ErrorReply::err(
            "Usernames can't be empty or contain spaces or null characters",
        ));
    }
    let rules: Vec<&[u8]> = rules.iter().map(AsRef::as_ref).collect();
    match acl.set_user(&name, &rules) {
        Ok(()) => Value::ok(),
        Err(e) => Value::error(ErrorReply::err(format!(
            "Error in ACL SETUSER modifier '{}': {}",
            e.redacted_rule(),
            e.reason
        ))),
    }
}

/// `ACL DELUSER <name> [<name> ...]`: delete users; the `default` user is protected. Replies
/// the count deleted. Deleting a non-existent user is silently 0 for it (Redis counts only
/// removed users); with `default` among them it is an error and nobody is deleted.
fn acl_deluser(acl: &AclState, names: &[Bytes]) -> Value {
    if names.iter().any(|name| name == DEFAULT_USER.as_bytes()) {
        return Value::error(ErrorReply::err("The 'default' user cannot be removed"));
    }
    let mut deleted = 0i64;
    for name in names {
        deleted += i64::from(acl.del_user(&String::from_utf8_lossy(name)));
    }
    Value::Integer(deleted)
}

/// `ACL HELP`, in the words of Redis.
fn acl_help() -> Value {
    let lines = [
        "CAT [<category>]",
        "    List all commands that belong to <category>, or all command categories",
        "    when no category is specified.",
        "DELUSER <username> [<username> ...]",
        "    Delete a list of users.",
        "GETUSER <username>",
        "    Get the user's details.",
        "GENPASS [<bits>]",
        "    Generate a secure 256-bit user password. The optional `bits` argument can",
        "    be used to specify a different size.",
        "LIST",
        "    Show users details in config file format.",
        "LOAD",
        "    Reload users from the ACL file.",
        "SAVE",
        "    Save the current config to the ACL file.",
        "SETUSER <username> <attribute> [<attribute> ...]",
        "    Create or modify a user with the specified attributes.",
        "USERS",
        "    List all the registered usernames.",
        "WHOAMI",
        "    Return the current connection username.",
    ];
    help("ACL", &lines)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_env::TestEnv;

    fn req(parts: &[&[u8]]) -> Request {
        Request {
            args: parts.iter().map(|p| Bytes::copy_from_slice(p)).collect(),
        }
    }

    fn run(acl: &AclState, whoami: &str, env: &mut TestEnv, parts: &[&[u8]]) -> Value {
        dispatch_acl(acl, whoami, env, &req(parts)).0
    }

    #[test]
    fn whoami_reports_user() {
        let acl = AclState::from_requirepass(None);
        let mut env = TestEnv::new(1);
        assert_eq!(
            run(&acl, "default", &mut env, &[b"ACL", b"WHOAMI"]),
            Value::bulk_str("default")
        );
    }

    #[test]
    fn setuser_getuser_deluser_round_trip() {
        let acl = AclState::from_requirepass(None);
        let mut env = TestEnv::new(1);
        assert_eq!(
            run(
                &acl,
                "default",
                &mut env,
                &[b"ACL", b"SETUSER", b"app", b"on", b">pw", b"~k:*", b"+get"]
            ),
            Value::ok()
        );
        // GETUSER returns the user.
        let user = run(&acl, "default", &mut env, &[b"ACL", b"GETUSER", b"app"]);
        let Value::Map(fields) = user else {
            panic!("expected a map, got {user:?}");
        };
        let names: Vec<_> = fields.iter().map(|(name, _)| name.clone()).collect();
        let expected = [
            "flags",
            "passwords",
            "commands",
            "keys",
            "channels",
            "selectors",
        ];
        assert_eq!(names, expected.map(Value::bulk_str));
        assert_eq!(fields[2].1, Value::bulk_str("-@all +get"));
        // GETUSER of an absent user is null.
        assert_eq!(
            run(&acl, "default", &mut env, &[b"ACL", b"GETUSER", b"nope"]),
            Value::Null
        );
        // DELUSER removes it.
        assert_eq!(
            run(&acl, "default", &mut env, &[b"ACL", b"DELUSER", b"app"]),
            Value::Integer(1)
        );
        // DELUSER default is refused, and the other users it names stay as well.
        acl.set_user("app", &[]).unwrap();
        let both: &[&[u8]] = &[b"ACL", b"DELUSER", b"app", b"default"];
        match run(&acl, "default", &mut env, both) {
            Value::Error(e) => assert!(e.message().contains("cannot be removed")),
            other => panic!("expected error, got {other:?}"),
        }
        assert!(acl.get_user("app").is_some());
    }

    #[test]
    fn setuser_bad_rule_redacts_password() {
        let acl = AclState::from_requirepass(None);
        let mut env = TestEnv::new(1);
        match run(
            &acl,
            "default",
            &mut env,
            &[b"ACL", b"SETUSER", b"app", b">secretpw", b"+boguscmd"],
        ) {
            Value::Error(e) => {
                assert!(e.message().contains("boguscmd"));
                // The password rule never appears verbatim in the error.
                assert!(!e.message().contains("secretpw"));
            }
            other => panic!("expected error, got {other:?}"),
        }
    }

    #[test]
    fn genpass_uses_seam_and_is_deterministic() {
        let acl = AclState::from_requirepass(None);
        let mut env1 = TestEnv::new(42);
        let mut env2 = TestEnv::new(42);
        let p1 = run(&acl, "default", &mut env1, &[b"ACL", b"GENPASS"]);
        let p2 = run(&acl, "default", &mut env2, &[b"ACL", b"GENPASS"]);
        // Same seed -> same password (the determinism seam, ADR-0003).
        assert_eq!(p1, p2);
        match p1 {
            Value::BulkString(Some(b)) => assert_eq!(b.len(), 64), // 256 bits / 4
            other => panic!("expected bulk, got {other:?}"),
        }
        // A bits argument shortens it.
        match run(&acl, "default", &mut env1, &[b"ACL", b"GENPASS", b"32"]) {
            Value::BulkString(Some(b)) => assert_eq!(b.len(), 8),
            other => panic!("expected bulk, got {other:?}"),
        }
        for (bits, start) in [
            (&b"0"[..], "-ERR ACL GENPASS argument must be"),
            (b"-1", "-ERR ACL GENPASS argument must be"),
            (b"4097", "-ERR ACL GENPASS argument must be"),
            (b"many", "-ERR value is not an integer"),
        ] {
            let reply = run(&acl, "default", &mut env1, &[b"ACL", b"GENPASS", bits]);
            let Value::Error(error) = &reply else {
                panic!("not refused: {reply:?}");
            };
            assert!(error.line().starts_with(start), "{error:?}");
        }
    }

    #[test]
    fn cat_lists_the_categories_and_what_is_in_one() {
        let acl = AclState::from_requirepass(None);
        let mut env = TestEnv::new(1);
        let mut cat = |words: &[&[u8]]| {
            let request = [&[&b"ACL"[..], b"CAT"][..], words].concat();
            run(&acl, "default", &mut env, &request)
        };
        let Value::Array(Some(categories)) = cat(&[]) else {
            panic!("not a list");
        };
        assert_eq!(categories.len(), 21);
        assert_eq!(categories[0], Value::bulk_str("keyspace"));
        let Value::Array(Some(dangerous)) = cat(&[b"Dangerous"]) else {
            panic!("not a list");
        };
        assert!(dangerous.contains(&Value::bulk_str("flushall")));
        assert!(dangerous.contains(&Value::bulk_str("config|set")));
        for harmless in ["config", "config|help", "get"] {
            assert!(
                !dangerous.contains(&Value::bulk_str(harmless)),
                "{harmless}"
            );
        }
        // Categories that Redis has, and ours has no commands for.
        assert_eq!(cat(&[b"geo"]), Value::Array(Some(Vec::new())));
        let unknown = ErrorReply::err("Unknown category 'nope'");
        assert_eq!(cat(&[b"nope"]), Value::error(unknown));
    }

    #[test]
    fn save_is_left_to_the_serve_layer() {
        let acl = AclState::from_requirepass(None);
        let mut env = TestEnv::new(1);
        let (_v, eff) = dispatch_acl(&acl, "default", &mut env, &req(&[b"ACL", b"SAVE"]));
        assert_eq!(eff, AclSideEffect::Save);
        assert!(acl.serialize_aclfile().contains("user default"));
    }

    #[test]
    fn a_word_too_many_is_told_as_in_redis() {
        let acl = AclState::from_requirepass(None);
        let mut env = TestEnv::new(1);
        for sub in [&b"CAT"[..], b"GENPASS"] {
            let request: &[&[u8]] = &[b"ACL", sub, b"1", b"2"];
            let expected = ErrorReply::unknown_subcommand("ACL", &String::from_utf8_lossy(sub));
            assert_eq!(
                run(&acl, "default", &mut env, request),
                Value::error(expected)
            );
        }
    }
}
