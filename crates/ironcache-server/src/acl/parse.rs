// SPDX-License-Identifier: MIT OR Apache-2.0
//! The Redis ACL RULE-GRAMMAR parser (#106): turns the `ACL SETUSER`/aclfile rule tokens
//! into mutations on a [`User`].
//!
//! Supported rules (a solid v1 of the Redis grammar):
//! - `on` / `off` - enable / disable the user.
//! - `>password` - add a CLEARTEXT password (hashed to SHA-256 at rest immediately).
//! - `<password` - remove a cleartext password (by its digest).
//! - `#hash` - add an already-SHA-256-hex password digest.
//! - `!hash` - remove a password digest.
//! - `nopass` - the user authenticates with any (or no) password; clears the digest list.
//! - `resetpass` - clear `nopass` AND all passwords (the user becomes unable to auth).
//! - `~pattern` / `allkeys` (`~*`) / `resetkeys` - key permissions.
//! - `&pattern` / `allchannels` (`&*`) / `resetchannels` - channel permissions.
//! - `+cmd` / `-cmd` / `+@cat` / `-@cat` / `allcommands` (`+@all`) / `nocommands` (`-@all`)
//!   - command permissions.
//! - `reset` - reset the user to the fresh locked-down baseline.
//!
//! DEFERRED (documented follow-up, rejected as unknown so a typo is loud, not silent):
//! `%R~`/`%W~`/`%RW~` read-write key sub-patterns, `(...)` command selectors, `clearselectors`,
//! `sanitize-payload`/`nosanitize-payload`. A `~pattern` grants full (read+write) key access.
//!
//! Each rule is validated; an unrecognized or malformed rule returns [`AclParseError`] so
//! `ACL SETUSER` replies the Redis-style `ERR Error in ACL SETUSER modifier '<rule>': ...`
//! and applies NOTHING (the caller parses into a SCRATCH copy and only commits on full success).

use super::categories::Category;
use super::perms::User;

/// A rule-parse failure: the offending rule token and a human reason. The caller renders
/// it into the Redis `ACL SETUSER` modifier-error string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclParseError {
    /// The verbatim rule token that failed (NEVER a plaintext password: a `>pw` failure
    /// reports the literal `>password` placeholder, see [`Self::redacted_rule`]).
    pub rule: String,
    /// Why it was rejected.
    pub reason: String,
}

impl AclParseError {
    fn new(rule: &str, reason: impl Into<String>) -> AclParseError {
        AclParseError {
            rule: rule.to_owned(),
            reason: reason.into(),
        }
    }

    /// The rule token with any plaintext password REDACTED (a `>...` / `<...` token never
    /// leaks its secret into an error string or log). Used to build the error reply.
    #[must_use]
    pub fn redacted_rule(&self) -> String {
        match self.rule.as_bytes().first() {
            Some(b'>') => ">(password)".to_owned(),
            Some(b'<') => "<(password)".to_owned(),
            Some(b'#') => "#(password)".to_owned(),
            Some(b'!') => "!(password)".to_owned(),
            _ => self.rule.clone(),
        }
    }
}

/// Whether the aclfile can hold `word`, a user's name or a rule: it has one user per line, with
/// blanks between the words. A server would not start with a file that `ACL SAVE` has written and
/// that cannot be read again.
#[must_use]
pub fn fits_aclfile(word: &str) -> bool {
    !word.contains(|c: char| c.is_whitespace() || c == '\0')
}

/// Apply ONE rule token to `user`, mutating it. The token is the verbatim ACL rule (e.g.
/// `on`, `>pw`, `~k:*`, `+@read`, `-flushall`). Returns an [`AclParseError`] on an
/// unknown/malformed rule, leaving `user` in whatever partial state prior rules produced -
/// so callers MUST parse into a scratch [`User`] clone and commit only on full success.
///
/// Passwords given as `>cleartext` are hashed to SHA-256 hex AT REST here (the cleartext
/// is dropped immediately); `#hexdigest` is validated as 64 lowercase hex chars and stored
/// verbatim.
pub fn apply_rule(user: &mut User, rule: &[u8]) -> Result<(), AclParseError> {
    // A rule is matched on its first byte for the prefixed forms (`>`/`<`/`#`/`!`/`~`/`&`/
    // `+`/`-`), else on the whole keyword (`on`/`off`/`nopass`/`reset`/...).
    let rule_str = String::from_utf8_lossy(rule);
    match rule.first() {
        // Redis does not mind it.
        None => Ok(()),
        Some(b'>') => {
            // >cleartext: hash to SHA-256 hex at rest, add it, and disable nopass.
            let pw = &rule[1..];
            let digest = ironcache_config::sha256_hex(pw);
            user.nopass = false;
            if !user.passwords.contains(&digest) {
                user.passwords.push(digest);
            }
            Ok(())
        }
        Some(b'<') => {
            // <cleartext: remove the password whose digest matches.
            let digest = ironcache_config::sha256_hex(&rule[1..]);
            remove_password(user, &digest, &rule_str)
        }
        Some(b'#') => {
            // #hexdigest: add an already-hashed password digest (must be valid sha-256 hex).
            let hex = &rule[1..];
            let digest = validate_hex_digest(hex, &rule_str)?;
            user.nopass = false;
            if !user.passwords.contains(&digest) {
                user.passwords.push(digest);
            }
            Ok(())
        }
        Some(b'!') => {
            // !hexdigest: remove a password digest.
            let digest = validate_hex_digest(&rule[1..], &rule_str)?;
            remove_password(user, &digest, &rule_str)
        }
        Some(b'~' | b'&') if !fits_aclfile(&rule_str) => Err(AclParseError::new(
            &rule_str,
            "patterns can't contain spaces or null characters",
        )),
        Some(b'~') => {
            // ~pattern / ~* (allkeys).
            if rule == b"~*" {
                user.keys.set_allkeys();
            } else if user.keys.is_allkeys() {
                return Err(without_effect(&rule_str, "keys", "patterns"));
            } else {
                user.keys.add_pattern(&rule[1..]);
            }
            Ok(())
        }
        Some(b'%') => Err(AclParseError::new(
            &rule_str,
            "read-write key patterns (%R~/%W~/%RW~) are not supported in this version \
             (use ~pattern for full access)",
        )),
        Some(b'&') => {
            // &pattern / &* (allchannels).
            if rule == b"&*" {
                user.channels.set_allchannels();
            } else if user.channels.is_allchannels() {
                return Err(without_effect(&rule_str, "channels", "channels"));
            } else {
                user.channels.add_pattern(&rule[1..]);
            }
            Ok(())
        }
        Some(b'(') => Err(AclParseError::new(
            &rule_str,
            "command selectors ((...)) are not supported in this version",
        )),
        Some(b'+') => apply_command_rule(user, &rule[1..], true, &rule_str),
        Some(b'-') => apply_command_rule(user, &rule[1..], false, &rule_str),
        _ => apply_keyword_rule(user, rule, &rule_str),
    }
}

/// Take the password with this digest away from the user. If they do not have it, that is an error, as in
/// Redis: whoever takes back a password that has leaked, and mistypes it, has to hear that it still works.
fn remove_password(user: &mut User, digest: &str, rule_str: &str) -> Result<(), AclParseError> {
    let Some(place) = user.passwords.iter().position(|d| d == digest) else {
        return Err(AclParseError::new(
            rule_str,
            "The password you are trying to remove from the user does not exist",
        ));
    };
    user.passwords.remove(place);
    Ok(())
}

/// The error for a pattern that is added when all keys or all channels are allowed already. Whoever does that
/// wants to allow less, and has to hear that it does not work like this.
fn without_effect(rule_str: &str, all: &str, listed: &str) -> AclParseError {
    AclParseError::new(
        rule_str,
        format!(
            "Adding a pattern after the * pattern (or the 'all{all}' flag) is not valid and does not have \
             any effect. Try 'reset{all}' to start with an empty list of {listed}"
        ),
    )
}

/// The error for a rule about a command, a subcommand or a category that does not exist.
fn unknown_name(rule_str: &str) -> AclParseError {
    AclParseError::new(rule_str, "Unknown command or category name in ACL")
}

/// Apply a `+`/`-` command or category rule (the `+`/`-` already stripped). `allow` is the
/// sign. `+@cat`/`-@cat` toggle a category; `+@all`/`-@all` (and the `allcommands`/
/// `nocommands` keywords) set the absolute baseline; `+cmd`/`-cmd` toggle a single command.
fn apply_command_rule(
    user: &mut User,
    body: &[u8],
    allow: bool,
    rule_str: &str,
) -> Result<(), AclParseError> {
    if let Some(cat_name) = body.strip_prefix(b"@") {
        // Category rule.
        if cat_name.eq_ignore_ascii_case(b"all") {
            if allow {
                user.commands.allow_all();
            } else {
                user.commands.deny_all();
            }
            return Ok(());
        }
        let name = String::from_utf8_lossy(cat_name);
        let Some(cat) = Category::from_name(&name) else {
            return Err(unknown_name(rule_str));
        };
        if allow {
            user.commands.allow_category(cat);
        } else {
            user.commands.deny_category(cat);
        }
        return Ok(());
    }
    // PER-SUBCOMMAND rule (`+cluster|slots` / `-cluster|addslots`): a container command plus one
    // of its subcommands. Split on the FIRST `|`, uppercase both halves, validate that there is such
    // a subcommand, then record an allow/deny on the exact `(cmd, sub)` pair. (The `(...)` command-SELECTOR form
    // stays rejected, above, in `apply_rule`.)
    if let Some(pipe) = body.iter().position(|&b| b == b'|') {
        let cmd_upper = body[..pipe].to_ascii_uppercase();
        let sub_upper = body[pipe + 1..].to_ascii_uppercase();
        if crate::subcommands::subcommand_spec(&cmd_upper, &sub_upper).is_none() {
            return Err(unknown_name(rule_str));
        }
        if allow {
            user.commands.allow_subcommand(&cmd_upper, &sub_upper);
        } else {
            user.commands.deny_subcommand(&cmd_upper, &sub_upper);
        }
        return Ok(());
    }
    // Single command rule: validate the command is one the server implements (Redis
    // rejects an unknown command in a +cmd rule).
    let cmd_upper = body.to_ascii_uppercase();
    if crate::command_spec::client_spec(&cmd_upper).is_none() {
        return Err(unknown_name(rule_str));
    }
    if allow {
        user.commands.allow_command(&cmd_upper);
    } else {
        user.commands.deny_command(&cmd_upper);
    }
    Ok(())
}

/// Apply a bare-keyword rule (`on`/`off`/`nopass`/`resetpass`/`reset`/`allkeys`/`resetkeys`/
/// `allchannels`/`resetchannels`/`allcommands`/`nocommands`).
fn apply_keyword_rule(user: &mut User, rule: &[u8], rule_str: &str) -> Result<(), AclParseError> {
    // Keywords are case-insensitive in Redis.
    let kw = rule.to_ascii_lowercase();
    match kw.as_slice() {
        b"on" => user.enabled = true,
        b"off" => user.enabled = false,
        b"nopass" => {
            user.nopass = true;
            user.passwords.clear();
        }
        b"resetpass" => {
            user.nopass = false;
            user.passwords.clear();
        }
        b"reset" => reset_user(user),
        b"allkeys" => user.keys.set_allkeys(),
        b"resetkeys" => user.keys.reset(),
        b"allchannels" => user.channels.set_allchannels(),
        b"resetchannels" => user.channels.reset(),
        b"allcommands" => user.commands.allow_all(),
        b"nocommands" => user.commands.deny_all(),
        // A file from a Redis may have these. There is nothing here that they could change: what RESTORE
        // is given is always checked, and there are no selectors.
        b"sanitize-payload"
        | b"skip-sanitize-payload"
        | b"nosanitize-payload"
        | b"clearselectors" => {}
        _ => return Err(AclParseError::new(rule_str, "Syntax error")),
    }
    Ok(())
}

/// `reset`: return the user to the fresh locked-down baseline (off, no passwords, `-@all`,
/// no keys, no channels) - keeping only the name. Mirrors Redis `ACL SETUSER <u> reset`.
fn reset_user(user: &mut User) {
    let fresh = User::new(&user.name);
    *user = fresh;
}

/// Validate a hex digest token (`#`/`!` body): exactly 64 hex chars (a SHA-256
/// hex). Returns the lowercased digest string. Rejects a malformed digest loudly.
fn validate_hex_digest(hex: &[u8], rule_str: &str) -> Result<String, AclParseError> {
    if hex.len() != 64 || !hex.iter().all(u8::is_ascii_hexdigit) {
        return Err(AclParseError::new(
            rule_str,
            "The password hash must be exactly 64 characters and contain only lowercase hexadecimal \
             characters",
        ));
    }
    Ok(String::from_utf8_lossy(hex).to_ascii_lowercase())
}

/// Parse a full `user <name> <rule>...` aclfile/`ACL SETUSER` rule sequence into a NEW user,
/// starting from the fresh baseline. Each `rule` is applied in order; the FIRST error aborts
/// (the user is discarded by the caller). Used by `ACL LOAD` and `ACL SETUSER` (which seeds
/// from an existing user instead, see [`apply_rules_to`]).
///
/// # Errors
/// Returns the first [`AclParseError`] encountered.
pub fn build_user(name: &str, rules: &[&[u8]]) -> Result<User, AclParseError> {
    let mut user = User::new(name);
    apply_rules_to(&mut user, rules)?;
    Ok(user)
}

/// Apply a sequence of rules to an EXISTING (scratch) user in order. `ACL SETUSER` clones
/// the live user, applies here, and commits only on full success (so a mid-sequence error
/// leaves the live user untouched).
///
/// # Errors
/// Returns the first [`AclParseError`] encountered.
pub fn apply_rules_to(user: &mut User, rules: &[&[u8]]) -> Result<(), AclParseError> {
    for rule in rules {
        apply_rule(user, rule)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_on_password_keys_commands() {
        let u = build_user(
            "app",
            &[b"on", b">s3cr3t", b"~k:*", b"+@read", b"+get", b"-flushall"],
        )
        .expect("valid rules");
        assert!(u.enabled);
        assert!(u.verify_password(b"s3cr3t"));
        assert!(!u.verify_password(b"nope"));
        assert!(u.can_access_key(b"k:1"));
        assert!(!u.can_access_key(b"other"));
        assert!(u.can_run_command(b"GET"));
        assert!(!u.can_run_command(b"SET")); // not granted
    }

    #[test]
    fn nopass_and_resetpass() {
        let mut u = build_user("app", &[b"on", b"nopass"]).expect("ok");
        assert!(u.nopass);
        assert!(u.verify_password(b"anything"));
        apply_rules_to(&mut u, &[b"resetpass"]).expect("ok");
        assert!(!u.nopass);
        assert!(!u.verify_password(b"anything")); // no password + not nopass -> cannot auth
    }

    #[test]
    fn hash_digest_add_and_validate() {
        let digest = ironcache_config::sha256_hex(b"pw");
        let rule = format!("#{digest}");
        let u = build_user("app", &[b"on", rule.as_bytes()]).expect("ok");
        assert!(u.verify_password(b"pw"));
        // A bad-length hash is rejected.
        let err = build_user("app", &[b"#deadbeef"]).unwrap_err();
        assert!(err.reason.contains("exactly 64 characters"));
    }

    #[test]
    fn a_password_that_is_not_there_cannot_be_removed() {
        let digest = ironcache_config::sha256_hex;
        let mut user = build_user("app", &[b"on", b">old", b">new", b">third"]).expect("ok");
        for mistyped in ["<odl".to_owned(), format!("!{}", digest(b"odl"))] {
            let error = apply_rules_to(&mut user, &[mistyped.as_bytes()]).unwrap_err();
            assert!(error.reason.ends_with("does not exist"), "{}", error.reason);
        }
        let third = format!("!{}", digest(b"third"));
        apply_rules_to(&mut user, &[b"<old", third.as_bytes()]).expect("they are there");
        assert_eq!(user.passwords, [digest(b"new")]);
    }

    #[test]
    fn a_pattern_cannot_narrow_what_is_allowed_already() {
        for (rules, reset) in [
            ([&b"~*"[..], b"~app:*"], "resetkeys"),
            ([b"allkeys", b"~app:*"], "resetkeys"),
            ([b"&*", b"&news"], "resetchannels"),
            ([b"allchannels", b"&news"], "resetchannels"),
        ] {
            let error = build_user("app", &rules).unwrap_err();
            assert_eq!(error.rule.as_bytes(), rules[1]);
            assert!(error.reason.contains(reset), "{}", error.reason);
            // It works after that, and so does a second `all`.
            let rules = [rules[0], rules[0], reset.as_bytes(), rules[1]];
            let user = build_user("app", &rules).expect("ok");
            assert!(!user.keys.is_allkeys() && !user.channels.is_allchannels());
        }
    }

    #[test]
    fn a_pattern_is_there_once() {
        let rules: [&[u8]; 6] = [b"~a", b"~b", b"~a", b"&c", b"&d", b"&c"];
        let user = build_user("app", &rules).expect("ok");
        assert_eq!(user.keys.describe(), "~a ~b");
        assert_eq!(user.channels.describe(), "&c &d");
    }

    #[test]
    fn what_a_file_from_redis_says_beyond_the_rights_changes_nothing() {
        let rules: [&[u8]; 4] = [
            b"",
            b"sanitize-payload",
            b"SKIP-sanitize-payload",
            b"clearselectors",
        ];
        assert_eq!(build_user("app", &rules).expect("ok"), User::new("app"));
    }

    #[test]
    fn unknown_rule_and_unknown_category_and_command_rejected() {
        assert!(build_user("app", &[b"bogus"]).is_err());
        assert!(build_user("app", &[b"+@nosuchcat"]).is_err());
        assert!(build_user("app", &[b"+nosuchcmd"]).is_err());
        // %R~ deferred -> rejected loudly.
        assert!(build_user("app", &[b"%R~k:*"]).is_err());
    }

    #[test]
    fn allkeys_allchannels_allcommands() {
        let u = build_user("app", &[b"on", b"~*", b"&*", b"+@all"]).expect("ok");
        assert!(u.is_all_permissive());
    }

    #[test]
    fn reset_returns_to_baseline() {
        let mut u = build_user("app", &[b"on", b"nopass", b"~*", b"+@all"]).expect("ok");
        apply_rules_to(&mut u, &[b"reset"]).expect("ok");
        assert!(!u.enabled);
        assert!(!u.nopass);
        assert!(!u.can_run_command(b"GET"));
        assert!(!u.can_access_key(b"x"));
    }

    #[test]
    fn password_redacted_in_error_rule() {
        // A `>` rule never fails parse (it always hashes), but redaction is exercised here.
        let e = AclParseError::new(">supersecret", "x");
        assert_eq!(e.redacted_rule(), ">(password)");
    }

    #[test]
    fn subcommand_rule_parses_and_enforces() {
        // `+cluster|slots` parses, grants CLUSTER SLOTS, and does NOT grant CLUSTER ADDSLOTS or any
        // other command. Case-insensitive (the body is uppercased).
        let u = build_user(
            "svc",
            &[b"on", b"~*", b"+cluster|slots", b"+CLUSTER|Shards"],
        )
        .expect("valid subcommand rules");
        assert!(u.can_run_command_sub(b"CLUSTER", Some(b"SLOTS")));
        assert!(u.can_run_command_sub(b"CLUSTER", Some(b"SHARDS")));
        assert!(!u.can_run_command_sub(b"CLUSTER", Some(b"ADDSLOTS")));
        // The grant does not leak to the whole CLUSTER command or to other commands.
        assert!(!u.can_run_command(b"CLUSTER"));
        assert!(!u.can_run_command(b"GET"));
    }

    #[test]
    fn unknown_subcommand_and_unknown_container_rejected() {
        // An unknown subcommand of a real container is rejected with the words of Redis.
        let err = build_user("svc", &[b"+cluster|bogus"]).unwrap_err();
        assert!(
            err.reason
                .contains("Unknown command or category name in ACL"),
            "got {:?}",
            err.reason
        );
        // An unknown CONTAINER command is likewise rejected.
        assert!(build_user("svc", &[b"+nosuch|x"]).is_err());
        // A real command with NO subcommand table (`+get|foo`) is rejected too.
        assert!(build_user("svc", &[b"+get|foo"]).is_err());
        // The `(...)` command-SELECTOR form (a rule starting with `(`) stays rejected.
        assert!(build_user("svc", &[b"(+get ~k:*)"]).is_err());
    }

    #[test]
    fn slowlog_subcommand_rules_grant_get_only_and_minus_wipes() {
        // The least-privilege monitoring shape: `+slowlog|get` grants ONLY SLOWLOG GET; the log
        // wipe (RESET) and even LEN stay denied, and the bare container is not granted.
        let u = build_user("mon", &[b"on", b"+ping", b"+slowlog|get"]).expect("valid rules");
        assert!(u.can_run_command(b"PING"));
        assert!(u.can_run_command_sub(b"SLOWLOG", Some(b"GET")));
        assert!(!u.can_run_command_sub(b"SLOWLOG", Some(b"RESET")));
        assert!(!u.can_run_command_sub(b"SLOWLOG", Some(b"LEN")));
        assert!(!u.can_run_command(b"SLOWLOG"));
        // An unknown SLOWLOG subcommand is the Redis-style ACL error.
        assert!(build_user("mon", &[b"+slowlog|bogus"]).is_err());
        // A LATER `-slowlog` wipes the subcommand grant too (last-match-wins, Redis parity:
        // `-cmd` removes the whole command INCLUDING prior `+cmd|sub` grants)...
        let mut u2 = build_user("mon", &[b"on", b"+slowlog|get"]).expect("ok");
        apply_rules_to(&mut u2, &[b"-slowlog"]).expect("ok");
        assert!(!u2.can_run_command_sub(b"SLOWLOG", Some(b"GET")));
        // ...and a bare `+slowlog` grants EVERY subcommand (a whole-command grant is not
        // narrowed by the subcommand table).
        apply_rules_to(&mut u2, &[b"+slowlog"]).expect("ok");
        assert!(u2.can_run_command_sub(b"SLOWLOG", Some(b"GET")));
        assert!(u2.can_run_command_sub(b"SLOWLOG", Some(b"RESET")));
    }

    #[test]
    fn subcommand_rule_round_trips_through_describe_and_reparse() {
        // describe() emits `+cluster|slots`; re-parsing that line reproduces the same enforcement.
        let u = build_user("svc", &[b"on", b"~*", b"+cluster|slots"]).expect("ok");
        let line = u.commands.describe();
        assert!(line.contains("+cluster|slots"), "got {line:?}");
        // Re-parse the rendered command rules onto a fresh user.
        let rules: Vec<&[u8]> = line.split(' ').map(str::as_bytes).collect();
        let mut u2 = User::new("svc");
        apply_rules_to(&mut u2, &rules).expect("describe output must re-parse");
        assert!(u2.can_run_command_sub(b"CLUSTER", Some(b"SLOTS")));
        assert!(!u2.can_run_command_sub(b"CLUSTER", Some(b"ADDSLOTS")));
    }
}
