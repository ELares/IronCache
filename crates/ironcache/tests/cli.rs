// SPDX-License-Identifier: MIT OR Apache-2.0
//! `ironcache cli`: what it sends, what it prints, and whether it ends with an error. What it prints is the same as with
//! `redis-cli` 7.4.9.
#![cfg(unix)]

mod common;

use std::ffi::OsStr;
use std::fs::File;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::os::fd::{FromRawFd as _, OwnedFd};
use std::os::unix::ffi::OsStrExt as _;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::time::Duration;

const PROGRAM: &str = env!("CARGO_BIN_EXE_ironcache");

/// The password for everybody, and that of the server in the same container.
const PASSWORDS: [&str; 2] = ["REDISCLI_AUTH", "IRONCACHE_REQUIREPASS"];

/// The program for the server at this port. It finds no password in its environment.
fn cli(port: &str) -> Command {
    let mut cli = Command::new(PROGRAM);
    cli.args(["cli", "-p", port]).stdin(Stdio::null());
    for name in PASSWORDS {
        cli.env_remove(name);
    }
    cli
}

/// Run this. A server that is not real answers its first command like this, and hangs up. Return what it was sent as well.
fn ask(arguments: &[&str], answer: &str, run: impl Fn(&mut Command) -> Output) -> (String, Output) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    ask_at(listener, arguments, answer, run)
}

fn ask_at(
    listener: TcpListener,
    arguments: &[&str],
    answer: &str,
    run: impl Fn(&mut Command) -> Output,
) -> (String, Output) {
    let address = listener.local_addr().unwrap();
    let answer = answer.to_owned();
    let server = std::thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        let mut command = [0; 1000];
        let length = client.read(&mut command).unwrap();
        let _ = client.write_all(answer.as_bytes());
        String::from_utf8_lossy(&command[..length]).into_owned()
    });
    let output = run(cli(&address.port().to_string()).args(arguments));
    // If nobody has come so far, it does not wait any longer.
    drop(TcpStream::connect(address));
    (server.join().unwrap(), output)
}

fn with_a_pipe(command: &mut Command) -> Output {
    command.output().unwrap()
}

/// The same, but what it prints goes to a terminal.
fn in_a_terminal(command: &mut Command) -> Output {
    let (mut ours, mut its) = (0, 0);
    let none = std::ptr::null_mut();
    // SAFETY: both numbers live until this returns, and the others may be null.
    let opened = unsafe {
        libc::openpty(
            &raw mut ours,
            &raw mut its,
            none,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    assert_eq!(opened, 0);
    // SAFETY: nobody else has these two files, which are open.
    let (mut ours, its) = unsafe { (File::from_raw_fd(ours), OwnedFd::from_raw_fd(its)) };
    let its_errors = command.stdout(its).stderr(Stdio::piped());
    let mut child = its_errors.spawn().unwrap();
    // This closes the terminal here, so that its end can be seen.
    command.stdout(Stdio::null());
    let mut output = Output {
        status: ExitStatus::default(),
        stdout: Vec::new(),
        stderr: Vec::new(),
    };
    // Linux says that the end is an error.
    let _ = ours.read_to_end(&mut output.stdout);
    // A terminal puts this before the end of each line.
    output.stdout.retain(|&byte| byte != b'\r');
    let errors = child.stderr.as_mut().unwrap();
    errors.read_to_end(&mut output.stderr).unwrap();
    output.status = child.wait().unwrap();
    output
}

#[test]
fn it_prints_the_text_for_programs_and_more_for_people() {
    let nested = "*3\r\n:1\r\n*2\r\n+a\r\n$-1\r\n*0\r\n";
    let ten = format!("*10\r\n*2\r\n+a\r\n+b\r\n{}", "+c\r\n".repeat(9));
    let ten_lines = format!("a\nb{}\n", "\nc".repeat(9));
    let ten_shown =
        " 1) 1) a\n    2) b\n 2) c\n 3) c\n 4) c\n 5) c\n 6) c\n 7) c\n 8) c\n 9) c\n10) c\n";
    let report = "$8\r\n# A\r\nb:1\r\n";
    for (command, answer, text, shown) in [
        (&["GET", "a"][..], "$3\r\none\r\n", "one\n", "\"one\"\n"),
        (&["SET", "a", "1"], "+OK\r\n", "OK\n", "OK\n"),
        (&["DEL", "a"], ":-12\r\n", "-12\n", "(integer) -12\n"),
        (&["GET", "a"], "$-1\r\n", "\n", "(nil)\n"),
        (&["BLPOP", "a", "1"], "*-1\r\n", "\n", "(nil)\n"),
        (&["KEYS", "a"], "*0\r\n", "\n", "(empty array)\n"),
        (
            &["GET", "a"],
            "$12\r\n\"\\'\r\n\t\u{7}\u{8}\u{1}\u{7f}ä\r\n",
            "\"\\'\r\n\t\u{7}\u{8}\u{1}\u{7f}ä\n",
            "\"\\\"\\\\'\\r\\n\\t\\a\\b\\x01\\x7f\\xc3\\xa4\"\n",
        ),
        (
            &["XX"],
            nested,
            "1\na\n\n\n",
            "1) (integer) 1\n2) 1) a\n   2) (nil)\n3) (empty array)\n",
        ),
        (&["XX"], &ten, &ten_lines, ten_shown),
        // What is a text for people anyway. Here a line has its end already.
        (&["INFO"], report, "# A\r\nb:1\n", "# A\nb:1\n"),
        (&["info", "x"], "$2\r\na\n\r\n", "a\n", "a\n"),
        (&["Cluster", "nodes"], "$2\r\na\n\r\n", "a\n", "a\n"),
        (
            &["CLUSTER", "SHARDS"],
            "$2\r\na\n\r\n",
            "a\n\n",
            "\"a\\n\"\n",
        ),
        (&["GET", "nodes"], "$2\r\na\n\r\n", "a\n\n", "\"a\\n\"\n"),
    ] {
        let words = command
            .iter()
            .map(|word| format!("${}\r\n{word}\r\n", word.len()));
        let sent = format!("*{}\r\n{}", command.len(), words.collect::<String>());
        let piped = ask(command, answer, with_a_pipe);
        let in_a_terminal = ask(command, answer, in_a_terminal);
        for ((heard, output), printed) in [(piped, text), (in_a_terminal, shown)] {
            let what = format!("{command:?} {answer:?}: {output:?}");
            assert_eq!(heard, sent);
            assert!(
                output.status.success() && output.stderr.is_empty(),
                "{what}"
            );
            assert_eq!(String::from_utf8(output.stdout).unwrap(), printed, "{what}");
        }
    }
}

/// A script has to notice when a command is refused, or when nobody knows whether it was run.
#[test]
fn it_fails_if_there_is_no_answer_or_an_error() {
    let set = ["SET", "a", "1"];
    for (command, answer, error) in [
        (&set[..], "-ERR no\r\n", Some("Error: ERR no\n")),
        (&set, "", Some("unexpected end of file")),
        (&set, "+O", Some("unexpected end of file")),
        (
            &set,
            "HTTP/1.1 400\r\n",
            Some("no reply that this client understands"),
        ),
        // The health checks of containers send a `PING`. An error is an answer, too.
        (&[], "+PONG\r\n", None),
        (&["PING"], "-NOAUTH Authentication required.\r\n", None),
        (&["ping"], "-ERR no\r\n", None),
        (&["PING"], "", Some("did not answer the PING")),
        (
            &["PING"],
            "HTTP/1.1 400\r\n",
            Some("did not answer the PING"),
        ),
        (&["PING", "a"], "-ERR no\r\n", Some("Error: ERR no\n")),
        // A variable of a script that has no value.
        (
            &[""],
            "-ERR unknown command\r\n",
            Some("Error: ERR unknown command\n"),
        ),
        // This one is gone.
        (&["SHUTDOWN"], "", None),
        (
            &["SHUTDOWN", "NOSAVE"],
            "-ERR no\r\n",
            Some("Error: ERR no\n"),
        ),
    ] {
        let (_, output) = ask(command, answer, with_a_pipe);
        let what = format!("{command:?} {answer:?}: {output:?}");
        let errors = String::from_utf8(output.stderr).unwrap();
        if let Some(why) = error {
            assert_eq!(output.status.code(), Some(1), "{what}");
            assert!(errors.contains(why) && output.stdout.is_empty(), "{what}");
        } else {
            assert!(output.status.success() && errors.is_empty(), "{what}");
            // For a health check, one can see which kind of answer it was.
            assert_eq!(output.stdout, answer.replace('\r', "").as_bytes(), "{what}");
        }
    }
}

/// It may be an option of the real `redis-cli`. Then what follows is not a command, or not all of it.
#[test]
fn an_option_that_it_does_not_know_is_not_sent() {
    for arguments in [
        &["--raw", "FLUSHALL"][..],
        &["-a", "secret", "FLUSHALL"],
        &["-n", "one", "FLUSHALL"],
        &["--tls-name", "a.example", "FLUSHALL"],
    ] {
        let (sent, output) = ask(arguments, "+OK\r\n", with_a_pipe);
        assert_eq!(output.status.code(), Some(2), "{arguments:?}: {output:?}");
        assert!(output.stdout.is_empty() && sent.is_empty(), "{arguments:?}");
    }
}

#[test]
fn the_host_can_be_an_ipv6_address() {
    for (host, answer) in [("::1", "+here\r\n"), ("[::1]", "+here\r\n"), ("::1", "")] {
        // Not every machine has this address.
        let Ok(listener) = TcpListener::bind("[::1]:0") else {
            return;
        };
        let address = listener.local_addr().unwrap().to_string();
        let (_, output) = ask_at(listener, &["-h", host, "GET", "a"], answer, with_a_pipe);
        if answer.is_empty() {
            let errors = String::from_utf8(output.stderr).unwrap();
            let expected = format!("no answer from {address}");
            assert!(
                address.starts_with("[::1]:") && errors.contains(&expected),
                "{errors}"
            );
        } else {
            assert_eq!(output.stdout, b"here\n", "{output:?}");
        }
    }
}

/// A server in a process of its own, which ends with the test.
struct Server {
    process: Child,
    port: String,
}

impl Server {
    fn start(password: &str) -> Self {
        let port = common::free_port().to_string();
        let mut server = Command::new(PROGRAM);
        server.args([
            "server",
            "--port",
            &port,
            "--shards",
            "2",
            "--metrics-addr",
            "off",
        ]);
        server.env("IRONCACHE_REQUIREPASS", password);
        server.stdout(Stdio::null()).stderr(Stdio::null());
        let process = server.spawn().unwrap();
        let server = Self { process, port };
        assert!(until(|| cli(&server.port).status().unwrap().success()));
        server
    }

    /// What it answers to this. It must not be an error.
    fn answers<Word: AsRef<OsStr>>(&self, command: &[Word]) -> Vec<u8> {
        let output = cli(&self.port).args(command).output().unwrap();
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{output:?}"
        );
        output.stdout
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Look again and again whether this is so, for some time.
fn until(mut is_so: impl FnMut() -> bool) -> bool {
    (0..400).any(|_| {
        let so = is_so();
        if !so {
            std::thread::sleep(Duration::from_millis(50));
        }
        so
    })
}

fn until_it_has_ended(process: &mut Child) -> ExitStatus {
    let mut status = None;
    let mut has_ended = || {
        status = process.try_wait().unwrap();
        status.is_some()
    };
    assert!(until(&mut has_ended), "it goes on");
    status.unwrap()
}

fn file(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("ironcache-cli-{}-{name}", std::process::id()))
}

#[test]
fn a_real_server_gets_every_byte_of_a_command() {
    let server = Server::start("");
    for (command, answer) in [
        // Whatever comes after the first word belongs to the command.
        (&["RPUSH", "list", "-h", "--help", "", "-5"][..], "4\n"),
        (&["LRANGE", "list", "-9", "-1"], "-h\n--help\n\n-5\n"),
        (&["-n", "1", "EXISTS", "list"], "0\n"),
        (&["-n", "1", "SET", "a", "ä ö"], "OK\n"),
        (&["-n", "1", "GET", "a"], "ä ö\n"),
        (&["EXISTS", "a", "list"], "1\n"),
        (&["-n", "1"], "+PONG\n"),
        (&["-n", "99", "PING"], "-ERR DB index is out of range\n"),
    ] {
        let said = String::from_utf8(server.answers(command)).unwrap();
        assert_eq!(said, answer, "{command:?}");
    }
    let [set, get, a] = ["SET", "GET", "a"].map(OsStr::new);
    let bytes: Vec<u8> = (1..=255).collect();
    server.answers(&[set, a, OsStr::from_bytes(&bytes)]);
    assert_eq!(server.answers(&[get, a]), [&bytes[..], b"\n"].concat());

    // With this name it is the same program.
    let other_name = file("dir");
    std::fs::create_dir(&other_name).unwrap();
    let other_name = other_name.join("redis-cli");
    std::os::unix::fs::symlink(PROGRAM, &other_name).unwrap();
    let arguments = ["-p", &server.port, "STRLEN", "a"];
    let output = Command::new(&other_name).args(arguments).output().unwrap();
    std::fs::remove_dir_all(other_name.parent().unwrap()).unwrap();
    assert_eq!(output.stdout, b"255\n", "{output:?}");
}

#[test]
fn it_logs_in_with_the_password_that_there_is() {
    let server = Server::start("the one");
    let (right, wrong) = ("the one", "another");
    let [for_all, its_own] = PASSWORDS;
    let right_file = file("password");
    std::fs::write(&right_file, "the one\n").unwrap();
    let from_file = ["--auth-file", right_file.to_str().unwrap()];
    let as_default = ["--user", "default"];
    for (environment, options, error) in [
        (&[(for_all, right)][..], &[][..], None),
        (&[(for_all, right)], &as_default, None),
        (&[], &from_file, None),
        (&[], &[as_default, from_file].concat(), None),
        // In the container of the server.
        (&[(its_own, right)], &[], None),
        (&[(its_own, right)], &["-h", "localhost"], None),
        (&[(its_own, right), (for_all, "")], &[], None),
        // A file comes first, then the password for all.
        (&[(for_all, right), (its_own, wrong)], &[], None),
        (
            &[(for_all, wrong), (its_own, right)],
            &[],
            Some("WRONGPASS"),
        ),
        (&[(for_all, wrong), (its_own, wrong)], &from_file, None),
        // Its own password is not for other servers, and not for other users.
        (&[(its_own, right)], &["-h", "0.0.0.0"], Some("NOAUTH")),
        (&[(its_own, right)], &as_default, Some("WRONGPASS")),
        (&[], &[], Some("NOAUTH")),
        (&[], &["--auth-file", "/nowhere"], Some("/nowhere")),
    ] {
        let run = |command: &[&str]| {
            let mut cli = cli(&server.port);
            cli.envs(environment.iter().copied()).args(options);
            cli.args(command).output().unwrap()
        };
        let output = run(&["ECHO", "in"]);
        let what = format!("{environment:?} {options:?}: {output:?}");
        let errors = String::from_utf8(output.stderr).unwrap();
        if let Some(why) = error {
            assert!(
                output.status.code() == Some(1) && errors.contains(why),
                "{what}"
            );
            let how = "(--auth-file, or REDISCLI_AUTH in the environment)";
            assert_eq!(errors.contains(how), why == "NOAUTH", "{what}");
        } else {
            assert_eq!(output.stdout, b"in\n", "{what}");
        }
        // A server that refuses the login of a health check is well all the same.
        let said = String::from_utf8(run(&[]).stdout).unwrap();
        let expected = match error {
            None => "+PONG\n",
            Some("/nowhere") => "",
            Some(why) => &format!("-{why} "),
        };
        assert!(said.starts_with(expected), "{what}: {said}");
    }
    std::fs::remove_file(right_file).unwrap();
}

#[test]
fn a_subscriber_prints_each_message_until_the_server_is_gone() {
    let server = Server::start("");
    let printed = file("messages");
    let mut subscriber = cli(&server.port);
    subscriber.args(["SUBSCRIBE", "news", "more"]);
    subscriber.stdout(File::create(&printed).unwrap());
    let mut subscriber = subscriber.stderr(Stdio::null()).spawn().unwrap();
    let mut unread = cli(&server.port);
    unread.args(["SUBSCRIBE", "more"]).stdout(Stdio::piped());
    let mut unread = unread.stderr(Stdio::piped()).spawn().unwrap();
    let has_printed =
        |expected: &str| until(|| std::fs::read_to_string(&printed).unwrap() == expected);
    let mut expected = "subscribe\nnews\n1\nsubscribe\nmore\n2\n".to_owned();
    assert!(has_printed(&expected));
    let mut first = [0; 17];
    unread
        .stdout
        .take()
        .unwrap()
        .read_exact(&mut first)
        .unwrap();
    assert_eq!(&first, b"subscribe\nmore\n1\n");
    // Nobody reads the rest, as with `| head -3`. So it ends with the first message.
    assert_eq!(server.answers(&["PUBLISH", "more", "zero"]), b"2\n");
    let output = unread.wait_with_output().unwrap();
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{output:?}"
    );
    expected.push_str("message\nmore\nzero\n");
    for message in ["one", "two"] {
        assert_eq!(server.answers(&["PUBLISH", "more", message]), b"1\n");
        expected.extend(["message\nmore\n", message, "\n"]);
        assert!(has_printed(&expected), "{message}");
    }
    drop(server);
    assert_eq!(until_it_has_ended(&mut subscriber).code(), Some(1));
    std::fs::remove_file(printed).unwrap();
}

#[test]
fn a_real_server_stops_without_an_answer() {
    let mut server = Server::start("");
    assert_eq!(server.answers(&["SHUTDOWN"]), b"");
    assert!(until_it_has_ended(&mut server.process).success());
}
