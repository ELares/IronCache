// SPDX-License-Identifier: MIT OR Apache-2.0
//! `ironcache cli`: send one command to a server, and print the answer as `redis-cli` does. In the image of the server there
//! is no other client, and no shell either.

use std::fmt::{self, Write as _};
use std::io::{self, ErrorKind, IsTerminal as _, Write as _};
use std::os::unix::ffi::OsStrExt as _;
use std::time::Duration;

use anyhow::{Context as _, bail};
use ironcache::client::{self, Answer, AskError, Connection, Server};
use ironcache::upgrade::read_auth_file;

use crate::cli::CliArgs;

/// So long may it take until the server has let us in, or has answered a `PING`. Other commands take as long as they like.
const PATIENCE: Duration = Duration::from_secs(10);

/// Send the command, and print the answer.
///
/// # Errors
/// If there is no answer, or if it is an error (which only a `PING` may get).
pub fn run(args: &CliArgs) -> anyhow::Result<()> {
    let command: Vec<_> = args.command.iter().map(|word| word.as_bytes()).collect();
    let [first, second] = [0, 1].map(|i| command.get(i).copied().unwrap_or_default());
    let [first, second] = [first, second].map(<[u8]>::to_ascii_uppercase);
    let server = server(args)?;
    if command.is_empty() || first == b"PING" && command.len() == 1 {
        return ping(&server, args.database);
    }

    // These answer with a text for people, which has lines of its own.
    let is_report = matches!(
        (&*first, &*second),
        (b"INFO" | b"LOLWUT", _)
            | (b"CLIENT", b"INFO" | b"LIST")
            | (b"CLUSTER", b"INFO" | b"NODES")
            | (b"LATENCY" | b"MEMORY", b"DOCTOR")
    );
    let goes_on = matches!(&*first, b"SUBSCRIBE" | b"PSUBSCRIBE" | b"SSUBSCRIBE");
    client::run(async {
        let open = open(&server, args.database);
        let mut connection = client::in_time(PATIENCE, open).await?;
        let mut answer = connection.answer_to(&command).await;
        loop {
            let said = match answer {
                Ok(Answer::Error(why)) if why.starts_with("NOAUTH") => {
                    bail!("{why} (--auth-file, or REDISCLI_AUTH in the environment)")
                }
                Ok(Answer::Error(why)) => bail!(why),
                Ok(answer) => shown(&answer, is_report, io::stdout().is_terminal()),
                // A server that stops because of this command says nothing any more.
                Err(e) if first == b"SHUTDOWN" && is_the_end(&e) => return Ok(()),
                Err(e) => {
                    return Err(e).with_context(|| format!("no answer from {}", server.address));
                }
            };
            if !print(&said)? || !goes_on {
                return Ok(());
            }
            answer = connection.next_answer().await;
        }
    })?
}

/// Whether the server answers. Health checks go by the exit code, and an error is an answer, too: the server may want a
/// login, and that is no reason to restart it. (While it loads its data it does not answer at all.)
fn ping(server: &Server, database: Option<u32>) -> anyhow::Result<()> {
    let ping = async { open(server, database).await?.ask(&["PING"]).await };
    let said = match client::within(PATIENCE, ping) {
        Ok(answer) => format!("+{answer}\n"),
        Err(AskError::Refused(why)) => format!("-{why}\n"),
        Err(e) => {
            return Err(e).with_context(|| format!("{} did not answer the PING", server.address));
        }
    };
    print(said.as_bytes())?;
    Ok(())
}

fn server(args: &CliArgs) -> anyhow::Result<Server> {
    let host = args.host.trim_matches(['[', ']']);
    let address = if host.contains(':') {
        format!("[{host}]:{}", args.port)
    } else {
        format!("{host}:{}", args.port)
    };
    let tls = args.tls.for_server(&address);
    let set = |name| std::env::var(name).ok().filter(|value| !value.is_empty());
    let password = if args.auth_file.is_some() {
        read_auth_file(args.auth_file.as_deref())?
    } else if let Some(password) = set("REDISCLI_AUTH") {
        Some(password)
    } else if args.user.is_none() && ["127.0.0.1", "::1", "localhost"].contains(&host) {
        // In the container of a server, this is its own password. It is not for others.
        set("IRONCACHE_REQUIREPASS")
    } else {
        None
    };
    Ok(Server {
        address,
        user: args.user.clone(),
        password,
        tls: tls.context("--tls-ca or --tls-name")?,
    })
}

/// Connect, log in, and choose the database.
async fn open(server: &Server, database: Option<u32>) -> Result<Connection, AskError> {
    let mut connection = Connection::open(server).await?;
    if let Some(database) = database {
        let database = database.to_string();
        connection.ask(&["SELECT", &database]).await?;
    }
    Ok(connection)
}

fn is_the_end(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
    )
}

/// Whether anybody still reads what this prints. (With `| head -1`, nobody reads the second line.)
fn print(text: &[u8]) -> io::Result<bool> {
    let mut out = io::stdout().lock();
    match out.write_all(text).and_then(|()| out.flush()) {
        Err(e) if e.kind() == ErrorKind::BrokenPipe => Ok(false),
        done => done.map(|()| true),
    }
}

/// What to print. A terminal shows of what kind the answer is. A program only gets the text.
fn shown(answer: &Answer, is_report: bool, in_a_terminal: bool) -> Vec<u8> {
    if in_a_terminal && !is_report {
        return ForPeople(answer, "").to_string().into_bytes();
    }
    let mut text = Vec::new();
    add_text(&mut text, answer);
    if !is_report || !text.ends_with(b"\n") {
        text.push(b'\n');
    }
    text
}

/// Only the text, with each element of a list in a line of its own.
fn add_text(text: &mut Vec<u8>, answer: &Answer) {
    match answer {
        Answer::Status(more) | Answer::Error(more) => text.extend(more.as_bytes()),
        Answer::Text(more) => text.extend(more),
        Answer::Number(number) => text.extend(number.to_string().as_bytes()),
        Answer::Nothing => {}
        Answer::List(answers) => {
            for (i, answer) in answers.iter().enumerate() {
                if i > 0 {
                    text.push(b'\n');
                }
                add_text(text, answer);
            }
        }
    }
}

/// An answer, and what stands before each of its lines but the first.
struct ForPeople<'a>(&'a Answer, &'a str);

impl fmt::Display for ForPeople<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(answer, margin) = self;
        match answer {
            Answer::Status(text) => writeln!(f, "{text}"),
            Answer::Error(why) => writeln!(f, "(error) {why}"),
            Answer::Number(number) => writeln!(f, "(integer) {number}"),
            Answer::Nothing => writeln!(f, "(nil)"),
            Answer::Text(text) => {
                f.write_char('"')?;
                for &byte in text {
                    match byte {
                        b'\'' => f.write_char('\'')?,
                        7 => f.write_str("\\a")?,
                        8 => f.write_str("\\b")?,
                        _ => write!(f, "{}", byte.escape_ascii())?,
                    }
                }
                f.write_str("\"\n")
            }
            Answer::List(answers) if answers.is_empty() => writeln!(f, "(empty array)"),
            Answer::List(answers) => {
                let width = answers.len().to_string().len();
                let deeper = format!("{margin}{:1$}", "", width + 2);
                for (i, answer) in answers.iter().enumerate() {
                    let margin = if i == 0 { "" } else { margin };
                    write!(f, "{margin}{:width$}) ", i + 1)?;
                    ForPeople(answer, &deeper).fmt(f)?;
                }
                Ok(())
            }
        }
    }
}
