// SPDX-License-Identifier: MIT OR Apache-2.0
//! A small client, with which the commands of this program, such as `ironcache upgrade`, talk to servers.

use std::fmt;
use std::io::{self, ErrorKind, Write as _};
use std::time::Duration;

use ironcache_runtime::{ClientTls, SecureStream};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

/// The longest line that a reply may have. A long text is no line: how long it is comes before it.
const LONGEST_LINE: u64 = 64 * 1024;

/// So deep lists may be in each other.
const DEEPEST: usize = 32;

/// The first byte of what a server with TLS answers to somebody who does not use it.
const TLS_ALERT: u8 = 21;

/// A server, and how to log in there.
#[derive(Clone)]
pub struct Server {
    /// Its host and port.
    pub address: String,
    /// The user, if it is not the default one.
    pub user: Option<String>,
    /// The password, if there is one.
    pub password: Option<String>,
    /// For a server that speaks TLS: how to recognize it.
    pub tls: Option<ClientTls>,
}

impl Server {
    /// A server without a login and without TLS.
    #[must_use]
    pub fn at(address: &str) -> Self {
        Self {
            address: address.to_owned(),
            user: None,
            password: None,
            tls: None,
        }
    }
}

/// The password stays out of logs.
impl fmt::Debug for Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server")
            .field("address", &self.address)
            .field("user", &self.user)
            .finish_non_exhaustive()
    }
}

/// Why a server has not done what it was asked for.
#[derive(Debug, thiserror::Error)]
pub enum AskError {
    /// It says no.
    #[error("{0}")]
    Refused(String),
    /// There is no reply, so nothing is known about what it has done.
    #[error(transparent)]
    Connection(#[from] io::Error),
}

/// Do this in a runtime of its own. (The commands that use this client have no other runtime.)
///
/// # Errors
/// If the system has nothing left for a runtime.
pub fn run<T>(exchange: impl Future<Output = T>) -> io::Result<T> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(exchange);
    // This does not wait for a look-up of the server's name that hangs.
    runtime.shutdown_background();
    Ok(result)
}

/// Give up after `limit`.
///
/// # Errors
/// That of `exchange`, or that it has taken too long.
pub async fn in_time<T, E: From<AskError>>(
    limit: Duration,
    exchange: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let result = tokio::time::timeout(limit, exchange).await;
    result.unwrap_or_else(|_late| {
        let why = format!("there was no answer within {limit:?}");
        Err(AskError::from(io::Error::new(ErrorKind::TimedOut, why)).into())
    })
}

/// Do this in a runtime of its own, and give up after `limit`.
///
/// # Errors
/// Those of [`run`] and [`in_time`].
pub fn within<T, E: From<AskError>>(
    limit: Duration,
    exchange: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    run(in_time(limit, exchange)).map_err(AskError::Connection)?
}

/// A connection to a server.
pub struct Connection(BufReader<SecureStream>);

/// What a server answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Answer {
    /// How it went, such as `OK`.
    Status(String),
    /// Something that is stored there, or a longer text.
    Text(Vec<u8>),
    /// A number.
    Number(i64),
    /// There is no such thing.
    Nothing,
    /// More of them.
    List(Vec<Self>),
    /// It says no.
    Error(String),
}

/// This has to be a text or a number.
fn text(answer: Answer) -> Result<String, AskError> {
    let why = match answer {
        Answer::Status(text) => return Ok(text),
        Answer::Text(text) => return Ok(String::from_utf8_lossy(&text).into_owned()),
        Answer::Number(number) => return Ok(number.to_string()),
        Answer::Error(why) => return Err(AskError::Refused(why)),
        Answer::Nothing => "this should not be nothing",
        Answer::List(_) => "this should be no list",
    };
    Err(io::Error::other(why).into())
}

impl Connection {
    /// Connect to `server`, and log in if there is a user or a password.
    ///
    /// # Errors
    /// If there is no connection, or if the server does not let us in.
    pub async fn open(server: &Server) -> Result<Self, AskError> {
        let stream = connect(server).await.map_err(|e| {
            io::Error::new(
                e.kind(),
                format!("no connection to {}: {e}", server.address),
            )
        })?;
        let mut connection = Self(BufReader::new(stream));
        let password = server.password.as_deref();
        match &server.user {
            Some(user) => {
                // A user may need no password, but this command needs the word.
                let password = password.unwrap_or_default();
                connection.ask(&["AUTH", user, password]).await?;
            }
            None => {
                if let Some(password) = password {
                    connection.ask(&["AUTH", password]).await?;
                }
            }
        }
        Ok(connection)
    }

    /// Send a command, and wait for the reply, which must be a text or a number.
    ///
    /// # Errors
    /// If the server refuses the command, or if there is no reply that this client understands.
    pub async fn ask(&mut self, command: &[&str]) -> Result<String, AskError> {
        text(self.answer_to(command).await?)
    }

    /// Send a command, and wait for the reply, which must be a list of texts and numbers.
    ///
    /// # Errors
    /// As those of [`Self::ask`].
    pub async fn ask_for_list(&mut self, command: &[&str]) -> Result<Vec<String>, AskError> {
        match self.answer_to(command).await? {
            Answer::List(answers) => answers.into_iter().map(text).collect(),
            Answer::Error(why) => Err(AskError::Refused(why)),
            _ => Err(io::Error::other("this should be a list").into()),
        }
    }

    /// Send a command, and wait for the reply, whatever that is.
    ///
    /// # Errors
    /// If there is no reply that this client understands.
    pub async fn answer_to(&mut self, command: &[impl AsRef<[u8]>]) -> io::Result<Answer> {
        let mut request = Vec::new();
        write!(request, "*{}\r\n", command.len())?;
        for word in command.iter().map(AsRef::as_ref) {
            write!(request, "${}\r\n", word.len())?;
            request.extend_from_slice(word);
            request.extend_from_slice(b"\r\n");
        }
        self.0.write_all(&request).await?;
        self.0.flush().await?;
        self.next_answer().await
    }

    /// Whatever comes next. (After a `SUBSCRIBE` a server goes on sending.)
    ///
    /// # Errors
    /// If nothing comes any more, or something that this client does not understand.
    pub async fn next_answer(&mut self) -> io::Result<Answer> {
        self.answer(0).await
    }

    async fn answer(&mut self, depth: usize) -> io::Result<Answer> {
        let mut line = Vec::new();
        let mut beginning = (&mut self.0).take(LONGEST_LINE);
        beginning.read_until(b'\n', &mut line).await?;
        if line.first() == Some(&TLS_ALERT) {
            return Err(io::Error::other("the server expects TLS"));
        }
        let line = String::from_utf8_lossy(&line);
        let Some(line) = line.strip_suffix("\r\n") else {
            return Err(ErrorKind::UnexpectedEof.into());
        };
        let (kind, rest) = line.split_at_checked(1).unwrap_or_default();
        match (kind, rest.parse::<i64>()) {
            ("+", _) => Ok(Answer::Status(rest.to_owned())),
            ("-", _) => Ok(Answer::Error(rest.to_owned())),
            (":", Ok(number)) => Ok(Answer::Number(number)),
            ("$" | "*", Ok(-1)) => Ok(Answer::Nothing),
            ("$", Ok(length @ 0..)) => Ok(Answer::Text(self.rest(length.unsigned_abs()).await?)),
            ("*", Ok(count @ 0..)) if depth < DEEPEST => {
                let mut list = Vec::new();
                for _ in 0..count {
                    list.push(Box::pin(self.answer(depth + 1)).await?);
                }
                Ok(Answer::List(list))
            }
            _ => {
                let why = format!("{line:?} is no reply that this client understands");
                Err(io::Error::other(why))
            }
        }
    }

    /// The rest of a reply of so many bytes.
    async fn rest(&mut self, length: u64) -> io::Result<Vec<u8>> {
        let mut text = Vec::new();
        let length = length.saturating_add(2);
        let read = (&mut self.0).take(length).read_to_end(&mut text).await?;
        if read as u64 != length || !text.ends_with(b"\r\n") {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        text.truncate(read - 2);
        Ok(text)
    }
}

async fn connect(server: &Server) -> io::Result<SecureStream> {
    let tcp = TcpStream::connect(&server.address).await?;
    // The end of a TLS handshake and the first command are two small messages in a row.
    tcp.set_nodelay(true)?;
    match &server.tls {
        Some(tls) => tls.connect(tcp).await,
        None => Ok(SecureStream::plain(tcp)),
    }
}

#[cfg(test)]
pub(crate) mod made_up {
    use super::Server;
    use std::io::{BufRead, BufReader, Write as _};
    use std::sync::{Arc, Mutex};

    /// The commands that a server has got so far, the words of each joined by spaces.
    pub(crate) type Commands = Arc<Mutex<Vec<String>>>;

    /// A server on a thread of its own: it takes one connection per script, answers every command with
    /// the next reply, and hangs up after the last one. An empty reply is an answer that gets lost.
    pub(crate) fn server(scripts: Vec<Vec<Vec<u8>>>) -> (Server, Commands) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let server = Server::at(&listener.local_addr().unwrap().to_string());
        let commands = Commands::default();
        let log = Arc::clone(&commands);
        std::thread::spawn(move || {
            for script in scripts {
                let (mut client, _) = listener.accept().unwrap();
                let mut from = BufReader::new(client.try_clone().unwrap());
                for reply in script {
                    log.lock().unwrap().push(read_command(&mut from));
                    client.write_all(&reply).unwrap();
                }
            }
        });
        (server, commands)
    }

    fn read_command(from: &mut impl BufRead) -> String {
        fn header(from: &mut impl BufRead, kind: char) -> usize {
            let mut line = String::new();
            from.read_line(&mut line).unwrap();
            line.trim_end().strip_prefix(kind).unwrap().parse().unwrap()
        }
        let words = (0..header(from, '*')).map(|_| {
            let mut word = vec![0; header(from, '$') + 2]; // + CRLF
            from.read_exact(&mut word).unwrap();
            word.truncate(word.len() - 2);
            String::from_utf8(word).unwrap()
        });
        words.collect::<Vec<_>>().join(" ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replies(texts: &[&str]) -> Vec<Vec<u8>> {
        texts.iter().map(|text| text.as_bytes().to_vec()).collect()
    }

    /// What the first of these replies to `PING` is.
    fn answer(reply: &str) -> Result<String, String> {
        let (server, _) = made_up::server(vec![replies(&[reply])]);
        let ask = async { Connection::open(&server).await?.ask(&["PING"]).await };
        within::<_, AskError>(Duration::from_secs(20), ask).map_err(|e| e.to_string())
    }

    #[test]
    fn a_reply_is_a_text_or_an_error() {
        for (reply, text) in [
            ("+PONG\r\n", "PONG"),
            ("$6\r\na\r\nb:c\r\n", "a\r\nb:c"),
            ("$0\r\n\r\n", ""),
            (":12\r\n", "12"),
        ] {
            assert_eq!(answer(reply).unwrap(), text);
        }
        let unknown = "is no reply that this client understands";
        let deep = "*1\r\n".repeat(32) + ":1\r\n";
        let too_deep = "*1\r\n".repeat(33);
        for (reply, why) in [
            ("-ERR no\r\n", "ERR no".to_owned()),
            ("", "unexpected end of file".to_owned()),
            ("+PO", "unexpected end of file".to_owned()),
            ("$4\r\nPO", "unexpected end of file".to_owned()),
            ("$9\r\nPONG\r\n", "unexpected end of file".to_owned()),
            ("$2\r\nPONG\r\n", "unexpected end of file".to_owned()),
            ("$-1\r\n", "this should not be nothing".to_owned()),
            ("$-2\r\n", format!("\"$-2\" {unknown}")),
            ("HTTP/1.1 400\r\n", format!("\"HTTP/1.1 400\" {unknown}")),
            ("*1\r\n+PONG\r\n", "this should be no list".to_owned()),
            (&deep, "this should be no list".to_owned()),
            (&too_deep, format!("\"*1\" {unknown}")),
            (
                "\u{15}\u{3}\u{3}\0\u{2}\u{2}\n",
                "the server expects TLS".to_owned(),
            ),
        ] {
            assert_eq!(answer(reply).unwrap_err(), why, "{reply:?}");
        }
    }

    #[test]
    fn a_list_has_texts_and_numbers() {
        let script = [
            "*3\r\n$1\r\na\r\n:1\r\n+b\r\n",
            "*0\r\n",
            "+c\r\n",
            "*2\r\n+a\r\n",
        ];
        let (server, commands) = made_up::server(vec![replies(&script)]);
        let ask = async {
            let mut connection = Connection::open(&server).await?;
            let mut lists = Vec::new();
            for word in ["1", "2", "3", "4"] {
                let list = connection.ask_for_list(&["LIST", word]).await;
                lists.push(list.map_err(|e| e.to_string()));
            }
            Ok::<_, AskError>(lists)
        };
        let lists = within(Duration::from_secs(20), ask).unwrap();
        let words = |words: &[&str]| Ok(words.iter().map(|word| (*word).to_owned()).collect());
        assert_eq!(lists[0], words(&["a", "1", "b"]));
        assert_eq!(lists[1], words(&[]));
        assert_eq!(lists[2], Err("this should be a list".to_owned()));
        assert_eq!(lists[3], Err("unexpected end of file".to_owned()));
        assert_eq!(
            *commands.lock().unwrap(),
            ["LIST 1", "LIST 2", "LIST 3", "LIST 4"]
        );
    }

    #[test]
    fn a_user_logs_in_with_the_name_and_the_password() {
        let word = |word: &str| Some(word.to_owned());
        let ok = replies(&["+OK\r\n"]);
        let refused = replies(&["-WRONGPASS no\r\n"]);
        let (mut server, commands) = made_up::server(vec![vec![], ok.clone(), ok, refused]);
        for (user, password, expected) in [
            (None, None, Ok(())),
            (None, word("key"), Ok(())),
            (word("me"), None, Ok(())),
            (word("me"), word("key"), Err("WRONGPASS no".to_owned())),
        ] {
            (server.user, server.password) = (user, password);
            let shown = format!("{server:?}");
            assert!(!shown.contains("key"), "{shown}");
            let open = async { Connection::open(&server).await.map(|_connection| ()) };
            let opened = within(Duration::from_secs(20), open);
            assert_eq!(opened.map_err(|e: AskError| e.to_string()), expected);
        }
        let expected = ["AUTH key", "AUTH me ", "AUTH me key"];
        assert_eq!(*commands.lock().unwrap(), expected);
    }

    #[test]
    fn an_exchange_without_an_end_is_broken_off() {
        // It takes the connection and the command, and then waits for another one.
        let (server, _) = made_up::server(vec![replies(&["", ""])]);
        let ask = async { Connection::open(&server).await?.ask(&["PING"]).await };
        let late = within::<_, AskError>(Duration::from_millis(100), ask).unwrap_err();
        assert_eq!(late.to_string(), "there was no answer within 100ms");
    }
}
