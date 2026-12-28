// SPDX-License-Identifier: MIT OR Apache-2.0
//! A small client, with which the commands of this program, such as `ironcache upgrade`, talk to servers.

use std::fmt::{self, Write as _};
use std::io::{self, ErrorKind};
use std::path::Path;
use std::time::Duration;

use ironcache_runtime::{ClientTls, SecureStream, TlsConfigError};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

/// The longest line that a reply may have. A long text is no line: how long it is comes before it.
const LONGEST_LINE: u64 = 64 * 1024;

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

/// How to connect with the server at `address`. With a file of authorities (`ca`), it is with TLS, and the server needs a
/// certificate that one of them has signed, for `name` or else for the host in the address. If it `takes_any`, it is with
/// TLS, too, but every certificate is good enough. Otherwise it is without TLS.
///
/// # Errors
/// The file is no good, or this is no name.
pub fn tls_for(
    address: &str,
    ca: Option<&Path>,
    name: Option<&str>,
    takes_any: bool,
) -> Result<Option<ClientTls>, TlsConfigError> {
    let host = address.rsplit_once(':').map_or(address, |(host, _)| host);
    let name = name.unwrap_or(host.trim_matches(['[', ']']));
    match ca {
        Some(ca) => ClientTls::new(&ca.to_string_lossy(), name).map(Some),
        None if takes_any => ClientTls::with_anybody(name).map(Some),
        None => Ok(None),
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

/// Do this in a runtime of its own, and give up after `limit`. (The commands that use this client have no other runtime.)
///
/// # Errors
/// That of `exchange`, or that it has taken too long.
pub fn within<T, E: From<AskError>>(
    limit: Duration,
    exchange: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(AskError::Connection)?;
    let result = runtime.block_on(async { tokio::time::timeout(limit, exchange).await });
    // This does not wait for a look-up of the server's name that hangs.
    runtime.shutdown_background();
    result.unwrap_or_else(|_late| {
        let why = format!("there was no answer within {limit:?}");
        Err(AskError::from(io::Error::new(ErrorKind::TimedOut, why)).into())
    })
}

/// A connection to a server.
pub struct Connection(BufReader<SecureStream>);

/// What a server answers, if that is no error.
enum Reply {
    /// A text or a number.
    Text(String),
    /// So many replies, which come next.
    List(u64),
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
        self.send(command).await?;
        self.text().await
    }

    /// Send a command, and wait for the reply, which must be a list of texts and numbers.
    ///
    /// # Errors
    /// As those of [`Self::ask`].
    pub async fn ask_for_list(&mut self, command: &[&str]) -> Result<Vec<String>, AskError> {
        self.send(command).await?;
        let Reply::List(count) = self.reply().await? else {
            return Err(io::Error::other("this should be a list").into());
        };
        let mut texts = Vec::new();
        for _ in 0..count {
            texts.push(self.text().await?);
        }
        Ok(texts)
    }

    async fn send(&mut self, command: &[&str]) -> io::Result<()> {
        let mut request = format!("*{}\r\n", command.len());
        for word in command {
            let _ = write!(request, "${}\r\n{word}\r\n", word.len());
        }
        self.0.write_all(request.as_bytes()).await?;
        self.0.flush().await
    }

    async fn text(&mut self) -> Result<String, AskError> {
        match self.reply().await? {
            Reply::Text(text) => Ok(text),
            Reply::List(_) => Err(io::Error::other("this should be no list").into()),
        }
    }

    async fn reply(&mut self) -> Result<Reply, AskError> {
        let mut line = Vec::new();
        let mut beginning = (&mut self.0).take(LONGEST_LINE);
        beginning.read_until(b'\n', &mut line).await?;
        if line.first() == Some(&TLS_ALERT) {
            return Err(io::Error::other("the server expects TLS").into());
        }
        let line = String::from_utf8_lossy(&line);
        let Some(line) = line.strip_suffix("\r\n") else {
            return Err(io::Error::from(ErrorKind::UnexpectedEof).into());
        };
        let (kind, rest) = line.split_at_checked(1).unwrap_or_default();
        match (kind, rest.parse::<u64>()) {
            ("+" | ":", _) => Ok(Reply::Text(rest.to_owned())),
            ("-", _) => Err(AskError::Refused(rest.to_owned())),
            ("$", Ok(length)) => Ok(Reply::Text(self.rest(length).await?)),
            ("*", Ok(count)) => Ok(Reply::List(count)),
            _ => {
                let why = format!("{line:?} is no reply that this client understands");
                Err(io::Error::other(why).into())
            }
        }
    }

    /// The rest of a reply of so many bytes.
    async fn rest(&mut self, length: u64) -> io::Result<String> {
        let mut text = Vec::new();
        let mut rest = (&mut self.0).take(length.saturating_add(2));
        rest.read_to_end(&mut text).await?;
        let Some(text) = text.strip_suffix(b"\r\n") else {
            return Err(ErrorKind::UnexpectedEof.into());
        };
        Ok(String::from_utf8_lossy(text).into_owned())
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
        for (reply, why) in [
            ("-ERR no\r\n", "ERR no".to_owned()),
            ("", "unexpected end of file".to_owned()),
            ("+PO", "unexpected end of file".to_owned()),
            ("$4\r\nPO", "unexpected end of file".to_owned()),
            ("$-1\r\n", format!("\"$-1\" {unknown}")),
            ("HTTP/1.1 400\r\n", format!("\"HTTP/1.1 400\" {unknown}")),
            ("*1\r\n+PONG\r\n", "this should be no list".to_owned()),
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
    fn a_server_with_tls_has_the_name_of_its_host_or_another_one() {
        let tls = |address: &str, ca: Option<&str>, name, takes_any| {
            let tls = tls_for(address, ca.map(Path::new), name, takes_any);
            tls.map(|tls| tls.is_some()).map_err(|e| e.to_string())
        };
        assert_eq!(tls("a.example:1", None, None, false), Ok(false));
        assert_eq!(tls("a.example:1", None, None, true), Ok(true));
        assert_eq!(tls("[::1]:1", None, None, true), Ok(true));
        let wrong = "\"no name\" is neither the name of a host nor an IP address";
        assert_eq!(tls("no name:1", None, None, true), Err(wrong.to_owned()));
        assert_eq!(tls("no name:1", None, Some("::1"), true), Ok(true));
        // With a file, the certificate is always checked.
        let missing = tls("a.example:1", Some("/no/such/file"), None, true).unwrap_err();
        assert!(missing.contains("/no/such/file"), "{missing}");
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
