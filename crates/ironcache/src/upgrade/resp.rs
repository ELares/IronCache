// SPDX-License-Identifier: MIT OR Apache-2.0
//! A small client, with which the commands for upgrades talk to servers.

use std::fmt::Write as _;
use std::io::{self, ErrorKind};

use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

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

/// A connection to a server.
pub struct Connection(BufReader<TcpStream>);

impl Connection {
    /// Connect to `address` (a host and a port), and log in if there is a password.
    ///
    /// # Errors
    /// If there is no connection, or the password is wrong.
    pub async fn open(address: &str, password: Option<&str>) -> Result<Self, AskError> {
        let mut connection = Self(BufReader::new(TcpStream::connect(address).await?));
        if let Some(password) = password {
            connection.ask(&["AUTH", password]).await?;
        }
        Ok(connection)
    }

    /// Send a command, and wait for the reply, which must be a text or a number.
    ///
    /// # Errors
    /// If the server refuses the command, or if there is no reply that this client understands.
    pub async fn ask(&mut self, command: &[&str]) -> Result<String, AskError> {
        let mut request = format!("*{}\r\n", command.len());
        for word in command {
            let _ = write!(request, "${}\r\n{word}\r\n", word.len());
        }
        self.0.write_all(request.as_bytes()).await?;

        let mut line = Vec::new();
        self.0.read_until(b'\n', &mut line).await?;
        let line = String::from_utf8_lossy(&line);
        let Some(line) = line.strip_suffix("\r\n") else {
            return Err(io::Error::from(ErrorKind::UnexpectedEof).into());
        };
        match line.split_at_checked(1) {
            Some(("+" | ":", text)) => Ok(text.to_owned()),
            Some(("-", error)) => Err(AskError::Refused(error.to_owned())),
            Some(("$", length)) => self.text(length.parse().map_err(io::Error::other)?).await,
            _ => Err(io::Error::other(format!("{line:?} is no reply to {}", command[0])).into()),
        }
    }

    /// The rest of a reply of so many bytes.
    async fn text(&mut self, length: u64) -> Result<String, AskError> {
        let mut text = Vec::new();
        let mut rest = (&mut self.0).take(length.saturating_add(2));
        rest.read_to_end(&mut text).await?;
        let Some(text) = text.strip_suffix(b"\r\n") else {
            return Err(io::Error::from(ErrorKind::UnexpectedEof).into());
        };
        Ok(String::from_utf8_lossy(text).into_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    /// The replies to `PING` of a server that expects `expected` and answers with `replies`.
    async fn ask(password: Option<&str>, expected: &str, replies: &str) -> Vec<String> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = async {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut request = vec![0; expected.len()];
            client.write_all(replies.as_bytes()).await.unwrap();
            client.read_exact(&mut request).await.unwrap();
            assert_eq!(String::from_utf8(request).unwrap(), expected);
        };
        let client = async {
            let mut said = Vec::new();
            match Connection::open(&address, password).await {
                Err(error) => said.push(format!("login: {error}")),
                Ok(mut connection) => {
                    for _ in 0..expected.matches("PING").count() {
                        let reply = connection.ask(&["PING"]).await;
                        said.push(reply.unwrap_or_else(|error| format!("error: {error}")));
                    }
                }
            }
            said
        };
        tokio::join!(server, client).1
    }

    #[tokio::test]
    async fn a_reply_is_a_text_or_an_error() {
        let ping = "*1\r\n$4\r\nPING\r\n";
        let auth = "*2\r\n$4\r\nAUTH\r\n$3\r\nkey\r\n";
        let replies = "+PONG\r\n-ERR no\r\n$6\r\na\r\nb:c\r\n$0\r\n\r\n:12\r\n";
        let expected = ["PONG", "error: ERR no", "a\r\nb:c", "", "12"];
        assert_eq!(ask(None, &ping.repeat(5), replies).await, expected);
        let expected = format!("{auth}{ping}");
        let said = ask(Some("key"), &expected, "+OK\r\n+PONG\r\n").await;
        assert_eq!(said, ["PONG"]);
        let said = ask(Some("key"), auth, "-WRONGPASS no\r\n").await;
        assert_eq!(said, ["login: WRONGPASS no"]);

        for (replies, why) in [
            ("", "unexpected end of file"),
            ("+PO", "unexpected end of file"),
            ("$4\r\nPO", "unexpected end of file"),
            ("HTTP/1.1 400\r\n", "\"HTTP/1.1 400\" is no reply to PING"),
            ("$-1\r\n", "invalid digit found in string"),
        ] {
            let expected = format!("error: {why}");
            assert_eq!(ask(None, ping, replies).await, [expected]);
        }
    }
}
