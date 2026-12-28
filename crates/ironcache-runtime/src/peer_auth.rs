// SPDX-License-Identifier: MIT OR Apache-2.0
//! How two nodes find out that they belong to the same cluster: both know the same secret (`cluster_secret`).
//!
//! None of them ever sends it. Each one proves to the other that it knows it:
//!
//! | | from | what |
//! |---|---|---|
//! | 1 | dialer | [`GREETING`], 32 random bytes |
//! | 2 | listener | [`GREETING`], 32 random bytes |
//! | 3 | dialer | its proof |
//! | 4 | listener | its proof, but only if that of the dialer was right |
//!
//! A proof is an HMAC-SHA256 with the secret as the key. What is signed says which end has made the proof, and it
//! has the random bytes of both ends and 32 bytes that belong to this TLS connection only
//! ([`SecureStream::channel_binding`]). So:
//!
//! - A proof is of no use for any other connection.
//! - It is of no use at the end that has made it either, so nothing is won by sending it back.
//! - Whoever is between two nodes with a TLS connection to each of them can pass on everything, but no proof is
//!   right for the connection at the other side.
//! - Whoever connects to a node learns nothing that could help to guess the secret. (Whoever a node connects to
//!   does: a proof to try guesses on. So the secret must be one that nobody can guess.)
//!
//! Without TLS this is only about who opens a connection. Nothing protects what comes after that.

use crate::tls::{HANDSHAKE_TIMEOUT, SecureStream};
use ring::hmac;
use ring::rand::{SecureRandom as _, SystemRandom};
use std::{fmt, io};

/// What both ends begin with. The last byte is the version of all this.
///
/// Older versions of IronCache sent the length of the secret instead, and then the secret.
const GREETING: [u8; 8] = *b"ICPEER\0\x01";

/// The size of everything else: of the random bytes, of a proof, and of what is signed for it.
type Block = [u8; 32];

/// Which end of a connection a node is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// It has opened the connection.
    Dialer,
    /// It has accepted the connection.
    Listener,
}

/// Why a node does not talk to another one.
#[derive(Debug)]
pub enum SecretError {
    /// The connection does not work, or the other end has not answered in time.
    Io(io::Error),
    /// The other end does something else.
    Malformed,
    /// The other end does not have the same secret.
    Mismatch,
}

impl SecretError {
    /// The same, but say so if all that is known is that the other end has closed the connection.
    fn if_closed(self, meaning: SecretError) -> Self {
        match self {
            SecretError::Io(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
                ) =>
            {
                meaning
            }
            other => other,
        }
    }
}

impl fmt::Display for SecretError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SecretError::Io(e) => write!(f, "the check of the cluster_secret has failed: {e}"),
            SecretError::Malformed => f.write_str(
                "the other end does not check the cluster_secret as this version does (do both nodes have \
                 one, the same cluster_tls and the same version?)",
            ),
            SecretError::Mismatch => f.write_str("the other node has another cluster_secret"),
        }
    }
}

impl std::error::Error for SecretError {}

/// Find out whether the node at the other end of `stream` knows the `secret`, too, and prove to it that this one
/// does. This comes first on a connection, right after the TLS handshake if there is one. `end` is the end of this
/// node. It takes at most [`HANDSHAKE_TIMEOUT`].
///
/// # Errors
///
/// [`SecretError`]. The connection must not be used then.
pub async fn authenticate_peer(
    stream: &mut SecureStream,
    end: End,
    secret: &[u8],
) -> Result<(), SecretError> {
    let checked = tokio::time::timeout(HANDSHAKE_TIMEOUT, check_each_other(stream, end, secret));
    checked.await.unwrap_or_else(|_| {
        let e = io::Error::new(io::ErrorKind::TimedOut, "it has taken too long");
        Err(SecretError::Io(e))
    })
}

async fn check_each_other(
    stream: &mut SecureStream,
    end: End,
    secret: &[u8],
) -> Result<(), SecretError> {
    let mut mine = [0; 32];
    let filled = SystemRandom::new().fill(&mut mine);
    filled.map_err(|_| SecretError::Io(io::Error::other("the system has no random numbers")))?;
    let proofs = Proofs {
        key: hmac::Key::new(hmac::HMAC_SHA256, secret),
        channel: stream.channel_binding().map_err(SecretError::Io)?,
        dialer: mine,
        listener: mine,
    };
    match end {
        End::Dialer => {
            greet(stream, &mine).await?;
            // A node that expects something else closes the connection.
            let listener = greeted(stream)
                .await
                .map_err(|e| e.if_closed(SecretError::Malformed))?;
            let proofs = Proofs { listener, ..proofs };
            send(stream, &proofs.of(End::Dialer)).await?;
            // So does one that expects another proof.
            let proof = read(stream).await.map_err(SecretError::Io);
            let proof = proof.map_err(|e| e.if_closed(SecretError::Mismatch))?;
            proofs.check(End::Listener, &proof)
        }
        End::Listener => {
            let dialer = greeted(stream).await?;
            let proofs = Proofs { dialer, ..proofs };
            greet(stream, &mine).await?;
            let proof = read(stream).await.map_err(SecretError::Io)?;
            proofs.check(End::Dialer, &proof)?;
            send(stream, &proofs.of(End::Listener)).await
        }
    }
}

/// What the two ends of a connection have to show each other.
struct Proofs {
    key: hmac::Key,
    channel: Block,
    /// The random bytes of the dialer.
    dialer: Block,
    /// Those of the listener.
    listener: Block,
}

impl Proofs {
    /// What is signed for the proof of this `end`. All parts have a fixed length, so it can't be read in two ways.
    fn signed(&self, end: End) -> [u8; 4 * 32] {
        let end = match end {
            End::Dialer => *b"ironcache cluster peer v1 dialer",
            End::Listener => *b"ironcache cluster peer v1 accept",
        };
        let parts = [end, self.dialer, self.listener, self.channel];
        let mut signed = [0; 4 * 32];
        signed.copy_from_slice(parts.as_flattened());
        signed
    }

    /// The proof of this `end`.
    fn of(&self, end: End) -> Block {
        let mut proof = [0; 32];
        proof.copy_from_slice(hmac::sign(&self.key, &self.signed(end)).as_ref());
        proof
    }

    /// Whether this is the proof of this `end`. How long that takes says nothing about where they differ.
    fn check(&self, end: End, proof: &Block) -> Result<(), SecretError> {
        let checked = hmac::verify(&self.key, &self.signed(end), proof);
        checked.map_err(|_| SecretError::Mismatch)
    }
}

async fn greet(stream: &mut SecureStream, random: &Block) -> Result<(), SecretError> {
    let greeting = [&GREETING[..], random].concat();
    stream.send(greeting).await.map_err(SecretError::Io)?;
    Ok(())
}

/// The random bytes of the other end.
async fn greeted(stream: &mut SecureStream) -> Result<Block, SecretError> {
    let mut greeting = [0; GREETING.len()];
    // This comes first, because somebody else may wait for an answer after that.
    let read_all = stream.read_exact(&mut greeting).await;
    read_all.map_err(SecretError::Io)?;
    if greeting != GREETING {
        return Err(SecretError::Malformed);
    }
    read(stream).await.map_err(SecretError::Io)
}

async fn send(stream: &mut SecureStream, bytes: &Block) -> Result<(), SecretError> {
    stream.send(bytes.to_vec()).await.map_err(SecretError::Io)?;
    Ok(())
}

async fn read(stream: &mut SecureStream) -> io::Result<Block> {
    let mut bytes = [0; 32];
    stream.read_exact(&mut bytes).await?;
    Ok(bytes)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::tls::{
        accept_cluster_tls, build_acceptor, build_cluster_client_config, connect_tls,
    };
    use std::time::Duration;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    const CERT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/tls/cert.pem");
    const KEY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/tls/key.pem");
    const SECRET: &[u8] = b"only the nodes know this";

    /// The end of the dialer and that of the listener.
    pub(crate) async fn tcp() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dialer = TcpStream::connect(listener.local_addr().unwrap());
        let (dialer, accepted) = tokio::join!(dialer, listener.accept());
        (dialer.unwrap(), accepted.unwrap().0)
    }

    /// The same with TLS, but nobody looks at the certificate.
    pub(crate) async fn tls() -> (SecureStream, SecureStream) {
        let (dialer, listener) = tcp().await;
        let acceptor = build_acceptor(CERT, KEY).unwrap();
        let connector = build_cluster_client_config(None, true).unwrap();
        let (dialer, listener) = tokio::join!(
            connect_tls(&connector, dialer),
            accept_cluster_tls(&acceptor, listener)
        );
        (dialer.unwrap(), listener.unwrap())
    }

    pub(crate) async fn plain() -> (SecureStream, SecureStream) {
        let (dialer, listener) = tcp().await;
        (SecureStream::plain(dialer), SecureStream::plain(listener))
    }

    /// Whether somebody at the other end of `stream` knows the `secret`. Nobody uses the stream if not.
    async fn check(
        mut stream: SecureStream,
        end: End,
        secret: &[u8],
    ) -> Result<SecureStream, SecretError> {
        authenticate_peer(&mut stream, end, secret).await?;
        Ok(stream)
    }

    fn is_mismatch<T>(checked: &Result<T, SecretError>) -> bool {
        matches!(checked, Err(SecretError::Mismatch))
    }

    fn is_malformed<T>(checked: &Result<T, SecretError>) -> bool {
        matches!(checked, Err(SecretError::Malformed))
    }

    #[tokio::test(flavor = "current_thread")]
    async fn two_nodes_talk_to_each_other_only_if_they_have_the_same_secret() {
        for (dialer, listener) in [plain().await, tls().await] {
            let (dialer, listener) = tokio::join!(
                check(dialer, End::Dialer, SECRET),
                check(listener, End::Listener, SECRET)
            );
            let (mut dialer, mut listener) = (dialer.unwrap(), listener.unwrap());
            // Whatever comes after that belongs to somebody else.
            dialer.send(b"question".to_vec()).await.unwrap();
            assert_eq!(listener.recv(Vec::new()).await.unwrap().buf, b"question");
            listener.send(b"answer".to_vec()).await.unwrap();
            assert_eq!(dialer.recv(Vec::new()).await.unwrap().buf, b"answer");
        }
        for (dialer, listener) in [plain().await, tls().await] {
            let (dialer, listener) = tokio::join!(
                check(dialer, End::Dialer, b"only the nodes know that"),
                check(listener, End::Listener, SECRET)
            );
            assert!(is_mismatch(&dialer) && is_mismatch(&listener));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_node_does_not_tell_a_stranger_anything() {
        let (mut stranger, listener) = tcp().await;
        let listener = check(SecureStream::plain(listener), End::Listener, SECRET);
        let stranger = async move {
            let mut heard = [0; 100];
            let quiet = timeout(Duration::from_millis(50), stranger.read(&mut heard)).await;
            assert!(quiet.is_err(), "{:?}", &heard[..8]);
            stranger.write_all(&GREETING).await.unwrap();
            stranger.write_all(&[7; 32]).await.unwrap();
            stranger.read_exact(&mut heard[..40]).await.unwrap();
            assert_eq!(heard[..8], GREETING);
            stranger.write_all(&[7; 32]).await.unwrap();
            assert_eq!(stranger.read(&mut heard).await.unwrap(), 0);
        };
        let (listener, ()) = tokio::join!(listener, stranger);
        assert!(is_mismatch(&listener));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_node_does_not_accept_what_it_has_said_itself() {
        for end in [End::Dialer, End::Listener] {
            let (node, mut mirror) = tcp().await;
            let node = check(SecureStream::plain(node), end, SECRET);
            let mirror = async move {
                if end == End::Listener {
                    // It waits for the first word.
                    let hello = [&GREETING[..], &[0; 32]].concat();
                    mirror.write_all(&hello).await.unwrap();
                    mirror.read_exact(&mut [0; 8]).await.unwrap();
                }
                let (mut from, mut to) = mirror.split();
                let _ = tokio::io::copy(&mut from, &mut to).await;
            };
            let (node, ()) = tokio::join!(node, mirror);
            assert!(is_mismatch(&node), "{end:?}");
        }
    }

    /// Pass on what the two ends of a handshake say to each other.
    async fn pass_on(mut to_dialer: SecureStream, mut to_listener: SecureStream) -> io::Result<()> {
        for length in [40, 32] {
            let mut said = vec![0; length];
            to_dialer.read_exact(&mut said).await?;
            to_listener.send(said).await?;
            let mut said = vec![0; length];
            to_listener.read_exact(&mut said).await?;
            to_dialer.send(said).await?;
        }
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn with_tls_nobody_can_get_in_between_two_nodes() {
        let (dialer, to_dialer) = tls().await;
        let (to_listener, listener) = tls().await;
        let (dialer, listener, passed_on) = tokio::join!(
            check(dialer, End::Dialer, SECRET),
            check(listener, End::Listener, SECRET),
            pass_on(to_dialer, to_listener)
        );
        assert!(is_mismatch(&dialer) && is_mismatch(&listener));
        assert!(passed_on.is_err());

        // It is TLS that prevents it, and not a mistake of this test.
        let (dialer, to_dialer) = plain().await;
        let (to_listener, listener) = plain().await;
        let (dialer, listener, passed_on) = tokio::join!(
            check(dialer, End::Dialer, SECRET),
            check(listener, End::Listener, SECRET),
            pass_on(to_dialer, to_listener)
        );
        assert!(dialer.is_ok() && listener.is_ok() && passed_on.is_ok());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_node_that_does_something_else_is_recognized() {
        // An older version says the secret. Another one may have a secret of any length, or none at all.
        for said in [
            &b"\0\0\0\x18only the nodes know this"[..],
            b"\0\0\0\x01xRAFT",
            b"*3\r\n$7\r\nRAFTMSG\r\n",
        ] {
            for end in [End::Dialer, End::Listener] {
                let (node, mut other) = tcp().await;
                other.write_all(said).await.unwrap();
                let node = check(SecureStream::plain(node), end, SECRET).await;
                assert!(is_malformed(&node), "{end:?} {said:?}");
            }
        }
        // This is what a listener without a secret does.
        let (node, mut other) = tcp().await;
        let node = check(SecureStream::plain(node), End::Dialer, SECRET);
        let other = async move {
            other.read_exact(&mut [0; 40]).await.unwrap();
        };
        let (node, ()) = tokio::join!(node, other);
        assert!(is_malformed(&node));
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn a_node_does_not_wait_forever() {
        for end in [End::Dialer, End::Listener] {
            let (node, _silent) = tcp().await;
            let checked = check(SecureStream::plain(node), end, SECRET).await;
            let Err(SecretError::Io(e)) = checked else {
                panic!("{end:?}");
            };
            assert_eq!(e.kind(), io::ErrorKind::TimedOut);
        }
    }
}
