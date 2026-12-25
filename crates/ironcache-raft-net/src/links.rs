// SPDX-License-Identifier: MIT OR Apache-2.0
//! The way to each of the other nodes.
//!
//! A node does one thing after the other, in one loop ([`crate::RaftClusterBusNode::run`]). If this loop waited for
//! the network, a single node that hangs would stop everything: a leader that waits for a machine that has lost its
//! power sends nothing to the others either, and does not hear them. In a cluster of three nobody could take its place,
//! since it is one of the two that are left. So the loop never waits. For each of the other nodes there is a task with
//! a connection of its own, which gets what the loop has to say to that node.
//!
//! Nothing is kept for a node that can't be reached. Whatever still matters, Raft says again: with the next heartbeat,
//! or in the next election.

use core::time::Duration;

use ironcache_clusterbus::{BusError, ClusterSecurity, PeerConn, PeerEndpoint, Reply};
use ironcache_runtime::Runtime;
use tokio::sync::mpsc;

/// So many messages can wait for one node. They go together as soon as the ones before them are confirmed, so there are
/// never many, unless the node hangs. Then it has no use for them any more when it is back.
const WAITING: usize = 128;

/// So long a node may take to confirm what it was sent. After that the connection counts as broken. A node that is so
/// slow is of no use for a decision anyway.
const PATIENCE: Duration = Duration::from_secs(2);

/// So many bytes may take a second longer. Only a node that was gone for long gets so many at once.
const BYTES_PER_SECOND: usize = 1024 * 1024;

/// How long to wait after an attempt that has failed.
pub(crate) const PAUSE: Duration = Duration::from_millis(100);

/// What did not work the last time. The next attempts fail for the same reason, many of them in a second, and the log is
/// to say it once.
#[derive(Default)]
pub(crate) struct Trouble(Option<String>);

impl Trouble {
    /// It did not work, for this reason. Whether the log has to say so.
    pub(crate) fn note(&mut self, why: &str) -> bool {
        let is_known = self.0.as_deref() == Some(why);
        if !is_known {
            self.0 = Some(why.to_owned());
        }
        !is_known
    }

    /// It works. Whether it did not before.
    pub(crate) fn end(&mut self) -> bool {
        self.0.take().is_some()
    }
}

/// The way to one other node.
pub(crate) struct Link {
    messages: mpsc::Sender<Vec<u8>>,
}

impl Link {
    /// Nothing happens until there is something to send.
    pub(crate) fn new<R>(rt: &R, node: PeerEndpoint, security: Option<ClusterSecurity>) -> Self
    where
        R: Runtime + Clone + 'static,
        R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
        R::Stream: Into<tokio::net::TcpStream>,
        R::Error: std::fmt::Display,
    {
        let (messages, waiting) = mpsc::channel(WAITING);
        let way = Way {
            rt: rt.clone(),
            node,
            security,
            waiting,
            connection: None,
        };
        rt.spawn_on_shard(way.run());
        Link { messages }
    }

    /// Send this command, which [`ironcache_clusterbus::encode_command`] has written, as soon as possible. Nobody hears
    /// of it if that does not work.
    pub(crate) fn send(&self, message: Vec<u8>) {
        // If too many wait already, this one is lost like any other that does not arrive.
        let _ = self.messages.try_send(message);
    }
}

/// The task of a [`Link`]. It ends with it.
struct Way<R: Runtime> {
    rt: R,
    /// The host is looked up again for every new connection: a node can come back with another address.
    node: PeerEndpoint,
    security: Option<ClusterSecurity>,
    waiting: mpsc::Receiver<Vec<u8>>,
    connection: Option<PeerConn<R>>,
}

impl<R> Way<R>
where
    R: Runtime + Clone + 'static,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
    R::Stream: Into<tokio::net::TcpStream>,
    R::Error: std::fmt::Display,
{
    async fn run(mut self) {
        let node = format!("{}:{}", self.node.host, self.node.port);
        let mut trouble = Trouble::default();
        while let Some(mut messages) = self.waiting.recv().await {
            let mut count = 1;
            while let Ok(message) = self.waiting.try_recv() {
                messages.extend(message);
                count += 1;
            }
            match self.pass_on(messages, count).await {
                Ok(()) => {
                    if trouble.end() {
                        tracing::info!(node, "raft cluster-bus: another node can be reached again");
                    }
                }
                Err(why) => {
                    if trouble.note(&why) {
                        tracing::warn!(
                            node,
                            why,
                            "raft cluster-bus: another node can't be reached"
                        );
                    }
                    self.rt.timer(PAUSE).await;
                    while self.waiting.try_recv().is_ok() {}
                }
            }
        }
    }

    /// Send these messages, and wait until the other node has confirmed all of them.
    async fn pass_on(&mut self, messages: Vec<u8>, count: usize) -> Result<(), String> {
        if let Some(connection) = self.connection.take() {
            match self.send_on(connection, messages.clone(), count).await {
                Ok(()) => return Ok(()),
                // It hangs, or is gone. The next messages find that out with another connection.
                Err(why @ BusError::NotInTime(..)) => return Err(why.to_string()),
                // Maybe the other node was started again since the last message, and that shows only now. So this is
                // no reason to give up on the messages: a vote that nobody is asked for costs a whole election. If it
                // was something else, some of them may arrive twice. Raft does not mind, and a change of the cluster
                // that is in the log twice, one right after the other, has no effect the second time.
                Err(_) => {}
            }
        }
        let connecting =
            PeerConn::connect_endpoint_secure(&self.rt, &self.node, self.security.as_ref());
        let connection = connecting.await.map_err(|why| match why {
            BusError::Secure(why) => format!("the handshake has failed: {why}"),
            why => why.to_string(),
        })?;
        let sent = self.send_on(connection, messages, count).await;
        sent.map_err(|why| why.to_string())
    }

    /// If all goes well, the connection is kept for the next messages.
    async fn send_on(
        &mut self,
        mut connection: PeerConn<R>,
        messages: Vec<u8>,
        count: usize,
    ) -> Result<(), BusError<R::Error>> {
        let longer = Duration::from_secs((messages.len() / BYTES_PER_SECOND) as u64);
        let patience = PATIENCE + longer;
        let confirmed = async {
            connection.send(&self.rt, messages).await?;
            for _ in 0..count {
                if !matches!(connection.reply(&self.rt).await?, Reply::Simple(_)) {
                    return Err(BusError::Protocol("a confirmation should be here"));
                }
            }
            Ok::<(), BusError<R::Error>>(())
        };
        tokio::select! {
            result = confirmed => result?,
            () = self.rt.timer(patience) => {
                return Err(BusError::NotInTime("confirmed what it was sent", patience));
            }
        }
        self.connection = Some(connection);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_clusterbus::encode_command;
    use ironcache_runtime::TokioRuntime;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;

    /// Longer than anything here should take.
    const LONG: Duration = Duration::from_secs(30);

    /// Run this where a link can have its task.
    fn run(test: impl Future<Output = ()>) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        tokio::task::LocalSet::new().block_on(&rt, test);
    }

    /// Another node, and the way to it.
    async fn another_node() -> (TcpListener, Link) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let node = PeerEndpoint::new("127.0.0.1", port);
        let link = Link::new(&TokioRuntime::new(), node, None);
        (listener, link)
    }

    async fn accept(listener: &TcpListener) -> TcpStream {
        let (stream, _) = timeout(LONG, listener.accept())
            .await
            .expect("nobody connects")
            .unwrap();
        stream
    }

    fn message(number: usize) -> Vec<u8> {
        // All of them have the same length.
        encode_command(&[format!("{number:04}").as_bytes()])
    }

    /// The numbers of the next messages, so many of them.
    async fn numbers(stream: &mut TcpStream, count: usize) -> Vec<usize> {
        let mut numbers = Vec::new();
        for _ in 0..count {
            let mut one = message(0);
            timeout(LONG, stream.read_exact(&mut one))
                .await
                .expect("nothing comes")
                .unwrap();
            let text = String::from_utf8(one).unwrap();
            numbers.push(text.lines().last().unwrap().parse().unwrap());
        }
        numbers
    }

    async fn confirm(stream: &mut TcpStream, count: usize) {
        stream.write_all(&b"+OK\r\n".repeat(count)).await.unwrap();
    }

    #[test]
    fn the_log_says_once_what_is_wrong() {
        let mut trouble = Trouble::default();
        assert!(!trouble.end());
        assert!(trouble.note("a"));
        assert!(!trouble.note("a"));
        assert!(trouble.note("b"));
        assert!(trouble.end());
        assert!(!trouble.end());
        assert!(trouble.note("b"));
    }

    #[test]
    fn what_has_come_together_arrives_in_one_piece_and_in_order() {
        run(async {
            let (listener, link) = another_node().await;
            for number in 0..5 {
                link.send(message(number));
            }
            let mut stream = accept(&listener).await;
            assert_eq!(numbers(&mut stream, 5).await, [0, 1, 2, 3, 4]);
            // These wait until the first ones are confirmed.
            link.send(message(5));
            link.send(message(6));
            confirm(&mut stream, 5).await;
            assert_eq!(numbers(&mut stream, 2).await, [5, 6]);
        });
    }

    #[test]
    fn a_node_that_was_started_again_misses_nothing() {
        run(async {
            let (listener, link) = another_node().await;
            for number in 0..3 {
                link.send(message(number));
                let mut stream = accept(&listener).await;
                assert_eq!(numbers(&mut stream, 1).await, [number]);
                confirm(&mut stream, 1).await;
                // The next message is confirmed on this connection first, so this one was, too.
                link.send(message(100 + number));
                assert_eq!(numbers(&mut stream, 1).await, [100 + number]);
                confirm(&mut stream, 1).await;
            }
        });
    }

    #[test]
    fn a_node_that_hangs_gets_what_is_new_when_it_is_back() {
        run(async {
            let (listener, link) = another_node().await;
            link.send(message(0));
            // It takes the connection, and the message, and nothing more happens.
            let mut hanging = accept(&listener).await;
            assert_eq!(numbers(&mut hanging, 1).await, [0]);
            for number in 1..1_000 {
                link.send(message(number));
            }
            // The other end gives up.
            let mut rest = Vec::new();
            let end = timeout(LONG, hanging.read_to_end(&mut rest)).await;
            end.expect("the connection is still open").unwrap();
            assert!(rest.is_empty(), "{rest:?}");

            // What had to wait is old by then. From now on it gets everything again.
            let mut next = 1_000;
            let mut stream = loop {
                link.send(message(next));
                next += 1;
                if let Ok(accepted) = timeout(PAUSE, listener.accept()).await {
                    break accepted.unwrap().0;
                }
            };
            let first = numbers(&mut stream, 1).await;
            assert!((1_000..next).contains(&first[0]), "{first:?} of {next}");
        });
    }
}
