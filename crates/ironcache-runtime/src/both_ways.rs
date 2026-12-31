// SPDX-License-Identifier: MIT OR Apache-2.0
//! Sending to a peer that goes on sending.
//!
//! A client may send all its commands before it reads the first reply. `redis-py` does that with a pipeline.
//! Once there are more replies than the sockets hold, the server can only go on when the client reads, and the
//! client only reads when the server has taken the rest of its commands. So whoever sends takes in what the
//! peer sends in the meantime ([`Meanwhile`]). Otherwise the two would wait for each other for ever.

use std::io;

#[cfg(feature = "tls")]
pub(crate) use streams::{receive, write_all};

/// What goes on while something is sent.
pub struct Meanwhile<'a> {
    /// What the peer sends is added to this.
    pub input: &'a mut Vec<u8>,
    /// How long that may get. If it gets longer, the sending is given up.
    pub limit: usize,
    /// This is called whenever the peer has taken something. One that is slow is not the same as one that does
    /// nothing.
    pub taken: &'a dyn Fn(),
    /// This is called whenever the peer has sent something, with how many bytes that were.
    pub arrived: &'a dyn Fn(usize),
    /// Whether the rest may still be sent. This is asked before each write, as long as there is a rest. If not, nothing more is
    /// written, and the task is woken: whoever waits for the sending has to find out what is wrong, and give it up or go on
    /// with it. (With io_uring it is not asked, since there is only one write each time that the sending is polled.)
    pub may_go_on: &'a dyn Fn() -> bool,
}

impl Meanwhile<'_> {
    /// Take note of what the peer has sent, which is in [`Self::input`] already. Returns whether there can be
    /// more.
    fn received(&self, received: &io::Result<usize>) -> io::Result<bool> {
        // Whoever has closed its side may still read. And if the connection is broken, the sending fails, too.
        let Ok(bytes @ 1..) = received else {
            return Ok(false);
        };
        (self.arrived)(*bytes);
        if self.input.len() > self.limit {
            return Err(io::Error::other("the peer has sent too much"));
        }
        Ok(true)
    }
}

/// For a test in which the peer sends nothing.
#[cfg(test)]
macro_rules! nothing_comes {
    () => {
        $crate::both_ways::Meanwhile {
            input: &mut Vec::new(),
            limit: 0,
            taken: &|| {},
            arrived: &|_| {},
            may_go_on: &|| true,
        }
    };
}
#[cfg(test)]
pub(crate) use nothing_comes;

/// Wait for `sending`, which sends something to `stream`, and take in what the peer sends until then.
#[cfg(all(
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
pub(crate) async fn receive_while<R: crate::BatchedRecvSend, T>(
    sending: impl Future<Output = io::Result<T>>,
    backend: &R,
    stream: &mut R::Stream,
    meanwhile: Meanwhile<'_>,
) -> io::Result<T> {
    let mut sending = core::pin::pin!(sending);
    let mut can_receive = true;
    loop {
        // Asking the kernel for this right away costs nothing. It would be asked after the sending, too.
        let received = tokio::select! {
            biased;
            sent = &mut sending => return sent,
            received = backend.recv_batch(stream, meanwhile.input), if can_receive => received,
        };
        can_receive = meanwhile.received(&received)?;
    }
}

/// For the streams of tokio.
#[cfg(feature = "tls")]
mod streams {
    use super::{Meanwhile, io};
    use core::future::poll_fn;
    use core::pin::{Pin, pin};
    use core::task::{Context, Poll, ready};
    use std::cell::RefCell;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};

    /// The room for what is read at once.
    pub(super) const ROOM: usize = 64 * 1024;

    thread_local! {
        /// All connections of a thread read into this one. Most of them are idle most of the time, and what
        /// comes is short, as a rule.
        static SHARED_ROOM: RefCell<Vec<u8>> = RefCell::new(vec![0; ROOM]);
    }

    /// Wait for what the peer sends next, add it to `buf`, and return how many bytes that were. 0 means that
    /// the peer has closed the connection.
    ///
    /// This can be given up at any time: as long as it has not returned, nothing has been taken from the
    /// stream.
    pub(crate) async fn receive<S>(stream: &mut S, buf: &mut Vec<u8>) -> io::Result<usize>
    where
        S: AsyncRead + Unpin,
    {
        poll_fn(|cx| poll_receive(stream, cx, buf)).await
    }

    fn poll_receive<S>(
        stream: &mut S,
        cx: &mut Context<'_>,
        buf: &mut Vec<u8>,
    ) -> Poll<io::Result<usize>>
    where
        S: AsyncRead + Unpin,
    {
        if buf.len() >= ROOM {
            // This belongs to a large message. The rest of it can go to its place at once.
            buf.reserve(ROOM);
            return pin!(stream.read_buf(buf)).poll(cx);
        }
        SHARED_ROOM.with_borrow_mut(|room| {
            let mut room = ReadBuf::new(room);
            ready!(Pin::new(stream).poll_read(cx, &mut room))?;
            buf.extend_from_slice(room.filled());
            Poll::Ready(Ok(room.filled().len()))
        })
    }

    /// Write all of `bytes` to a stream, at most `most` of them at once, and get them on their way. Whenever it takes no more
    /// of them, look what the peer has sent. `keeps_some` says whether the stream has taken something that is not gone yet.
    pub(crate) async fn write_all<S>(
        stream: &mut S,
        bytes: &[u8],
        most: usize,
        keeps_some: impl Fn(&S) -> bool,
        meanwhile: Meanwhile<'_>,
    ) -> io::Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let mut left = bytes;
        let mut can_receive = true;
        poll_fn(|cx| {
            loop {
                let next = &left[..left.len().min(most)];
                // The peer already has what is gone. If that is everything, nobody may give it up any more.
                let is_gone = left.is_empty() && !keeps_some(stream);
                if !is_gone && !(meanwhile.may_go_on)() {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                if left.is_empty() {
                    // With TLS a write is done once rustls has taken the bytes. If the socket is full at that
                    // moment, the end of them stays in its buffer until something else is written, and the
                    // peer waits for it in vain.
                    if let Poll::Ready(flushed) = Pin::new(&mut *stream).poll_flush(cx) {
                        return Poll::Ready(flushed);
                    }
                } else if let Poll::Ready(written) = Pin::new(&mut *stream).poll_write(cx, next) {
                    let written = written?;
                    if written == 0 {
                        return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                    }
                    (meanwhile.taken)();
                    left = &left[written..];
                    continue;
                }
                if !can_receive {
                    return Poll::Pending;
                }
                let received = ready!(poll_receive(stream, cx, meanwhile.input));
                can_receive = meanwhile.received(&received)?;
            }
        })
        .await
    }
}

// `uring_tests.rs` has the same for io_uring, and `tls.rs` for real connections with TLS.
#[cfg(all(test, feature = "tls"))]
mod tests {
    use super::streams::ROOM;
    use super::{Meanwhile, receive, write_all};
    use core::cell::Cell;
    use core::pin::Pin;
    use core::task::{Context, Poll, Waker};
    use std::io;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, duplex};

    const MEGABYTE: usize = 1 << 20;

    /// How many bytes there can be between the two ends of a connection. That is not much.
    const BETWEEN: usize = 1000;

    #[tokio::test(flavor = "current_thread")]
    async fn a_peer_may_send_a_lot_before_it_reads() {
        for closes in [false, true] {
            let (mut ours, mut theirs) = duplex(BETWEEN);
            let peer = async {
                theirs.write_all(&vec![b'q'; MEGABYTE]).await.unwrap();
                if closes {
                    // Only its own direction.
                    theirs.shutdown().await.unwrap();
                }
                let mut answer = vec![0; MEGABYTE];
                theirs.read_exact(&mut answer).await.unwrap();
                answer
            };
            let answer = vec![b'a'; MEGABYTE];
            let mut input = b"rest of ".to_vec();
            let [steps, arrived] = [(); 2].map(|()| Cell::new(0));
            let meanwhile = Meanwhile {
                input: &mut input,
                limit: usize::MAX,
                taken: &|| steps.set(steps.get() + 1),
                arrived: &|bytes| arrived.set(arrived.get() + bytes),
                may_go_on: &|| true,
            };
            let (sent, received) = tokio::join!(
                write_all(&mut ours, &answer, usize::MAX, |_| false, meanwhile),
                peer
            );
            sent.unwrap();
            assert!(received == answer);

            assert!(steps.get() >= MEGABYTE / BETWEEN);
            assert_eq!(input.len(), 8 + arrived.get());
            // The rest of it is still on its way.
            assert!(arrived.get() >= MEGABYTE - BETWEEN);
            while input.len() < MEGABYTE + 8 {
                assert_ne!(receive(&mut ours, &mut input).await.unwrap(), 0);
            }
            assert!(input.starts_with(b"rest of qq") && input.ends_with(b"qq"));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_peer_that_sends_too_much_is_given_up() {
        const LIMIT: usize = 5000;
        let (mut ours, mut theirs) = duplex(BETWEEN);
        let mut input = Vec::new();
        let sending = async {
            let meanwhile = Meanwhile {
                input: &mut input,
                limit: LIMIT,
                taken: &|| {},
                arrived: &|_| {},
                may_go_on: &|| true,
            };
            let answer = [b'a'; 10 * BETWEEN];
            let sent = write_all(&mut ours, &answer, usize::MAX, |_| false, meanwhile).await;
            drop(ours);
            sent
        };
        // It never reads.
        let peer = async { while theirs.write_all(b"question").await.is_ok() {} };
        let (sent, ()) = tokio::join!(sending, peer);
        assert!(sent.is_err());
        assert!((LIMIT + 1..=LIMIT + BETWEEN).contains(&input.len()));
    }

    /// A socket that has room for everything.
    #[derive(Default)]
    struct WithRoom {
        writes: Vec<usize>,
        is_flushed: bool,
    }

    impl AsyncRead for WithRoom {
        fn poll_read(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for WithRoom {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.writes.push(bytes.len());
            Poll::Ready(Ok(bytes.len()))
        }

        fn poll_flush(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.is_flushed = true;
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    /// The machine can stand still between any two parts, and then everything is different. After the last one it does not
    /// matter any more, unless the stream still has some of it.
    #[test]
    fn nothing_more_is_sent_as_soon_as_it_may_not_go_on() {
        const PARTS: usize = 3;
        for (keeps_some, looks) in [(false, PARTS), (true, PARTS + 1)] {
            for allowed in 0..=looks {
                let mut socket = WithRoom::default();
                let left = Cell::new(allowed);
                let meanwhile = Meanwhile {
                    input: &mut Vec::new(),
                    limit: 0,
                    taken: &|| {},
                    arrived: &|_| {},
                    may_go_on: &|| left.replace(left.get().saturating_sub(1)) > 0,
                };
                let bytes = [b'a'; PARTS * BETWEEN];
                let sending = write_all(&mut socket, &bytes, BETWEEN, |_| keeps_some, meanwhile);
                let mut sending = Box::pin(sending);
                let sent = sending
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()));
                let is_over = allowed == looks;
                assert_eq!(sent.is_ready(), is_over, "{allowed} of {looks}");
                drop(sending);
                assert_eq!(socket.writes, vec![BETWEEN; allowed.min(PARTS)]);
                assert_eq!(socket.is_flushed, is_over);
            }
        }
    }

    /// Nobody else knows that it is time to look again.
    #[tokio::test(flavor = "current_thread")]
    async fn it_goes_on_when_it_may() {
        let looks = Cell::new(0);
        let meanwhile = Meanwhile {
            input: &mut Vec::new(),
            limit: 0,
            taken: &|| {},
            arrived: &|_| {},
            may_go_on: &|| looks.replace(looks.get() + 1) % 2 == 1,
        };
        let mut socket = WithRoom::default();
        let bytes = [b'a'; 2 * BETWEEN];
        let sent = write_all(&mut socket, &bytes, BETWEEN, |_| true, meanwhile).await;
        sent.unwrap();
        assert_eq!((socket.writes, looks.get()), (vec![BETWEEN; 2], 6));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn everything_arrives_in_order() {
        let (mut ours, mut theirs) = duplex(2 * ROOM);
        let mut received = Vec::new();
        theirs.write_all(b"PING\r\n").await.unwrap();
        assert_eq!(receive(&mut ours, &mut received).await.unwrap(), 6);
        // Most connections never need more than that.
        assert!(received.capacity() < 100);
        received.clear();

        let message: Vec<u8> = (0..=250).cycle().take(MEGABYTE).collect();
        let sending = async {
            theirs.write_all(&message).await.unwrap();
            drop(theirs);
        };
        let receiving = async { while receive(&mut ours, &mut received).await.unwrap() > 0 {} };
        tokio::join!(sending, receiving);
        assert!(received == message);
    }
}
