// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the serve loop needs of the connection to a client ([`Connection`]), and the kinds that there are:
//! the ordinary one, plain or with TLS ([`ClientStream`]), and that of the io_uring backends
//! (`UringConnection`, IOURING_DATAPATH.md). Everything else is the same for all of them.

use ironcache_runtime::{ClientStream, Meanwhile, ReloadableAcceptor, ZcInsert};
use ironcache_store::ZcPin;
use std::any::Any;
use std::cell::RefCell;
use std::io;
use std::os::fd::AsFd;
use tokio::net::TcpStream;

/// A connection to a client. It is closed at once when it is dropped.
pub(crate) trait Connection: AsFd {
    /// Whether it can send a value right out of the store, see [`LargeValues`].
    const SENDS_FROM_STORE: bool;

    /// Wait for what the client sends next, add it to `buf`, and return how many bytes that were. 0 means
    /// that the client has closed the connection.
    ///
    /// This can be given up at any time, and nothing gets lost.
    async fn receive(&mut self, buf: &mut Vec<u8>) -> io::Result<usize>;

    /// Send `out`, with the values of `large` in their places. Returns the buffer, which is empty then. What
    /// the client sends until then goes to `meanwhile`.
    ///
    /// If this is given up, nobody knows how much the client has got. So the connection has to be closed.
    async fn send(
        &mut self,
        out: Vec<u8>,
        large: LargeValues,
        meanwhile: Meanwhile<'_>,
    ) -> io::Result<Vec<u8>>;

    /// Let the others on this shard go on, and come back after them.
    async fn give_way(&mut self);
}

impl Connection for ClientStream {
    const SENDS_FROM_STORE: bool = false;

    async fn receive(&mut self, buf: &mut Vec<u8>) -> io::Result<usize> {
        ClientStream::receive(self, buf).await
    }

    async fn send(
        &mut self,
        out: Vec<u8>,
        large: LargeValues,
        meanwhile: Meanwhile<'_>,
    ) -> io::Result<Vec<u8>> {
        debug_assert_eq!(large.count(), 0, "this cannot send from the store");
        ClientStream::send(self, out, meanwhile).await
    }

    async fn give_way(&mut self) {
        tokio::task::yield_now().await;
    }
}

/// Take in a client that has just connected. With TLS on this does the handshake, before the first byte of a
/// command is read. `None` if that fails, because the client does not speak TLS, for example.
pub(crate) async fn take_in(
    tcp: TcpStream,
    tls: Option<ReloadableAcceptor>,
) -> Option<ClientStream> {
    let Some(tls) = tls else {
        return Some(ClientStream::plain(tcp));
    };
    // The certificate can be replaced while the server runs (#563). New clients get the one of now.
    let acceptor = tls.acceptor();
    ironcache_runtime::accept_tls(&acceptor, tcp).await.ok()
}

#[cfg(all(
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
pub(crate) use uring::UringConnection;

#[cfg(all(
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
mod uring {
    use super::{Connection, LEFT, LargeValues};
    use ironcache_runtime::{BatchedRecvSend, Meanwhile};
    use std::io;
    use std::os::fd::{AsFd, BorrowedFd};

    /// A connection of an io_uring backend.
    pub(crate) struct UringConnection<R: BatchedRecvSend> {
        backend: R,
        stream: R::Stream,
    }

    impl<R: BatchedRecvSend> UringConnection<R> {
        pub(crate) fn new(backend: R, stream: R::Stream) -> Self {
            // From now on a `GET` on this shard may leave a large value where it is.
            LEFT.with_borrow_mut(|left| {
                left.get_or_insert_default();
            });
            Self { backend, stream }
        }
    }

    impl<R: BatchedRecvSend> AsFd for UringConnection<R> {
        fn as_fd(&self) -> BorrowedFd<'_> {
            self.stream.as_fd()
        }
    }

    impl<R: BatchedRecvSend> Connection for UringConnection<R> {
        const SENDS_FROM_STORE: bool = true;

        async fn receive(&mut self, buf: &mut Vec<u8>) -> io::Result<usize> {
            self.backend.recv_batch(&mut self.stream, buf).await
        }

        async fn send(
            &mut self,
            out: Vec<u8>,
            large: LargeValues,
            meanwhile: Meanwhile<'_>,
        ) -> io::Result<Vec<u8>> {
            let LargeValues { places, pins, .. } = large;
            let stream = &mut self.stream;
            let sent = self.backend.send_zc(stream, out, places, pins, meanwhile);
            let mut out = sent.await?;
            out.clear();
            Ok(out)
        }

        async fn give_way(&mut self) {
            self.backend.give_way().await;
        }
    }
}

thread_local! {
    /// What the command that has just run on this shard has left in the store. `None` if the connections of
    /// the shard cannot send from there. They are all of the same kind.
    static LEFT: RefCell<Option<LargeValues>> = const { RefCell::new(None) };
}

/// Large values that a `GET` has left in the store (#515). They are not copied into the replies: the kernel
/// takes them from where they are. This goes with io_uring only.
#[derive(Default)]
pub(crate) struct LargeValues {
    /// Where they are, and where in the replies they belong, in this order.
    places: Vec<ZcInsert>,
    /// One for each of them. It keeps the value as it is, whatever happens to its key in the meantime.
    pins: Vec<Box<dyn Any>>,
    /// How long they are together.
    bytes: usize,
}

impl LargeValues {
    /// Whether the connections of this shard can send a value right out of the store.
    pub(crate) fn may_stay_in_store() -> bool {
        LEFT.with_borrow(Option::is_some)
    }

    /// The command that runs now leaves `value` in the store. In the replies it belongs `at` this place.
    pub(crate) fn stays_in_store(at: usize, value: ZcPin) {
        LEFT.with_borrow_mut(|left| {
            let left = left.get_or_insert_default();
            left.places.push(ZcInsert {
                at,
                ptr: value.as_ptr(),
                len: value.len(),
            });
            left.bytes += value.len();
            left.pins.push(Box::new(value));
        });
    }

    /// Add what the command has left that has just run.
    ///
    /// Nothing may be awaited between the two. Another connection of this shard would get it otherwise.
    pub(crate) fn add_new(&mut self) {
        LEFT.with_borrow_mut(|left| {
            if let Some(left) = left {
                self.places.append(&mut left.places);
                self.pins.append(&mut left.pins);
                self.bytes += std::mem::take(&mut left.bytes);
            }
        });
    }

    pub(crate) fn count(&self) -> usize {
        self.places.len()
    }

    /// Keep only the first `count`.
    pub(crate) fn truncate(&mut self, count: usize) {
        self.places.truncate(count);
        self.pins.truncate(count);
        self.bytes = self.places.iter().map(|value| value.len).sum();
    }

    /// How long they are together.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }
}
