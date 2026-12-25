// SPDX-License-Identifier: MIT OR Apache-2.0
//! The connections of the tokio-uring backend ([`crate::io_uring_rt`]).
//!
//! A read that nobody waits for any more is not taken back by that library. It goes on in the kernel, takes
//! what the peer sends next, and throws it away. The serve loop gives up reads all the time: while it waits
//! for the next command of a client, there can be a message for that client. So a [`UringTcpStream`] keeps
//! the read that is on its way, and the next one who wants to receive goes on with it.

use crate::fixed_datapath::{FixedRing, recv_fixed};
use core::future::Future;
use core::pin::Pin;
use std::io;
use std::net::Shutdown;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::rc::Rc;
use tokio_uring::buf::fixed::FixedBuf;
use tokio_uring::net::TcpStream;

/// The room for what one read gets, matching the other backends.
const READ_WINDOW: usize = 16 * 1024;

/// A connection, whose socket belongs to the ring of this thread.
///
/// It is closed at once when this is dropped, whatever the kernel is still doing for it.
pub struct UringTcpStream {
    socket: Rc<TcpStream>,
    /// The read that is on its way.
    reading: Option<Pin<Box<dyn Future<Output = Done>>>>,
}

/// What a read returns: how many bytes have come, and the buffer that they are in.
type Done = (io::Result<usize>, Buffer);

enum Buffer {
    /// One of the shard's, which the kernel knows.
    Registered(FixedBuf),
    Owned(Vec<u8>),
}

impl UringTcpStream {
    pub(crate) fn new(socket: TcpStream) -> Self {
        UringTcpStream {
            socket: Rc::new(socket),
            reading: None,
        }
    }

    /// Take over a connection. This has to happen on the thread that uses it.
    #[must_use]
    pub fn from_std(socket: std::net::TcpStream) -> Self {
        Self::new(TcpStream::from_std(socket))
    }

    /// The socket, to write to, also while something is received. Who reads from it directly takes away what
    /// [`Self::receive`] waits for.
    pub(crate) fn socket(&self) -> Rc<TcpStream> {
        Rc::clone(&self.socket)
    }

    /// Append what the peer sends next to `buf`, and return how many bytes that were. 0 means that the peer
    /// has closed the connection. The bytes come by way of a buffer of `ring`, if there is one to spare.
    ///
    /// This can be given up at any time, and nothing gets lost.
    pub(crate) async fn receive(
        &mut self,
        ring: Option<FixedRing>,
        buf: &mut Vec<u8>,
    ) -> io::Result<usize> {
        let socket = &self.socket;
        let reading = self
            .reading
            .get_or_insert_with(|| Box::pin(read(Rc::clone(socket), ring)));
        let (count, buffer) = reading.await;
        self.reading = None;
        let count = count?;
        buf.extend_from_slice(match &buffer {
            Buffer::Registered(bytes) => &bytes[..count],
            Buffer::Owned(bytes) => &bytes[..count],
        });
        Ok(count)
    }
}

async fn read(socket: Rc<TcpStream>, ring: Option<FixedRing>) -> Done {
    if let Some(ring) = ring {
        if let Some((count, bytes)) = recv_fixed(&socket, &ring).await {
            return (count, Buffer::Registered(bytes));
        }
    }
    let (count, bytes) = socket.read(Vec::with_capacity(READ_WINDOW)).await;
    (count, Buffer::Owned(bytes))
}

impl AsFd for UringTcpStream {
    fn as_fd(&self) -> BorrowedFd<'_> {
        // SAFETY: the socket stays open as long as `self` is there, and the result is gone by then.
        unsafe { BorrowedFd::borrow_raw(self.socket.as_raw_fd()) }
    }
}

impl Drop for UringTcpStream {
    fn drop(&mut self) {
        // The socket is closed once the kernel has done everything that it was asked to do with it. That
        // could take for ever: a read ends when the peer sends something, and a write when it reads. This
        // ends both now. It fails if the peer has closed the connection already.
        let _ = self.socket.shutdown(Shutdown::Both);
    }
}
