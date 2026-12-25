// SPDX-License-Identifier: MIT OR Apache-2.0
//! What both io_uring backends promise the serve loop ([`BatchedRecvSend`]), checked for both, and for the
//! raw one also the ways it receives on a kernel without multishot, and if no shared buffer is free.

use crate::{BatchedRecvSend, addresses};
use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;
use core::time::Duration;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use tokio::time::timeout;

/// How long something may take that has to happen.
pub(crate) const DEADLINE: Duration = Duration::from_secs(20);

/// Enough for the kernel to begin with something.
pub(crate) const MOMENT: Duration = Duration::from_millis(20);

/// More bytes than fit between a server and a client that doesn't read.
const TOO_MUCH: usize = 64 << 20;

macro_rules! check_each_backend {
    ($($check:ident,)*) => {
        #[cfg(feature = "io_uring")]
        mod tokio_uring_backend {
            use crate::{IoUringRuntime, UringTcpStream};
            $(
                #[test]
                fn $check() {
                    let check = super::$check(IoUringRuntime::new(), UringTcpStream::from_std);
                    tokio_uring::start(check);
                }
            )*
        }

        #[cfg(feature = "io_uring_raw")]
        mod raw_backend {
            use crate::{RawIoUringRuntime, RawUringTcpStream, raw_uring_start};
            $(
                #[test]
                fn $check() {
                    let check = super::$check(RawIoUringRuntime::new(), RawUringTcpStream::from_std);
                    raw_uring_start(check);
                }
            )*
        }

        #[cfg(feature = "io_uring_raw")]
        mod raw_backend_without_multishot {
            use crate::io_uring_raw_rt::without_multishot;
            use crate::{RawIoUringRuntime, RawUringTcpStream, raw_uring_start};
            $(
                #[test]
                fn $check() {
                    let check = super::$check(RawIoUringRuntime::new(), RawUringTcpStream::from_std);
                    raw_uring_start(async {
                        without_multishot();
                        check.await;
                    });
                }
            )*
        }

        #[cfg(feature = "io_uring_raw")]
        mod raw_backend_without_a_free_buffer {
            use crate::io_uring_raw_rt::without_buffers;
            use crate::{RawIoUringRuntime, RawUringTcpStream, raw_uring_start};
            $(
                #[test]
                fn $check() {
                    let check = super::$check(RawIoUringRuntime::new(), RawUringTcpStream::from_std);
                    raw_uring_start(async {
                        without_buffers();
                        check.await;
                    });
                }
            )*
        }
    };
}

check_each_backend! {
    a_connection_works,
    a_receive_that_is_given_up_loses_nothing,
    a_stream_that_is_dropped_is_closed_at_once,
}

/// A connection: the end for the backend, and the client.
fn connection() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    client.set_read_timeout(Some(DEADLINE)).unwrap();
    (listener.accept().unwrap().0, client)
}

/// Begin with something that can't be done yet, and give it up at once. The kernel has not heard of it by
/// then.
pub(crate) async fn begin<T>(future: impl Future<Output = T>) {
    let mut future = pin!(future);
    let begun = poll_fn(|context| Poll::Ready(future.as_mut().poll(context).is_pending()));
    assert!(begun.await);
}

async fn a_connection_works<R: BatchedRecvSend>(rt: R, adopt: impl Fn(TcpStream) -> R::Stream) {
    let (server, mut client) = connection();
    let [client_end, server_end] = [client.local_addr(), client.peer_addr()].map(Result::unwrap);
    let mut stream = adopt(server);
    let both_ends = (client_end.to_string(), server_end.to_string());
    assert_eq!(addresses(&stream), both_ends);

    client.write_all(b"question").unwrap();
    let mut received = b"the ".to_vec();
    let count = rt.recv_batch(&mut stream, &mut received).await.unwrap();
    assert_eq!((count, received.as_slice()), (8, &b"the question"[..]));

    // What was sent still arrives when the stream is gone.
    rt.send_batch(&mut stream, b"the answer".to_vec())
        .await
        .unwrap();
    drop(stream);
    let mut answer = Vec::new();
    client.read_to_end(&mut answer).unwrap();
    assert_eq!(answer, b"the answer");
}

async fn a_receive_that_is_given_up_loses_nothing<R: BatchedRecvSend>(
    rt: R,
    adopt: impl Fn(TcpStream) -> R::Stream,
) {
    let (server, mut client) = connection();
    let mut stream = adopt(server);
    let mut received = Vec::new();
    for (round, message) in ["one", "two", "three", "four"].iter().enumerate() {
        if round % 2 == 0 {
            begin(rt.recv_batch(&mut stream, &mut received)).await;
        } else {
            let given_up = timeout(MOMENT, rt.recv_batch(&mut stream, &mut received)).await;
            assert!(given_up.is_err());
        }
        client.write_all(message.as_bytes()).unwrap();
        // It comes while nobody waits.
        tokio::time::sleep(MOMENT).await;
        let next = timeout(DEADLINE, rt.recv_batch(&mut stream, &mut received)).await;
        assert_eq!(next.expect("it is lost").unwrap(), message.len());
    }
    assert_eq!(received, b"onetwothreefour");

    begin(rt.recv_batch(&mut stream, &mut received)).await;
    drop(client);
    let end = timeout(DEADLINE, rt.recv_batch(&mut stream, &mut received)).await;
    assert_eq!(end.expect("the end is lost").unwrap(), 0);
}

async fn a_stream_that_is_dropped_is_closed_at_once<R: BatchedRecvSend>(
    rt: R,
    adopt: impl Fn(TcpStream) -> R::Stream,
) {
    // The kernel waits for the client to send something.
    let (server, mut client) = connection();
    let mut stream = adopt(server);
    let given_up = timeout(MOMENT, rt.recv_batch(&mut stream, &mut Vec::new())).await;
    assert!(given_up.is_err());
    drop(stream);
    // The client looks from the same thread, so the backend can't do anything more until it has seen it.
    assert_eq!(client.read(&mut [0; 8]).unwrap(), 0);

    // The kernel waits for the client to read. That can only get what was on its way already.
    let (server, mut client) = connection();
    let mut stream = adopt(server);
    let given_up = timeout(MOMENT, rt.send_batch(&mut stream, vec![b'x'; TOO_MUCH])).await;
    assert!(given_up.is_err());
    drop(stream);
    let mut received = Vec::new();
    client.read_to_end(&mut received).unwrap();
    assert!((1..TOO_MUCH).contains(&received.len()));
}
