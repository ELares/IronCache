// SPDX-License-Identifier: MIT OR Apache-2.0
//! The tables of commands and subcommands, tried out on a real server: everything that is in there works, and
//! what will not run is refused before it has done or held up anything. How a command is described and what a
//! refused one is told is compared with a real Redis in `differential.rs`.

mod common;

use common::{Client, boot, run};
use ironcache::test_support::run_shard_owners_node_for_test;
use ironcache_server::command_spec::{Arity, spec_of};
use ironcache_server::subcommands::{everything, full_name, subcommands_of};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// The shortest request for each command and for each subcommand. After the name there are only words that
/// mean nothing, so most of them get an error, but one of their own.
fn shortest_requests() -> Vec<String> {
    let mut requests = Vec::new();
    for (command, sub) in everything() {
        let name = full_name(command, sub);
        let arity = sub.map_or(spec_of(command).unwrap().arity, |sub| sub.arity);
        let (Arity::Exact(words) | Arity::Min(words)) = arity;
        requests.push(match name.as_str() {
            // This would end the server.
            "shutdown" => "shutdown x".to_owned(),
            // It has subcommands, although they are not in the tables.
            "debug" => "debug help".to_owned(),
            // By themselves they are no commands.
            _ if sub.is_none() && !subcommands_of(command).is_empty() && words > 1 => continue,
            _ => {
                let named = name.split('|').count();
                name.replace('|', " ") + &" x".repeat(words - named)
            }
        });
    }
    requests
}

#[test]
fn there_is_an_answer_to_everything_in_the_tables() {
    run(async {
        let requests = shortest_requests();
        for request in ["get x", "command", "config get x", "pubsub numpat"] {
            assert!(requests.iter().any(|r| r == request), "{request}");
        }
        let (server, port) = boot(2);
        // Without a cluster the answer to all of `CLUSTER` is the same.
        let (cluster, cluster_port) = run_shard_owners_node_for_test(2);
        for request in &requests {
            let about_cluster = request.starts_with("cluster ");
            let port = if about_cluster { cluster_port } else { port };
            // Some of them end the connection, or change what it may do.
            let mut client = Client::connect(port).await;
            let reply = client.ask(request).await;
            for unknown in ["-ERR unknown command", "-ERR unknown subcommand"] {
                assert!(!reply.starts_with(unknown), "{request}: {reply}");
            }
        }
        server.shutdown_and_join().unwrap();
        cluster.shutdown_and_join().unwrap();
    });
}

/// A pause lasts longer here than the test is ready to wait.
#[test]
fn what_is_refused_does_not_wait_for_the_end_of_a_pause() {
    run(async {
        let (server, port) = boot(2);
        let mut operator = Client::connect(port).await;
        let mut client = Client::connect(port).await;
        operator.ask_well("CLIENT PAUSE 60000 WRITE").await;
        for request in ["SET a", "NOSUCH a", "CONFIG NOSUCH"] {
            let reply = client.ask(request).await;
            assert!(reply.starts_with("-ERR "), "{request}: {reply}");
        }
        assert_eq!(client.ask("MULTI").await, "+OK");
        assert_eq!(client.ask("SET a 1").await, "+QUEUED");
        let reply = client.ask("EXEC now").await;
        assert!(reply.starts_with("-EXECABORT "), "{reply}");
        operator.ask_well("CLIENT UNPAUSE").await;
        assert_eq!(client.ask("GET a").await, "$-1");
        drop((operator, client));
        server.shutdown_and_join().unwrap();
    });
}

/// A web page can make a browser talk to any port, but not in the way that a client talks.
#[test]
fn a_web_request_ends_the_connection() {
    run(async {
        let (server, port) = boot(2);
        let mut operator = Client::connect(port).await;
        operator
            .ask_well("CONFIG SET slowlog-log-slower-than 0")
            .await;
        for (request, replies) in [
            ("POST / HTTP/1.1\r\nHost: localhost\r\n\r\nSET a 1\r\n", 0),
            ("post / HTTP/1.1\r\n\r\nSET a 1\r\n", 0),
            ("GET / HTTP/1.1\r\nHost: localhost\r\n\r\nSET a 1\r\n", 1),
            ("GET / HTTP/1.1\r\nhost: localhost\r\n\r\nSET a 1\r\n", 1),
            ("MULTI\r\nHost: localhost\r\nSET a 1\r\nEXEC\r\n", 1),
        ] {
            let mut browser = Client::connect(port).await;
            browser.send_bytes(request.as_bytes()).await;
            for _ in 0..replies {
                browser.reply().await;
            }
            assert!(browser.is_closed().await, "{request}");
        }
        // In the way that clients talk it is only a command that does not exist. It ends there all the same.
        let mut client = Client::connect(port).await;
        client.send(["POST /", "SET a 1"]).await;
        assert!(client.is_closed().await);

        assert_eq!(operator.ask("DBSIZE").await, ":0");
        // Since `CONFIG`, nothing has run but a `MULTI` and the `DBSIZE`.
        let log = operator.ask("SLOWLOG GET 100").await;
        assert_eq!(log.matches(" [$").count(), 2, "{log}");
        drop((client, operator));
        server.shutdown_and_join().unwrap();
    });
}
