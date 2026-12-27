// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the console shows of the keys of a real server.

mod common;

use common::{Client, boot, run};
use ironcache_console::api::ApiResponse;
use ironcache_console::manage::{key_get, keys_scan};
use ironcache_console::node::{NodeAccess, NodeAuth, NodeClient};
use serde_json::Value;
use std::collections::BTreeSet;
use std::time::Duration;

/// How the console reaches the server.
async fn console(port: u16, auth: Option<NodeAuth>) -> NodeClient {
    let access = NodeAccess {
        addr: format!("127.0.0.1:{port}"),
        tls: None,
        auth,
        connect_timeout: Duration::from_secs(5),
        op_timeout: Duration::from_secs(10),
    };
    access.connect().await.expect("the server is there")
}

fn body(response: &ApiResponse) -> Value {
    assert_eq!(response.status, 200, "{}", response.body);
    serde_json::from_str(&response.body).unwrap()
}

/// Of a large collection it shows the beginning, and says so. A small one is there as a whole.
#[test]
fn it_shows_the_beginning_of_a_collection() {
    run(async {
        let (server, port) = boot(2);
        let mut client = Client::connect(port).await;
        let mut console = console(port, None).await;
        for (count, truncated) in [(1, false), (256, false), (257, true), (5_000, true)] {
            client.ask_well("FLUSHALL").await;
            let numbered = |form: fn(usize) -> String| (0..count).map(form).collect::<String>();
            for command in [
                format!("RPUSH list{}", numbered(|n| format!(" n{n}"))),
                format!("SADD set{}", numbered(|n| format!(" n{n}"))),
                format!("HSET hash{}", numbered(|n| format!(" n{n} v{n}"))),
                format!("ZADD zset{}", numbered(|n| format!(" {n} n{n}"))),
            ] {
                assert_eq!(client.ask_well(&command).await, format!(":{count}"));
            }
            for (key, kind) in [
                ("list", "elements"),
                ("set", "elements"),
                ("hash", "pairs"),
                ("zset", "elements"),
            ] {
                let detail = body(&key_get(&mut console, key).await);
                assert_eq!(detail["type"], key);
                assert_eq!(detail["value"]["kind"], kind, "{key}");
                assert_eq!(detail["truncated"], truncated, "{key} with {count}");
                let items = detail["value"]["items"].as_array().unwrap().iter();
                let items: Vec<&str> = items.map(|item| item.as_str().unwrap()).collect();
                let shown = count.min(256);
                match key {
                    // These have an order, so it is clear which ones are the first.
                    "list" => {
                        let first: Vec<String> = (0..shown).map(|n| format!("n{n}")).collect();
                        assert_eq!(items, first);
                    }
                    "zset" => {
                        let first = (0..shown).flat_map(|n| [format!("n{n}"), n.to_string()]);
                        assert_eq!(items, first.collect::<Vec<_>>());
                    }
                    "hash" => {
                        assert_eq!(items.len(), shown * 2);
                        for pair in items.chunks(2) {
                            assert_eq!(pair[1], pair[0].replace('n', "v"));
                        }
                    }
                    _ => assert_eq!(items.iter().collect::<BTreeSet<_>>().len(), shown),
                }
            }
        }
        drop((client, console));
        server.shutdown_and_join().unwrap();
    });
}

/// The console reads replies of up to 8 MiB. It can look at larger values, too, since it only asks for what
/// it shows.
#[test]
fn it_can_look_at_a_value_of_any_size() {
    run(async {
        let (server, port) = boot(2);
        let mut client = Client::connect(port).await;
        let mut console = console(port, None).await;

        client.ask_well("SET string beginning").await;
        for (bytes, shown) in [
            (9, 9),
            (65_536, 65_536),
            (65_537, 65_536),
            (9_000_000, 65_536),
        ] {
            if bytes > 9 {
                let last = bytes - 1;
                client.ask_well(format!("SETRANGE string {last} x")).await;
            }
            let detail = body(&key_get(&mut console, "string").await);
            let text = detail["value"]["data"].as_str().unwrap();
            assert!(text.starts_with("beginning"));
            assert_eq!(text.len(), shown, "{bytes}");
            assert_eq!(detail["truncated"], shown < bytes, "{bytes}");
        }

        let value = "v".repeat(1_000);
        for hundred in 0..100 {
            let fields = (0..100).map(|n| format!(" {hundred}:{n} {value}"));
            let fields: String = fields.collect();
            client.ask_well(format!("HSET hash{fields}")).await;
        }
        let detail = body(&key_get(&mut console, "hash").await);
        assert_eq!(detail["value"]["items"].as_array().unwrap().len(), 512);
        assert_eq!(detail["truncated"], true);

        drop((client, console));
        server.shutdown_and_join().unwrap();
    });
}

/// How many steps of a scan the server was asked for.
async fn scans(client: &mut Client) -> usize {
    let info = client.ask("INFO commandstats").await;
    let (_, count) = info.split_once("cmdstat_scan:calls=").unwrap();
    count.split(',').next().unwrap().parse().unwrap()
}

/// Every key is on one of the pages, however many a page has. If few keys match, it looks further by itself.
#[test]
fn its_list_leaves_no_key_out() {
    run(async {
        let (server, port) = boot(2);
        let mut client = Client::connect(port).await;
        let mut console = console(port, None).await;
        let names: BTreeSet<String> = (0..3_000).map(|n| format!("key:{n}")).collect();
        let all = names.iter().map(|name| format!(" {name} v"));
        let all: String = all.collect();
        client.ask_well(format!("MSET{all}")).await;

        for count in [10, 100, 1_000, 1_000_000] {
            let mut found = BTreeSet::new();
            let mut cursor = String::new();
            while cursor != "0" {
                let page = body(&keys_scan(&mut console, &cursor, "", count).await);
                for key in page["keys"].as_array().unwrap() {
                    assert_eq!(key["type"], "string");
                    assert_eq!(key["ttl"], -1);
                    found.insert(key["key"].as_str().unwrap().to_owned());
                }
                page["cursor"].as_str().unwrap().clone_into(&mut cursor);
            }
            assert!(found == names, "COUNT {count}: {} keys", found.len());
        }

        for (pattern, matches) in [("key:77", 1), ("key:none", 0)] {
            let before = scans(&mut client).await;
            let page = body(&keys_scan(&mut console, "0", pattern, 1).await);
            let keys = page["keys"].as_array().unwrap();
            assert_eq!(keys.len(), matches, "{pattern}");
            // Without a match it has looked at all of them, once.
            assert_eq!(page["cursor"] == "0", matches == 0, "{pattern}");
            let steps = scans(&mut client).await - before;
            assert!(steps < 10, "{pattern}: {steps}");
        }

        drop((client, console));
        server.shutdown_and_join().unwrap();
    });
}

/// A name can be any bytes. What the page shows of it is only similar then, but the node is asked with the
/// name itself.
#[test]
fn it_knows_the_type_of_a_key_whose_name_is_no_text() {
    run(async {
        let (server, port) = boot(2);
        let mut client = Client::connect(port).await;
        let command = b"*3\r\n$5\r\nRPUSH\r\n$3\r\na\xffb\r\n$1\r\nx\r\n";
        client.send_bytes(command).await;
        assert_eq!(client.reply().await, ":1");
        let mut console = console(port, None).await;

        let page = body(&keys_scan(&mut console, "", "", 100).await);
        assert_eq!(page["keys"][0]["key"], "a\u{fffd}b");
        assert_eq!(page["keys"][0]["type"], "list");
        assert_eq!(page["keys"][0]["ttl"], -1);

        drop((client, console));
        server.shutdown_and_join().unwrap();
    });
}

/// A key that the user of the console may not look at is on the list, without its type. The others are not
/// affected.
#[test]
fn a_key_without_rights_does_not_spoil_the_page() {
    run(async {
        let (server, port) = boot(2);
        let mut client = Client::connect(port).await;
        client.ask_well("RPUSH mine 1 2").await;
        client.ask_well("EXPIRE mine 1000").await;
        client.ask_well("SET other 1").await;
        client
            .ask_well("ACL SETUSER someone on >secret ~mine +@all")
            .await;
        let auth = NodeAuth {
            user: Some("someone".to_owned()),
            password: b"secret".to_vec().into(),
        };
        let mut console = console(port, Some(auth)).await;

        let page = body(&keys_scan(&mut console, "0", "*", 100).await);
        let mut keys = page["keys"].as_array().unwrap().clone();
        keys.sort_by_key(|key| key["key"].to_string());
        assert_eq!(keys.len(), 2);
        assert_eq!(
            (&keys[0]["key"], &keys[0]["type"]),
            (&"mine".into(), &"list".into())
        );
        assert!((990..=1_000).contains(&keys[0]["ttl"].as_i64().unwrap()));
        assert_eq!(
            (&keys[1]["key"], &keys[1]["type"]),
            (&"other".into(), &"unknown".into())
        );
        assert!(keys[1]["ttl"].is_null());

        assert_eq!(
            key_get(&mut console, "none").await.status,
            502,
            "no right to ask"
        );
        let detail = body(&key_get(&mut console, "mine").await);
        assert_eq!(detail["value"]["items"].as_array().unwrap().len(), 2);

        drop((client, console));
        server.shutdown_and_join().unwrap();
    });
}
