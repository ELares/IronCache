// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a client can see of the others.

use super::{Client, DEADLINE};
use std::time::Duration;

/// The number that the server knows this client by.
pub async fn id_of(client: &mut Client) -> String {
    client.ask("CLIENT ID").await.replace(':', "")
}

/// What `asking` can see of the client with this id. Nothing if there is no such client.
pub async fn look(asking: &mut Client, id: &str) -> String {
    let list = asking.ask(format!("CLIENT LIST ID {id}")).await;
    lines(&list).concat()
}

/// The lines of a list that is the reply to a command.
pub fn lines(list: &str) -> Vec<&str> {
    let list = list.strip_prefix('$').expect("it is text");
    let mut lines: Vec<&str> = list.split("\\n").collect();
    assert_eq!(lines.pop(), Some(""), "each one ends with a line break");
    lines
}

/// The value of a field in a line of `CLIENT LIST`.
pub fn field<'a>(line: &'a str, name: &str) -> &'a str {
    let mut fields = line.split(' ').filter_map(|field| field.split_once('='));
    let field = fields.find(|(its_name, _)| *its_name == name);
    field.unwrap_or_else(|| panic!("no {name} in {line:?}")).1
}

/// Return once `asking` sees that `is_right` is true for a field of that client.
pub async fn until(asking: &mut Client, id: &str, name: &str, is_right: impl Fn(&str) -> bool) {
    let mut line = String::new();
    let looking = async {
        loop {
            line = look(asking, id).await;
            if is_right(field(&line, name)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let in_time = tokio::time::timeout(DEADLINE, looking).await.is_ok();
    assert!(in_time, "{name} is still wrong: {line}");
}

/// Return once that client has to wait, in a blocking command or because of a pause.
pub async fn until_it_waits(asking: &mut Client, id: &str) {
    until(asking, id, "flags", |flags| flags.contains('b')).await;
}

/// Return once the server has no more than `count` connections. The list leaves out those that are about to
/// be closed, but here they count.
pub async fn until_connected(asking: &mut Client, count: usize) {
    let mut found = 0;
    let looking = async {
        loop {
            found = asking.about_clients("connected_clients").await;
            if found == count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let in_time = tokio::time::timeout(DEADLINE, looking).await.is_ok();
    assert!(in_time, "{found} clients are connected, not {count}");
}
