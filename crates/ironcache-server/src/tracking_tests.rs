// SPDX-License-Identifier: MIT OR Apache-2.0
//! Who hears of what on one shard. Which commands count as reads is in `tracked_reads_tests.rs`, and that
//! all shards take part is in `crates/ironcache/tests/client_tracking.rs`.

use super::*;
use ironcache_observe::clients::Mail;

fn client(id: u64) -> Arc<ClientHandle> {
    Arc::new(ClientHandle::new(id, String::new(), String::new(), -1, 0))
}

/// What a client has heard since the last time: `key`, `~key` for a listener, or `*` for everything. A `>`
/// in front says that it is for another client.
fn heard(client: &ClientHandle) -> String {
    let words = client.take_mail().into_iter().map(|mail| {
        let Mail { notice, redirected } = mail;
        let word = match notice {
            Notice::Key(key) => key.escape_ascii().to_string(),
            Notice::Broadcast(key) => format!("~{}", key.escape_ascii()),
            Notice::All => "*".to_owned(),
            Notice::RedirectIsGone(id) => format!("{id} is gone"),
        };
        format!("{}{word}", if redirected { ">" } else { "" })
    });
    words.collect::<Vec<_>>().join(" ")
}

/// A table that tracks the keys of clients number 1, 2 and so on, each with these options.
fn table_with<const N: usize>(options: [Tracking; N]) -> (Table, [Arc<ClientHandle>; N]) {
    let mut table = Table::default();
    let mut id = 0;
    let clients = options.map(|tracking| {
        id += 1;
        let client = client(id);
        table.join(&client, &tracking);
        client
    });
    (table, clients)
}

fn listening_for(prefixes: &[&'static str]) -> Tracking {
    let prefixes = prefixes.iter();
    Tracking {
        bcast: true,
        prefixes: prefixes.map(|p| Bytes::from_static(p.as_bytes())).collect(),
        ..Tracking::default()
    }
}

fn no_loop() -> Tracking {
    Tracking {
        noloop: true,
        ..Tracking::default()
    }
}

/// Every key is where the table says, and all readers have been counted.
fn assert_in_order(table: &Table) {
    assert_eq!(table.keys.len(), table.readers.len());
    for (place, key) in table.keys.iter().enumerate() {
        assert_eq!(table.readers[key].place, place, "{key:?}");
    }
    let readers = table.readers.values().map(|known| known.readers.len());
    assert_eq!(table.items, readers.sum::<usize>());
}

#[test]
fn those_who_have_read_a_key_hear_of_its_next_change() {
    let (mut table, [one, two]) = table_with([Tracking::default(), Tracking::default()]);
    for (id, key) in [(1, "a"), (1, "a"), (2, "a"), (2, "b")] {
        table.remember(id, key.as_bytes(), 10);
    }
    assert_eq!((table.keys.len(), table.items), (2, 3));
    table.has_changed(Changed::Key(b"a"), 1);
    table.has_changed(Changed::Key(b"a"), 1);
    assert_eq!([heard(&one), heard(&two)], ["a", "a"], "once");
    table.has_changed(Changed::Dropped(b"b"), 0);
    assert_eq!([heard(&one), heard(&two)], ["", "b"]);
    assert_in_order(&table);
    assert_eq!(table.items, 0);
}

#[test]
fn with_noloop_a_client_does_not_hear_of_its_own_changes() {
    let (mut table, [one, two]) = table_with([no_loop(), no_loop()]);
    let both_read = |table: &mut Table| {
        table.remember(1, b"a", 10);
        table.remember(2, b"a", 10);
    };
    both_read(&mut table);
    table.has_changed(Changed::Key(b"a"), 1);
    assert_eq!([heard(&one), heard(&two)], ["", "a"]);
    table.has_changed(Changed::Key(b"a"), 2);
    assert_eq!(heard(&one), "", "it has a new value and must read it again");

    // It has come across a key whose time is up. That is news to it.
    both_read(&mut table);
    table.has_changed(Changed::Dropped(b"a"), 1);
    assert_eq!([heard(&one), heard(&two)], ["a", "a"]);

    let listener = Tracking {
        noloop: true,
        ..listening_for(&["a"])
    };
    let (mut table, [one, two]) = table_with([listener, listening_for(&["a"])]);
    table.has_changed(Changed::Key(b"a"), 1);
    table.has_changed(Changed::Key(b"ab"), 2);
    table.has_changed(Changed::Dropped(b"ac"), 1);
    assert_eq!([heard(&one), heard(&two)], ["~ab ~ac", "~a ~ab ~ac"]);
}

#[test]
fn a_listener_hears_of_every_change_to_what_it_listens_for() {
    let options = [
        listening_for(&["user:", "x"]),
        listening_for(&[""]),
        listening_for(&["user:1"]),
    ];
    let (mut table, [one, all, long]) = table_with(options);
    table.remember(1, b"other", 10);
    for key in ["user:12", "user:12", "use", "other", "x"] {
        table.has_changed(Changed::Key(key.as_bytes()), 0);
    }
    assert_eq!(heard(&one), "~user:12 ~user:12 ~x");
    assert_eq!(heard(&all), "~user:12 ~user:12 ~use ~other ~x");
    assert_eq!(heard(&long), "~user:12 ~user:12");
}

#[test]
fn a_client_can_have_another_one_hear_of_the_changes() {
    let target = client(9);
    let redirecting = Tracking {
        redirect: Some(Arc::clone(&target)),
        ..Tracking::default()
    };
    let (mut table, [one]) = table_with([redirecting]);
    table.remember(1, b"a", 10);
    table.has_changed(Changed::Key(b"a"), 0);
    table.has_changed(Changed::Everything, 0);
    assert_eq!([heard(&one), heard(&target)], ["", ">a >*"]);

    target.kill();
    table.remember(1, b"a", 10);
    table.has_changed(Changed::Key(b"a"), 0);
    assert_eq!([heard(&one), heard(&target)], ["9 is gone", ""]);
}

#[test]
fn everybody_hears_when_everything_has_changed() {
    let options = [no_loop(), listening_for(&["a"]), Tracking::default()];
    let (mut table, clients) = table_with(options);
    table.remember(1, b"a", 10);
    table.has_changed(Changed::Everything, 1);
    assert_eq!(clients.each_ref().map(|c| heard(c)), ["*", "*", "*"]);
    assert_in_order(&table);
    assert_eq!(table.items, 0);
}

#[test]
fn a_client_that_has_left_hears_nothing_more() {
    let options = [Tracking::default(), listening_for(&["a", "bc"])];
    let (mut table, [reader, listener]) = table_with(options);
    table.remember(1, b"a", 10);
    table.leave(1);
    table.leave(2);
    table.leave(2);
    assert!(table.listeners.is_empty());
    // It may still have sent something before.
    table.remember(1, b"b", 10);
    assert_eq!(table.items, 1);
    table.has_changed(Changed::Key(b"a"), 0);
    table.has_changed(Changed::Everything, 0);
    assert_eq!([heard(&reader), heard(&listener)], ["", ""]);

    // It is back, as a listener. What it has read before does not count any more.
    table.join(&reader, &Tracking::default());
    table.remember(1, b"a", 10);
    table.leave(1);
    table.join(&reader, &listening_for(&["b"]));
    table.has_changed(Changed::Key(b"a"), 0);
    assert_eq!(heard(&reader), "");
}

#[test]
fn if_there_are_too_many_keys_one_is_given_up() {
    let options = [no_loop(), Tracking::default(), listening_for(&[""])];
    let (mut table, [one, two, listener]) = table_with(options);
    for key in ["a", "b", "c"] {
        table.remember(1, key.as_bytes(), 3);
        table.remember(2, key.as_bytes(), 3);
    }
    assert_eq!(heard(&one), "");
    table.remember(1, b"d", 3);
    assert_eq!([heard(&one), heard(&two)], ["a", "a"], "the oldest one");
    table.shrink_to(1, 1);
    assert_eq!(table.keys.len(), 2, "one at a time");
    table.shrink_to(0, 10);
    let mut rest: Vec<_> = heard(&one).split(' ').map(str::to_owned).collect();
    rest.sort_unstable();
    assert_eq!(rest, ["b", "c", "d"]);
    assert_in_order(&table);
    assert_eq!(heard(&listener), "", "nothing has changed");
}

#[test]
fn whoever_has_read_something_in_a_slot_that_goes_has_to_read_it_again() {
    let options = [Tracking::default(), no_loop(), listening_for(&["x"])];
    let (mut table, [one, two, listener]) = table_with(options);
    for (id, key) in [(1, "a"), (1, "b"), (2, "a"), (2, "{a}b"), (2, "c")] {
        table.remember(id, key.as_bytes(), 10);
    }
    let goes = key_slot(b"a");
    table.slots_go(|slot| slot == goes);
    assert_eq!([heard(&one), heard(&two)], ["a", "a {a}b"]);
    assert_eq!(heard(&listener), "*", "nobody knows what it has read");
    assert_in_order(&table);
    assert_eq!(table.items, 2);
}

/// The clients of the node have to wait while a shard looks for them.
#[test]
fn if_there_are_very_many_keys_no_shard_looks_for_those_that_go() {
    let (mut table, [one, two]) = table_with([Tracking::default(), Tracking::default()]);
    for n in 0..MOST_SEARCHED {
        table.remember(1, n.to_string().as_bytes(), usize::MAX);
    }
    table.slots_go(|_| false);
    assert_eq!([heard(&one), heard(&two)], ["", ""]);
    table.remember(2, b"a", usize::MAX);
    table.slots_go(|_| false);
    assert_eq!([heard(&one), heard(&two)], ["*", "*"]);
    assert_in_order(&table);
    assert_eq!(table.items, 0);
}

#[test]
fn every_key_stays_at_its_place() {
    let options = [Tracking::default(), Tracking::default()];
    let (mut table, [one, two]) = table_with(options);
    let mut number = 1_u64;
    for _ in 0..2_000 {
        number = number.wrapping_mul(6_364_136_223_846_793_005);
        number = number.wrapping_add(1_442_695_040_888_963_407);
        let key = [b'a' + (number >> 40) as u8 % 26];
        match (number >> 50) % 4 {
            0 => table.has_changed(Changed::Key(&key), 0),
            id @ (1 | 2) => table.remember(id, &key, 20),
            _ => table.shrink_to(15, 1),
        }
        assert_in_order(&table);
        assert!(table.keys.len() <= 20);
    }
    assert!(one.has_mail() && two.has_mail());
}

#[test]
fn the_options_say_whether_a_read_counts() {
    let counts = |options: Tracking| options.on_behalf(7).remember;
    let with = |optin, optout, caching| Tracking {
        optin,
        optout,
        caching,
        ..Tracking::default()
    };
    assert!(counts(with(false, false, false)));
    assert!(counts(with(false, false, true)), "from another mode");
    assert!(!counts(with(true, false, false)));
    assert!(counts(with(true, false, true)));
    assert!(counts(with(false, true, false)));
    assert!(!counts(with(false, true, true)));
    assert!(!counts(listening_for(&[""])));
    // Who it is only matters if something follows from it.
    assert_eq!(with(true, false, false).on_behalf(7), OnBehalf::NOBODY);
    assert_eq!(listening_for(&[""]).on_behalf(7), OnBehalf::NOBODY);
    let optin = Tracking {
        optin: true,
        ..no_loop()
    };
    let expected = OnBehalf {
        id: 7,
        remember: false,
    };
    assert_eq!(optin.on_behalf(7), expected);
}

#[test]
fn work_for_one_client_can_be_part_of_work_for_another() {
    let of = |id| OnBehalf { id, remember: true };
    assert_eq!(CLIENT.get(), OnBehalf::NOBODY);
    on_behalf(of(1), || {
        on_behalf(of(2), || assert_eq!(CLIENT.get(), of(2)));
        on_behalf(OnBehalf::NOBODY, || {
            assert_eq!(CLIENT.get(), OnBehalf::NOBODY);
        });
        assert_eq!(CLIENT.get(), of(1));
    });
    assert_eq!(CLIENT.get(), OnBehalf::NOBODY);
}
