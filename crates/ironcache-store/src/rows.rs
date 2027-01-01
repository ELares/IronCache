// SPDX-License-Identifier: MIT OR Apache-2.0
//! The members of a set or of a hash: a list of them, or a table that finds one by its name
//! ([`crate::members`]).

use crate::members::{FEW, Members, Named, array_bytes, give_back, make_room, remove_places};
use crate::name::Sought;
use crate::waste::{Pieces, in_pieces};
use ironcache_storage::{ScanCursor, allocated_size};
use std::mem;
use std::slice;

/// See the module documentation. The place of a member is a number below [`Self::len`].
#[derive(Debug, Clone)]
pub(crate) enum Rows<T> {
    /// In the order in which they were added.
    List(Vec<T>),
    /// In no particular order.
    Table(Box<Members<T>>),
}

impl<T: Named> Rows<T> {
    /// No members, and room for so many.
    pub(crate) fn with_room(count: usize) -> Self {
        Rows::List(Vec::with_capacity(count))
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Rows::List(list) => list.len(),
            Rows::Table(table) => table.len(),
        }
    }

    /// All members, in the order of their places.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
        let parts = match self {
            Rows::List(list) => slice::from_ref(list),
            Rows::Table(table) => table.parts(),
        };
        parts.iter().flatten()
    }

    /// The member at a place.
    pub(crate) fn get(&self, place: usize) -> Option<&T> {
        match self {
            Rows::List(list) => list.get(place),
            Rows::Table(table) => (place < table.len()).then(|| table.get(place as u32)),
        }
    }

    /// Visit about `count` members from `cursor` on, and say where the next step begins
    /// ([`Members::scan`]). A list is so short that one step has everything, wherever it begins.
    pub(crate) fn scan(
        &self,
        cursor: ScanCursor,
        count: usize,
        visit: impl FnMut(&T),
    ) -> ScanCursor {
        match self {
            Rows::List(list) => {
                list.iter().for_each(visit);
                ScanCursor::START
            }
            Rows::Table(table) => table.scan(cursor, count, visit),
        }
    }

    /// The member with this name.
    pub(crate) fn find(&self, name: &[u8]) -> Option<&T> {
        match self {
            Rows::List(list) => {
                let name = Sought::from(name);
                list.iter().find(|member| *member.name() == name)
            }
            Rows::Table(table) => table.find(name),
        }
    }

    /// Call `change` with the member with this name, or with `None` if there is none. If it returns a new
    /// member, which has to have that name, then add it. This says whether it did.
    pub(crate) fn change(
        &mut self,
        name: &[u8],
        change: impl FnOnce(Option<&mut T>) -> Option<T>,
    ) -> bool {
        match self {
            Rows::List(list) => {
                let name = Sought::from(name);
                let known = list.iter_mut().find(|member| *member.name() == name);
                let Some(new) = change(known) else {
                    return false;
                };
                make_room(list);
                list.push(new);
            }
            Rows::Table(table) => {
                let hash = table.hash(name);
                let known = table.place_of(hash, name);
                let Some(new) = change(known.map(|place| table.get_mut(place))) else {
                    return false;
                };
                table.add(hash, new);
            }
        }
        true
    }

    /// Take out the member with this name.
    pub(crate) fn remove(&mut self, name: &[u8]) -> Option<T> {
        match self {
            Rows::List(list) => {
                let name = Sought::from(name);
                let place = list.iter().position(|member| *member.name() == name)?;
                let member = list.remove(place);
                give_back(list);
                Some(member)
            }
            Rows::Table(table) => {
                let hash = table.hash(name);
                let place = table.place_of(hash, name)?;
                Some(table.remove(hash, place))
            }
        }
    }

    /// Take out the members at these places, which are all different, and call `gone` with each of them.
    pub(crate) fn remove_at(&mut self, mut places: Vec<usize>, mut gone: impl FnMut(&T)) {
        places.sort_unstable();
        match self {
            Rows::List(list) => remove_places(list, &places, gone),
            Rows::Table(table) => {
                // The last one first: then those before it stay where they are.
                for &place in places.iter().rev() {
                    let place = place as u32;
                    let hash = table.hash(table.get(place).name());
                    gone(&table.remove(hash, place));
                }
            }
        }
    }

    /// Take the other form if it is time for that. With `is_large`, only a few members are a list, and
    /// otherwise any number of them.
    pub(crate) fn fit(&mut self, is_large: bool) {
        match self {
            Rows::List(list) if is_large && list.len() > FEW => {
                let mut table = Members::new();
                for member in mem::take(list) {
                    table.add(table.hash(member.name()), member);
                }
                *self = Rows::Table(Box::new(table));
            }
            // It does not go back and forth with every member.
            Rows::Table(table) if table.len() <= FEW / 2 => {
                *self = Rows::List(table.take_all());
            }
            _ => {}
        }
    }

    /// Free all of it, piece by piece ([`crate::waste`]). `cost` is what a member has allocated for itself.
    pub(crate) fn into_pieces(self, cost: impl Fn(&T) -> usize + 'static) -> Pieces
    where
        T: 'static,
    {
        match self {
            Rows::List(list) => Box::new(in_pieces(list, cost)),
            Rows::Table(table) => Box::new(table.into_pieces(cost)),
        }
    }

    /// What the list or the table costs, without the members' own allocations. This takes the same time
    /// for any number of them.
    pub(crate) fn bytes(&self) -> usize {
        match self {
            Rows::List(list) => array_bytes::<T>(list.capacity()),
            Rows::Table(table) => allocated_size(size_of::<Members<T>>()) + table.bytes(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::name::Name;

    fn is_list(rows: &Rows<Name>) -> bool {
        matches!(rows, Rows::List(_))
    }

    fn name(number: usize) -> Vec<u8> {
        format!("{number}").into_bytes()
    }

    fn add(rows: &mut Rows<Name>, number: usize, is_large: bool) {
        let name = name(number);
        let new = Name::new(&name);
        assert!(rows.change(&name, |known| known.is_none().then_some(new)));
        rows.fit(is_large);
    }

    #[test]
    fn a_large_collection_is_a_table_as_soon_as_it_has_many_members() {
        let mut rows = Rows::with_room(0);
        let mut are_lists = Vec::new();
        for number in 0..=FEW {
            add(&mut rows, number, true);
            are_lists.push(is_list(&rows));
        }
        for number in 0..=FEW {
            assert!(rows.find(&name(number)).is_some());
            assert_eq!(&rows.remove(&name(number)).unwrap()[..], name(number));
            rows.fit(true);
            are_lists.push(is_list(&rows));
        }
        assert_eq!(rows.len(), 0);
        // With 33 members it gets a table, and with 16 it is a list again.
        let mut expected = [true; 2 * (FEW + 1)];
        expected[FEW..FEW + 1 + FEW / 2].fill(false);
        assert_eq!(are_lists, expected);
    }

    #[test]
    fn a_small_collection_is_a_list_with_any_number_of_members() {
        let mut rows = Rows::with_room(0);
        for number in 0..500 {
            add(&mut rows, number, false);
        }
        assert!(is_list(&rows) && rows.remove(b"3").is_some());
        let expected = (0..500).filter(|number| *number != 3).map(name);
        assert!(rows.iter().map(|name| name.to_vec()).eq(expected));
        // It is all there as a table, too.
        rows.fit(true);
        assert!(!is_list(&rows) && rows.len() == 499);
        for number in 0..500 {
            let name = name(number);
            let found = rows.find(&name).map(|name| name.to_vec());
            assert_eq!(found, (number != 3).then_some(name));
        }
    }

    #[test]
    fn several_members_can_go_at_once() {
        // Both forms, and those that go are everywhere.
        let ways: [fn(&usize) -> bool; 5] = [
            |_| true,
            |number| number % 2 == 0,
            |number| number % 3 == 1,
            |number| number % 7 == 6,
            |number| number % 9 > 0,
        ];
        for (len, is_large) in [
            (1, false),
            (20, false),
            (300, false),
            (40, true),
            (300, true),
        ] {
            for goes in ways {
                let mut rows = Rows::with_room(0);
                (0..len).for_each(|number| add(&mut rows, number, is_large));
                rows.fit(is_large);
                assert_eq!(is_list(&rows), !is_large);
                let at = |place| rows.get(place).map(|name| name.to_vec());
                assert!((0..len).all(|place| at(place) == Some(name(place))));
                assert!(at(len).is_none() && at(usize::MAX).is_none());

                let places = (0..len).filter(goes).rev().collect();
                let mut gone = Vec::new();
                rows.remove_at(places, |name| gone.push(name.to_vec()));
                gone.sort_unstable();
                let mut expected: Vec<_> = (0..len).filter(goes).map(name).collect();
                expected.sort_unstable();
                assert_eq!(gone, expected);
                let mut rest: Vec<_> = rows.iter().map(|name| name.to_vec()).collect();
                let stays = |number: &usize| !goes(number);
                let mut expected: Vec<_> = (0..len).filter(stays).map(name).collect();
                if is_large {
                    rest.sort_unstable();
                    expected.sort_unstable();
                }
                assert_eq!(rest, expected);
                if let Rows::List(list) = &rows {
                    assert!(list.capacity() <= 8.max(4 * list.len()));
                }
            }
        }
    }
}
