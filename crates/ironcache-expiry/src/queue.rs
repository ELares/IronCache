// SPDX-License-Identifier: MIT OR Apache-2.0
//! The queue behind a slot of the wheel.

use ironcache_storage::allocated_size;
use std::collections::VecDeque;

/// The number of entries in a block: 4 KiB of the wheel's 32-byte entries.
const BLOCK: usize = 128;

/// A first-in, first-out queue that grows by a block at a time.
///
/// A plain `VecDeque` that is full doubles its space and copies every entry. All keys that get the
/// same TTL at about the same time share a slot, so with a large cache that would be one command
/// that copies millions of entries and takes a good part of `maxmemory` in one step.
#[derive(Debug)]
pub(crate) struct Queue<T> {
    /// The front of the queue, where the entries leave. It is empty only if the queue is, and it
    /// is the only block that does not have its full size from the start.
    head: VecDeque<T>,
    /// The blocks behind it. New entries go into the last one.
    rest: VecDeque<VecDeque<T>>,
    len: usize,
    bytes: usize,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Queue {
            head: VecDeque::new(),
            rest: VecDeque::new(),
            len: 0,
            bytes: 0,
        }
    }
}

/// What a buffer costs the allocator.
fn space<T>(buffer: &VecDeque<T>) -> usize {
    allocated_size(buffer.capacity() * size_of::<T>())
}

/// Give back space when less than a quarter of it is used, and keep room for as many again.
fn shrink<T>(buffer: &mut VecDeque<T>) {
    if buffer.len() * 4 < buffer.capacity() {
        // A power of two again, so that a block that grows back ends at its full size.
        buffer.shrink_to((buffer.len() * 2).next_power_of_two());
    }
}

impl<T> Queue<T> {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// What the queue costs the allocator, without what the entries themselves point to.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn front(&self) -> Option<&T> {
        self.head.front()
    }

    pub(crate) fn push_back(&mut self, entry: T) {
        self.len += 1;
        if self.rest.is_empty() && self.head.len() < BLOCK {
            let before = space(&self.head);
            self.head.push_back(entry);
            self.bytes = self.bytes - before + space(&self.head);
            return;
        }
        match self.rest.back_mut() {
            Some(last) if last.len() < BLOCK => last.push_back(entry),
            _ => {
                let before = space(&self.rest);
                let mut block = VecDeque::with_capacity(BLOCK);
                block.push_back(entry);
                self.bytes += space(&block);
                self.rest.push_back(block);
                self.bytes = self.bytes - before + space(&self.rest);
            }
        }
    }

    pub(crate) fn pop_front(&mut self) -> Option<T> {
        let entry = self.head.pop_front()?;
        self.len -= 1;
        let before = space(&self.head) + space(&self.rest);
        let mut after = 0;
        if self.head.is_empty() {
            // The next block was counted already, when it came.
            if let Some(next) = self.rest.pop_front() {
                self.head = next;
                shrink(&mut self.rest);
            } else {
                *self = Queue::default();
                return Some(entry);
            }
        } else {
            if self.rest.is_empty() {
                shrink(&mut self.head);
            }
            after = space(&self.head);
        }
        self.bytes = self.bytes - before + after + space(&self.rest);
        Some(entry)
    }

    /// The entries from the front to the back.
    #[cfg(test)]
    pub(crate) fn iter(&self) -> impl Iterator<Item = &T> {
        self.head.iter().chain(self.rest.iter().flatten())
    }

    /// Move the entry at the front to the back.
    pub(crate) fn rotate(&mut self) {
        if self.rest.is_empty() {
            // Within the same space, and without giving it up when there is only this entry.
            if !self.head.is_empty() {
                self.head.rotate_left(1);
            }
        } else if let Some(entry) = self.pop_front() {
            self.push_back(entry);
        }
    }
}

impl<T> IntoIterator for Queue<T> {
    type Item = T;
    type IntoIter = std::iter::Flatten<std::iter::Chain<Blocks<T>, Blocks<T>>>;

    /// The entries from the front to the back. Each block is freed when its entries are through.
    fn into_iter(self) -> Self::IntoIter {
        VecDeque::from([self.head])
            .into_iter()
            .chain(self.rest)
            .flatten()
    }
}

type Blocks<T> = std::collections::vec_deque::IntoIter<VecDeque<T>>;

#[cfg(test)]
mod tests {
    use super::*;

    /// The bytes, counted from scratch.
    fn recount(q: &Queue<[u64; 4]>) -> usize {
        space(&q.head) + space(&q.rest) + q.rest.iter().map(space).sum::<usize>()
    }

    #[test]
    fn it_is_a_queue_and_its_bytes_are_what_a_recount_says() {
        let mut state = 7u32;
        let mut number = |below: u32| {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 16) % below
        };
        let mut model = VecDeque::new();
        let mut q = Queue::default();
        let mut next = 0;
        for _ in 0..400 {
            // Runs of one kind, so that it gets long, and empties, again and again.
            let run = number(500);
            let kind = number(5);
            for _ in 0..run {
                match kind {
                    0 | 1 => {
                        next += 1;
                        q.push_back([next; 4]);
                        model.push_back([next; 4]);
                    }
                    2 | 3 => assert_eq!(q.pop_front(), model.pop_front()),
                    _ => {
                        q.rotate();
                        if !model.is_empty() {
                            model.rotate_left(1);
                        }
                    }
                }
                assert_eq!(q.front(), model.front());
                assert_eq!((q.len(), q.is_empty()), (model.len(), model.is_empty()));
                assert_eq!(q.bytes(), recount(&q));
                // Nearly full blocks: half a block to spare at each end, and the list of blocks.
                assert!(
                    q.bytes() <= q.len() * 40 + 2 * BLOCK * 32 + 256,
                    "{} bytes for {} entries",
                    q.bytes(),
                    q.len()
                );
            }
        }
        assert!(q.into_iter().eq(model), "all entries, in their order");
    }

    #[test]
    fn a_queue_without_entries_takes_no_space() {
        let mut q = Queue::default();
        for i in 0..1_000u64 {
            q.push_back([i; 4]);
        }
        while q.pop_front().is_some() {}
        assert_eq!((q.bytes(), recount(&q)), (0, 0));
    }
}
