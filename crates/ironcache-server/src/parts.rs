// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a shard tells another one about a source of `SINTER`, `ZDIFF` and the like (COORDINATOR.md #107).
//! The other one has the client, and puts the result together.
//!
//! It can say how many members the source has, send them, or say which of some names it has.

use crate::names::Names;
use ironcache_protocol::ErrorReply;
use ironcache_storage::{Store, UnixMillis};

/// Members of a source. Their type says what a source can be: [`Names`] are those of a set, and
/// [`Scored`](crate::names::Scored) those of a sorted set, or of a set, where each of them has the score 1.
pub trait Members: Clone + Default + Send + Sync + 'static {
    fn names(&self) -> &Names;

    /// Keep only those that `stays` is true for. It is called with the name of each of them, in order.
    fn retain(&mut self, stays: impl FnMut(&[u8]) -> bool);

    /// Look at the source at `key`, and take along what may be sent of it.
    fn read<S: Store>(
        store: &mut S,
        db: u32,
        now: UnixMillis,
        key: &[u8],
        most: Most,
    ) -> Result<Part<Self>, ErrorReply>;

    /// For each of `names`, whether the source at `key` has it.
    fn which_are_in<S: Store>(
        store: &mut S,
        db: u32,
        now: UnixMillis,
        key: &[u8],
        names: &Names,
    ) -> Result<Vec<bool>, ErrorReply>;
}

/// What there is to say about a source.
#[derive(Debug, Clone, PartialEq)]
pub struct Part<M> {
    /// How many members it has.
    pub count: usize,
    /// All of them, if they may be sent.
    pub members: Option<M>,
}

/// How much of a source may be sent. The members come all together or not at all.
#[derive(Debug, Clone, Copy)]
pub struct Most {
    pub members: usize,
    /// For all names together.
    pub bytes: usize,
}

impl Most {
    pub const NOTHING: Self = Most {
        members: 0,
        bytes: 0,
    };
    /// So little that a shard may send it without knowing whether that is of any use.
    pub const FEW: Self = Most {
        members: 512,
        bytes: 64 * 1024,
    };
    pub const ALL: Self = Most {
        members: usize::MAX,
        bytes: usize::MAX,
    };
}
