// SPDX-License-Identifier: MIT OR Apache-2.0
//! What has come of the changes that this node has applied last.
//!
//! When a change of the cluster is decided, that does not say yet whether it has an effect. Others may have changed something
//! before it, so that it is not possible any more. That is certain as soon as it is applied, and then it is the same on all
//! nodes. So the state machine ([`ConfigSm`](crate::ConfigSm)) writes it down here, and whoever has proposed the change
//! can look it up ([`RaftHandle::outcome_of`](crate::RaftHandle::outcome_of)). What the map says a moment later is no
//! answer: by then somebody may have changed something else.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use ironcache_cluster::SlotMutError;

/// So many of them are kept. Whoever wants to know one looks at once.
const KEPT: usize = 1024;

/// What has come of a change. `Err`: it was not possible, and nothing has happened.
pub type Outcome = Result<(), SlotMutError>;

/// The outcomes of the last changes, each with the index of its entry in the log.
#[derive(Debug, Clone, Default)]
pub struct Outcomes(Arc<Mutex<VecDeque<(u64, Outcome)>>>);

impl Outcomes {
    /// The change in the entry `index` has been applied, and this has come of it.
    pub(crate) fn note(&self, index: u64, outcome: Outcome) {
        let mut last = self.last();
        if last.len() == KEPT {
            last.pop_front();
        }
        last.push_back((index, outcome));
    }

    /// What has come of the change in the entry `index`. `None`: this node has not applied it, or that was long ago.
    pub(crate) fn of(&self, index: u64) -> Option<Outcome> {
        let last = self.last();
        let its = last.iter().rev().find(|(at, _)| *at == index);
        its.map(|(_, outcome)| outcome.clone())
    }

    fn last(&self) -> MutexGuard<'_, VecDeque<(u64, Outcome)>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_outcomes_are_known() {
        let outcomes = Outcomes::default();
        assert_eq!(outcomes.of(1), None);
        let busy = Err(SlotMutError::SlotBusy(7));
        let count = KEPT as u64;
        for index in 1..=count {
            let is_first = index == 1;
            outcomes.note(index, if is_first { busy.clone() } else { Ok(()) });
        }
        assert_eq!(outcomes.of(1), Some(busy.clone()));
        assert_eq!(outcomes.of(count), Some(Ok(())));
        // Not every entry is about the cluster, so there can be gaps.
        outcomes.note(count + 2, busy.clone());
        let last = [1, 2, count + 1, count + 2].map(|index| outcomes.of(index));
        assert_eq!(last, [None, Some(Ok(())), None, Some(busy)]);
    }
}
