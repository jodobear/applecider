use super::EventStore;
use crate::event::{Filter, VerifiedEvent, replacement_rank};
use crate::streams::Capacity;
use std::collections::BinaryHeap;

/// Matching verified events retained at one revision, newest first.
/// Rows share their immutable event data with the store and survive eviction.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Timeline {
  /// Local commit position, independent of event timestamps.
  pub revision: u64,
  /// All matching versions are eligible, including superseded profiles.
  pub events: Vec<VerifiedEvent>,
}

impl EventStore {
  /// Reads local history without starting network work or pinning rows.
  ///
  /// Matches the full filter before applying the smaller of `size` and
  /// `filter.limit`. Ties use the lower event ID. Scans retained events
  /// with at most `size` candidate IDs. An empty page proves no local match
  /// only when the requested limit is positive and the filter is supported.
  /// Use [`Self::profile`] for the current profile and its eviction rules.
  pub fn timeline(&self, filter: &Filter, size: Capacity) -> Timeline {
    let limit = size.get().min(filter.limit.unwrap_or(usize::MAX));
    let mut best = BinaryHeap::new();
    if limit != 0 {
      for stored in self.events.values() {
        let event = stored.event.as_event();
        if !filter.matches(event) {
          continue;
        }
        let rank = replacement_rank(event);
        if best.len() < limit {
          best.push(rank);
        } else if let Some(mut worst) = best.peek_mut()
          && rank < *worst
        {
          *worst = rank;
        }
      }
    }
    Timeline {
      revision: self.revision(),
      events: best
        .into_sorted_vec()
        .into_iter()
        .map(|(_, id)| self.events[id].event.clone())
        .collect(),
    }
  }
}
