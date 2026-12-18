use super::EventStore;
use crate::event::{Filter, VerifiedEvent, replacement_rank};
use crate::streams::Capacity;
use std::cmp::{Ordering, Reverse};
use std::collections::BTreeSet;

// Only rows enter the tree. A seek key sorts before every verified ID at
// its second, so inclusive upper bounds work even at u64::MAX.
enum Key<'a> {
  Before(Option<&'a str>, u64),
  All(VerifiedEvent),
  Author(VerifiedEvent),
}

// Global rows sort first, followed by one contiguous range per author.
// Seek keys borrow the caller's filter and are never stored.
impl Key<'_> {
  fn rank(&self) -> (Option<&str>, (Reverse<u64>, &str)) {
    match self {
      Self::Before(author, t) => (*author, (Reverse(*t), "")),
      Self::All(row) => (None, replacement_rank(row.as_event())),
      Self::Author(row) => (
        Some(&row.as_event().pubkey),
        replacement_rank(row.as_event()),
      ),
    }
  }
}

impl Ord for Key<'_> {
  fn cmp(&self, other: &Self) -> Ordering {
    self.rank().cmp(&other.rank())
  }
}
impl PartialOrd for Key<'_> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}
impl PartialEq for Key<'_> {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other).is_eq()
  }
}
impl Eq for Key<'_> {}

#[derive(Default)]
pub(super) struct Index(BTreeSet<Key<'static>>);

impl Index {
  pub(super) fn add(&mut self, event: &VerifiedEvent) {
    self.0.insert(Key::All(event.clone()));
    self.0.insert(Key::Author(event.clone()));
  }

  pub(super) fn remove(&mut self, event: &VerifiedEvent) {
    self.0.remove(&Key::All(event.clone()));
    self.0.remove(&Key::Author(event.clone()));
  }

  fn window<'a>(&'a self, filter: &'a Filter) -> impl Iterator<Item = &'a VerifiedEvent> {
    let author = match filter.authors.as_deref() {
      Some([author]) => Some(author.as_str()),
      _ => None,
    };
    let since = filter.since.unwrap_or(0);
    let start = Key::Before(author, filter.until.unwrap_or(u64::MAX));
    self.0.range(start..).map_while(move |key| {
      let row = match key {
        Key::All(row) => row,
        Key::Author(row) if author == Some(row.as_event().pubkey.as_str()) => row,
        _ => return None,
      };
      (row.as_event().created_at >= since).then_some(row)
    })
  }
}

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
  /// `filter.limit`. Ties use the lower event ID. Seeks to the time window
  /// and stops when the requested page fills. An empty page proves no local match
  /// only when the requested limit is positive and the filter is supported.
  /// Use [`Self::profile`] for the current profile and its eviction rules.
  pub fn timeline(&self, filter: &Filter, size: Capacity) -> Timeline {
    let limit = size.get().min(filter.limit.unwrap_or(usize::MAX));
    let events = self
      .by_time
      .window(filter)
      .filter(|row| filter.matches(row.as_event()))
      .take(limit)
      .cloned()
      .collect();
    Timeline {
      revision: self.revision(),
      events,
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::fixtures::{ALICE, BOB_50, HIGH_42, LOW_42, NOTE_60, NOW, OLD_41, verified};

  #[test]
  fn time_window_seeks_before_all_ties_and_stops_at_the_lower_bound() {
    let low = Key::All(verified(LOW_42));
    let high = Key::All(verified(HIGH_42));
    assert!(Key::Before(None, 42) < low && low < high);
    assert!(low == Key::All(verified(LOW_42)) && low != high);

    let mut store = EventStore::new();
    for row in [NOTE_60, HIGH_42, OLD_41, LOW_42] {
      store.insert(verified(row), None, NOW);
    }
    let filter = Filter {
      since: Some(42),
      until: Some(42),
      ..Filter::default()
    };
    let rows: Vec<_> = store
      .by_time
      .window(&filter)
      .map(|row| row.as_event().created_at)
      .collect();
    assert_eq!(rows, [42, 42]);
  }

  #[test]
  fn author_window_visits_only_that_author_and_releases_evicted_rows() {
    let mut store = EventStore::new().with_event_capacity(Capacity::new(3).unwrap());
    for row in [HIGH_42, LOW_42, BOB_50, NOTE_60] {
      store.insert(verified(row), None, NOW);
    }
    let filter = Filter {
      authors: Some(vec![ALICE.to_owned()]),
      until: Some(42),
      ..Filter::default()
    };
    let expected = verified(LOW_42);
    let mut window = store.by_time.window(&filter);
    assert_eq!(window.next().unwrap().as_event().id, expected.as_event().id);
    assert!(window.next().is_none());
    let missing = Filter {
      authors: Some(vec!["0".repeat(64)]),
      ..Filter::default()
    };
    assert_eq!(store.by_time.window(&missing).count(), 0);
  }
}
