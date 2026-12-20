#[path = "timeline/tags.rs"]
mod tags;

use super::EventStore;
use crate::event::{Filter, VerifiedEvent, replacement_rank};
use crate::streams::Capacity;
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, HashSet};

// Only rows enter the tree. A seek key sorts before every verified ID at
// its second, so inclusive upper bounds work even at u64::MAX.
enum Key<'a> {
  Before(Option<&'a str>, u64),
  All(VerifiedEvent),
  Author(u64, VerifiedEvent),
}

// Global rows sort first, followed by one contiguous range per author.
// Seek keys borrow the caller's filter and are never stored.
impl Key<'_> {
  fn author(row: &VerifiedEvent) -> Self {
    Self::Author(author_prefix(&row.as_event().pubkey), row.clone())
  }

  fn prefix(&self) -> Option<u64> {
    match self {
      Self::Before(author, _) => author.map(author_prefix),
      Self::All(_) => None,
      Self::Author(prefix, _) => Some(*prefix),
    }
  }

  fn rank(&self) -> (Option<&str>, (Reverse<u64>, &str)) {
    match self {
      Self::Before(author, t) => (*author, (Reverse(*t), "")),
      Self::All(row) => (None, replacement_rank(row.as_event())),
      Self::Author(_, row) => (
        Some(&row.as_event().pubkey),
        replacement_rank(row.as_event()),
      ),
    }
  }
}

// Compare author prefixes in the tree before reading the event. Zero padding
// preserves byte order for short selectors. Equal prefixes use the full rank.
fn author_prefix(author: &str) -> u64 {
  let bytes = author.as_bytes();
  if let Some(prefix) = bytes.first_chunk() {
    return u64::from_be_bytes(*prefix);
  }
  let mut prefix = [0; 8];
  prefix[..bytes.len()].copy_from_slice(bytes);
  u64::from_be_bytes(prefix)
}

impl Ord for Key<'_> {
  fn cmp(&self, other: &Self) -> Ordering {
    self
      .prefix()
      .cmp(&other.prefix())
      .then_with(|| self.rank().cmp(&other.rank()))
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
pub(super) struct Index {
  rows: BTreeSet<Key<'static>>,
  tags: tags::Index,
}

impl Index {
  pub(super) fn add(&mut self, event: &VerifiedEvent) {
    self.tags.add(event);
    self.rows.insert(Key::All(event.clone()));
    self.rows.insert(Key::author(event));
  }

  pub(super) fn remove(&mut self, event: &VerifiedEvent) {
    self.tags.remove(event);
    self.rows.remove(&Key::All(event.clone()));
    self.rows.remove(&Key::author(event));
  }

  fn window<'a>(
    &'a self,
    filter: &Filter,
    author: Option<&'a str>,
  ) -> impl Iterator<Item = &'a VerifiedEvent> {
    let since = filter.since.unwrap_or(0);
    let start = Key::Before(author, filter.until.unwrap_or(u64::MAX));
    self.rows.range(start..).map_while(move |key| {
      let row = match key {
        Key::All(row) => row,
        Key::Author(_, row) if author == Some(row.as_event().pubkey.as_str()) => row,
        _ => return None,
      };
      (row.as_event().created_at >= since).then_some(row)
    })
  }

  // Avoid building a set and then seeking every author for sparse feeds.
  // The first author is a cost hint only. A miss falls back to the merge.
  fn recent_page(
    &self,
    filter: &Filter,
    authors: &[String],
    limit: usize,
  ) -> Option<Vec<VerifiedEvent>> {
    if !filter.tags.is_empty() || authors.len() < limit {
      return None;
    }
    let mut rows = self.window(filter, None).peekable();
    let Some(first) = rows.peek() else {
      return Some(Vec::new());
    };
    if !authors.contains(&first.as_event().pubkey) {
      return None;
    }
    author_page(rows, authors, filter, limit)
  }

  // Keep one head per nonempty author range. Equal ranks imply the same
  // event ID and author, so repeated selectors share one cursor.
  fn merged<'a>(
    &'a self,
    filter: &'a Filter,
    authors: &'a [String],
  ) -> impl Iterator<Item = &'a VerifiedEvent> {
    let mut heads = BTreeMap::new();
    for author in authors {
      let mut range = self.window(filter, Some(author));
      if let Some(row) = range.next() {
        heads.insert(replacement_rank(row.as_event()), (row, range));
      }
    }
    std::iter::from_fn(move || {
      let (_, (row, mut range)) = heads.pop_first()?;
      if let Some(next) = range.next() {
        heads.insert(replacement_rank(next.as_event()), (next, range));
      }
      Some(row)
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
  pub(crate) fn retained_by_author(&self, pubkey: &str) -> Option<VerifiedEvent> {
    self
      .by_time
      .window(&Filter::default(), Some(pubkey))
      .next()
      .cloned()
  }

  /// Reads local history without starting network work or pinning rows.
  ///
  /// Matches the full filter before applying the smaller of `size` and
  /// `filter.limit`. Ties use the lower event ID. Exact IDs use direct lookups.
  /// A single ASCII letter selector with one value can use the tag index. Events
  /// with more than eight tags remain searchable in a separate time range.
  /// Wide author filters can fill a small page from the newest rows.
  /// If that prefix is insufficient, the store merges the author ranges.
  ///
  /// An empty page proves no local match only when the requested
  /// limit is positive and the filter is supported.
  /// Use [`Self::profile`] for the current profile and its eviction rules.
  pub fn timeline(&self, filter: &Filter, size: Capacity) -> Timeline {
    let limit = size.get().min(filter.limit.unwrap_or(usize::MAX));
    let events = if limit == 0 {
      Vec::new()
    } else if let Some(ids) = &filter.ids {
      // Each lookup establishes ID membership. Rechecking the ID list
      // for every hit would be quadratic. Keep only the best matching K.
      let mut best = BTreeMap::new();
      for row in ids
        .iter()
        .filter_map(|id| self.get(id))
        .filter(|row| filter.matches_after_id(row.as_event()))
      {
        let rank = replacement_rank(row.as_event());
        // A full page can only improve. Skip ties (the same ID) and
        // older matches without inserting and immediately removing them.
        if best.len() == limit && best.last_key_value().is_some_and(|(last, _)| rank >= *last) {
          continue;
        }
        best.insert(rank, row);
        if best.len() > limit {
          best.pop_last();
        }
      }
      best.into_values().cloned().collect()
    } else if let Some(page) = self.by_time.tags.page(filter, limit) {
      page
    } else {
      let index = &self.by_time;
      match filter.authors.as_deref() {
        Some([author]) => page(index.window(filter, Some(author)), filter, limit),
        Some(authors) => index
          .recent_page(filter, authors, limit)
          .unwrap_or_else(|| page(index.merged(filter, authors), filter, limit)),
        None => page(index.window(filter, None), filter, limit),
      }
    };
    Timeline {
      revision: self.revision(),
      events,
    }
  }
}

// Spend at most one candidate per selected author before falling back
// to individual seeks. A short page is final only at the end of the range.
fn author_page<'a>(
  rows: impl Iterator<Item = &'a VerifiedEvent>,
  authors: &[String],
  filter: &Filter,
  limit: usize,
) -> Option<Vec<VerifiedEvent>> {
  let mut rows = rows.fuse();
  let selected: HashSet<_> = authors.iter().map(String::as_str).collect();
  let candidates = rows
    .by_ref()
    .take(authors.len())
    .filter(|row| selected.contains(row.as_event().pubkey.as_str()));
  let found = page(candidates, filter, limit);
  (found.len() == limit || rows.next().is_none()).then_some(found)
}

// Call only after establishing author membership, with no ID selector.
fn page<'a>(
  rows: impl Iterator<Item = &'a VerifiedEvent>,
  filter: &Filter,
  limit: usize,
) -> Vec<VerifiedEvent> {
  rows
    .filter(|row| filter.matches_after_id_and_author(row.as_event()))
    .take(limit)
    .cloned()
    .collect()
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::fixtures::{ALICE, BOB_50, HIGH_42, LOW_42, NOTE_60, NOW, OLD_41, verified};

  #[test]
  fn recent_page_only_probes_wide_feeds_starting_with_a_selected_author() {
    let mut store = EventStore::new();
    for row in [LOW_42, HIGH_42, BOB_50] {
      store.insert(verified(row), None, NOW);
    }
    let authors = vec![ALICE.to_owned(), ALICE.to_owned()];
    let mut f = Filter {
      authors: Some(authors.clone()),
      ..Filter::default()
    };
    assert!(store.by_time.recent_page(&f, &authors, 1).is_none());
    f.since = Some(51);
    assert!(
      store
        .by_time
        .recent_page(&f, &authors, 2)
        .unwrap()
        .is_empty()
    );
    f.since = None;
    f.until = Some(42);
    assert!(store.by_time.recent_page(&f, &authors, 3).is_none());
    let page = store.by_time.recent_page(&f, &authors, 2).unwrap();
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].as_event().id, verified(LOW_42).as_event().id);
    f.tags.insert("#t".into(), vec!["missing".into()]);
    assert!(store.by_time.recent_page(&f, &authors, 2).is_none());
  }

  #[test]
  fn author_probe_stops_on_a_full_page_and_refuses_a_partial_prefix() {
    let rows = [NOTE_60, BOB_50, LOW_42, HIGH_42, OLD_41].map(verified);
    let authors = [ALICE.to_owned(), ALICE.to_owned()];
    let filter = Filter {
      authors: Some(authors.to_vec()),
      ..Filter::default()
    };
    let mut visits = 0;
    let mut probe = |limit| {
      author_page(
        rows.iter().inspect(|_| visits += 1),
        &authors,
        &filter,
        limit,
      )
    };
    let full = probe(1).expect("newest row already fills the page");
    assert_eq!(full[0].as_event().id, rows[0].as_event().id);
    assert!(probe(2).is_none());
    // One hit, then two candidates plus one lookahead for the partial page.
    assert_eq!(visits, 4);
    let short = author_page(rows[..2].iter(), &authors, &filter, 2).unwrap();
    assert_eq!(short.len(), 1);
  }

  #[test]
  fn author_prefix_comparison_preserves_full_key_order() {
    let row = verified(HIGH_42);
    let mut keys = vec![
      Key::All(row.clone()),
      Key::author(&row),
      Key::Before(None, 42),
    ];
    let author = row.as_event().pubkey.as_str();
    let extension = format!("{author}\0");
    for selector in [
      "",
      "\0",
      "0",
      "é",
      &author[..7],
      &author[..8],
      author,
      &extension,
    ] {
      keys.extend([
        Key::Before(Some(selector), 41),
        Key::Before(Some(selector), 42),
      ]);
    }
    for left in &keys {
      for right in &keys {
        assert_eq!(left.cmp(right), left.rank().cmp(&right.rank()));
      }
    }
  }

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
      .window(&filter, None)
      .map(|row| row.as_event().created_at)
      .collect();
    assert_eq!(rows, [42, 42]);
  }

  #[test]
  fn only_retained_authors_supply_a_key() {
    let mut store = EventStore::new().with_event_capacity(Capacity::new(1).unwrap());
    store.insert(verified(NOTE_60), None, NOW);
    assert_eq!(
      store.retained_by_author(ALICE).unwrap().as_event().pubkey,
      ALICE
    );
    store.insert(verified(BOB_50), None, NOW);
    assert!(store.retained_by_author(ALICE).is_none());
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
    let mut window = store.by_time.window(&filter, Some(ALICE));
    assert_eq!(window.next().unwrap().as_event().id, expected.as_event().id);
    assert!(window.next().is_none());
    let missing = "0".repeat(64);
    assert_eq!(store.by_time.window(&filter, Some(&missing)).count(), 0);
  }
}
