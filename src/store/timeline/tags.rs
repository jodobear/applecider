//! Ordered postings for single-letter NIP-01 tags.
use super::{Filter, VerifiedEvent, page, replacement_rank};
use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeSet, HashSet};

// Bound insertion and eviction work for large contact and relay lists.
// The zero byte sorts before every single ASCII letter.
const MAX_TAGS: usize = 8;
const OVERFLOW: u8 = 0;

// Store offsets into immutable rows. Equal name, value and ID describe
// the same posting even when the tag occurs more than once.
enum Tag<'a> {
  Before(u8, &'a str, u64),
  Row(VerifiedEvent, usize),
  Overflow(VerifiedEvent),
}

fn tag_rows(event: &VerifiedEvent) -> impl Iterator<Item = Tag<'static>> + '_ {
  let tags = &event.as_event().tags;
  let overflow = tags.len() > MAX_TAGS;
  let indexed = if overflow { &[][..] } else { tags.as_slice() };
  indexed
    .iter()
    .enumerate()
    .filter_map(|(i, tag)| {
      let [name, _, ..] = tag.as_slice() else {
        return None;
      };
      let [letter] = name.as_bytes() else {
        return None;
      };
      letter
        .is_ascii_alphabetic()
        .then(|| Tag::Row(event.clone(), i))
    })
    .chain(overflow.then(|| Tag::Overflow(event.clone())))
}

impl Tag<'_> {
  fn rank(&self) -> (u8, &str, (Reverse<u64>, &str)) {
    match self {
      Self::Before(k, v, t) => (*k, v, (Reverse(*t), "")),
      Self::Overflow(row) => (OVERFLOW, "", replacement_rank(row.as_event())),
      Self::Row(row, i) => {
        let event = row.as_event();
        let tag = &event.tags[*i];
        (tag[0].as_bytes()[0], &tag[1], replacement_rank(event))
      }
    }
  }
}
impl Ord for Tag<'_> {
  fn cmp(&self, other: &Self) -> Ordering {
    self.rank().cmp(&other.rank())
  }
}
impl PartialOrd for Tag<'_> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}
impl PartialEq for Tag<'_> {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other).is_eq()
  }
}
impl Eq for Tag<'_> {}

#[derive(Default)]
pub(super) struct Index(BTreeSet<Tag<'static>>);

impl Index {
  pub(super) fn add(&mut self, event: &VerifiedEvent) {
    self.0.extend(tag_rows(event));
  }

  pub(super) fn remove(&mut self, event: &VerifiedEvent) {
    for tag in tag_rows(event) {
      self.0.remove(&tag);
    }
  }

  fn window<'a>(
    &'a self,
    name: u8,
    value: &'a str,
    filter: &Filter,
  ) -> impl Iterator<Item = &'a VerifiedEvent> {
    let before = Tag::Before(name, value, filter.until.unwrap_or(u64::MAX));
    let since = filter.since.unwrap_or(0);
    self
      .0
      .range(before..)
      .map_while(move |tag| {
        let (key, v, (Reverse(t), _)) = tag.rank();
        if key != name || v != value || t < since {
          return None;
        }
        match tag {
          Tag::Row(row, _) | Tag::Overflow(row) => Some(row),
          Tag::Before(..) => None,
        }
      })
      .fuse()
  }

  // A single value under either operator must occur. Other shapes use
  // the ordinary time and author ranges, including empty AND constraints.
  pub(super) fn page(&self, filter: &Filter, limit: usize) -> Option<Vec<VerifiedEvent>> {
    if filter.tags.len() != 1 {
      return None;
    }
    let (selector, values) = filter.tags.iter().next()?;
    let [b'#' | b'&', name] = selector.as_bytes() else {
      return None;
    };
    let [value] = values.as_slice() else {
      return None;
    };
    if !name.is_ascii_alphabetic() {
      return None;
    }
    // The ranges are disjoint. Merge before limiting so long rows compete
    // for the same slots, including at an equal timestamp.
    let mut hits = self.window(*name, value, filter).peekable();
    let mut long = self.window(OVERFLOW, "", filter).peekable();
    let mut rows = std::iter::from_fn(|| match (hits.peek(), long.peek()) {
      (Some(a), Some(b)) if replacement_rank(b.as_event()) < replacement_rank(a.as_event()) => {
        long.next()
      }
      (Some(_), _) => hits.next(),
      _ => long.next(),
    })
    .peekable();
    let Some(authors) = &filter.authors else {
      return Some(page(rows, filter, limit));
    };
    if rows.peek().is_none() || authors.is_empty() {
      return Some(Vec::new());
    }
    if authors.len() == 1 {
      return None;
    }
    // Spend at most one tag candidate per requested author. If a popular
    // tag still hasn't filled the page, restart from the author ranges.
    let selected: HashSet<_> = authors.iter().map(String::as_str).collect();
    let candidates = rows
      .by_ref()
      .take(authors.len())
      .filter(|row| selected.contains(row.as_event().pubkey.as_str()));
    let found = page(candidates, filter, limit);
    (found.len() == limit || rows.next().is_none()).then_some(found)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::fixtures::{ALICE, STRAY_D_44, verified};

  #[test]
  fn the_tag_budget_applies_to_the_whole_event_and_releases_it_on_eviction() {
    let mut index = Index::default();
    let tags = [&["t", "x"][..]; MAX_TAGS + 1];
    let small = crate::fixtures::tagged(1, 40, &tags[..MAX_TAGS]);
    let large = crate::fixtures::tagged(1, 42, &tags);
    index.add(&small);
    index.add(&large);
    // Duplicate pairs collapse. A long list occupies one fallback position.
    assert_eq!(index.0.len(), 2);
    for (key, value, row) in [(b't', "x", &small), (OVERFLOW, "", &large)] {
      let filter = Filter::default();
      let mut rows = index.window(key, value, &filter);
      assert_eq!(rows.next().unwrap().as_event().id, row.as_event().id);
      assert!(rows.next().is_none());
      let after = Filter {
        since: Some(row.as_event().created_at + 1),
        ..Default::default()
      };
      assert!(index.window(key, value, &after).next().is_none());
    }
    index.remove(&large);
    index.remove(&small);
    assert!(index.0.is_empty());
  }

  #[test]
  fn a_single_value_seeks_before_ties_and_eviction_empties_the_range() {
    let row = verified(STRAY_D_44);
    let key = Tag::Row(row.clone(), 0);
    let start = Tag::Before(b'd', "stray", 44);
    assert!(start < key && start != key);
    assert!(key == Tag::Row(row.clone(), 0));
    let mut index = Index::default();
    index.add(&row);
    let mut f = Filter {
      since: Some(44),
      until: Some(44),
      ..Default::default()
    };
    f.tags.insert("#d".into(), vec!["stray".into()]);
    let found = index.page(&f, 1).expect("single value must use tag index");
    assert_eq!(found[0].as_event().id, row.as_event().id);
    f.authors = Some(vec![ALICE.into(), ALICE.into()]);
    assert_eq!(index.page(&f, 2).unwrap().len(), 1);
    f.authors = Some(vec![ALICE.into()]);
    assert!(index.page(&f, 1).is_none());
    index.remove(&row);
    assert!(index.page(&f, 1).unwrap().is_empty());
  }

  #[test]
  fn nonindexed_names_and_overlapping_constraints_require_the_general_matcher() {
    let index = Index::default();
    let mut f = Filter::default();
    for name in ["#0", "#topic", "&é"] {
      f.tags.clear();
      f.tags.insert(name.into(), vec!["x".into()]);
      assert!(index.page(&f, 1).is_none());
    }
    f.tags.clear();
    f.tags.insert("#t".into(), vec!["x".into()]);
    f.tags.insert("&t".into(), vec!["x".into()]);
    assert!(index.page(&f, 1).is_none());
  }
}
