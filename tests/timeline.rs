//! Retained history uses stable ordering independently of arrival or eviction.
use applecider::{Filter, store::EventStore, streams::Capacity};

#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::event::{Event, VerifiedEvent};
}
use fixtures::{
  ALICE, BOB_50, CAROL_NOTE_2100, HIGH_42, LOW_42, NOTE_60, NOW, OLD_41, id, verified,
};

fn ids(store: &EventStore, filter: &Filter, size: usize) -> Vec<String> {
  let page = store.timeline(filter, Capacity::new(size).unwrap());
  assert_eq!(page.revision, store.revision());
  page
    .events
    .iter()
    .map(|e| e.as_event().id.clone())
    .collect()
}

#[test]
fn timeline_filters_before_limiting_and_breaks_ties_by_id() {
  for pair in [[HIGH_42, LOW_42], [LOW_42, HIGH_42]] {
    let mut store = EventStore::new();
    for row in [OLD_41, BOB_50, NOTE_60, pair[0], pair[1]] {
      store.insert(verified(row), None, NOW);
    }
    let mut filter = Filter {
      authors: Some(vec![ALICE.into()]),
      kinds: Some(vec![0]),
      ..Filter::default()
    };
    assert_eq!(ids(&store, &filter, 2), [id(LOW_42), id(HIGH_42)]);
    filter.limit = Some(1);
    assert_eq!(ids(&store, &filter, 2), [id(LOW_42)]);
    filter.limit = Some(0);
    assert!(ids(&store, &filter, 2).is_empty());
  }
}

#[test]
fn timeline_backfills_after_eviction_and_prior_snapshot_stays_valid() {
  let size = Capacity::new(2).unwrap();
  let mut store = EventStore::new().with_event_capacity(size);
  let f = Filter {
    kinds: Some(vec![1]),
    ..Filter::default()
  };
  store.insert(verified(CAROL_NOTE_2100), None, NOW);
  store.insert(verified(NOTE_60), None, NOW);
  let old = store.timeline(&f, Capacity::new(1).unwrap());
  store.insert(verified(BOB_50), None, NOW);
  assert_eq!(ids(&store, &f, 1), [id(NOTE_60)]);
  assert_eq!(old.events[0].as_event().id, id(CAROL_NOTE_2100));
  assert_eq!(old.revision, 2);
}

#[test]
fn timeline_matches_sorted_prefixes_at_every_size() {
  let mut store = EventStore::new();
  let rows = [
    HIGH_42,
    NOTE_60,
    BOB_50,
    LOW_42,
    OLD_41,
    CAROL_NOTE_2100,
    fixtures::BROKEN_43,
    fixtures::STRAY_D_44,
  ];
  let mut expected = Vec::new();
  for row in rows {
    let event = verified(row);
    expected.push(event.clone());
    store.insert(event, None, NOW);
    expected.sort_by(|a, b| applecider::compare_events_newest_first(a.as_event(), b.as_event()));
    for limit in 1..=expected.len() {
      let first: Vec<_> = expected
        .iter()
        .take(limit)
        .map(|e| e.as_event().id.clone())
        .collect();
      assert_eq!(ids(&store, &Filter::default(), limit), first)
    }
  }
}
