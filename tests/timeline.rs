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

#[test]
fn inclusive_time_windows_keep_ties_and_reject_inverted_ranges() {
  let mut store = EventStore::new();
  let rows = [HIGH_42, NOTE_60, LOW_42, OLD_41, BOB_50, CAROL_NOTE_2100].map(verified);
  for row in &rows {
    store.insert(row.clone(), None, NOW);
  }
  for since in [None, Some(0), Some(42), Some(43), Some(u64::MAX)] {
    for until in [None, Some(0), Some(41), Some(42), Some(u64::MAX)] {
      for authors in [None, Some(vec![ALICE.to_owned()]), Some(vec![])] {
        let f = Filter {
          since,
          until,
          authors,
          ..Filter::default()
        };
        let mut expected: Vec<_> = rows
          .iter()
          .map(|r| r.as_event())
          .filter(|r| f.matches(r))
          .collect();
        expected.sort_by_key(|r| (std::cmp::Reverse(r.created_at), &r.id));
        for size in [1, 2, usize::MAX] {
          assert!(
            ids(&store, &f, size)
              .iter()
              .eq(expected.iter().take(size).map(|r| &r.id))
          );
        }
      }
    }
  }
}

#[test]
fn shrinking_a_populated_store_removes_every_evicted_row_from_history() {
  let mut store = EventStore::new();
  for json in [OLD_41, HIGH_42, LOW_42, BOB_50] {
    store.insert(verified(json), None, NOW);
  }
  let mut store = store.with_event_capacity(Capacity::new(2).unwrap());
  store.insert(verified(NOTE_60), None, NOW);
  assert_eq!(
    ids(&store, &Filter::default(), 10),
    [id(NOTE_60), id(BOB_50)]
  );
}

#[test]
fn merged_authors_and_exact_ids_match_scan_with_duplicates_and_exclusions() {
  let rows = [NOTE_60, BOB_50, fixtures::CAROL_50, LOW_42, HIGH_42, OLD_41].map(verified);
  let mut store = EventStore::new();
  for row in &rows {
    store.insert(row.clone(), None, NOW);
  }
  let mut ordered: Vec<_> = rows.iter().map(|v| v.as_event()).collect();
  ordered.sort_by_key(|e| (std::cmp::Reverse(e.created_at), &e.id));
  let all_authors = rows
    .iter()
    .rev()
    .map(|e| e.as_event().pubkey.clone())
    .collect::<Vec<_>>();
  let mut all_ids = rows
    .iter()
    .rev()
    .map(|e| e.as_event().id.clone())
    .collect::<Vec<_>>();
  all_ids.extend([id(BOB_50), "0".repeat(64)]);
  for authors in [
    None,
    Some(all_authors),
    Some(vec![ALICE.into(), ALICE.into()]),
    Some(vec![rows[1].as_event().pubkey.clone(), ALICE.into()]),
  ] {
    for selected in [
      None,
      Some(all_ids.clone()),
      Some(vec![id(NOTE_60), id(NOTE_60), id(HIGH_42), id(LOW_42)]),
      Some(vec![]),
      Some(vec![id(LOW_42), id(LOW_42), id(BOB_50)]),
    ] {
      for kinds in [None, Some(vec![0]), Some(vec![1])] {
        let mut filter = Filter {
          authors: authors.clone(),
          ids: selected.clone(),
          kinds,
          since: Some(42),
          until: Some(60),
          ..Filter::default()
        };
        for tag in [None, Some("#t"), Some("unsupported")] {
          filter.tags.clear();
          if let Some(key) = tag {
            filter.tags.insert(key.to_owned(), vec!["missing".into()]);
          }
          let scan: Vec<_> = ordered
            .iter()
            .filter(|r| filter.matches(r))
            .map(|r| &r.id)
            .collect();
          for size in 1..=rows.len() {
            assert!(
              ids(&store, &filter, size)
                .iter()
                .eq(scan.iter().copied().take(size)),
              "{filter:?} {size}"
            );
          }
        }
      }
    }
  }
}

#[test]
fn recovery_traversal_and_index_agree_after_lag_and_eviction() {
  use applecider::relay::RelayIdentity;
  use applecider::streams::StreamError;
  use futures_util::{FutureExt, StreamExt};

  let capacity = Capacity::new(3).unwrap();
  let mut store = EventStore::new().with_event_capacity(capacity);
  store.set_change_capacity(1).unwrap();
  let r1 = RelayIdentity::try_new("wss://one.example/").unwrap();
  let r2 = RelayIdentity::try_new("wss://two.example/").unwrap();
  let (start, mut lagging) = store.changes();
  for row in [NOTE_60, HIGH_42, LOW_42, OLD_41] {
    store.insert(verified(row), Some(r1.clone()), NOW);
  }
  store.insert(verified(LOW_42), Some(r2.clone()), NOW);
  assert_eq!(start, 0);
  assert!(matches!(
    lagging.next().now_or_never().unwrap(),
    Some(Err(StreamError::Lagged { missed: 4 }))
  ));

  let (revision, mut next) = store.changes();
  assert_eq!(revision, 5);
  let mut snapshot: Vec<_> = store
    .entries()
    .map(|(v, sources)| {
      let row = v.as_event();
      assert!(sources.contains(&r1));
      assert_eq!(sources.contains(&r2), row.id == id(LOW_42));
      (std::cmp::Reverse(row.created_at), row.id.clone())
    })
    .collect();
  snapshot.sort();
  let alice = Filter {
    authors: Some(vec![ALICE.to_owned()]),
    ..Filter::default()
  };
  let page = store.timeline(&alice, capacity);
  assert_eq!(page.revision, revision);
  assert_eq!(snapshot.len(), 3);
  assert!(
    page
      .events
      .iter()
      .map(|e| &e.as_event().id)
      .eq(snapshot.iter().map(|(_, id)| id))
  );

  store.insert(verified(BOB_50), None, NOW);
  let change = next.next().now_or_never().unwrap().unwrap().unwrap();
  assert_eq!(change.revision, revision + 1);
  assert_eq!(change.evicted, [id(HIGH_42)]);
  assert_eq!(ids(&store, &alice, 3), [id(LOW_42), id(OLD_41)]);
  assert_eq!(page.events[1].as_event().id, id(HIGH_42));
}

#[test]
fn store_debug_summarizes_the_index_without_exposing_retained_data() {
  let mut store = EventStore::new();
  let note = verified(NOTE_60);
  store.insert(note.clone(), None, NOW);
  let summary = format!("{store:?}");
  assert!(summary.contains("events: 1"));
  let row = note.as_event();
  for field in [&row.id, &row.pubkey, &row.content, &row.sig] {
    assert!(!summary.contains(field));
  }
}

fn tagged(key: u8, second: u64, tags: &[&[&str]]) -> applecider::VerifiedEvent {
  use nostr::event::{EventBuilder, FinalizeUnsignedEvent, Kind, Tag};
  use nostr::key::Keys;
  use nostr::types::Timestamp;

  let keys = Keys::parse(&format!("{key:064x}")).unwrap();
  let unsigned = EventBuilder::new(Kind::from_u16(1), "")
    .tags(
      tags
        .iter()
        .map(|tag| Tag::parse(tag.iter().copied()).unwrap()),
    )
    .custom_created_at(Timestamp::from_secs(second))
    .finalize_unsigned(keys.public_key());
  let signature = keys.sign_schnorr_with_aux_rand(
    &Default::default(),
    unsigned.compute_id().as_bytes(),
    &[0; 32],
  );
  let signed = unsigned.add_signature(signature).unwrap();
  let row: applecider::Event =
    serde_json::from_value(serde_json::to_value(signed).unwrap()).unwrap();
  row.try_into().unwrap()
}

#[test]
fn tag_pages_match_retained_history_before_and_after_eviction() {
  // A match beyond the tag indexing budget must still displace an
  // indexed match. Also exercise a tie and a newer long row with no hit.
  let long = |time, value: &'static str| {
    let mut tags = vec![&["r", "unrelated"][..]; 8];
    let last = ["t", value];
    tags.push(&last);
    let row = tagged(1, time, &tags);
    assert_eq!(row.as_event().tags.len(), 9);
    row
  };
  let rows = [
    tagged(1, 40, &[&["t", "x"], &["t", "x", "extra"], &["t", "y"]]),
    tagged(2, 42, &[&["t", "x"], &["T", "X"]]),
    tagged(3, 42, &[&["t", "x"]]),
    tagged(4, 43, &[&["t", "x"]]),
    long(42, "x"),
    long(47, "y"),
    long(48, "x"),
    tagged(4, 44, &[&["t", "x"]]),
    tagged(4, 45, &[&["t", "y"], &["t"], &["topic", "x"]]),
    tagged(3, 46, &[&["t", ""], &["r", "x"]]),
    tagged(2, 49, &[&["t", "y"]]),
    tagged(2, 50, &[&["t", "x"]]),
  ];
  let mut store = EventStore::new().with_event_capacity(Capacity::new(5).unwrap());
  let author = |i: usize| rows[i].as_event().pubkey.clone();
  for (i, row) in rows.iter().enumerate() {
    store.insert(row.clone(), None, NOW);
    store.insert(row.clone(), None, NOW);
    let mut scan: Vec<_> = store.entries().map(|(row, _)| row.as_event()).collect();
    scan.sort_by_key(|e| (std::cmp::Reverse(e.created_at), &e.id));
    for (key, values) in [
      ("#t", vec!["x"]),
      ("&t", vec!["x"]),
      ("#T", vec!["X"]),
      ("#t", vec![""]),
      ("#t", vec!["missing"]),
      ("#topic", vec!["x"]),
      ("#t", vec!["x", "y"]),
      ("&t", vec![]),
    ] {
      for authors in [
        None,
        Some(vec![]),
        Some(vec![author(0)]),
        Some(vec![author(0), author(1)]),
        Some(vec![author(2), author(2), author(3)]),
      ] {
        let mut filter = Filter {
          authors,
          ..Default::default()
        };
        filter
          .tags
          .insert(key.into(), values.iter().map(|v| v.to_string()).collect());
        for (since, until) in [(None, None), (Some(42), Some(42)), (Some(43), Some(41))] {
          filter.since = since;
          filter.until = until;
          let expected: Vec<_> = scan
            .iter()
            .filter(|e| filter.matches(e))
            .map(|e| &e.id)
            .collect();
          for size in [1, 2, 6] {
            assert!(
              ids(&store, &filter, size)
                .iter()
                .eq(expected.iter().copied().take(size)),
              "step {i}, size {size}, {filter:?}"
            );
          }
        }
      }
    }
  }
}
