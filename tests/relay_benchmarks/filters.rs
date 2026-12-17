//! Compare the public matcher with borrowed indexes built once per batch.

use super::{
  compare,
  fixtures::{self, ALICE, LOW_42, NOW},
};
use rustic_applesauce::{
  Event, Filter, VerifiedEvent,
  relay::{RelayIdentity, RelayMessage, decode_relay_message},
  store::EventStore,
};
use std::{collections::HashSet, hint::black_box, time::Instant};

struct Prepared<'a> {
  authors: Option<HashSet<&'a str>>,
  ids: Option<HashSet<&'a str>>,
  rest: Filter,
}

impl<'a> Prepared<'a> {
  fn new(filter: &'a Filter) -> Self {
    let index = |values: &'a [String]| values.iter().map(String::as_str).collect();
    Self {
      authors: filter.authors.as_deref().map(index),
      ids: filter.ids.as_deref().map(index),
      rest: Filter {
        authors: None,
        ids: None,
        kinds: filter.kinds.clone(),
        since: filter.since,
        until: filter.until,
        limit: filter.limit,
        tags: filter.tags.clone(),
      },
    }
  }

  fn matches(&self, event: &Event) -> bool {
    self
      .ids
      .as_ref()
      .is_none_or(|keys| keys.contains(event.id.as_str()))
      && self
        .authors
        .as_ref()
        .is_none_or(|keys| keys.contains(event.pubkey.as_str()))
      && self.rest.matches(event)
  }
}

#[test]
fn prepared_matches_original_with_empty_duplicate_and_overlapping_selectors() {
  let mut event = fixtures::event(LOW_42);
  event.tags = vec![vec!["t".into(), "a".into()], vec!["t".into(), "b".into()]];
  let options = |key: &str| {
    [
      None,
      Some(vec![]),
      Some(vec![key.into()]),
      Some(vec![key.into(), key.into()]),
      Some(vec![String::new()]),
      Some(vec!["z".into(), key.into(), "0".into()]),
    ]
  };
  for authors in options(&event.pubkey) {
    for ids in options(&event.id) {
      for tags in [
        r#"{}"#,
        r##"{"#t":[]}"##,
        r##"{"&t":["a"],"#t":[]}"##,
        r#"{"&t":[]}"#,
        r#"{"author":["alice"]}"#,
        r#"{"authors":[]}"#,
        r##"{"#":[]}"##,
        r#"{"&":[]}"#,
        r##"{"&long-name":[]}"##,
        r##"{"&t":["a"],"#t":["a","b"]}"##,
        r##"{"&t":["a"],"#t":["a","missing"]}"##,
        r##"{"&t":["a"],"#t":["a"]}"##,
      ] {
        for (since, until) in [
          (None, None),
          (Some(event.created_at), Some(event.created_at)),
          (Some(event.created_at + 1), None),
          (None, Some(event.created_at - 1)),
        ] {
          let filter = Filter {
            authors: authors.clone(),
            ids: ids.clone(),
            tags: serde_json::from_str(tags).unwrap(),
            since,
            until,
            limit: Some(0),
            ..Filter::default()
          };
          assert_eq!(
            Prepared::new(&filter).matches(&event),
            filter.matches(&event),
            "{filter:?}"
          );
        }
      }
    }
  }
}

// Spread synthetic keys across the first hex digits to avoid long common prefixes.
fn key(i: usize) -> String {
  let k = (i as u64).wrapping_mul(0x9e3779b97f4a7c15);
  format!(
    "{k:016x}{:016x}{:016x}{:016x}",
    k.rotate_left(13),
    k.rotate_left(35),
    k.rotate_left(53)
  )
}

fn batch_us(repeats: usize, mut run: impl FnMut() -> usize) -> f64 {
  black_box(run());
  let start = Instant::now();
  for _ in 0..repeats {
    black_box(run());
  }
  start.elapsed().as_secs_f64() * 1e6 / repeats as f64
}

const METHODS: [(&str, bool); 2] = [("scan", false), ("prepared", true)];

fn matching(keys: usize, batch: usize, ids: bool) {
  let field = if ids { "ids" } else { "authors" };
  let mut filter = Filter {
    kinds: Some(vec![0]),
    ..Filter::default()
  };
  let values = (0..keys).map(key).collect();
  if ids {
    filter.ids = Some(values);
  } else {
    filter.authors = Some(values);
  }
  let label = format!("{field}={keys}, events={batch}, per batch");
  // Bound the work for large scans and repeat short batches to reduce timer noise.
  let repeats = (1_800_000 / (batch * keys + 20)).clamp(12, 10_000);
  compare(&label, METHODS, |prepared, pass| {
    let events: Vec<_> = (0..batch)
      .map(|i| {
        let mut event = fixtures::event(LOW_42);
        // Half miss. Rotate hits through the list in the same order for both methods.
        let value = key(if i % 2 == 0 {
          (71 * (i / 2) + pass * 23) % keys
        } else {
          keys + i
        });
        if ids {
          event.id = value;
        } else {
          event.pubkey = value;
        }
        event
      })
      .collect();
    let index = Prepared::new(&filter);
    for event in &events {
      assert_eq!(filter.matches(event), index.matches(event));
    }
    if prepared {
      batch_us(repeats, || {
        let index = Prepared::new(black_box(&filter));
        black_box(&events)
          .iter()
          .filter(|e| black_box(&index).matches(e))
          .count()
      })
    } else {
      batch_us(repeats, || {
        black_box(&events)
          .iter()
          .filter(|e| black_box(&filter).matches(e))
          .count()
      })
    }
  });
}

fn ingestion(keys: usize, batch: usize, hit: bool) {
  let mut authors: Vec<_> = (0..keys).map(key).collect();
  if hit {
    authors[keys - 1] = ALICE.into();
  }
  let filter = Filter {
    authors: Some(authors),
    kinds: Some(vec![0]),
    ..Filter::default()
  };
  let raw = format!(r#"["EVENT","bench",{LOW_42}]"#);
  let relay = RelayIdentity::try_new("wss://relay.example").unwrap();
  let mut store = EventStore::new();
  store.insert(fixtures::verified(LOW_42), Some(relay.clone()), NOW);
  let scenario = if hit { "last author" } else { "miss" };
  let label = format!("authors={keys}, events={batch}, {scenario}, per frame");
  let repeats = if hit {
    (180 / batch).max(1)
  } else {
    (1400 / batch).max(2)
  };
  compare(&label, METHODS, |prepared, _| {
    batch_us(repeats, || {
      let index = prepared.then(|| Prepared::new(black_box(&filter)));
      let mut accepted = 0;
      for _ in 0..batch {
        let RelayMessage::Event { event, .. } = decode_relay_message(black_box(&raw)).unwrap()
        else {
          panic!("expected EVENT")
        };
        if index
          .as_ref()
          .map_or_else(|| filter.matches(&event), |p| p.matches(&event))
        {
          let checked = VerifiedEvent::try_from(event).unwrap();
          black_box(store.insert(checked, Some(relay.clone()), NOW));
          accepted += 1;
        }
      }
      assert_eq!(accepted, if hit { batch } else { 0 });
      accepted
    }) / batch as f64
  });
  assert_eq!(store.revision(), 1);
}

#[test]
#[ignore = "manual release benchmark"]
fn prepared_filters() {
  for keys in [1, 8, 32, 64, 256, 1024] {
    for batch in [8, 32, 64, 256, 1024] {
      matching(keys, batch, false);
    }
    if [1, 64, 1024].contains(&keys) {
      for batch in [8, 256] {
        matching(keys, batch, true);
        ingestion(keys, batch, true);
        ingestion(keys, batch, false);
      }
    }
  }
}
