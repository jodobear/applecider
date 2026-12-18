//! Release worker for dev/bench/run. Input contains one independent signed batch.
use applecider::{Event, Filter, VerifiedEvent, store::EventStore, streams::Capacity};
use serde_json::json;
use std::hint::black_box;
use std::time::Instant;

fn main() {
  let input = std::fs::read_to_string("events.json").unwrap();
  let rounds: usize = std::env::var("ROUNDS").unwrap().parse().unwrap();
  let mut store = EventStore::new();
  let start = Instant::now();
  let rows: Vec<Event> = serde_json::from_str(&input).unwrap();
  for row in rows {
    let event = VerifiedEvent::try_from(row).unwrap();
    assert!(store.insert(event, None, 1_800_000_000).stored);
  }
  let import = start.elapsed().as_secs_f64() * 1000.;
  let all = Filter {
    kinds: Some(vec![1]),
    ..Filter::default()
  };
  let ids = |f: &Filter| {
    store
      .timeline(f, Capacity::new(store.len()).unwrap())
      .events
      .into_iter()
      .map(|row| row.as_event().id.clone())
      .collect::<Vec<_>>()
  };
  let dense = Filter {
    limit: Some(50),
    ..all.clone()
  };
  let sparse = Filter {
    authors: Some(vec![std::env::var("AUTHOR").unwrap()]),
    ..dense.clone()
  };
  let measure = |f: &Filter| {
    let expected = ids(f);
    let size = Capacity::new(50).unwrap();
    let start = Instant::now();
    for _ in 0..rounds {
      assert_eq!(
        black_box(store.timeline(f, size)).events.len(),
        expected.len()
      );
    }
    json!({"ms": start.elapsed().as_secs_f64() * 1000., "ids": expected})
  };
  println!(
    "{}",
    json!({"import":import,"all":ids(&all),"dense":measure(&dense),"sparse":measure(&sparse)})
  );
}
