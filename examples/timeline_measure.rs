//! Release worker for dev/bench/run. Input contains one independent signed batch.
use applecider::{Event, Filter, VerifiedEvent, store::EventStore, streams::Capacity};
use serde_json::json;
use std::hint::black_box;
use std::time::Instant;

fn main() {
  let input = std::fs::read_to_string("events.json").unwrap();
  let rounds: usize = std::env::var("ROUNDS").unwrap().parse().unwrap();
  if std::env::var_os("DETAIL").is_some() {
    return measure_store(&input, rounds);
  }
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
  let ordered = ids(&all);
  let mut result = json!({
    "import": import, "all": ordered, "dense": measure(&dense), "sparse": measure(&sparse)
  });
  if std::env::var_os("EXACT_IDS").is_some() {
    // Take the same unsorted IDs as the TS runner, outside timed work.
    let selected = serde_json::from_str::<Vec<Event>>(&input)
      .unwrap()
      .into_iter()
      .take(1024)
      .map(|row| row.id)
      .collect();
    result["exact"] = measure(&Filter {
      ids: Some(selected),
      ..dense
    });
  }
  println!("{result}");
}

// Keep signature cost outside this measurement. Time a reader that refreshes
// every 64 commits while the store is evicting earlier rows.
fn measure_store(input: &str, rounds: usize) {
  let rows: Vec<_> = serde_json::from_str::<Vec<Event>>(input)
    .unwrap()
    .into_iter()
    .map(|row| VerifiedEvent::try_from(row).unwrap())
    .collect();
  let size = Capacity::new(50).unwrap();
  let mut store =
    EventStore::new().with_event_capacity(Capacity::new(rows.len().div_ceil(2)).unwrap());
  let start = Instant::now();
  let (initial, rest) = rows.split_at(rows.len().div_ceil(2));
  for row in initial {
    assert!(store.insert(row.clone(), None, 1_800_000_000).stored);
  }
  let fill = start.elapsed().as_secs_f64() * 1000.;
  let start = Instant::now();
  for row in initial {
    assert!(!store.insert(row.clone(), None, 1_800_000_000).stored);
  }
  let duplicates = start.elapsed().as_secs_f64() * 1000.;
  let notes = Filter {
    kinds: Some(vec![1]),
    ..Filter::default()
  };
  let mut bursts = Vec::new();
  for chunk in rest.as_chunks::<64>().0 {
    let start = Instant::now();
    for row in chunk {
      assert!(store.insert(row.clone(), None, 1_800_000_000).stored);
    }
    let page = black_box(store.timeline(&notes, size));
    bursts.push(start.elapsed().as_nanos());
    assert_eq!(page.revision, store.revision());
    assert_eq!(page.events.len(), 50);
  }
  assert!(!bursts.is_empty(), "DETAIL needs at least 128 rows");
  bursts.sort_unstable();
  // Seek near the oldest retained timestamp and look for a rare author.
  let oldest = store
    .timeline(&notes, Capacity::new(store.len()).unwrap())
    .events;
  let deep = Filter {
    until: Some(oldest[oldest.len() - 50].as_event().created_at),
    ..notes.clone()
  };
  let rare = Filter {
    authors: Some(vec![std::env::var("AUTHOR").unwrap()]),
    ..notes
  };
  let measure = |f: &Filter| {
    let expected: Vec<_> = oldest
      .iter()
      .filter(|e| f.matches(e.as_event()))
      .take(50)
      .map(|e| &e.as_event().id)
      .collect();
    let page = store.timeline(f, size);
    assert!(page.events.iter().map(|e| &e.as_event().id).eq(expected));
    let start = Instant::now();
    for _ in 0..rounds {
      black_box(store.timeline(f, size));
    }
    start.elapsed().as_secs_f64() * 1000.
  };
  println!(
    "{}",
    json!({"fill_ms":fill,"duplicates_ms":duplicates,
    "burst_p95_ns":bursts[(bursts.len()*95).div_ceil(100)-1],
    "deep_ms":measure(&deep),"author_ms":measure(&rare)})
  );
}
