//! Run offline with `cargo run --locked --example profile_history`.
use applecider::{
  Event, VerifiedEvent, profile::ProfileContent, relay::RelayIdentity, store::EventStore,
};
use std::{
  collections::{BTreeMap, BTreeSet},
  io::Write,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn show(store: &EventStore, author: &str, mut out: impl Write) -> Result<()> {
  // The highest retained version need not be current after eviction.
  let slot = store.profile(author).ok_or("no current profile")?;
  let current = slot.current().ok_or("empty profile slot")?.as_event();
  let readable = slot.content().is_some_and(|result| result.is_ok());
  let status = if readable { "readable" } else { "unreadable" };
  writeln!(out, "current {} {status}", current.id)?;
  for relay in store.seen_on(&current.id).ok_or("missing current event")? {
    writeln!(out, "seen on {relay}")?;
  }
  if !readable
    && let Some(previous) = store
      .profiles_of(author)
      .find(|v| ProfileContent::parse(&v.as_event().content).is_ok())
  {
    writeln!(out, "stale {}", previous.as_event().id)?;
  }

  // Candidates come from all retained versions. Contact requires separate permission.
  let candidates: BTreeSet<_> = store
    .profiles_of(author)
    .flat_map(|v| store.seen_on(&v.as_event().id))
    .flatten()
    .collect();
  for relay in candidates {
    writeln!(out, "candidate {relay}")?;
  }
  Ok(())
}

fn replay(rows: &[(&str, &str)], out: impl Write) -> Result<()> {
  let events: BTreeMap<String, Event> =
    serde_json::from_str(include_str!("../dev/behavior/reference/events.json"))?;
  let mut store = EventStore::new();
  for &(name, url) in rows {
    let event = VerifiedEvent::try_from(events[name].clone())?;
    store.insert(event, Some(RelayIdentity::try_new(url)?), 1000);
  }
  show(&store, &events["OLD_41"].pubkey, out)
}

const ROWS: [(&str, &str); 4] = [
  ("OLD_41", "wss://one.example/"),
  ("OLD_41", "wss://two.example/"),
  ("OLD_41", "wss://two.example/"),
  ("BROKEN_43", "wss://three.example/"),
];

fn main() -> Result<()> {
  replay(&ROWS, std::io::stdout().lock())
}

#[test]
fn stale_display_never_changes_the_winner_or_its_sources() {
  let mut rows = ROWS;
  for _ in 0..2 {
    let mut out = Vec::new();
    replay(&rows, &mut out).unwrap();
    assert_eq!(
      String::from_utf8(out).unwrap(),
      concat!(
        "current 5a95a8ef9becef7b4b834bf93f1513492a3089a143bbb3f7dd8bb1e9fabe39d2 unreadable\n",
        "seen on wss://three.example/\n",
        "stale f0ccdc19fe2ebae173ca41eb64b81aeb99b7b6147d3a344eeda0ee6aa4fbfb4e\n",
        "candidate wss://one.example/\ncandidate wss://three.example/\ncandidate wss://two.example/\n",
      )
    );
    rows.reverse();
  }

  let mut out = Vec::new();
  replay(&ROWS[..1], &mut out).unwrap();
  assert_eq!(
    String::from_utf8(out).unwrap(),
    concat!(
      "current f0ccdc19fe2ebae173ca41eb64b81aeb99b7b6147d3a344eeda0ee6aa4fbfb4e readable\n",
      "seen on wss://one.example/\ncandidate wss://one.example/\n",
    )
  );
}
