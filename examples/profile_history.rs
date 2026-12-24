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
      .filter(|v| applecider::candidate_wins(current, v.as_event()))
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

#[cfg(test)]
use applecider::event;
#[cfg(test)]
#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;

#[test]
fn a_newer_retained_profile_is_not_an_older_fallback() {
  use applecider::streams::Capacity;
  use fixtures::signed;

  let mut store = EventStore::new().with_event_capacity(Capacity::new(2).unwrap());
  // Evict the first winner. Admitting the readable row then evicts another
  // author and displaces the remembered cutoff, so the last row wins.
  for (author, time) in [(1, 50), (2, 50), (3, 50), (4, 50), (1, 43)] {
    store.insert(signed(author, 0, time, &[], "{}"), None, 1000);
  }
  let last = signed(1, 0, 41, &[], "{");
  let author = last.as_event().pubkey.clone();
  let expected = format!("current {} unreadable\n", last.as_event().id);
  assert!(store.insert(last, None, 1000).profile_changed);
  assert_eq!(
    store
      .profiles_of(&author)
      .next()
      .unwrap()
      .as_event()
      .created_at,
    43
  );
  let mut out = Vec::new();
  show(&store, &author, &mut out).unwrap();
  assert_eq!(String::from_utf8(out).unwrap(), expected);
}
