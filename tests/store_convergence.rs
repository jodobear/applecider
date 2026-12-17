//! Property tests: below its capacity, the store reaches the same state
//! whatever order events and their sightings arrive in. Past it, eviction
//! depends on arrival order by design (decision 28).

use proptest::prelude::*;
use rustic_applesauce::VerifiedEvent;
use rustic_applesauce::relay::RelayIdentity;
use rustic_applesauce::store::EventStore;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

// The unit-test fixtures, read through the public API. This file uses a subset.
#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use rustic_applesauce::event::{Event, VerifiedEvent};
}
use fixtures::{
  BOB_50, BROKEN_43, CAROL_50, HIGH_42, LOW_42, NOTE_60, NOW, OLD_41, STRAY_D_44, verified,
};

/// Three authors' profiles, with ties, an unreadable profile and non-profile
/// events. Verified once, since signature checks dominate the run time.
static EVENTS: LazyLock<Vec<VerifiedEvent>> = LazyLock::new(|| {
  let all = [
    OLD_41, LOW_42, HIGH_42, BROKEN_43, STRAY_D_44, NOTE_60, BOB_50, CAROL_50,
  ];
  all.into_iter().map(verified).collect()
});
const RELAYS: [Option<&str>; 3] = [None, Some("wss://r1.example/"), Some("wss://r2.example/")];

/// What a caller can observe: each author's current profile, and each
/// stored event's relays.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  current: BTreeMap<String, Option<String>>,
  seen_on: BTreeMap<String, BTreeSet<String>>,
}

fn observe(store: &EventStore) -> Observed {
  let mut observed = Observed {
    current: BTreeMap::new(),
    seen_on: BTreeMap::new(),
  };
  for event in EVENTS.iter().map(VerifiedEvent::as_event) {
    let current = store.profile(&event.pubkey).and_then(|slot| slot.current());
    let current = current.map(|current| current.as_event().id.clone());
    observed.current.insert(event.pubkey.clone(), current);
    if let Some(relays) = store.seen_on(&event.id) {
      let relays = relays.iter().map(|relay| relay.as_str().to_owned());
      observed.seen_on.insert(event.id.clone(), relays.collect());
    }
  }
  observed
}

/// Indexes into `EVENTS` and `RELAYS`: this event arrived from this relay.
type Arrival = (usize, usize);

fn insert_all(arrivals: &[Arrival]) -> EventStore {
  let mut store = EventStore::new();
  for &(event, relay) in arrivals {
    let relay = RELAYS[relay].map(|url| RelayIdentity::try_new(url).unwrap());
    store.insert(EVENTS[event].clone(), relay, NOW);
  }
  store
}

/// A list of arrivals, repeats allowed, and a shuffle of it.
fn arrivals_and_shuffle() -> impl Strategy<Value = (Vec<Arrival>, Vec<Arrival>)> {
  let arrival = (0..EVENTS.len(), 0..RELAYS.len());
  prop::collection::vec(arrival, 0..24).prop_flat_map(|arrivals| {
    let shuffled = Just(arrivals.clone()).prop_shuffle();
    (Just(arrivals), shuffled)
  })
}

proptest! {
  /// Any order of the same arrivals ends in the same current profiles, and
  /// each stored event lists exactly the relays that delivered it.
  #[test]
  fn arrival_order_does_not_change_the_result((arrivals, shuffled) in arrivals_and_shuffle()) {
    let actual = observe(&insert_all(&shuffled));
    prop_assert_eq!(&actual, &observe(&insert_all(&arrivals)));

    let mut delivered: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for &(event, relay) in &arrivals {
      let relays = delivered.entry(EVENTS[event].as_event().id.clone()).or_default();
      relays.extend(RELAYS[relay].map(str::to_owned));
    }
    prop_assert_eq!(actual.seen_on, delivered);
  }
}
