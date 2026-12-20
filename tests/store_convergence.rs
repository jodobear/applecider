//! Property tests: below its capacity, the store reaches the same state
//! whatever order events and their sightings arrive in. Past it, eviction
//! depends on arrival order by design (decision 28).

use applecider::VerifiedEvent;
use applecider::relay::RelayIdentity;
use applecider::store::EventStore;
use applecider::streams::Capacity;
use futures_util::{FutureExt, StreamExt};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

// The unit-test fixtures, read through the public API. This file uses a subset.
#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::event::{Event, VerifiedEvent};
}

// Independent bounded-store policy model. Rows keep admission order, cutoffs
// keep recording order. No production ordering or admission helper is used.
// Fixed capacities, ten signed fixtures and finite traces are the scope, not
// arbitrary event contents, concurrency, watch cleanup or restart equivalence.
static STATE_EVENTS: LazyLock<Vec<VerifiedEvent>> = LazyLock::new(|| {
  let mut events = EVENTS.clone();
  events.extend([fixtures::CAROL_2100, fixtures::CAROL_NOTE_2100].map(verified));
  assert_eq!(
    events
      .iter()
      .map(|e| &e.as_event().id)
      .collect::<BTreeSet<_>>()
      .len(),
    events.len()
  );
  events
});

fn raw(index: usize) -> &'static event::Event {
  STATE_EVENTS[index].as_event()
}

fn author(index: usize) -> usize {
  match raw(index).pubkey.as_str() {
    fixtures::ALICE => 0,
    key if key == raw(6).pubkey => 1,
    _ => 2,
  }
}

fn better(candidate: usize, incumbent: usize) -> bool {
  let (a, b) = (raw(candidate), raw(incumbent));
  a.created_at > b.created_at || (a.created_at == b.created_at && a.id < b.id)
}

#[derive(Clone, Debug)]
enum Step {
  Arrive(usize, usize),
  Watch(usize),
  Drop(usize),
  Clock(u64),
}

#[derive(Default)]
struct Model {
  rows: Vec<(usize, BTreeSet<usize>)>,
  current: [Option<usize>; 3],
  cutoffs: Vec<usize>,
  watches: [usize; 3],
  revision: u64,
}

impl Model {
  fn arrive(
    &mut self,
    index: usize,
    relay: usize,
    now: u64,
    capacity: usize,
  ) -> ([bool; 5], Vec<String>) {
    let mut outcome = [false; 5]; // stored, sighted, profile_changed, dropped, future_dated
    if let Some((_, seen)) = self.rows.iter_mut().find(|(id, _)| *id == index) {
      outcome[1] = relay != 0 && seen.insert(relay);
    } else if raw(index).kind == 0 && u128::from(raw(index).created_at) > u128::from(now) + 900 {
      outcome[4] = true;
    } else {
      let owner = author(index);
      let previous = self.current;
      // Choose a prospective winner independently of storage. Equal cutoff
      // ranks reopen an empty slot, but equal offers keep an existing winner.
      let eligible = raw(index).kind == 0
        && match previous[owner] {
          Some(old) => better(index, old),
          None => self
            .cutoffs
            .iter()
            .find(|old| author(**old) == owner)
            .is_none_or(|old| !better(*old, index)),
        };
      let mut winners = previous;
      if eligible {
        winners[owner] = Some(index);
        self.cutoffs.retain(|old| author(*old) != owner);
      }
      // Select the retained set by admission age and prospective protection.
      let victim = self
        .rows
        .iter()
        .position(|(id, _)| self.watches[author(*id)] == 0 || winners[author(*id)] != Some(*id));
      let dropped = self.rows.len() == capacity && victim.is_none();
      let removed = if self.rows.len() == capacity && !dropped {
        Some(self.rows.remove(victim.unwrap()).0)
      } else {
        None
      };
      let mut lost = Vec::new();
      if dropped {
        if eligible {
          lost.push(index);
        }
        outcome[3] = true;
      } else {
        self.rows.push((
          index,
          if relay == 0 {
            BTreeSet::new()
          } else {
            BTreeSet::from([relay])
          },
        ));
        for winner in winners.iter().flatten() {
          if !self.rows.iter().any(|(id, _)| id == winner) {
            lost.push(*winner);
          }
        }
        self.current =
          winners.map(|winner| winner.filter(|id| self.rows.iter().any(|(row, _)| row == id)));
        outcome[..3].copy_from_slice(&[true, relay != 0, eligible]);
      }
      for id in lost {
        self.cutoffs.retain(|old| author(*old) != author(id));
        self.cutoffs.push(id);
      }
      let excess = self.cutoffs.len().saturating_sub(capacity);
      self.cutoffs.drain(..excess);
      if outcome[0] {
        self.revision += 1;
      }
      return (
        outcome,
        removed.into_iter().map(|id| raw(id).id.clone()).collect(),
      );
    }
    self.revision += u64::from(outcome[1]);
    (outcome, Vec::new())
  }

  fn check(&self, store: &EventStore, capacity: usize) {
    assert_eq!(
      (store.len(), store.revision()),
      (self.rows.len(), self.revision)
    );
    assert!(store.len() <= capacity);
    // Compare every retained version against a full sort after each step,
    // including dropped inserts, new sightings and evictions.
    let mut rows: Vec<_> = self.rows.iter().map(|(i, _)| raw(*i)).collect();
    rows.sort_by_key(|row| (std::cmp::Reverse(row.created_at), &row.id));
    let page = store.timeline(&Default::default(), Capacity::new(capacity).unwrap());
    assert_eq!(page.revision, self.revision);
    assert!(
      page
        .events
        .iter()
        .map(|e| &e.as_event().id)
        .eq(rows.iter().map(|e| &e.id))
    );
    for author in [
      fixtures::ALICE,
      raw(6).pubkey.as_str(),
      raw(8).pubkey.as_str(),
    ] {
      let filter = applecider::Filter {
        authors: Some(vec![author.to_owned()]),
        ..Default::default()
      };
      let page = store.timeline(&filter, Capacity::new(capacity).unwrap());
      let expected = rows
        .iter()
        .filter(|row| row.pubkey == author)
        .map(|row| &row.id);
      assert!(page.events.iter().map(|e| &e.as_event().id).eq(expected));
    }
    for index in 0..STATE_EVENTS.len() {
      let row = self.rows.iter().find(|(id, _)| *id == index);
      assert_eq!(
        store.get(&raw(index).id).map(|e| &e.as_event().id),
        row.map(|_| &raw(index).id)
      );
      let expected = row.map(|(_, seen)| {
        seen
          .iter()
          .map(|r| RelayIdentity::try_new(RELAYS[*r].unwrap()).unwrap())
          .collect()
      });
      assert_eq!(store.seen_on(&raw(index).id), expected.as_ref());
      let slot = store.profile(&raw(index).pubkey);
      assert_eq!(
        slot.and_then(|s| s.current()).map(|e| &e.as_event().id),
        self.current[author(index)].map(|id| &raw(id).id)
      );
      if self.current[author(index)] == Some(3) {
        assert!(slot.unwrap().content().unwrap().is_err());
      }
      let mut history: Vec<_> = self
        .rows
        .iter()
        .map(|(id, _)| *id)
        .filter(|id| raw(*id).kind == 0 && author(*id) == author(index))
        .collect();
      history.sort_by(|a, b| {
        raw(*b)
          .created_at
          .cmp(&raw(*a).created_at)
          .then_with(|| raw(*a).id.cmp(&raw(*b).id))
      });
      assert_eq!(
        store
          .profiles_of(&raw(index).pubkey)
          .map(|e| &e.as_event().id)
          .collect::<Vec<_>>(),
        history.iter().map(|id| &raw(*id).id).collect::<Vec<_>>()
      );
    }
  }
}

fn replay(capacity: usize, steps: &[Step]) -> Model {
  let mut store = EventStore::new().with_event_capacity(Capacity::new(capacity).unwrap());
  let (_, mut changes) = store.changes();
  let mut views: [Vec<_>; 3] = std::array::from_fn(|_| Vec::new());
  let mut model = Model::default();
  let mut now = NOW;
  for (position, step) in steps.iter().enumerate() {
    match *step {
      Step::Arrive(index, relay) => {
        let revision = model.revision;
        let (expected, evicted) = model.arrive(index, relay, now, capacity);
        let source = RELAYS[relay].map(|url| RelayIdentity::try_new(url).unwrap());
        let actual = store.insert(STATE_EVENTS[index].clone(), source.clone(), now);
        assert_eq!(
          [
            actual.stored,
            actual.sighted,
            actual.profile_changed,
            actual.dropped,
            actual.future_dated
          ],
          expected,
          "step {position}: {steps:?}"
        );
        let change = changes.next().now_or_never();
        if model.revision != revision {
          let change = change.unwrap().unwrap().unwrap();
          assert_eq!(change.revision, model.revision);
          assert_eq!(change.id, raw(index).id);
          assert_eq!(change.relay, if expected[1] { source } else { None });
          assert_eq!(change.outcome, actual);
          assert_eq!(change.evicted, evicted);
        } else {
          assert!(change.is_none());
        }
      }
      Step::Watch(owner) if model.watches[owner] < 2 => {
        let index = [0, 6, 7][owner];
        let mut view = store.watch_profile(&raw(index).pubkey).unwrap();
        let initial = view.next().now_or_never().unwrap().unwrap();
        assert_eq!(
          initial.current.as_ref().map(|e| &e.as_event().id),
          model.current[owner].map(|id| &raw(id).id)
        );
        views[owner].push(view);
        model.watches[owner] += 1;
      }
      Step::Drop(owner) => {
        views[owner].pop();
        model.watches[owner] = views[owner].len();
      }
      Step::Clock(time) => now = time,
      Step::Watch(_) => {}
    }
    model.check(&store, capacity);
    assert!(changes.next().now_or_never().is_none());
  }
  model
}

fn witness(which: usize) -> Vec<Step> {
  use Step::*;
  match which {
    0 => vec![
      Arrive(2, 1),
      Arrive(6, 1),
      Watch(1),
      Arrive(7, 2),
      Drop(1),
      Arrive(0, 0),
    ],
    1 => vec![Arrive(2, 0), Arrive(5, 0), Arrive(0, 0), Arrive(2, 0)],
    2 => vec![
      Clock(raw(8).created_at - 901),
      Arrive(8, 1),
      Clock(raw(8).created_at - 900),
      Arrive(8, 0),
      Clock(0),
      Arrive(8, 1),
      Arrive(8, 1),
    ],
    _ => vec![
      Arrive(0, 1),
      Watch(0),
      Watch(0),
      Drop(0),
      Arrive(3, 2),
      Drop(0),
      Watch(0),
    ],
  }
}

#[test]
fn bounded_model_witnesses_have_explicit_results() {
  assert_eq!(replay(1, &witness(0)).current[0], Some(0));
  let mut no_carol = witness(0);
  no_carol.remove(3);
  assert_eq!(replay(1, &no_carol).current[0], None);
  assert_eq!(replay(1, &witness(1)).current[0], Some(2));
  let rollback = replay(1, &witness(2));
  assert_eq!(rollback.revision, 2);
  assert_eq!(rollback.rows, [(8, BTreeSet::from([1]))]);
  assert_eq!(replay(1, &witness(3)).current[0], Some(3));
}

proptest! {
  #[test]
  fn bounded_store_matches_policy_after_every_step(
    capacity in 1usize..=3,
    family in 0usize..4,
    suffix in prop::collection::vec(prop_oneof![
      6 => (0..STATE_EVENTS.len(), 0..RELAYS.len()).prop_map(|(e, r)| Step::Arrive(e, r)),
      2 => (0usize..3).prop_map(Step::Watch),
      2 => (0usize..3).prop_map(Step::Drop),
      2 => prop::sample::select(vec![0, NOW, raw(8).created_at - 901, raw(8).created_at - 900, u64::MAX]).prop_map(Step::Clock),
    ], 0..64),
  ) {
    let mut steps = witness(family);
    steps.extend(suffix);
    replay(capacity, &steps);
  }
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

#[test]
fn discovery_uses_only_the_authors_retained_profile_sightings() {
  fn candidates(store: &EventStore) -> BTreeSet<&RelayIdentity> {
    store
      .profiles_of(fixtures::ALICE)
      .flat_map(|profile| store.seen_on(&profile.as_event().id))
      .flatten()
      .collect()
  }
  let relay = |url| RelayIdentity::try_new(url).unwrap();
  let r1 = "wss://one.example/";
  let r2 = "wss://two.example/";
  let r3 = "wss://three.example/";
  let other = "wss://other.example/";
  let arrivals = [
    (OLD_41, r1),
    (OLD_41, r2),
    (OLD_41, r2),
    (LOW_42, r3),
    (BOB_50, other),
    (NOTE_60, other),
  ];
  for reverse in [false, true] {
    let mut store = EventStore::new();
    let mut rows = arrivals;
    if reverse {
      rows.reverse();
    }
    for (json, source) in rows {
      store.insert(
        verified(json),
        Some(RelayIdentity::try_new(source).unwrap()),
        NOW,
      );
    }
    let before = observe(&store);
    assert_eq!(
      candidates(&store),
      BTreeSet::from([&relay(r1), &relay(r2), &relay(r3)])
    );
    assert_eq!(observe(&store), before);
    let winner = store.profile(fixtures::ALICE).unwrap().current().unwrap();
    assert_eq!(winner.as_event().id, fixtures::id(LOW_42));
    assert_eq!(
      store.seen_on(&winner.as_event().id).unwrap(),
      &BTreeSet::from([RelayIdentity::try_new(r3).unwrap()])
    );
  }
  let mut store = EventStore::new().with_event_capacity(Capacity::new(2).unwrap());
  store.insert(
    verified(OLD_41),
    Some(RelayIdentity::try_new(r1).unwrap()),
    NOW,
  );
  store.insert(verified(LOW_42), None, NOW);
  assert_eq!(candidates(&store), BTreeSet::from([&relay(r1)]));
  store.insert(
    verified(NOTE_60),
    Some(RelayIdentity::try_new(other).unwrap()),
    NOW,
  );
  assert!(store.get(&fixtures::id(OLD_41)).is_none());
  assert!(store.get(&fixtures::id(LOW_42)).is_some());
  assert!(candidates(&store).is_empty());
}
