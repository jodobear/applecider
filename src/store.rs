//! In-memory store of verified events, their relay sightings and current
//! profiles.
//!
//! [`EventStore`] does no I/O and has one owner: callers insert through
//! `&mut`. Each insert commits the event, its sighting and any profile change
//! together. Only [`VerifiedEvent`]s enter, so an event that fails verification
//! can neither be stored nor credit a relay.

use crate::event::VerifiedEvent;
use crate::profile::{ProfileSlot, ProfileUpdate};
use crate::relay::RelayIdentity;
use std::collections::hash_map::Entry;
use std::collections::{BTreeSet, HashMap};

/// Verified events by ID, the relays each was seen on, and each author's
/// current profile.
///
/// Every stored event is kept, including displaced profiles, so their
/// sightings stay inspectable. Nothing is evicted yet.
#[derive(Debug, Default)]
pub struct EventStore {
  events: HashMap<String, Stored>,
  profiles: HashMap<String, ProfileSlot>,
  revision: u64,
}

#[derive(Debug)]
struct Stored {
  event: VerifiedEvent,
  seen_on: BTreeSet<RelayIdentity>,
}

/// What one [`EventStore::insert`] changed.
///
/// All fields `false` means nothing changed and the revision stayed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct InsertOutcome {
  /// The event ID was new to the store.
  pub stored: bool,
  /// The relay was newly recorded as a source of this ID.
  pub sighted: bool,
  /// The event became its author's current profile.
  pub profile_changed: bool,
}

impl EventStore {
  /// Creates an empty store at revision 0.
  pub fn new() -> Self {
    Self::default()
  }

  /// Inserts `event`, crediting `relay` when it came from one.
  ///
  /// Pass `None` for a local import; it records no sighting. Pass a relay
  /// only for an event that answered a request to that relay and matched its
  /// filter: the store credits whatever relay it is given. A repeated ID
  /// keeps the stored event and can only add a relay. The revision advances
  /// once when anything changed.
  pub fn insert(&mut self, event: VerifiedEvent, relay: Option<RelayIdentity>) -> InsertOutcome {
    let mut outcome = InsertOutcome::default();
    let stored = match self.events.entry(event.as_event().id.clone()) {
      Entry::Occupied(entry) => entry.into_mut(),
      Entry::Vacant(entry) => {
        outcome.stored = true;
        outcome.profile_changed = offer_profile(&mut self.profiles, &event);
        entry.insert(Stored {
          event,
          seen_on: BTreeSet::new(),
        })
      }
    };
    if let Some(relay) = relay {
      outcome.sighted = stored.seen_on.insert(relay);
    }
    if outcome.stored || outcome.sighted {
      self.revision += 1;
    }
    outcome
  }

  /// Returns the stored event with `id`.
  pub fn get(&self, id: &str) -> Option<&VerifiedEvent> {
    self.events.get(id).map(|stored| &stored.event)
  }

  /// Returns the relays that sent event `id`, or `None` for an unknown ID.
  ///
  /// The set is empty for an event that only arrived by local import.
  pub fn seen_on(&self, id: &str) -> Option<&BTreeSet<RelayIdentity>> {
    self.events.get(id).map(|stored| &stored.seen_on)
  }

  /// Returns the profile slot for lowercase hex `pubkey`, if any profile from
  /// that author was stored.
  pub fn profile(&self, pubkey: &str) -> Option<&ProfileSlot> {
    self.profiles.get(pubkey)
  }

  /// Returns the number of stored events.
  pub fn len(&self) -> usize {
    self.events.len()
  }

  /// Returns `true` when no event is stored.
  pub fn is_empty(&self) -> bool {
    self.events.is_empty()
  }

  /// Returns a counter that advances with every insert that changed the store.
  pub fn revision(&self) -> u64 {
    self.revision
  }
}

/// Offers a newly stored kind-0 event to its author's slot and reports whether
/// it became current.
fn offer_profile(profiles: &mut HashMap<String, ProfileSlot>, event: &VerifiedEvent) -> bool {
  let raw = event.as_event();
  if raw.kind != 0 {
    return false;
  }
  let slot = profiles.entry(raw.pubkey.clone()).or_insert_with(|| {
    ProfileSlot::new(raw.pubkey.clone()).expect("verified pubkeys are lowercase hex")
  });
  matches!(slot.offer(event.clone()), ProfileUpdate::Replaced { .. })
}

#[cfg(test)]
mod tests {
  use super::{EventStore, InsertOutcome};
  use crate::event::{Event, VerifiedEvent};
  use crate::fixtures::{ALICE, HIGH_42, LOW_42, NOTE_60, OLD_41, event, id, verified};
  use crate::relay::RelayIdentity;

  fn relay(name: &str) -> RelayIdentity {
    RelayIdentity::try_new(format!("wss://{name}.example")).unwrap()
  }

  fn outcome(stored: bool, sighted: bool, profile_changed: bool) -> InsertOutcome {
    InsertOutcome {
      stored,
      sighted,
      profile_changed,
    }
  }

  fn current_profile(store: &EventStore) -> String {
    let slot = store.profile(ALICE).unwrap();
    slot.current().unwrap().as_event().id.clone()
  }

  fn seen_on(store: &EventStore, json: &str) -> Vec<String> {
    let relays = store.seen_on(&id(json)).unwrap();
    relays.iter().map(|r| r.as_str().to_owned()).collect()
  }

  /// HIGH_42's ID with altered content.
  fn forged_high() -> Event {
    let mut forged = event(HIGH_42);
    forged.content = r#"{"name":"mallory"}"#.into();
    forged
  }

  #[test]
  fn local_import_needs_no_driver_and_records_no_sightings() {
    let forged = serde_json::to_string(&forged_high()).unwrap();
    let file = [OLD_41, &forged, LOW_42, "not json", NOTE_60, OLD_41].join("\n");
    let mut store = EventStore::new();
    let mut rejected = 0;
    for line in file.lines() {
      match serde_json::from_str::<Event>(line).map(VerifiedEvent::try_from) {
        Ok(Ok(event)) => {
          store.insert(event, None);
        }
        _ => rejected += 1,
      }
    }

    assert_eq!(rejected, 2);
    assert_eq!((store.len(), store.revision()), (3, 3));
    assert!(store.get(&id(HIGH_42)).is_none());
    assert_eq!(current_profile(&store), id(LOW_42));
    for json in [OLD_41, LOW_42, NOTE_60] {
      assert_eq!(seen_on(&store, json), Vec::<String>::new(), "{json}");
    }
  }

  /// Replays the plan's profile trace with the two time-42 events in either
  /// order: `first` arrives at R2 then R1, `second` at R1.
  fn trace(first: &str, second: &str) -> EventStore {
    let mut store = EventStore::new();
    let mut revision = 0;
    let (r1, r2) = (relay("r1"), relay("r2"));
    let winner = id(LOW_42);
    let steps = [
      (OLD_41, None, outcome(true, false, true), id(OLD_41)),
      (first, Some(&r2), outcome(true, true, true), id(first)),
      (first, Some(&r1), outcome(false, true, false), id(first)),
      (first, Some(&r1), outcome(false, false, false), id(first)),
      (
        second,
        Some(&r1),
        outcome(true, true, second == LOW_42),
        winner.clone(),
      ),
      (OLD_41, Some(&r2), outcome(false, true, false), winner),
    ];

    assert!(VerifiedEvent::try_from(forged_high()).is_err());
    for (json, source, expected, current) in steps {
      let actual = store.insert(verified(json), source.cloned());
      assert_eq!(actual, expected, "{json} from {source:?}");
      assert_eq!(current_profile(&store), current, "{json} from {source:?}");
      revision += u64::from(actual != InsertOutcome::default());
      assert_eq!(store.revision(), revision);
    }
    assert_eq!(store.len(), 3);
    store
  }

  #[test]
  fn profile_trace_converges_and_keeps_sightings_per_id() {
    let (r1, r2) = ("wss://r1.example/", "wss://r2.example/");

    let store = trace(HIGH_42, LOW_42);
    assert_eq!(seen_on(&store, HIGH_42), [r1, r2]);
    assert_eq!(seen_on(&store, LOW_42), [r1]);
    assert_eq!(seen_on(&store, OLD_41), [r2]);

    let store = trace(LOW_42, HIGH_42);
    assert_eq!(seen_on(&store, LOW_42), [r1, r2]);
    assert_eq!(seen_on(&store, HIGH_42), [r1]);
    assert_eq!(seen_on(&store, OLD_41), [r2]);
  }

  #[test]
  fn relay_copy_of_a_local_import_adds_only_the_sighting() {
    let mut store = EventStore::new();
    store.insert(verified(OLD_41), None);
    let r1 = relay("r1");

    assert_eq!(
      store.insert(verified(OLD_41), Some(r1.clone())),
      outcome(false, true, false)
    );
    assert_eq!(
      store.insert(verified(OLD_41), None),
      InsertOutcome::default()
    );
    assert_eq!((store.len(), store.revision()), (1, 2));
    assert_eq!(seen_on(&store, OLD_41), [r1.as_str()]);
  }
}
