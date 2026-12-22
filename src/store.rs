//! In-memory store of verified events, their relay sightings and current
//! profiles.
//!
//! [`EventStore`] has one owner: callers insert through `&mut`. Inserts and
//! reads are in-memory. Each insert commits the event, its sighting and any
//! profile change together. Only [`VerifiedEvent`]s enter, so an event that
//! fails verification can neither be stored nor credit a relay.
//!
//! Local observation starts no relay work. [`EventStore::watch_profile`]
//! coalesces to an author's current profile. [`EventStore::changes`] delivers
//! every published change in revision order and reports lag. Profile watches
//! start with a current value; the change feed starts with a revision. Register
//! that feed and traverse [`EventStore::entries`] under one uninterrupted store
//! borrow to capture a matching retained-state snapshot without a gap.
//! Inserts publish without blocking or calling back into caller code.

#[cfg(unix)]
#[path = "store/checkpoint.rs"]
pub(crate) mod checkpoint;
#[cfg(unix)]
pub use checkpoint::CheckpointError;

#[path = "store/timeline.rs"]
mod timeline;
pub use timeline::Timeline;

use crate::event::{Event, VerifiedEvent, replacement_rank};
use crate::profile::{ProfileSlot, ProfileUpdate, PubkeyError, check_pubkey};
use crate::relay::RelayIdentity;
use crate::streams::{BoxStream, Capacity, CapacityError, Latest, Multicast, StreamError};
use std::cmp::Reverse;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;

/// Changes retained for a slow [`EventStore::changes`] view by default.
const CHANGE_CAPACITY: usize = 256;

/// Events an [`EventStore`] holds by default.
const EVENT_CAPACITY: usize = 65_536;

/// Minimum valid watch registrations between registry sweeps.
const WATCH_SWEEP_MIN: usize = 64;

/// Seconds a profile may be dated after the caller's `now` (decision 29).
const FUTURE_SLACK: u64 = 15 * 60;

/// Verified events by ID, the relays each was seen on, and each author's
/// current profile.
///
/// The store holds at most its event capacity. Past it, a new event evicts
/// the earliest-stored events, with their sightings, until it fits. The current
/// profile of an author with an open [`watch_profile`](Self::watch_profile)
/// view is never evicted. Evicting any other current profile clears that
/// author's slot but remembers its replacement rank. While that rank remains,
/// an equal or better rank can reopen the slot; an older rank cannot. The store
/// remembers as many authors as its event capacity, forgetting the oldest
/// recorded first. After forgetting, an older profile can become current.
/// When every stored event is a watched current profile, the new event is
/// dropped. A dropped profile can update this bounded rank memory, displacing
/// another author's cutoff. Retained events, sightings, current profiles and
/// revision stay unchanged; no change or profile notification is published.
pub struct EventStore {
  events: HashMap<String, Stored>,
  by_time: timeline::Index,
  /// Stored IDs by the revision that stored them, oldest first, for eviction.
  order: BTreeMap<u64, String>,
  capacity: usize,
  profiles: HashMap<String, ProfileSlot>,
  profile_ids: ProfileIds,
  evicted_profiles: EvictedProfiles,
  revision: u64,
  changes: Multicast<StoreChange>,
  profile_watches: HashMap<String, Latest<ProfileView>>,
  watch_sweep_remaining: usize,
}

#[derive(Debug)]
struct Stored {
  event: VerifiedEvent,
  seen_on: BTreeSet<RelayIdentity>,
  /// The revision that stored this event: its key in `order`.
  revision: u64,
}

/// IDs of stored profile events per author, best first in replacement order.
#[derive(Debug, Default)]
struct ProfileIds(HashMap<String, BTreeSet<(Reverse<u64>, String)>>);

impl ProfileIds {
  fn add(&mut self, event: &Event) {
    if event.kind == 0 {
      let ids = self.0.entry(event.pubkey.clone()).or_default();
      ids.insert(owned_rank(event));
    }
  }

  fn remove(&mut self, event: &Event) {
    if event.kind != 0 {
      return;
    }
    let Some(ids) = self.0.get_mut(&event.pubkey) else {
      return;
    };
    ids.remove(&owned_rank(event));
    if ids.is_empty() {
      self.0.remove(&event.pubkey);
    }
  }
}

fn owned_rank(event: &Event) -> (Reverse<u64>, String) {
  let (created_at, id) = replacement_rank(event);
  (created_at, id.to_owned())
}

/// Replacement ranks of profiles that left the store as current, for authors
/// with no slot.
#[derive(Debug, Default)]
struct EvictedProfiles {
  /// When each profile was recorded, its created_at and its ID.
  by_author: HashMap<String, (u64, Reverse<u64>, String)>,
  /// Authors by when their profile was recorded, oldest first.
  order: BTreeMap<u64, String>,
  recorded: u64,
}

impl EvictedProfiles {
  /// Remembers `event`, the current profile that just left its author's slot,
  /// forgetting the oldest authors past `capacity`.
  fn record(&mut self, event: &Event, capacity: usize) {
    self.recorded += 1;
    let (created_at, id) = replacement_rank(event);
    let rank = (self.recorded, created_at, id.to_owned());
    self.by_author.insert(event.pubkey.clone(), rank);
    self.order.insert(self.recorded, event.pubkey.clone());
    self.trim(capacity);
  }

  /// Forgets the oldest authors past `capacity`.
  fn trim(&mut self, capacity: usize) {
    while self.order.len() > capacity {
      let Some((_, pubkey)) = self.order.pop_first() else {
        break;
      };
      self.by_author.remove(&pubkey);
    }
  }

  /// Returns whether profile `event` is the one its author last lost or
  /// outranks it, forgetting that one when it is.
  fn admit(&mut self, event: &Event) -> bool {
    let Some((recorded, created_at, id)) = self.by_author.get(&event.pubkey) else {
      return true;
    };
    if replacement_rank(event) > (*created_at, id.as_str()) {
      return false;
    }
    self.order.remove(recorded);
    self.by_author.remove(&event.pubkey);
    true
  }
}

/// What one [`EventStore::insert`] changed.
///
/// Retained events, sightings, current profiles and revision stay unchanged
/// when `stored`, `sighted` and `profile_changed` are all `false`. A dropped
/// profile can still change bounded rank memory; see [`EventStore`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct InsertOutcome {
  /// The event ID was new to the store.
  pub stored: bool,
  /// The relay was newly recorded as a source of this ID.
  pub sighted: bool,
  /// The event became its author's current profile.
  pub profile_changed: bool,
  /// The store was full of watched current profiles, so the new event was not
  /// kept. Bounded rank memory may change, but no revision is published.
  pub dropped: bool,
  /// The new ID is a profile dated more than 15 minutes after `now`, so it was
  /// refused and nothing changed. Already stored IDs are exempt.
  pub future_dated: bool,
}

/// One insert that changed the store, as delivered by [`EventStore::changes`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StoreChange {
  /// The store revision this insert produced.
  pub revision: u64,
  /// The inserted event's ID.
  pub id: String,
  /// The relay newly credited for this ID, if any.
  pub relay: Option<RelayIdentity>,
  /// What the insert changed.
  pub outcome: InsertOutcome,
  /// IDs evicted to make room, earliest-stored first.
  pub evicted: Vec<String>,
}

/// An author's current profile at a store revision, as delivered by
/// [`EventStore::watch_profile`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ProfileView {
  /// The store revision that produced this value: the profile change, or the
  /// first registration for this author. It can be older than the store's
  /// revision when the view opened; revisions since left the profile unchanged.
  pub revision: u64,
  /// The current profile event, or `None` before any is stored.
  pub current: Option<VerifiedEvent>,
}

impl EventStore {
  /// Creates an empty store at revision 0 that holds 65,536 events and
  /// retains 256 changes for a slow [`changes`](Self::changes) view.
  pub fn new() -> Self {
    Self {
      events: HashMap::new(),
      by_time: timeline::Index::default(),
      order: BTreeMap::new(),
      capacity: EVENT_CAPACITY,
      profiles: HashMap::new(),
      profile_ids: ProfileIds::default(),
      evicted_profiles: EvictedProfiles::default(),
      revision: 0,
      changes: Multicast::new(CHANGE_CAPACITY),
      profile_watches: HashMap::new(),
      watch_sweep_remaining: WATCH_SWEEP_MIN,
    }
  }

  /// Sets how many events the store holds before it evicts.
  ///
  /// A lower capacity on a filled store applies as later inserts evict; until
  /// then the store does not grow.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_event_capacity(mut self, capacity: Capacity) -> Self {
    self.capacity = capacity.get();
    self.evicted_profiles.trim(self.capacity);
    self
  }

  /// Sets how many changes are retained for a slow
  /// [`changes`](Self::changes) view. Set it before opening views; views
  /// opened earlier end.
  ///
  /// Tokio's broadcast channel rounds `capacity` up to a power of two, so a
  /// reader can fall that far behind before it lags.
  ///
  /// Invalid capacity leaves the store and existing views unchanged.
  /// Returns [`CapacityError`] unless `capacity` is in
  /// 1..=[`Capacity::MAX_CHANNEL`]. Event retention is independent.
  pub fn set_change_capacity(&mut self, capacity: usize) -> Result<(), CapacityError> {
    self.changes = Multicast::try_new(capacity)?;
    Ok(())
  }

  /// Inserts `event`, crediting `relay` when it came from one.
  ///
  /// Pass `None` for a local import; it records no sighting. Pass a relay
  /// only for an event that answered a request to that relay and matched its
  /// filter: the store credits whatever relay it is given. A repeated ID
  /// keeps the stored event and can only add a relay. A new event past the
  /// capacity evicts as described on [`EventStore`]. The revision advances
  /// once when a retained event, sighting or current profile changes. A dropped
  /// profile may change rank memory without advancing the revision.
  ///
  /// `now` is the caller's current Unix time in seconds. A profile dated more
  /// than 15 minutes after it is refused, sighting included, so a far-future
  /// profile cannot stay current over later real updates (decision 29). A
  /// verified ID already stored can still record an exact-ID sighting after
  /// clock rollback. Sightings never transfer between an author's events.
  pub fn insert(
    &mut self,
    event: VerifiedEvent,
    relay: Option<RelayIdentity>,
    now: u64,
  ) -> InsertOutcome {
    let raw = event.as_event();
    let future = raw.kind == 0 && raw.created_at > now.saturating_add(FUTURE_SLACK);
    if future && !self.events.contains_key(&raw.id) {
      return InsertOutcome {
        future_dated: true,
        ..InsertOutcome::default()
      };
    }
    let id = raw.id.clone();
    let revision = self.revision + 1;
    let mut outcome = InsertOutcome::default();
    let stored = match self.events.entry(id.clone()) {
      Entry::Occupied(entry) => entry.into_mut(),
      Entry::Vacant(entry) => {
        outcome.stored = true;
        outcome.profile_changed =
          offer_profile(&mut self.profiles, &mut self.evicted_profiles, &event);
        self.profile_ids.add(event.as_event());
        self.order.insert(revision, id.clone());
        entry.insert(Stored {
          event,
          seen_on: BTreeSet::new(),
          revision,
        })
      }
    };
    let relay = relay.filter(|relay| stored.seen_on.insert(relay.clone()));
    outcome.sighted = relay.is_some();
    if !outcome.sighted && !outcome.stored {
      return outcome;
    }
    let evicted = if outcome.stored {
      match self.make_room(&id) {
        Some(evicted) => {
          self.by_time.add(&self.events[&id].event);
          evicted
        }
        None => {
          self.drop_new(&id, outcome.profile_changed);
          return InsertOutcome {
            dropped: true,
            ..InsertOutcome::default()
          };
        }
      }
    } else {
      Vec::new()
    };

    self.revision = revision;
    if outcome.profile_changed {
      let pubkey = &self.events[&id].event.as_event().pubkey;
      if let Some(watch) = self.profile_watches.get(pubkey) {
        if watch.subscriber_count() == 0 {
          self.profile_watches.remove(pubkey);
        } else {
          watch.set(profile_view(&self.profiles, self.revision, pubkey));
        }
      }
    }
    self.changes.send(StoreChange {
      revision,
      id,
      relay,
      outcome,
      evicted,
    });
    outcome
  }

  /// Evicts the earliest-stored unprotected events other than the new `new_id`
  /// until the store fits, returning their IDs in that order. Returns `None`, having
  /// evicted nothing, when the store was full and nothing else can go.
  fn make_room(&mut self, new_id: &str) -> Option<Vec<String>> {
    let excess = self.events.len().saturating_sub(self.capacity);
    let evicted: Vec<String> = self
      .order
      .values()
      .filter(|id| *id != new_id && !self.is_protected(id))
      .take(excess)
      .cloned()
      .collect();
    if excess > 0 && evicted.is_empty() {
      return None;
    }
    for id in &evicted {
      let stored = self.events.remove(id).expect("queued IDs are stored");
      self.by_time.remove(&stored.event);
      self.order.remove(&stored.revision);
      self.profile_ids.remove(stored.event.as_event());
      let pubkey = &stored.event.as_event().pubkey;
      if self.is_current(pubkey, id) {
        // Unprotected, so no view is open on this author's watch.
        self.profiles.remove(pubkey);
        self.profile_watches.remove(pubkey);
        self
          .evicted_profiles
          .record(stored.event.as_event(), self.capacity);
      }
    }
    Some(evicted)
  }

  /// Takes back the new event `id` that did not fit.
  fn drop_new(&mut self, id: &str, profile_changed: bool) {
    let stored = self.events.remove(id).expect("new event is stored");
    self.order.remove(&stored.revision);
    self.profile_ids.remove(stored.event.as_event());
    if profile_changed {
      // It became current in a new slot: a profile it displaced would have
      // been evictable, so the insert would not drop.
      self.profiles.remove(&stored.event.as_event().pubkey);
      self
        .evicted_profiles
        .record(stored.event.as_event(), self.capacity);
    }
  }

  /// Returns `true` when `id` is the current profile of an author with an open
  /// watch view.
  fn is_protected(&self, id: &str) -> bool {
    let pubkey = &self.events[id].event.as_event().pubkey;
    let watched = self.profile_watches.get(pubkey);
    watched.is_some_and(|watch| watch.subscriber_count() > 0) && self.is_current(pubkey, id)
  }

  fn is_current(&self, pubkey: &str, id: &str) -> bool {
    let current = self.profiles.get(pubkey).and_then(ProfileSlot::current);
    current.is_some_and(|event| event.as_event().id == id)
  }

  /// Watches the current profile of lowercase hex `pubkey`.
  ///
  /// The view first yields the current profile, then a new value whenever a
  /// different event becomes current. A slow reader skips to the latest value.
  /// Each call opens an independent view; dropping one leaves the others
  /// running. Inactive senders are reclaimed on valid registrations, or at
  /// their author's next profile change/eviction. Dropping alone runs no
  /// cleanup callback. A sweep keeps only live authors and compacts the map.
  /// After a sweep with `L` live authors, the next sweep follows at most
  /// `max(L, 64)` valid registrations; at most `L + max(L, 64)` entries can
  /// remain between sweeps. Registry removals shorten that countdown. Invalid
  /// keys do not advance it. Active authors have no fixed limit.
  ///
  /// Returns [`PubkeyError`] for a key no verified event could carry, such as
  /// uppercase hex or `npub`.
  pub fn watch_profile(&mut self, pubkey: &str) -> Result<BoxStream<ProfileView>, PubkeyError> {
    check_pubkey(pubkey)?;
    self.watch_sweep_remaining = self
      .watch_sweep_remaining
      .min(self.profile_watches.len().max(WATCH_SWEEP_MIN));
    if self.watch_sweep_remaining == 0 {
      self
        .profile_watches
        .retain(|_, watch| watch.subscriber_count() > 0);
      // retain scans bucket capacity; release old allocations after collapse.
      self.profile_watches.shrink_to_fit();
      self.watch_sweep_remaining = self.profile_watches.len().max(WATCH_SWEEP_MIN);
    }
    self.watch_sweep_remaining -= 1;
    let (profiles, revision) = (&self.profiles, self.revision);
    let watch = self
      .profile_watches
      .entry(pubkey.to_owned())
      .or_insert_with(|| Latest::new(profile_view(profiles, revision, pubkey)));
    Ok(watch.subscribe())
  }

  /// Returns the current revision and a view of every later change in order.
  ///
  /// Nothing is lost between the two. A reader that falls more than the
  /// change capacity behind gets [`StreamError::Lagged`]. Recover by calling
  /// this method again, then traversing [`entries`](Self::entries) and querying
  /// [`profile`](Self::profile) under one uninterrupted store borrow. With an
  /// external mutex, keep the same guard throughout registration and traversal;
  /// copy the snapshot if needed, then release the guard before awaiting.
  /// Repeat recovery on renewed lag. This rebuilds retained state. Restart
  /// also needs private rank memory and insertion age.
  pub fn changes(&self) -> (u64, BoxStream<Result<StoreChange, StreamError>>) {
    (self.revision, self.changes.subscribe())
  }

  /// Returns the stored event with `id`.
  pub fn get(&self, id: &str) -> Option<&VerifiedEvent> {
    self.events.get(id).map(|stored| &stored.event)
  }

  /// Borrows all retained events and their exact-ID sighting sets, in no
  /// specified order. No event or sighting is cloned.
  ///
  /// Discover authors through these rows, then query [`profile`](Self::profile)
  /// for their actual current slots. Retained history may have no current slot;
  /// choosing its best row would incorrectly promote an evicted winner's older
  /// history. This traversal excludes hidden rank memory and active watches.
  ///
  /// ```
  /// use applecider::store::EventStore;
  /// let store = EventStore::new();
  /// let (revision, changes) = store.changes();
  /// let rows: Vec<_> = store.entries().map(|(event, sightings)| {
  ///   let current = store.profile(&event.as_event().pubkey)
  ///     .and_then(|slot| slot.current());
  ///   (event, sightings, current)
  /// }).collect();
  /// assert_eq!(revision, store.revision());
  /// assert!(rows.is_empty());
  /// ```
  pub fn entries(&self) -> impl Iterator<Item = (&VerifiedEvent, &BTreeSet<RelayIdentity>)> + '_ {
    self
      .events
      .values()
      .map(|stored| (&stored.event, &stored.seen_on))
  }

  /// Selects the newest retained version of an addressable coordinate by
  /// timestamp with the lower ID winning ties. Returns only that ID's sightings.
  ///
  /// Non-addressable kinds and absent matches return `None`. Missing d means
  /// empty. Malformed or repeated d tags stay in raw history but cannot win.
  /// Eviction can expose an older retained version. No network or completeness
  /// guarantee. Use [`Self::profile`] for kind 0.
  pub fn addressable(
    &self,
    address: &nostr::nips::nip01::Coordinate,
  ) -> Option<(&VerifiedEvent, &BTreeSet<RelayIdentity>)> {
    if !address.kind.is_addressable() {
      return None;
    }
    let author = address.public_key.to_hex();
    self
      .entries()
      .filter(|(row, _)| {
        let event = row.as_event();
        event.kind == u64::from(address.kind.as_u16())
          && event.pubkey == author
          && crate::event::address_identifier(event).is_ok_and(|d| d == address.identifier)
      })
      .min_by_key(|(row, _)| replacement_rank(row.as_event()))
  }

  /// Returns the relays that sent event `id`, or `None` for an unknown ID.
  ///
  /// The set is empty for an event that only arrived by local import.
  pub fn seen_on(&self, id: &str) -> Option<&BTreeSet<RelayIdentity>> {
    self.events.get(id).map(|stored| &stored.seen_on)
  }

  /// Returns the profile slot for lowercase hex `pubkey` while that author's
  /// current profile is stored.
  ///
  /// Eviction clears the slot, even while older profiles remain stored. A
  /// newly stored event ID can reopen it at an equal or better remembered
  /// rank, or any rank after the bounded cutoff is forgotten. Repeating a
  /// retained ID never promotes stored history.
  pub fn profile(&self, pubkey: &str) -> Option<&ProfileSlot> {
    self.profiles.get(pubkey)
  }

  /// Returns the stored profile events of lowercase hex `pubkey`, best first
  /// in NIP-01 replacement order. Any other spelling of the key yields none.
  ///
  /// When the current profile's content is unreadable, a caller can show an
  /// older readable one from this list, marked stale. The store never
  /// substitutes one (decision 27). Compare with [`profile`](Self::profile)
  /// to find the current one: after it is evicted, the list can start with a
  /// profile the store will not make current.
  pub fn profiles_of<'a>(
    &'a self,
    pubkey: &str,
  ) -> impl Iterator<Item = &'a VerifiedEvent> + use<'a> {
    let ids = self.profile_ids.0.get(pubkey).into_iter().flatten();
    ids.map(|(_, id)| {
      &self
        .events
        .get(id)
        .expect("indexed profiles are stored")
        .event
    })
  }

  /// Returns the number of stored events.
  pub fn len(&self) -> usize {
    self.events.len()
  }

  /// Returns `true` when no event is stored.
  pub fn is_empty(&self) -> bool {
    self.events.is_empty()
  }

  /// Returns a counter that advances with each insert changing retained
  /// events, sightings or current profiles. Hidden rank-memory changes from
  /// dropped profiles do not advance it.
  pub fn revision(&self) -> u64 {
    self.revision
  }
}

impl Default for EventStore {
  fn default() -> Self {
    Self::new()
  }
}

impl fmt::Debug for EventStore {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("EventStore")
      .field("events", &self.events.len())
      .field("profiles", &self.profiles.len())
      .field("revision", &self.revision)
      .finish_non_exhaustive()
  }
}

/// Projects the query [`EventStore::profile`] answers into a watch value.
fn profile_view(
  profiles: &HashMap<String, ProfileSlot>,
  revision: u64,
  pubkey: &str,
) -> ProfileView {
  ProfileView {
    revision,
    current: profiles.get(pubkey).and_then(ProfileSlot::current).cloned(),
  }
}

/// Provisionally offers a new kind-0 ID to its author's slot, before retention
/// is decided, and reports whether it became current. A new slot opens at an
/// equal or better remembered rank, or any rank when no cutoff remains.
fn offer_profile(
  profiles: &mut HashMap<String, ProfileSlot>,
  evicted: &mut EvictedProfiles,
  event: &VerifiedEvent,
) -> bool {
  let raw = event.as_event();
  if raw.kind != 0 {
    return false;
  }
  let slot = match profiles.entry(raw.pubkey.clone()) {
    Entry::Occupied(entry) => entry.into_mut(),
    Entry::Vacant(entry) if evicted.admit(raw) => entry
      .insert(ProfileSlot::new(raw.pubkey.clone()).expect("verified pubkeys are lowercase hex")),
    Entry::Vacant(_) => return false,
  };
  matches!(slot.offer(event.clone()), ProfileUpdate::Replaced { .. })
}

#[cfg(test)]
mod tests {
  use super::{EventStore, InsertOutcome, ProfileView, StoreChange};
  use crate::event::{Event, VerifiedEvent};
  use crate::fixtures::{
    ALICE, BOB_50, BROKEN_43, CAROL_50, CAROL_2100, CAROL_NOTE_2100, HIGH_42, LOW_42, NOTE_60, NOW,
    OLD_41, STRAY_D_44, event, id, verified,
  };
  use crate::profile::ProfileContent;
  use crate::relay::RelayIdentity;
  use crate::streams::{BoxStream, Capacity, StreamError};
  use futures_util::{FutureExt, StreamExt};
  use std::sync::Mutex;
  use std::thread;

  fn relay(name: &str) -> RelayIdentity {
    RelayIdentity::try_new(format!("wss://{name}.example")).unwrap()
  }

  fn outcome(stored: bool, sighted: bool, profile_changed: bool) -> InsertOutcome {
    InsertOutcome {
      stored,
      sighted,
      profile_changed,
      dropped: false,
      future_dated: false,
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
          store.insert(event, None, NOW);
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
      let actual = store.insert(verified(json), source.cloned(), NOW);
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
    store.insert(verified(OLD_41), None, NOW);
    let r1 = relay("r1");

    assert_eq!(
      store.insert(verified(OLD_41), Some(r1.clone()), NOW),
      outcome(false, true, false)
    );
    assert_eq!(
      store.insert(verified(OLD_41), None, NOW),
      InsertOutcome::default()
    );
    assert_eq!((store.len(), store.revision()), (1, 2));
    assert_eq!(seen_on(&store, OLD_41), [r1.as_str()]);
  }

  /// Returns the view's next item if one is ready, without waiting.
  fn ready<T>(view: &mut BoxStream<T>) -> Option<T> {
    let item = view.next().now_or_never()?;
    Some(item.expect("the store keeps its views open"))
  }

  fn view_id(view: &ProfileView) -> (u64, Option<String>) {
    let id = view
      .current
      .as_ref()
      .map(|event| event.as_event().id.clone());
    (view.revision, id)
  }

  #[test]
  fn profile_watch_starts_from_the_snapshot_and_skips_unrelated_changes() {
    let mut store = EventStore::new();
    for pubkey in [&ALICE.to_uppercase(), "npub1alice"] {
      assert!(store.watch_profile(pubkey).is_err(), "{pubkey}");
    }
    let mut early = store.watch_profile(ALICE).unwrap();
    assert_eq!(view_id(&ready(&mut early).unwrap()), (0, None));

    store.insert(verified(OLD_41), None, NOW);
    let mut late = store.watch_profile(ALICE).unwrap();
    for view in [&mut early, &mut late] {
      assert_eq!(view_id(&ready(view).unwrap()), (1, Some(id(OLD_41))));
    }

    store.insert(verified(OLD_41), Some(relay("r1")), NOW);
    store.insert(verified(NOTE_60), None, NOW);
    store.insert(verified(BOB_50), None, NOW);
    assert!(ready(&mut early).is_none());
    assert!(ready(&mut late).is_none());

    drop(early);
    store.insert(verified(HIGH_42), None, NOW);
    store.insert(verified(LOW_42), Some(relay("r2")), NOW);
    assert_eq!(view_id(&ready(&mut late).unwrap()), (6, Some(id(LOW_42))));
    assert!(ready(&mut late).is_none());

    drop(late);
    store.insert(verified(BROKEN_43), None, NOW);
    assert!(store.profile_watches.is_empty());
  }

  #[test]
  fn watch_churn_releases_absent_authors() {
    let mut store = EventStore::new();
    let (_, mut changes) = store.changes();
    for n in 0..4096 {
      drop(store.watch_profile(&format!("{n:064x}")).unwrap());
    }
    eprintln!(
      "registry len={} capacity={}",
      store.profile_watches.len(),
      store.profile_watches.capacity()
    );
    assert!(store.profile_watches.len() <= 64);
    assert_eq!((store.len(), store.revision()), (0, 0));
    assert!(ready(&mut changes).is_none());
  }

  #[test]
  fn watch_sweep_preserves_siblings_and_protection_until_final_drop() {
    let mut store = bounded(1);
    store.insert(verified(OLD_41), None, NOW);
    let (_, mut changes) = store.changes();
    let mut first = store.watch_profile(ALICE).unwrap();
    let mut second = store.watch_profile(ALICE).unwrap();
    for view in [&mut first, &mut second] {
      assert_eq!(view_id(&ready(view).unwrap()), (1, Some(id(OLD_41))));
    }
    drop(first);
    for n in 0..256 {
      drop(store.watch_profile(&format!("{n:064x}")).unwrap());
    }
    let mut reopened = store.watch_profile(ALICE).unwrap();
    assert_eq!(
      view_id(&ready(&mut reopened).unwrap()),
      (1, Some(id(OLD_41)))
    );
    assert_eq!(store.revision(), 1);
    assert!(ready(&mut changes).is_none());
    assert!(store.insert(verified(BOB_50), None, NOW).dropped);
    store.insert(verified(HIGH_42), None, NOW);
    for view in [&mut second, &mut reopened] {
      assert_eq!(view_id(&ready(view).unwrap()), (2, Some(id(HIGH_42))));
    }
    drop(second);
    assert!(store.insert(verified(NOTE_60), None, NOW).dropped);
    drop(reopened);
    assert!(store.insert(verified(NOTE_60), None, NOW).stored);
    assert!(store.profile(ALICE).is_none());
    assert!(!store.profile_watches.contains_key(ALICE));
  }

  #[test]
  fn watch_sweep_contracts_after_live_population_collapses() {
    let mut store = EventStore::new();
    let mut views = Vec::new();
    for n in 0..500 {
      views.push(store.watch_profile(&format!("{n:064x}")).unwrap());
    }
    assert_eq!(store.profile_watches.len(), 500);
    let peak = store.profile_watches.capacity();
    let remaining = store.watch_sweep_remaining;
    assert!(remaining > 0);
    for _ in 0..128 {
      assert!(store.watch_profile("invalid").is_err());
    }
    assert_eq!(store.watch_sweep_remaining, remaining);
    drop(views);
    // Reusing one key must still advance cleanup, without new registrations
    // being mistaken for new author entries.
    for _ in 0..=remaining {
      drop(store.watch_profile(&format!("{:064x}", 0)).unwrap());
    }
    assert_eq!(store.profile_watches.len(), 1);
    assert!(store.profile_watches.capacity() < peak);
    assert!(store.profile_watches.capacity() <= 64);
    assert_eq!((store.len(), store.revision()), (0, 0));
  }

  #[test]
  fn watch_sweeps_amortize_large_live_populations() {
    let mut store = EventStore::new();
    let mut views: Vec<_> = (0..512)
      .map(|n| store.watch_profile(&format!("{n:064x}")).unwrap())
      .collect();
    let existing = format!("{:064x}", 0);
    // Trigger a sweep while every sender is live, then abandon one sender.
    drop(store.watch_profile(&existing).unwrap());
    drop(views.pop());
    let abandoned = format!("{:064x}", 511);
    for _ in 0..128 {
      drop(store.watch_profile(&existing).unwrap());
    }
    // Early reclamation here would reveal repeated full-map scans despite
    // the large live population, defeating amortized registration cost.
    assert!(store.profile_watches.contains_key(&abandoned));
    for _ in 0..384 {
      drop(store.watch_profile(&existing).unwrap());
    }
    assert!(!store.profile_watches.contains_key(&abandoned));
    assert_eq!(store.profile_watches.len(), views.len());
    assert_eq!((store.len(), store.revision()), (0, 0));
  }

  #[test]
  fn registry_removal_shortens_the_next_watch_sweep() {
    let mut store = bounded(1);
    store.insert(verified(OLD_41), None, NOW);
    let view = store.watch_profile(ALICE).unwrap();
    drop(view);
    // Represent a countdown inherited from a formerly large live registry.
    store.watch_sweep_remaining = 512;
    store.insert(verified(NOTE_60), None, NOW);
    assert!(store.profile_watches.is_empty());
    for n in 0..65 {
      drop(store.watch_profile(&format!("{n:064x}")).unwrap());
    }
    assert_eq!(store.profile_watches.len(), 1);
    assert_eq!(store.revision(), 2);
  }

  #[test]
  fn invalid_change_capacity_preserves_state_and_views() {
    let mut store = EventStore::new();
    assert!(store.is_empty());
    store.insert(verified(OLD_41), None, NOW);
    let (_, mut changes) = store.changes();
    for capacity in [0, Capacity::MAX_CHANNEL + 1, usize::MAX] {
      assert!(store.set_change_capacity(capacity).is_err());
      assert_eq!(store.revision(), 1);
      assert_eq!(store.len(), 1);
      assert!(!store.is_empty());
      assert!(store.get(&id(OLD_41)).is_some());
    }
    store.insert(verified(HIGH_42), None, NOW);
    assert_eq!(ready(&mut changes).unwrap().unwrap().revision, 2);
    assert!(ready(&mut changes).is_none());
    store.set_change_capacity(1).unwrap();
    assert_eq!(changes.next().now_or_never(), Some(None));
  }

  #[test]
  fn lagging_change_reader_resnapshots_without_a_gap() {
    let mut store = EventStore::new();
    store.set_change_capacity(1).unwrap();
    let (start, mut changes) = store.changes();
    assert_eq!(start, 0);
    for json in [OLD_41, HIGH_42, LOW_42] {
      store.insert(verified(json), None, NOW);
    }
    assert_eq!(
      ready(&mut changes).unwrap(),
      Err(StreamError::Lagged { missed: 2 })
    );

    let (start, mut changes) = store.changes();
    assert_eq!(start, 3);
    let retained: std::collections::BTreeSet<_> = store
      .entries()
      .map(|(event, sightings)| {
        assert!(sightings.is_empty());
        event.as_event().id.clone()
      })
      .collect();
    assert_eq!(retained, [OLD_41, HIGH_42, LOW_42].map(id).into());
    assert_eq!(current_of(&store, LOW_42), Some(id(LOW_42)));
    store.insert(verified(LOW_42), Some(relay("r1")), NOW);
    let expected = StoreChange {
      revision: 4,
      id: id(LOW_42),
      relay: Some(relay("r1")),
      outcome: outcome(false, true, false),
      evicted: Vec::new(),
    };
    assert_eq!(ready(&mut changes).unwrap(), Ok(expected));
    assert!(ready(&mut changes).is_none());
  }

  #[test]
  fn registration_racing_inserts_misses_no_change() {
    let profiles = [OLD_41, HIGH_42, LOW_42].map(verified);
    for after in 0..30 {
      let store = Mutex::new(EventStore::new());
      let (start, mut changes, mut profile) = thread::scope(|scope| {
        scope.spawn(|| {
          for (index, event) in profiles.iter().cycle().take(30).enumerate() {
            let relay = relay(&format!("r{index}"));
            store
              .lock()
              .unwrap()
              .insert(event.clone(), Some(relay), NOW);
          }
        });
        loop {
          let mut store = store.lock().unwrap();
          if store.revision() >= after {
            let (start, changes) = store.changes();
            break (start, changes, store.watch_profile(ALICE).unwrap());
          }
          drop(store);
          thread::yield_now();
        }
      });
      let store = store.into_inner().unwrap();

      let mut revisions = Vec::new();
      while let Some(change) = ready(&mut changes) {
        revisions.push(change.unwrap().revision);
      }
      assert_eq!(revisions, (start + 1..=30).collect::<Vec<_>>());
      let last = std::iter::from_fn(|| ready(&mut profile)).last().unwrap();
      assert_eq!(view_id(&last).1, Some(id(LOW_42)));
      assert_eq!(store.revision(), 30);
    }
  }

  fn bounded(capacity: usize) -> EventStore {
    EventStore::new().with_event_capacity(Capacity::new(capacity).unwrap())
  }

  fn current_of(store: &EventStore, json: &str) -> Option<String> {
    let slot = store.profile(&event(json).pubkey)?;
    Some(slot.current()?.as_event().id.clone())
  }

  fn evicted(changes: &mut BoxStream<Result<StoreChange, StreamError>>) -> Vec<String> {
    std::iter::from_fn(|| ready(changes))
      .flat_map(|change| change.unwrap().evicted)
      .collect()
  }

  #[test]
  fn full_store_evicts_oldest_and_keeps_watched_profiles() {
    let mut store = bounded(3);
    let bob = event(BOB_50).pubkey;
    let _alice_view = store.watch_profile(ALICE).unwrap();
    let bob_view = store.watch_profile(&bob).unwrap();
    let (start, mut changes) = store.changes();
    for json in [OLD_41, NOTE_60, BOB_50] {
      store.insert(verified(json), None, NOW);
    }
    // Each insert displaces Alice's profile, so the oldest unwatched event
    // goes: OLD_41, then NOTE_60, then HIGH_42. Bob's watched profile stays.
    let steps = [
      (HIGH_42, "r1", OLD_41),
      (LOW_42, "r2", NOTE_60),
      (STRAY_D_44, "r3", HIGH_42),
    ];
    for (json, source, gone) in steps {
      assert_eq!(
        store.insert(verified(json), Some(relay(source)), NOW),
        outcome(true, true, true)
      );
      assert!(store.get(&id(gone)).is_none(), "{gone}");
      assert_eq!(store.len(), 3);
    }
    assert_eq!(current_profile(&store), id(STRAY_D_44));
    assert_eq!(current_of(&store, BOB_50), Some(id(BOB_50)));
    assert_eq!(seen_on(&store, LOW_42), ["wss://r2.example/"]);
    assert_eq!(seen_on(&store, STRAY_D_44), ["wss://r3.example/"]);
    assert_eq!(
      evicted(&mut changes),
      [id(OLD_41), id(NOTE_60), id(HIGH_42)]
    );

    // Unwatched, Bob's profile is the oldest event and goes with his slot.
    drop(bob_view);
    assert_eq!(
      store.insert(verified(BROKEN_43), None, NOW),
      outcome(true, false, false)
    );
    assert_eq!(evicted(&mut changes), [id(BOB_50)]);
    assert!(store.profile(&bob).is_none());
    let mut bob_view = store.watch_profile(&bob).unwrap();
    assert!(ready(&mut bob_view).unwrap().current.is_none());
    assert_eq!(store.revision(), start + 7);
  }

  #[test]
  fn displaced_profile_keeps_its_age() {
    let mut store = bounded(2);
    let _alice_view = store.watch_profile(ALICE).unwrap();
    let (_, mut changes) = store.changes();
    for json in [OLD_41, NOTE_60, BOB_50, HIGH_42] {
      store.insert(verified(json), None, NOW);
    }

    // OLD_41 outlived NOTE_60 while watched, then went first once displaced.
    assert_eq!(evicted(&mut changes), [id(NOTE_60), id(OLD_41)]);
    assert_eq!(current_of(&store, BOB_50), Some(id(BOB_50)));
  }

  #[test]
  fn store_full_of_watched_profiles_drops_new_events_but_takes_updates() {
    let mut store = bounded(1);
    let _alice_view = store.watch_profile(ALICE).unwrap();
    store.insert(verified(OLD_41), None, NOW);

    for json in [BOB_50, NOTE_60] {
      let dropped = store.insert(verified(json), Some(relay("r1")), NOW);
      assert!(dropped.dropped && !dropped.stored && !dropped.sighted);
      assert!(store.get(&id(json)).is_none());
    }
    assert_eq!(current_of(&store, BOB_50), None);
    assert_eq!((store.len(), store.revision()), (1, 1));

    assert_eq!(
      store.insert(verified(HIGH_42), None, NOW),
      outcome(true, false, true)
    );
    assert_eq!(current_profile(&store), id(HIGH_42));
    assert!(store.get(&id(OLD_41)).is_none());
    assert_eq!((store.len(), store.revision()), (1, 2));
  }

  #[test]
  fn lowered_capacity_shrinks_without_growing_or_losing_updates() {
    let mut store = bounded(4);
    let bob = event(BOB_50).pubkey;
    let _views = [ALICE, &bob].map(|key| store.watch_profile(key).unwrap());
    for json in [OLD_41, BOB_50, NOTE_60, LOW_42] {
      store.insert(verified(json), None, NOW);
    }
    let mut store = store.with_event_capacity(Capacity::new(1).unwrap());
    let (_, mut changes) = store.changes();

    // Each insert evicts everything unwatched but itself.
    assert_eq!(
      store.insert(verified(HIGH_42), None, NOW),
      outcome(true, false, false)
    );
    assert_eq!(evicted(&mut changes), [id(OLD_41), id(NOTE_60)]);
    assert_eq!(
      store.insert(verified(STRAY_D_44), None, NOW),
      outcome(true, false, true)
    );
    assert_eq!(evicted(&mut changes), [id(LOW_42), id(HIGH_42)]);
    assert_eq!(current_profile(&store), id(STRAY_D_44));
    assert_eq!(store.len(), 2);

    // Only watched profiles remain: a dropped event publishes no change.
    let revision = store.revision();
    assert!(store.insert(verified(BROKEN_43), None, NOW).dropped);
    assert!(ready(&mut changes).is_none());
    assert_eq!((store.len(), store.revision()), (2, revision));
    assert_eq!(current_profile(&store), id(STRAY_D_44));
  }

  #[test]
  fn evicted_profile_cannot_come_back_as_an_older_one() {
    let mut store = bounded(1);
    store.insert(verified(HIGH_42), None, NOW);
    store.insert(verified(NOTE_60), None, NOW);
    assert!(store.profile(ALICE).is_none());

    // OLD_41 is stored but loses to the evicted HIGH_42, which can return.
    assert_eq!(
      store.insert(verified(OLD_41), None, NOW),
      outcome(true, false, false)
    );
    assert!(store.profile(ALICE).is_none());
    assert_eq!(
      store.insert(verified(HIGH_42), None, NOW),
      outcome(true, false, true)
    );
    assert_eq!(current_profile(&store), id(HIGH_42));
  }

  #[test]
  fn dropped_profile_still_sets_the_cutoff() {
    let mut store = bounded(1);
    let bob = event(BOB_50).pubkey;
    let bob_view = store.watch_profile(&bob).unwrap();
    store.insert(verified(BOB_50), None, NOW);
    assert!(store.insert(verified(HIGH_42), None, NOW).dropped);

    drop(bob_view);
    assert_eq!(
      store.insert(verified(OLD_41), None, NOW),
      outcome(true, false, false)
    );
    assert!(store.profile(ALICE).is_none());
  }

  #[test]
  fn dropped_rank_can_displace_an_evicted_rank() {
    let mut projections = Vec::new();
    let mut published = Vec::new();
    for drop_carol in [false, true] {
      let mut store = bounded(1);
      let (_, mut changes) = store.changes();
      for json in [HIGH_42, BOB_50] {
        store.insert(verified(json), Some(relay("r1")), NOW);
      }
      let bob = event(BOB_50).pubkey;
      let carol = event(CAROL_50).pubkey;
      let mut watches = [ALICE, &bob, &carol].map(|key| store.watch_profile(key).unwrap());
      for watch in &mut watches {
        assert!(ready(watch).is_some());
      }

      if drop_carol {
        assert_eq!(
          store.insert(verified(CAROL_50), Some(relay("r2")), NOW),
          InsertOutcome {
            dropped: true,
            ..InsertOutcome::default()
          }
        );
      }
      // The dropped candidate changes only the bounded cutoff memory.
      assert_eq!(
        store.evicted_profiles.by_author.contains_key(ALICE),
        !drop_carol
      );
      assert_eq!(
        store.evicted_profiles.by_author.contains_key(&carol),
        drop_carol
      );
      assert_eq!(store.evicted_profiles.by_author.len(), 1);
      assert_eq!((store.len(), store.revision()), (1, 2));
      let projection = [HIGH_42, BOB_50, CAROL_50, OLD_41].map(|json| {
        let raw = event(json);
        (
          store.get(&raw.id).map(|e| e.as_event().id.clone()),
          store.seen_on(&raw.id).cloned(),
          current_of(&store, json),
          profile_ids(&store, json),
        )
      });
      assert!(store.get(&id(CAROL_50)).is_none());
      assert!(store.seen_on(&id(CAROL_50)).is_none());
      assert!(store.profile(&carol).is_none());
      for watch in &mut watches {
        assert!(ready(watch).is_none());
      }
      projections.push(projection);
      let history: Vec<_> =
        std::iter::from_fn(|| ready(&mut changes).map(Result::unwrap)).collect();
      assert_eq!(history.len(), 2);
      assert_eq!(
        history
          .iter()
          .map(|change| change.revision)
          .collect::<Vec<_>>(),
        [1, 2]
      );
      published.push(history);

      drop(watches);
      assert_eq!(
        store.insert(verified(OLD_41), None, NOW),
        outcome(true, false, drop_carol)
      );
      assert_eq!(current_of(&store, OLD_41), drop_carol.then(|| id(OLD_41)));
      assert_eq!(profile_ids(&store, OLD_41), [id(OLD_41)]);
      assert_eq!((store.len(), store.revision()), (1, 3));
    }
    assert_eq!(projections[0], projections[1]);
    assert_eq!(published[0], published[1]);
  }

  #[test]
  fn evicted_profile_ranks_are_bounded_by_capacity() {
    let mut store = bounded(1);
    for json in [HIGH_42, BOB_50, NOTE_60] {
      store.insert(verified(json), None, NOW);
    }

    // Bob's eviction pushed out Alice's rank, so her older profile returns.
    assert_eq!(
      store.insert(verified(OLD_41), None, NOW),
      outcome(true, false, true)
    );
    assert_eq!(current_profile(&store), id(OLD_41));
  }

  #[test]
  fn lowering_capacity_trims_evicted_profile_ranks() {
    let mut store = EventStore::new();
    for json in [HIGH_42, BOB_50] {
      store.evicted_profiles.record(&event(json), 2);
    }
    let mut store = store.with_event_capacity(Capacity::new(1).unwrap());

    assert_eq!(store.evicted_profiles.by_author.len(), 1);
    assert!(store.evicted_profiles.admit(&event(OLD_41)));
  }

  #[test]
  fn far_future_profile_cannot_block_a_later_real_update() {
    let mut store = EventStore::new();
    let (_, mut changes) = store.changes();

    let refused = store.insert(verified(CAROL_2100), Some(relay("r1")), NOW);
    assert!(refused.future_dated && !refused.stored && !refused.sighted);
    assert!(store.get(&id(CAROL_2100)).is_none());
    assert_eq!(store.revision(), 0);
    assert!(ready(&mut changes).is_none());

    assert_eq!(
      store.insert(verified(CAROL_50), None, NOW),
      outcome(true, false, true)
    );
    assert_eq!(current_of(&store, CAROL_50), Some(id(CAROL_50)));
  }

  #[test]
  fn profiles_may_be_dated_up_to_fifteen_minutes_ahead() {
    let limit = event(CAROL_2100).created_at - 15 * 60;
    let mut store = EventStore::new();
    let (_, mut changes) = store.changes();

    assert_eq!(
      store.insert(verified(CAROL_2100), Some(relay("r1")), limit - 1),
      InsertOutcome {
        future_dated: true,
        ..InsertOutcome::default()
      }
    );
    assert_eq!((store.len(), store.revision()), (0, 0));
    assert!(store.get(&id(CAROL_2100)).is_none());
    assert!(store.seen_on(&id(CAROL_2100)).is_none());
    assert!(ready(&mut changes).is_none());
    assert_eq!(
      store.insert(verified(CAROL_2100), None, limit),
      outcome(true, false, true)
    );
    assert_eq!((store.len(), store.revision()), (1, 1));
    assert_eq!(current_of(&store, CAROL_2100), Some(id(CAROL_2100)));
    assert!(seen_on(&store, CAROL_2100).is_empty());
    // Once stored, a copy from a relay still counts even if `now` went back.
    assert_eq!(
      store.insert(verified(CAROL_2100), Some(relay("r1")), limit - 1),
      outcome(false, true, false)
    );
    assert_eq!((store.len(), store.revision()), (1, 2));
    assert_eq!(seen_on(&store, CAROL_2100), [relay("r1").as_str()]);
    assert_eq!(
      store.insert(verified(CAROL_2100), Some(relay("r1")), limit - 1),
      outcome(false, false, false)
    );
    assert_eq!((store.len(), store.revision()), (1, 2));
    assert_eq!(
      store.insert(verified(CAROL_50), Some(relay("r2")), limit - 1),
      outcome(true, true, false)
    );
    assert_eq!(seen_on(&store, CAROL_2100), [relay("r1").as_str()]);
    assert_eq!(seen_on(&store, CAROL_50), [relay("r2").as_str()]);
    assert_eq!(current_of(&store, CAROL_2100), Some(id(CAROL_2100)));
    assert_eq!((store.len(), store.revision()), (2, 3));
    let history: Vec<_> = std::iter::from_fn(|| ready(&mut changes).map(Result::unwrap)).collect();
    assert_eq!(history.len(), 3);
    assert_eq!(
      history
        .iter()
        .map(|change| change.revision)
        .collect::<Vec<_>>(),
      [1, 2, 3]
    );
    assert_eq!(history[1].id, id(CAROL_2100));
    assert_eq!(history[1].relay, Some(relay("r1")));
    assert_eq!(history[1].outcome, outcome(false, true, false));
  }

  #[test]
  fn far_future_notes_are_not_refused() {
    let mut store = EventStore::new();
    assert_eq!(
      store.insert(verified(CAROL_NOTE_2100), None, NOW),
      outcome(true, false, false)
    );
  }

  fn profile_ids(store: &EventStore, json: &str) -> Vec<String> {
    let profiles = store.profiles_of(&event(json).pubkey);
    profiles.map(|e| e.as_event().id.clone()).collect()
  }

  #[test]
  fn broken_newest_profile_leaves_older_readable_one_reachable() {
    let mut store = EventStore::new();
    for json in [OLD_41, BROKEN_43, BOB_50, NOTE_60] {
      store.insert(verified(json), None, NOW);
    }
    let slot = store.profile(ALICE).unwrap();
    assert!(slot.content().unwrap().is_err());

    assert_eq!(profile_ids(&store, OLD_41), [id(BROKEN_43), id(OLD_41)]);
    let readable = store
      .profiles_of(ALICE)
      .find(|e| ProfileContent::parse(&e.as_event().content).is_ok());
    assert_eq!(readable.unwrap().as_event().id, id(OLD_41));
    assert_eq!(profile_ids(&store, BOB_50), [id(BOB_50)]);
    assert_eq!(store.profiles_of(&"0".repeat(64)).count(), 0);
  }

  #[test]
  fn profile_list_follows_eviction_and_drops() {
    let mut store = bounded(2);
    for json in [OLD_41, HIGH_42, LOW_42] {
      store.insert(verified(json), None, NOW);
    }
    // OLD_41 was evicted; LOW_42 outranks HIGH_42 on the lower ID.
    assert_eq!(profile_ids(&store, OLD_41), [id(LOW_42), id(HIGH_42)]);
    assert_eq!(current_profile(&store), id(LOW_42));

    let mut store = bounded(1);
    let _alice_view = store.watch_profile(ALICE).unwrap();
    store.insert(verified(OLD_41), None, NOW);
    assert!(store.insert(verified(BOB_50), None, NOW).dropped);
    assert_eq!(profile_ids(&store, BOB_50), Vec::<String>::new());

    // Unwatched, Alice's only profile is evicted and leaves no list behind.
    drop(_alice_view);
    store.insert(verified(NOTE_60), None, NOW);
    assert_eq!(profile_ids(&store, OLD_41), Vec::<String>::new());
    assert!(store.profile_ids.0.is_empty());
  }
}
