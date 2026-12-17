//! Network ingestion: fetch events from explicit relays into an
//! [`EventStore`].
//!
//! Each relay runs its own request, finite with [`fetch_into`] or live with
//! [`follow_into`], so one relay's copy of an ID never hides another's. A
//! candidate must match the request filters and pass verification before the
//! store sees it; only then is its relay credited. The caller chooses every
//! destination; nothing here routes. Only [`follow_into`] retries, as each
//! relay handle's retry setting allows.

use crate::event::{Event, Filter, VerifiedEvent, VerifyErrorKind};
use crate::relay::{
  PooledRelay, PooledRelayError, RelayIdentity, RelayOperationError, RequestEvent,
  SubscriptionEvent, TypedRelaySocket,
};
use crate::store::EventStore;
use futures_util::future::{self, Either};
use futures_util::{Stream, StreamExt, stream};
use std::pin::{Pin, pin};
use std::time::Duration;

/// The error a pooled request or subscription ends with.
pub type FetchError<S> =
  PooledRelayError<RelayOperationError<<S as TypedRelaySocket>::ParentEvent>>;

/// What one relay returned for a [`fetch_into`] or [`follow_into`] call.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RelayFetch<E> {
  /// The relay this report covers.
  pub relay: RelayIdentity,
  /// How the request ended, or `None` if its view ended without a terminal.
  ///
  /// For [`follow_into`] this is the latest of EOSE, CLOSED or failure, or
  /// `None` if none arrived before the stop. `Some(FetchEnd::Eose)` there
  /// means the subscription was still live after sending its stored events. A
  /// failure the relay handle's retry is handling is not reported, so `end`
  /// keeps saying EOSE while a retry reconnects, keeps failing or catches up.
  pub end: Option<FetchEnd<E>>,
  /// Verified events matching the filters that the store took, including ones
  /// already stored. Later inserts may evict them.
  pub accepted: usize,
  /// Verified events matching the filters that the full store dropped.
  pub dropped: usize,
  /// Verified profiles matching the filters that the store refused for being
  /// dated more than 15 minutes after `now`.
  pub future_dated: usize,
  /// Events outside the request filters. They are not verified or stored.
  pub unmatched: usize,
  /// Events matching the filters that failed verification.
  pub invalid: usize,
  /// Of `invalid`, events whose ID differs from the hash of their signed
  /// fields.
  pub id_mismatch: usize,
  /// Of `id_mismatch`, events whose content or tags hold a control character
  /// that NIP-01 does not list as an escape. Signers serialize these
  /// differently, so such an event may have been signed correctly (field
  /// guide lesson 47).
  pub id_mismatch_control: usize,
  /// `["EVENT", id, event]` frames for this request or subscription whose
  /// event failed to decode, such as one with a lone surrogate escape.
  /// Malformed frames are not counted.
  pub undecodable: usize,
}

/// How one relay's request ended.
#[derive(Debug, Clone)]
pub enum FetchEnd<E> {
  /// The relay sent all stored events it had (EOSE).
  Eose,
  /// The relay refused or ended the request.
  Closed {
    /// The relay's reason, verbatim.
    message: String,
  },
  /// The request failed, for example by timeout. The relay may hold events
  /// it did not send; events accepted before the failure are not taken back.
  Failed(E),
}

impl<E> RelayFetch<E> {
  fn new(relay: RelayIdentity) -> Self {
    Self {
      relay,
      end: None,
      accepted: 0,
      dropped: 0,
      future_dated: 0,
      unmatched: 0,
      invalid: 0,
      id_mismatch: 0,
      id_mismatch_control: 0,
      undecodable: 0,
    }
  }

  /// Returns `true` when `end` is EOSE: the relay confirmed it sent every
  /// stored match. For [`follow_into`], see [`end`](Self::end) for what a
  /// retry hides.
  pub fn is_complete(&self) -> bool {
    matches!(self.end, Some(FetchEnd::Eose))
  }

  fn ingest(&mut self, store: &mut EventStore, filters: &[Filter], event: Event, now: u64) {
    if !filters.iter().any(|filter| filter.matches(&event)) {
      self.unmatched += 1;
      return;
    }
    match VerifiedEvent::try_from(event) {
      Ok(event) => {
        let outcome = store.insert(event, Some(self.relay.clone()), now);
        if outcome.dropped {
          self.dropped += 1;
        } else if outcome.future_dated {
          self.future_dated += 1;
        } else {
          self.accepted += 1;
        }
      }
      Err(error) => {
        self.invalid += 1;
        if error.kind() == VerifyErrorKind::IdMismatch {
          self.id_mismatch += 1;
          if has_unlisted_control(error.event()) {
            self.id_mismatch_control += 1;
          }
        }
      }
    }
  }
}

/// Returns `true` when `event`'s content or tags hold a control character
/// outside NIP-01's escape list (`\n`, `\r`, `\t`, `\b`, `\f`).
fn has_unlisted_control(event: &Event) -> bool {
  let unlisted = |c: char| c < ' ' && !matches!(c, '\n' | '\r' | '\t' | '\u{8}' | '\u{c}');
  let mut texts = std::iter::once(&event.content).chain(event.tags.iter().flatten());
  texts.any(|text| text.chars().any(unlisted))
}

/// Requests `filters` from each relay in `relays` and inserts what they return
/// into `store`.
///
/// Requests run concurrently, each once with its own `timeout`; the pool's
/// retry setting does not apply. Returns one report per relay, in the order
/// given, once every request has ended or `stop` completes, whichever comes
/// first. Requests still running at the stop are closed, and their reports
/// keep what was accepted with `end` left at `None`. Pass
/// [`std::future::pending()`] to wait for every request. Watches on `store`
/// see each accepted event as it arrives.
///
/// The store stays within its capacity, but a relay can still insert valid
/// matching events until the timeout and so evict earlier-stored unwatched
/// ones. Enough evicted profiles also push out the ranks that stop an older
/// profile from becoming current again. Pin `authors` or `ids` in `filters`
/// when the relay is untrusted.
///
/// `now` is the caller's Unix time in seconds, read once for the whole fetch.
/// Profiles dated more than 15 minutes after it are refused and counted in
/// [`RelayFetch::future_dated`].
///
/// # Panics
///
/// Panics if `timeout` is zero.
pub async fn fetch_into<S: TypedRelaySocket>(
  store: &mut EventStore,
  relays: &[PooledRelay<S>],
  filters: &[Filter],
  timeout: Duration,
  now: u64,
  stop: impl Future<Output = ()>,
) -> Vec<RelayFetch<FetchError<S>>> {
  let mut reports: Vec<_> = relays
    .iter()
    .map(|relay| RelayFetch::new(relay.identity().clone()))
    .collect();
  let requests = relays.iter().enumerate().map(|(index, relay)| {
    let relay = relay.clone().with_retry_attempts(0);
    let request = relay.request_with_timeout(filters.to_vec(), timeout);
    Box::pin(request.activate().map(move |item| (index, item)))
  });
  let mut replies = stream::select_all(requests);
  let mut stop = pin!(stop);
  while let Some((index, item)) = next_or_stop(&mut replies, stop.as_mut()).await {
    let report = &mut reports[index];
    match item {
      Ok(RequestEvent::Event(event)) => report.ingest(store, filters, event, now),
      Ok(RequestEvent::UndecodableEvent(_)) => report.undecodable += 1,
      Ok(RequestEvent::Eose) => report.end = Some(FetchEnd::Eose),
      Ok(RequestEvent::Closed { message }) => report.end = Some(FetchEnd::Closed { message }),
      Err(error) => report.end = Some(FetchEnd::Failed(error)),
    }
  }
  reports
}

/// Subscribes to `filters` on each relay in `relays` and inserts what they
/// send into `store` until `stop` completes.
///
/// Candidates pass the same checks as in [`fetch_into`]: each must match the
/// filters and verify before the store sees it and its relay is credited.
/// Subscriptions stay open past EOSE, so watches on `store` see later events
/// as they arrive. Each subscription follows its relay handle's retry setting,
/// and failures a retry handles are not reported; with no retries, a lost
/// connection ends that relay's subscription and shows in its report.
///
/// Returns one report per relay, in the order given, once `stop` completes or
/// every subscription has ended. Returning drops the subscriptions, which
/// closes them. The same store bounds as in [`fetch_into`] apply; pin
/// `authors` or `ids` in `filters` when the relay is untrusted.
///
/// `now` is called for each event a relay sends and returns the caller's Unix
/// time in seconds. Profiles dated more than 15 minutes after it are refused and
/// counted in [`RelayFetch::future_dated`].
pub async fn follow_into<S: TypedRelaySocket>(
  store: &mut EventStore,
  relays: &[PooledRelay<S>],
  filters: &[Filter],
  now: impl Fn() -> u64,
  stop: impl Future<Output = ()>,
) -> Vec<RelayFetch<FetchError<S>>> {
  let mut reports: Vec<_> = relays
    .iter()
    .map(|relay| RelayFetch::new(relay.identity().clone()))
    .collect();
  let subscriptions = relays.iter().enumerate().map(|(index, relay)| {
    let subscription = relay.subscribe(filters.to_vec());
    Box::pin(subscription.activate().map(move |item| (index, item)))
  });
  let mut replies = stream::select_all(subscriptions);
  let mut stop = pin!(stop);
  while let Some((index, item)) = next_or_stop(&mut replies, stop.as_mut()).await {
    let report = &mut reports[index];
    match item {
      Ok(SubscriptionEvent::Event(event)) => report.ingest(store, filters, event, now()),
      Ok(SubscriptionEvent::Eose) => report.end = Some(FetchEnd::Eose),
      Ok(SubscriptionEvent::Closed { message }) => report.end = Some(FetchEnd::Closed { message }),
      Ok(SubscriptionEvent::UndecodableEvent(_)) => report.undecodable += 1,
      Err(error) => report.end = Some(FetchEnd::Failed(error)),
    }
  }
  reports
}

/// Returns the next item of `replies`, or `None` once it ends or `stop`
/// completes.
async fn next_or_stop<T>(
  replies: &mut (impl Stream<Item = T> + Unpin),
  stop: Pin<&mut impl Future<Output = ()>>,
) -> Option<T> {
  match future::select(stop, replies.next()).await {
    Either::Left(((), _)) => None,
    Either::Right((next, _)) => next,
  }
}

#[cfg(test)]
mod tests {
  use super::{RelayFetch, has_unlisted_control};
  use crate::event::Filter;
  use crate::fixtures::{ALICE, CAROL_50, CAROL_2100, NOTE_60, NOW, OLD_41, event, verified};
  use crate::relay::RelayIdentity;
  use crate::store::EventStore;
  use crate::streams::Capacity;

  #[test]
  fn only_control_characters_nip01_does_not_escape_count() {
    let shaped = |content: &str, tag: &str| {
      let mut note = event(NOTE_60);
      note.content = content.into();
      note.tags = vec![vec!["t".into(), tag.into()]];
      has_unlisted_control(&note)
    };
    assert!(!shaped("a\n\r\t\u{8}\u{c}\"\\ \u{7f}", "t"));
    assert!(shaped("a\u{0}", "t"));
    assert!(shaped("a\u{1f}", "t"));
    assert!(shaped("a", "t\u{b}"));
  }

  fn report() -> RelayFetch<()> {
    RelayFetch::new(RelayIdentity::try_new("wss://r1.example").unwrap())
  }

  #[test]
  fn far_future_profiles_are_counted_not_accepted() {
    let mut store = EventStore::new();
    let filters: [Filter; 1] =
      [serde_json::from_value(serde_json::json!({ "kinds": [0] })).unwrap()];
    let mut report = report();

    for json in [CAROL_2100, CAROL_50] {
      report.ingest(&mut store, &filters, event(json), NOW);
    }
    assert_eq!((report.accepted, report.future_dated), (1, 1));
    assert_eq!(store.len(), 1);
  }

  #[test]
  fn events_the_full_store_drops_are_not_accepted() {
    let mut store = EventStore::new().with_event_capacity(Capacity::new(1).unwrap());
    let _view = store.watch_profile(ALICE).unwrap();
    store.insert(verified(OLD_41), None, NOW);
    let filters: [Filter; 1] =
      [serde_json::from_value(serde_json::json!({ "authors": [ALICE] })).unwrap()];
    let mut report = report();

    for json in [OLD_41, NOTE_60] {
      report.ingest(&mut store, &filters, event(json), NOW);
    }
    assert_eq!((report.accepted, report.dropped), (1, 1));
    assert_eq!(store.len(), 1);
  }
}
