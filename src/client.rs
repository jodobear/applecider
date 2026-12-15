//! Network ingestion: fetch events from explicit relays into an
//! [`EventStore`].
//!
//! Each relay runs its own finite request, so one relay's copy of an ID never
//! hides another's. A candidate must match the request filters and pass
//! verification before the store sees it; only then is its relay credited.
//! The caller chooses every destination; nothing here routes or retries.

use crate::event::{Event, Filter, VerifiedEvent};
use crate::relay::{
  PooledRelay, PooledRelayError, RelayIdentity, RelayOperationError, RequestEvent, TypedRelaySocket,
};
use crate::store::EventStore;
use futures_util::{StreamExt, stream};
use std::time::Duration;

/// The error a pooled finite request ends with.
pub type FetchError<S> =
  PooledRelayError<RelayOperationError<<S as TypedRelaySocket>::ParentEvent>>;

/// What one relay returned for a [`fetch_into`] call.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RelayFetch<E> {
  /// The relay this report covers.
  pub relay: RelayIdentity,
  /// How the request ended, or `None` if its view ended without a terminal.
  pub end: Option<FetchEnd<E>>,
  /// Verified events matching the filters, including ones already stored.
  pub accepted: usize,
  /// Events outside the request filters. They are not verified or stored.
  pub unmatched: usize,
  /// Events matching the filters that failed verification.
  pub invalid: usize,
}

/// How one relay's finite request ended.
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
  /// it did not send; events accepted before the failure stay stored.
  Failed(E),
}

impl<E> RelayFetch<E> {
  /// Returns `true` when the relay confirmed it sent every stored match.
  pub fn is_complete(&self) -> bool {
    matches!(self.end, Some(FetchEnd::Eose))
  }

  fn ingest(&mut self, store: &mut EventStore, filters: &[Filter], event: Event) {
    if !filters.iter().any(|filter| filter.matches(&event)) {
      self.unmatched += 1;
      return;
    }
    match VerifiedEvent::try_from(event) {
      Ok(event) => {
        self.accepted += 1;
        store.insert(event, Some(self.relay.clone()));
      }
      Err(_) => self.invalid += 1,
    }
  }
}

/// Requests `filters` from each relay in `relays` and inserts what they return
/// into `store`.
///
/// Requests run concurrently, each once with its own `timeout`; the pool's
/// retry setting does not apply. Returns one report per relay, in the order
/// given, once every request has ended. Watches on `store` see each accepted
/// event as it arrives.
///
/// The store stays within its capacity, but a relay can still insert valid
/// matching events until the timeout and so evict older non-current ones.
/// Pin `authors` or `ids` in `filters` when the relay is untrusted.
///
/// # Panics
///
/// Panics if `timeout` is zero.
pub async fn fetch_into<S: TypedRelaySocket>(
  store: &mut EventStore,
  relays: &[PooledRelay<S>],
  filters: &[Filter],
  timeout: Duration,
) -> Vec<RelayFetch<FetchError<S>>> {
  let mut reports: Vec<_> = relays
    .iter()
    .map(|relay| RelayFetch {
      relay: relay.identity().clone(),
      end: None,
      accepted: 0,
      unmatched: 0,
      invalid: 0,
    })
    .collect();
  let requests = relays.iter().enumerate().map(|(index, relay)| {
    let relay = relay.clone().with_retry_attempts(0);
    let request = relay.request_with_timeout(filters.to_vec(), timeout);
    Box::pin(request.activate().map(move |item| (index, item)))
  });
  let mut replies = stream::select_all(requests);
  while let Some((index, item)) = replies.next().await {
    let report = &mut reports[index];
    match item {
      Ok(RequestEvent::Event(event)) => report.ingest(store, filters, event),
      Ok(RequestEvent::Eose) => report.end = Some(FetchEnd::Eose),
      Ok(RequestEvent::Closed { message }) => report.end = Some(FetchEnd::Closed { message }),
      Err(error) => report.end = Some(FetchEnd::Failed(error)),
    }
  }
  reports
}
