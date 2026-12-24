//! Network ingestion: fetch events from explicit relays into an
//! [`EventStore`].
//!
//! Each relay runs its own request, finite with [`fetch_into`] or live with
//! [`follow_into`], so one relay's copy of an ID never hides another's. A
//! candidate must match the request filters and pass verification before the
//! store sees it; only then is its relay credited. The caller chooses every
//! destination; nothing here routes. Neither retries on its own: only
//! [`follow_into`] reconnects, and only as the caller's [`Reconnect`] allows.

use crate::event::{Event, Filter, VerifiedEvent, VerifyErrorKind};
use crate::relay::{
  ParentSignal, PooledRelay, PooledRelayError, RelayIdentity, RelayOperationError, RequestEvent,
  SubscriptionEvent, TypedRelaySocket,
};
use crate::store::EventStore;
use crate::streams::SendError;
use futures_util::future::{self, Either};
use futures_util::{Stream, StreamExt, stream};
use std::pin::{Pin, pin};
use std::time::Duration;

/// The error a pooled request or subscription ends with.
pub type FetchError<S> =
  PooledRelayError<RelayOperationError<<S as TypedRelaySocket>::ParentEvent>>;

/// What one relay returned for a [`fetch_into`] or [`follow_into`] call.
///
/// The counts are of frames received. A relay that [`follow_into`]
/// reconnects sends its stored events again, so they are counted again;
/// [`EventStore`] holds each event once.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RelayFetch<E> {
  /// The relay this report covers.
  pub relay: RelayIdentity,
  /// How the request ended, or `None` if it had not ended when the call
  /// returned.
  ///
  /// For [`follow_into`] this describes the relay's current subscription: the
  /// latest of EOSE, CLOSED or failure, or `None` if none arrived before the
  /// stop. `Some(FetchEnd::Eose)` there means the subscription was still live
  /// after sending its stored events. A reconnect starts a new subscription,
  /// so `end` goes back to `None` until it sends EOSE. During a reconnect
  /// delay the preceding failure remains visible.
  pub end: Option<FetchEnd<E>>,
  /// Reconnect attempts started by [`follow_into`], including failed opens.
  /// Waiting during backoff does not count. Always 0 for [`fetch_into`].
  pub reconnects: usize,
  /// The latest failure selected for reconnection, including a pending delay.
  /// Only the latest is kept, so a long follow uses bounded memory.
  pub last_reconnect_error: Option<E>,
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

impl<P> RelayFetch<PooledRelayError<RelayOperationError<P>>> {
  /// Did the current relay operation reach its deadline?
  ///
  /// Transport I/O timeouts and earlier reconnect failures do not count.
  /// Inspect [`Self::end`] for the original failure and deadline duration.
  pub fn is_timeout(&self) -> bool {
    matches!(
      self.end,
      Some(FetchEnd::Failed(PooledRelayError::Relay(
        RelayOperationError::Timeout { .. }
      )))
    )
  }
}

impl<E> RelayFetch<E> {
  pub(crate) fn new(relay: RelayIdentity) -> Self {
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
      reconnects: 0,
      last_reconnect_error: None,
    }
  }

  /// Returns `true` when the relay reported EOSE. For [`follow_into`], the
  /// subscription was still live when the call returned.
  ///
  /// Check the counts for rejected or dropped events. A history page can
  /// still be [interrupted](crate::sdk::PageProgress::Interrupted) after EOSE.
  pub fn is_complete(&self) -> bool {
    matches!(self.end, Some(FetchEnd::Eose))
  }

  /// EOSE with no undecodable, unmatched, invalid or refused candidates.
  /// Counts include earlier attempts on reconnect. A clean report cannot
  /// rule out relay omissions, unrelated malformed frames or later eviction.
  pub fn is_clean(&self) -> bool {
    self.is_complete()
      && self.invalid == 0
      && self.unmatched == 0
      && self.undecodable == 0
      && self.dropped == 0
      && self.future_dated == 0
  }

  pub(crate) fn ingest(
    &mut self,
    store: &mut EventStore,
    filters: &[Filter],
    event: Event,
    now: u64,
  ) {
    if !filters.iter().any(|filter| filter.matches(&event)) {
      self.unmatched += 1;
      return;
    }
    let author = store.retained_by_author(&event.pubkey);
    match VerifiedEvent::verify(event, author.as_ref()) {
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
    Box::pin(until_error(request.activate()).map(move |item| (index, item)))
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

/// When [`follow_into`] opens a new subscription after one fails.
///
/// Only a failure a new subscription can fix leads to a reconnect: a lost or
/// refused connection, a timeout, or a subscription that fell behind. A relay
/// that ends the subscription with CLOSED refused it, and a removed relay, a
/// shut-down pool or an invalid request fails the same way again, so these
/// end that relay's part at once. The relay handle's own retry setting does
/// not apply.
///
/// The policy limits failures in a row. Once a new subscription sends EOSE,
/// the relay is back, so its count and delay start over. A relay that sends
/// EOSE and then fails every time is therefore reconnected until the stop,
/// once per `first_delay`. Delays are fixed by the policy, with no random
/// jitter, so a test can predict every reconnect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reconnect {
  attempts: usize,
  first_delay: Duration,
  max_delay: Duration,
}

impl Reconnect {
  /// Never reconnect: a failure ends that relay's part of the follow.
  pub const NEVER: Self = Self {
    attempts: 0,
    first_delay: Duration::ZERO,
    max_delay: Duration::ZERO,
  };

  /// Reconnects a relay up to `attempts` times in a row without an EOSE in
  /// between. The first reconnect waits `first_delay`, and each later one in
  /// the same run waits twice as long as the one before, up to `max_delay`.
  ///
  /// # Panics
  ///
  /// Panics if `first_delay` is zero or longer than `max_delay`, since a zero
  /// delay would reconnect a failing relay in a tight loop.
  pub fn with_backoff(attempts: usize, first_delay: Duration, max_delay: Duration) -> Self {
    assert!(!first_delay.is_zero(), "reconnect delay must be non-zero");
    assert!(first_delay <= max_delay, "first delay exceeds the maximum");
    Self {
      attempts,
      first_delay,
      max_delay,
    }
  }

  /// How long to wait before reconnect number `done + 1` in a row, or `None`
  /// when `done` reconnects have used up the policy.
  fn delay(&self, done: usize) -> Option<Duration> {
    if done >= self.attempts {
      return None;
    }
    let factor = 2u32.saturating_pow(u32::try_from(done).unwrap_or(u32::MAX));
    Some(self.first_delay.saturating_mul(factor).min(self.max_delay))
  }
}

/// Subscribes to `filters` on each relay in `relays` and inserts what they
/// send into `store` until `stop` completes.
///
/// Candidates pass the same checks as in [`fetch_into`]: each must match the
/// filters and verify before the store sees it and its relay is credited.
/// Subscriptions stay open past EOSE, so watches on `store` see later events
/// as they arrive. When a subscription fails, `reconnect` decides whether to
/// wait and subscribe again; [`RelayFetch::reconnects`] counts the reconnects.
/// A relay that sends its stored events again after a reconnect adds no
/// duplicates to the store.
///
/// Returns one report per relay, in the order given, once `stop` completes or
/// every subscription has ended with no reconnect left. Returning drops the
/// subscriptions, which closes them. The same store bounds as in
/// [`fetch_into`] apply; pin `authors` or `ids` in `filters` when the relay is
/// untrusted.
///
/// `now` is called for each event a relay sends and returns the caller's Unix
/// time in seconds. Profiles dated more than 15 minutes after it are refused and
/// counted in [`RelayFetch::future_dated`].
pub async fn follow_into<S: TypedRelaySocket>(
  store: &mut EventStore,
  relays: &[PooledRelay<S>],
  filters: &[Filter],
  reconnect: Reconnect,
  now: impl Fn() -> u64,
  stop: impl Future<Output = ()>,
) -> Vec<RelayFetch<FetchError<S>>> {
  let mut reports: Vec<_> = relays
    .iter()
    .map(|relay| RelayFetch::new(relay.identity().clone()))
    .collect();
  // A subscription to relay `index` that opens after `delay`.
  let subscribe = |index: usize, delay: Duration| {
    let relay = relays[index].clone().with_retry_attempts(0);
    let filters = filters.to_vec();
    let subscription = async_stream::stream! {
      if !delay.is_zero() {
        tokio::time::sleep(delay).await;
      }
      let mut replies = Box::pin(until_error(relay.subscribe(filters).activate()));
      if !delay.is_zero() {
        // Activation is lazy. Witness the child's first poll, retaining any
        // immediate reply, before reporting that a retry actually started.
        let first = future::poll_fn(|cx| std::task::Poll::Ready(replies.as_mut().poll_next(cx))).await;
        yield FollowEvent::Reconnecting;
        match first {
          std::task::Poll::Ready(Some(item)) => yield FollowEvent::Reply(item),
          std::task::Poll::Ready(None) => return,
          std::task::Poll::Pending => {}
        }
      }
      while let Some(item) = replies.next().await {
        yield FollowEvent::Reply(item);
      }
    }
    .map(move |item| (index, item));
    Box::pin(subscription)
  };
  let mut replies =
    stream::select_all((0..relays.len()).map(|index| subscribe(index, Duration::ZERO)));
  // Reconnects since each relay's last EOSE.
  let mut in_a_row = vec![0; relays.len()];
  let mut stop = pin!(stop);
  while let Some((index, item)) = next_or_stop(&mut replies, stop.as_mut()).await {
    let report = &mut reports[index];
    let item = match item {
      FollowEvent::Reconnecting => {
        in_a_row[index] += 1;
        report.reconnects += 1;
        report.end = None;
        continue;
      }
      FollowEvent::Reply(item) => item,
    };
    match item {
      Ok(SubscriptionEvent::Event(event)) => report.ingest(store, filters, event, now()),
      Ok(SubscriptionEvent::Eose) => {
        report.end = Some(FetchEnd::Eose);
        in_a_row[index] = 0;
      }
      Ok(SubscriptionEvent::Closed { message }) => report.end = Some(FetchEnd::Closed { message }),
      Ok(SubscriptionEvent::UndecodableEvent(_)) => report.undecodable += 1,
      Err(error) => match reconnect.delay(in_a_row[index]) {
        Some(delay) if worth_reconnecting(&error) => {
          report.end = Some(FetchEnd::Failed(error.clone()));
          report.last_reconnect_error = Some(error);
          replies.push(subscribe(index, delay));
        }
        _ => report.end = Some(FetchEnd::Failed(error)),
      },
    }
  }
  reports
}

enum FollowEvent<E> {
  Reconnecting,
  Reply(Result<SubscriptionEvent, E>),
}

/// Ends `replies` at its first error and drops it there. A pooled view keeps
/// going after it falls behind; dropping it closes its request at once, and
/// a later EOSE cannot hide the values it lost.
fn until_error<T, E>(
  replies: impl Stream<Item = Result<T, E>>,
) -> impl Stream<Item = Result<T, E>> {
  stream::unfold(Some(Box::pin(replies)), |replies| async move {
    let mut replies = replies?;
    let item = replies.next().await?;
    let rest = item.is_ok().then_some(replies);
    Some((item, rest))
  })
}

/// Returns `true` for a failure a new subscription can fix. A stopped socket
/// driver, seen as a refused send or a cancelled connection, stays stopped.
fn worth_reconnecting<P: ParentSignal>(error: &PooledRelayError<RelayOperationError<P>>) -> bool {
  use RelayOperationError as Operation;
  match error {
    PooledRelayError::Lagged { .. } => true,
    PooledRelayError::Removed
    | PooledRelayError::PoolShutdown
    | PooledRelayError::DriverStopped => false,
    PooledRelayError::Relay(error) => match error {
      Operation::Admission(SendError::Stopped) => false,
      Operation::Transport(parent) => !parent.cancelled(),
      Operation::Admission(_)
      | Operation::Lagged { .. }
      | Operation::Timeout { .. }
      | Operation::ReplyViewExhausted => true,
      Operation::InvalidInput(_) | Operation::CapabilityMissing(_) => false,
    },
  }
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
  use super::{Reconnect, RelayFetch, has_unlisted_control, worth_reconnecting};
  use crate::event::Filter;
  use crate::fixtures::{ALICE, CAROL_50, CAROL_2100, NOTE_60, NOW, OLD_41, event, verified};
  use crate::relay::RelayIdentity;
  use crate::store::EventStore;
  use crate::streams::Capacity;
  use std::time::Duration;

  #[test]
  fn clean_report_requires_eose_and_checks_each_refusal() {
    let mut report = RelayFetch::<()>::new("wss://relay.example".parse().unwrap());
    assert!(!report.is_clean());
    report.end = Some(super::FetchEnd::Eose);
    assert!(report.is_clean());
    let refusals: [fn(&mut RelayFetch<()>); 5] = [
      |r| r.invalid = 1,
      |r| r.unmatched = 1,
      |r| r.undecodable = 1,
      |r| r.dropped = 1,
      |r| r.future_dated = 1,
    ];
    for refuse in refusals {
      let mut partial = report.clone();
      refuse(&mut partial);
      assert!(partial.is_complete());
      assert!(!partial.is_clean());
    }
  }

  #[test]
  fn transport_timeout_and_reconnect_history_are_not_current_deadlines() {
    use super::FetchEnd;
    use crate::relay::{PooledRelayError::Relay, RelayOperationError};
    use std::io::ErrorKind;

    let mut report = RelayFetch::new("wss://relay.example".parse().unwrap());
    let transport = Relay(RelayOperationError::Transport(ErrorKind::TimedOut));
    report.end = Some(FetchEnd::Failed(transport));
    assert!(!report.is_timeout());
    assert!(matches!(
      report.end,
      Some(FetchEnd::Failed(Relay(RelayOperationError::Transport(
        ErrorKind::TimedOut
      ))))
    ));
    let duration = Duration::from_secs(3);
    report.last_reconnect_error = Some(Relay(RelayOperationError::Timeout { duration }));
    report.end = None;
    assert!(!report.is_timeout());
    report.end = Some(FetchEnd::Eose);
    assert!(!report.is_timeout());
    assert!(report.is_complete());
    assert!(matches!(
      report.last_reconnect_error,
      Some(Relay(RelayOperationError::Timeout { duration: d })) if d == duration
    ));
  }

  #[test]
  fn reconnect_delays_double_up_to_the_maximum_then_run_out() {
    let second = Duration::from_secs(1);
    let policy = Reconnect::with_backoff(5, second, 5 * second);
    let delays: Vec<_> = (0..6).map(|done| policy.delay(done)).collect();
    let expected = [1, 2, 4, 5, 5].map(|secs| Some(secs * second));
    assert_eq!(delays[..5], expected);
    assert_eq!(delays[5], None);
    assert_eq!(Reconnect::NEVER.delay(0), None);
    let huge = Reconnect::with_backoff(usize::MAX, second, Duration::MAX);
    assert_eq!(huge.delay(200), Some(second.saturating_mul(u32::MAX)));
  }

  #[test]
  fn only_failures_a_new_subscription_can_fix_are_reconnected() {
    use crate::relay::{
      ParentSignal, PooledRelayError as Pooled, RelayCapability, RelayOperationError as Op,
    };
    use crate::streams::SendError;

    /// A connection parent value: dropped, or cancelled because its driver
    /// stopped.
    struct Parent {
      cancelled: bool,
    }
    impl ParentSignal for Parent {
      fn cancelled(&self) -> bool {
        self.cancelled
      }
    }

    let worth = |error: Pooled<Op<Parent>>| worth_reconnecting(&error);
    assert!(worth(Pooled::Lagged { missed: 1 }));
    assert!(worth(Pooled::Relay(Op::Lagged { missed: 1 })));
    let dropped = Parent { cancelled: false };
    assert!(worth(Pooled::Relay(Op::Transport(dropped))));
    assert!(worth(Pooled::Relay(Op::Admission(SendError::NotOpen))));
    assert!(worth(Pooled::Relay(Op::ReplyViewExhausted)));
    let timeout = Op::Timeout {
      duration: Duration::from_secs(1),
    };
    assert!(worth(Pooled::Relay(timeout)));
    assert!(!worth(Pooled::Removed));
    assert!(!worth(Pooled::PoolShutdown));
    assert!(!worth(Pooled::DriverStopped));
    let missing = Op::CapabilityMissing(RelayCapability::Eose);
    assert!(!worth(Pooled::Relay(missing)));
    assert!(!worth(Pooled::Relay(Op::Admission(SendError::Stopped))));
    let cancelled = Parent { cancelled: true };
    assert!(!worth(Pooled::Relay(Op::Transport(cancelled))));
  }

  #[test]
  #[should_panic(expected = "reconnect delay must be non-zero")]
  fn a_zero_reconnect_delay_is_refused() {
    Reconnect::with_backoff(1, Duration::ZERO, Duration::ZERO);
  }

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
