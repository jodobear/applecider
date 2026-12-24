//! The implementation plan's profile trace, run step by step against scripted
//! relays through `fetch_into` and `follow_into`.

use applecider::client::{FetchEnd, Reconnect, RelayFetch, fetch_into, follow_into};
use applecider::relay::{
  PoolConfig, PooledRelay, Relay, RelayCapabilities, RelayEvent, RelayFactory, RelayIdentity,
  RelayMessage, RelayPool, ReqAdmissionError, ReqMode, TypedRelaySocket,
};
use applecider::store::{EventStore, ProfileView, StoreChange};
use applecider::streams::{BoxStream, Driver, SendError, StreamError};
use applecider::{Event, Filter};
use futures_util::{FutureExt, StreamExt, future::BoxFuture};
use std::collections::HashMap;
use std::convert::Infallible;
use std::future::pending;
use std::sync::{
  Arc, Mutex,
  atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_stream::wrappers::BroadcastStream;

// The unit-test fixtures, read through the public API. This file uses a subset.
#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::event::{Event, VerifiedEvent};
}
use fixtures::{ALICE, BOB_50, BROKEN_43, HIGH_42, LOW_42, NOW, OLD_41, event, id, verified};

const R1: &str = "wss://r1.example/";
const R2: &str = "wss://r2.example/";

/// The only parent signal the scripted socket sends: the connection dropped.
#[derive(Clone, Debug)]
struct Parent;
impl applecider::relay::ParentSignal for Parent {
  fn disconnected(&self) -> bool {
    true
  }
}

/// A socket the test drives by hand: it reports each REQ and CLOSE and sends
/// whatever frames the test pushes.
#[derive(Clone)]
struct ManualSocket {
  replies: broadcast::Sender<RelayEvent<Parent>>,
  reqs: mpsc::UnboundedSender<(String, Vec<Filter>)>,
  closed: Arc<Mutex<Vec<String>>>,
  fail_next: Arc<AtomicBool>,
}

impl TypedRelaySocket for ManualSocket {
  type ParentEvent = Parent;

  fn relay_events(&self) -> BoxStream<RelayEvent<Parent>> {
    let replies = BroadcastStream::new(self.replies.subscribe());
    Box::pin(replies.filter_map(|item| async move { item.ok() }))
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    _: ReqMode,
    mut cleanup: applecider::streams::SendCleanup,
  ) -> BoxFuture<'static, Result<applecider::streams::SendCleanup, ReqAdmissionError>> {
    if self.fail_next.swap(false, Ordering::SeqCst) {
      return Box::pin(async { Err(ReqAdmissionError::Transport(SendError::NotOpen)) });
    }
    cleanup.arm();
    let _ = self.reqs.send((id, filters));
    Box::pin(async move { Ok(cleanup) })
  }

  fn close_req(&self, id: String) -> Result<(), SendError> {
    self.closed.lock().unwrap().push(id);
    Ok(())
  }

  fn send_event(
    &self,
    _: Event,
  ) -> BoxFuture<'static, Result<(), applecider::relay::RelaySendError<Self::ParentEvent>>> {
    Box::pin(async { Ok(()) })
  }

  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities::WIRE
  }

  fn shutdown(&self) {}
}

struct ManualFactory(HashMap<String, ManualSocket>);

impl RelayFactory for ManualFactory {
  type Socket = ManualSocket;
  type Error = Infallible;

  fn create(
    &self,
    identity: &RelayIdentity,
    _: &PoolConfig,
  ) -> Result<(Relay<ManualSocket>, Driver), Infallible> {
    let socket = self.0[identity.as_str()].clone();
    Ok((Relay::new(socket), Box::pin(async { Ok(()) })))
  }
}

/// The test's end of one scripted relay.
struct Remote {
  replies: broadcast::Sender<RelayEvent<Parent>>,
  reqs: mpsc::UnboundedReceiver<(String, Vec<Filter>)>,
  closed: Arc<Mutex<Vec<String>>>,
  sub: String,
  fail_next: Arc<AtomicBool>,
}

impl Remote {
  /// Waits for the next REQ and answers it from now on.
  async fn accept(&mut self) -> Vec<Filter> {
    let (id, filters) = tokio::time::timeout(Duration::from_secs(30), self.reqs.recv())
      .await
      .expect("scripted relay never received REQ")
      .expect("REQ sender closed");
    self.sub = id;
    filters
  }

  fn send(&self, event: Event) {
    let id = self.sub.clone();
    let message = RelayMessage::Event { id, event };
    self.replies.send(RelayEvent::Message(message)).unwrap();
  }

  fn close(&self, reason: &str) {
    let message = RelayMessage::Closed {
      id: self.sub.clone(),
      message: reason.into(),
    };
    self.replies.send(RelayEvent::Message(message)).unwrap();
  }

  fn disconnect(&self) {
    self.replies.send(RelayEvent::Parent(Parent)).unwrap();
  }

  fn eose(&self) {
    let message = RelayMessage::Eose {
      id: self.sub.clone(),
    };
    self.replies.send(RelayEvent::Message(message)).unwrap();
  }
}

type ScriptedRelays = (
  Vec<PooledRelay<ManualSocket>>,
  Vec<Remote>,
  applecider::relay::PoolDriver<ManualSocket>,
);

/// Keep the aggregate driver alive while the test drives its sockets by hand.
fn relays(urls: &[&str]) -> ScriptedRelays {
  relays_with(urls, PoolConfig::default())
}

fn relays_with(urls: &[&str], config: PoolConfig) -> ScriptedRelays {
  buffered_relays(urls, config, 16)
}

fn buffered_relays(urls: &[&str], config: PoolConfig, capacity: usize) -> ScriptedRelays {
  let (factory, remotes) = scripted_sockets(urls, capacity);
  let (pool, _driver) = RelayPool::new(factory, config).unwrap();
  let pooled = urls.iter().map(|url| pool.relay(url).unwrap()).collect();
  (pooled, remotes, _driver)
}

fn scripted_sockets(urls: &[&str], capacity: usize) -> (ManualFactory, Vec<Remote>) {
  let mut sockets = HashMap::new();
  let mut remotes = Vec::new();
  for url in urls {
    let (replies, _) = broadcast::channel(capacity);
    let (reqs_tx, reqs) = mpsc::unbounded_channel();
    let closed = Arc::new(Mutex::new(Vec::new()));
    let fail_next = Arc::new(AtomicBool::new(false));
    let socket = ManualSocket {
      replies: replies.clone(),
      reqs: reqs_tx,
      closed: Arc::clone(&closed),
      fail_next: fail_next.clone(),
    };
    sockets.insert((*url).to_owned(), socket);
    let sub = String::new();
    remotes.push(Remote {
      replies,
      reqs,
      closed,
      sub,
      fail_next,
    });
  }
  (ManualFactory(sockets), remotes)
}

// Exceeds every intended request/backoff delay in these traces. A missing
// REQ or lost terminal reply must fail instead of hanging mutation checks.
async fn bounded_trace<T>(trace: impl Future<Output = T>) -> T {
  tokio::time::timeout(Duration::from_secs(30), trace)
    .await
    .expect("scripted trace stalled")
}

fn alice_profiles() -> Filter {
  serde_json::from_value(serde_json::json!({ "authors": [ALICE], "kinds": [0] })).unwrap()
}

/// HIGH_42's ID with altered content.
fn forged_high() -> Event {
  let mut forged = event(HIGH_42);
  forged.content = r#"{"name":"mallory"}"#.into();
  forged
}

fn current_id(view: &ProfileView) -> String {
  view.current.as_ref().unwrap().as_event().id.clone()
}

/// The next store change as (event, newly credited relay, profile changed).
async fn next_change(
  changes: &mut BoxStream<Result<StoreChange, StreamError>>,
) -> (String, Option<String>, bool) {
  let change = changes.next().await.unwrap().unwrap();
  let relay = change.relay.map(|relay| relay.as_str().to_owned());
  (change.id, relay, change.outcome.profile_changed)
}

fn seen_on(store: &EventStore, json: &str) -> Vec<String> {
  let relays = store.seen_on(&id(json)).unwrap();
  relays.iter().map(|r| r.as_str().to_owned()).collect()
}

fn ends<E>(reports: &[RelayFetch<E>]) -> Vec<(&str, bool, usize, usize)> {
  reports
    .iter()
    .map(|r| (r.relay.as_str(), r.is_complete(), r.invalid, r.unmatched))
    .collect()
}

/// Runs the finite trace with `first` and `second` as the two time-42
/// versions R1 sends, in that order. R2 sends HIGH_42 either way.
async fn finite_trace(first: &str, second: &str) -> EventStore {
  let (pooled, mut remotes, _driver) = relays(&[R1, R2]);
  let mut store = EventStore::new();
  store.insert(verified(OLD_41), None, NOW);
  let (_, mut changes) = store.changes();
  let mut watch = store.watch_profile(ALICE).unwrap();

  let opened = watch.next().await.unwrap();
  assert_eq!(current_id(&opened), id(OLD_41));
  assert_eq!(
    store
      .profile(ALICE)
      .unwrap()
      .current()
      .unwrap()
      .as_event()
      .id,
    id(OLD_41)
  );

  let timeout = Duration::from_secs(5);
  let filters = [alice_profiles()];
  let fetch = fetch_into(&mut store, &pooled, &filters, timeout, NOW, pending());
  let script = async {
    let [r1, r2] = &mut remotes[..] else {
      unreachable!()
    };
    r1.accept().await;
    r2.accept().await;

    // Neither a forged copy of H nor Bob's valid profile changes anything.
    r1.send(forged_high());
    r1.send(event(BOB_50));
    r2.send(event(HIGH_42));
    assert_eq!(
      next_change(&mut changes).await,
      (id(HIGH_42), Some(R2.into()), true)
    );
    assert_eq!(current_id(&watch.next().await.unwrap()), id(HIGH_42));

    r1.send(event(first));
    let credited = next_change(&mut changes).await;
    assert_eq!(credited, (id(first), Some(R1.into()), first == LOW_42));

    r1.send(event(second));
    let credited = next_change(&mut changes).await;
    assert_eq!(credited, (id(second), Some(R1.into()), second == LOW_42));
    assert_eq!(current_id(&watch.next().await.unwrap()), id(LOW_42));

    // The older profile adds a sighting but cannot roll the profile back.
    r2.send(event(OLD_41));
    assert_eq!(
      next_change(&mut changes).await,
      (id(OLD_41), Some(R2.into()), false)
    );
    assert!(watch.next().now_or_never().is_none());

    r1.eose();
  };
  let (reports, ()) = bounded_trace(async { tokio::join!(fetch, script) }).await;

  assert_eq!(ends(&reports), [(R1, true, 1, 1), (R2, false, 0, 0)]);
  assert!(matches!(reports[1].end, Some(FetchEnd::Failed(_))));
  store
}

#[tokio::test(start_paused = true)]
async fn finite_trace_converges_in_either_order() {
  let forward = finite_trace(HIGH_42, LOW_42).await;
  let reversed = finite_trace(LOW_42, HIGH_42).await;
  for store in [&forward, &reversed] {
    let current = store.profile(ALICE).unwrap().current().unwrap();
    assert_eq!(current.as_event().id, id(LOW_42));
    assert_eq!(seen_on(store, HIGH_42), [R1, R2]);
    assert_eq!(seen_on(store, LOW_42), [R1]);
    assert_eq!(seen_on(store, OLD_41), [R2]);
    assert_eq!(store.len(), 3);
  }
}

#[tokio::test(start_paused = true)]
async fn follow_advances_after_eose_and_closes_on_stop() {
  let (pooled, mut remotes, _driver) = relays(&[R1]);
  let mut store = EventStore::new();
  store.insert(verified(OLD_41), None, NOW);
  let mut watch = store.watch_profile(ALICE).unwrap();
  assert_eq!(current_id(&watch.next().await.unwrap()), id(OLD_41));

  let (stop_tx, stop) = oneshot::channel::<()>();
  let filters = [alice_profiles()];
  let follow = follow_into(
    &mut store,
    &pooled,
    &filters,
    Reconnect::NEVER,
    || NOW,
    async {
      let _ = stop.await;
    },
  );
  let script = async {
    let r1 = &mut remotes[0];
    r1.accept().await;
    r1.send(event(HIGH_42));
    assert_eq!(current_id(&watch.next().await.unwrap()), id(HIGH_42));
    r1.eose();

    // A signed profile with unreadable content still becomes current.
    r1.send(event(BROKEN_43));
    let view = watch.next().await.unwrap();
    assert_eq!(current_id(&view), id(BROKEN_43));
    stop_tx.send(()).unwrap();
  };
  let (reports, ()) = bounded_trace(async { tokio::join!(follow, script) }).await;

  assert_eq!(ends(&reports), [(R1, true, 0, 0)]);
  assert_eq!(reports[0].accepted, 2);
  // The pool releases the shared subscription on its own task. Sleeping lets
  // paused time advance, so the timeout can fire.
  let closed = async {
    while remotes[0].closed.lock().unwrap().is_empty() {
      tokio::time::sleep(Duration::from_millis(1)).await;
    }
  };
  tokio::time::timeout(Duration::from_secs(1), closed)
    .await
    .unwrap();
  assert_eq!(*remotes[0].closed.lock().unwrap(), [remotes[0].sub.clone()]);
  let slot = store.profile(ALICE).unwrap();
  assert_eq!(slot.current().unwrap().as_event().id, id(BROKEN_43));
  assert!(slot.content().unwrap().is_err());
  assert_eq!(seen_on(&store, BROKEN_43), [R1]);
}

#[tokio::test]
async fn profile_navigation_reuses_cached_projection_without_stopping_sibling() {
  let mut store = EventStore::new();
  store.insert(verified(OLD_41), None, NOW);
  store.insert(verified(BOB_50), None, NOW);
  let bob = event(BOB_50).pubkey;
  let mut cli = store.watch_profile(ALICE).unwrap();
  let mut tui = store.watch_profile(&bob).unwrap();
  assert_eq!(current_id(&cli.next().await.unwrap()), id(OLD_41));
  assert_eq!(current_id(&tui.next().await.unwrap()), id(BOB_50));
  drop(tui);
  let mut tui = store.watch_profile(ALICE).unwrap();
  assert_eq!(current_id(&tui.next().await.unwrap()), id(OLD_41));
  store.insert(verified(HIGH_42), None, NOW);
  assert_eq!(current_id(&cli.next().await.unwrap()), id(HIGH_42));
  assert_eq!(current_id(&tui.next().await.unwrap()), id(HIGH_42));
  drop(tui);
  store.insert(verified(LOW_42), None, NOW);
  assert_eq!(current_id(&cli.next().await.unwrap()), id(LOW_42));
  let mut tui = store.watch_profile(&bob).unwrap();
  assert_eq!(current_id(&tui.next().await.unwrap()), id(BOB_50));
  drop(tui);
  drop(cli);
  assert_eq!(
    store
      .profile(ALICE)
      .unwrap()
      .current()
      .unwrap()
      .as_event()
      .id,
    id(LOW_42)
  );
}

#[tokio::test(start_paused = true)]
async fn dropping_one_view_preserves_live_sibling() {
  let (pooled, mut remotes, _driver) = relays(&[R1]);
  let mut store = EventStore::new();
  let bob = event(BOB_50).pubkey;
  let mut bob_view = store.watch_profile(&bob).unwrap();
  let mut alice_view = store.watch_profile(ALICE).unwrap();
  assert!(bob_view.next().await.unwrap().current.is_none());
  assert!(alice_view.next().await.unwrap().current.is_none());
  let (_, mut changes) = store.changes();
  let filters = [
    alice_profiles(),
    serde_json::from_value(serde_json::json!({
      "authors": [bob], "kinds": [0]
    }))
    .unwrap(),
  ];
  let (stop_tx, stop) = oneshot::channel::<()>();
  let follow = follow_into(
    &mut store,
    &pooled,
    &filters,
    Reconnect::NEVER,
    || NOW,
    async {
      stop.await.unwrap();
    },
  );
  let script = async {
    let remote = &mut remotes[0];
    remote.accept().await;
    remote.send(event(BOB_50));
    assert_eq!(current_id(&bob_view.next().await.unwrap()), id(BOB_50));
    assert_eq!(
      next_change(&mut changes).await,
      (id(BOB_50), Some(R1.into()), true)
    );
    remote.send(event(OLD_41));
    assert_eq!(current_id(&alice_view.next().await.unwrap()), id(OLD_41));
    assert_eq!(
      next_change(&mut changes).await,
      (id(OLD_41), Some(R1.into()), true)
    );
    remote.eose();
    // FIFO ingestion of this event proves EOSE was processed before the drop.
    remote.send(event(HIGH_42));
    assert_eq!(current_id(&alice_view.next().await.unwrap()), id(HIGH_42));
    assert_eq!(
      next_change(&mut changes).await,
      (id(HIGH_42), Some(R1.into()), true)
    );
    drop(bob_view);
    remote.send(event(LOW_42));
    assert_eq!(current_id(&alice_view.next().await.unwrap()), id(LOW_42));
    assert_eq!(
      next_change(&mut changes).await,
      (id(LOW_42), Some(R1.into()), true)
    );
    // Local views own no network demand; the single follow remains active.
    assert!(remote.closed.lock().unwrap().is_empty());
    assert!(remote.reqs.try_recv().is_err());
    stop_tx.send(()).unwrap();
  };
  let (reports, ()) = bounded_trace(async { tokio::join!(follow, script) }).await;
  assert_eq!(ends(&reports), [(R1, true, 0, 0)]);
  assert_eq!(
    (
      reports[0].accepted,
      reports[0].dropped,
      reports[0].future_dated,
      reports[0].reconnects
    ),
    (4, 0, 0, 0)
  );
  for json in [BOB_50, OLD_41, HIGH_42, LOW_42] {
    assert_eq!(seen_on(&store, json), [R1]);
  }
  assert_eq!((store.len(), store.revision()), (4, 4));
  assert_eq!(
    store
      .profile(ALICE)
      .unwrap()
      .current()
      .unwrap()
      .as_event()
      .id,
    id(LOW_42)
  );
  assert_eq!(
    store
      .profile(&bob)
      .unwrap()
      .current()
      .unwrap()
      .as_event()
      .id,
    id(BOB_50)
  );
  // Sleeping yields to the pool cancellation worker while paused time still
  // advances the timeout if CLOSE never arrives.
  tokio::time::timeout(Duration::from_secs(1), async {
    while remotes[0].closed.lock().unwrap().is_empty() {
      tokio::time::sleep(Duration::from_millis(1)).await;
    }
  })
  .await
  .unwrap();
  assert_eq!(*remotes[0].closed.lock().unwrap(), [remotes[0].sub.clone()]);
  assert!(remotes[0].reqs.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn follow_returns_once_every_relay_closed_or_failed() {
  let (pooled, mut remotes, _driver) = relays(&[R1, R2]);
  let mut store = EventStore::new();
  let filters = [alice_profiles()];
  let follow = follow_into(
    &mut store,
    &pooled,
    &filters,
    Reconnect::NEVER,
    || NOW,
    pending(),
  );
  let script = async {
    let [r1, r2] = &mut remotes[..] else {
      unreachable!()
    };
    r1.accept().await;
    r2.accept().await;
    r1.eose();
    r1.close("rate-limited: slow down");
    r2.send(event(OLD_41));
    r2.disconnect();
  };
  let (reports, ()) = bounded_trace(async { tokio::join!(follow, script) }).await;

  assert_eq!(ends(&reports), [(R1, false, 0, 0), (R2, false, 0, 0)]);
  assert!(matches!(
    &reports[0].end,
    Some(FetchEnd::Closed { message }) if message == "rate-limited: slow down"
  ));
  assert!(matches!(reports[1].end, Some(FetchEnd::Failed(_))));
  assert_eq!(reports[1].accepted, 1);
  assert_eq!(seen_on(&store, OLD_41), [R2]);
}

#[tokio::test(start_paused = true)]
async fn follow_reconnects_failed_relays_after_a_delay_but_not_closed_ones() {
  let (pooled, mut remotes, _driver) = relays(&[R1, R2]);
  let mut store = EventStore::new();
  let filters = [alice_profiles()];
  let second = Duration::from_secs(1);
  let reconnect = Reconnect::with_backoff(2, second, 10 * second);
  let follow = follow_into(&mut store, &pooled, &filters, reconnect, || NOW, pending());
  let script = async {
    let [r1, r2] = &mut remotes[..] else {
      unreachable!()
    };
    r1.accept().await;
    r2.accept().await;
    r2.close("blocked: not allowed");

    // Waits for R1's next REQ and returns how long it took.
    async fn reconnected(r1: &mut Remote) -> Duration {
      let lost = tokio::time::Instant::now();
      let first = r1.sub.clone();
      r1.accept().await;
      assert_ne!(r1.sub, first);
      lost.elapsed()
    }

    // Three outages, more than the budget of two. Each one ends with an EOSE
    // on the new subscription, so the count and the delay start over.
    for _ in 0..3 {
      r1.send(event(OLD_41));
      r1.eose();
      r1.disconnect();
      assert_eq!(reconnected(r1).await, second);
    }
    // Failures in a row with no EOSE double the delay, then use up the
    // budget.
    r1.send(event(HIGH_42));
    r1.disconnect();
    assert_eq!(reconnected(r1).await, 2 * second);
    r1.disconnect();
  };
  let (reports, ()) = bounded_trace(async { tokio::join!(follow, script) }).await;

  // R1 reconnected four times and then failed; R2 refused and was left alone.
  let [r1, r2] = &reports[..] else {
    unreachable!()
  };
  assert_eq!(r1.reconnects, 4);
  assert!(r1.last_reconnect_error.is_some());
  assert!(matches!(r1.end, Some(FetchEnd::Failed(_))));
  assert_eq!(r1.accepted, 4);
  assert_eq!(r2.reconnects, 0);
  assert!(matches!(&r2.end, Some(FetchEnd::Closed { .. })));
  assert!(remotes[1].reqs.try_recv().is_err());
  assert_eq!(store.len(), 2);
  assert_eq!(seen_on(&store, HIGH_42), [R1]);
}

#[tokio::test(start_paused = true)]
async fn a_lagging_subscription_is_closed_before_its_reconnect() {
  // A view of two values cannot hold a burst of eight events.
  let config = PoolConfig::default().with_operation_capacity(2);
  let (pooled, mut remotes, _driver) = relays_with(&[R1], config);
  let mut store = EventStore::new();
  let filters = [alice_profiles()];
  let second = Duration::from_secs(1);
  let reconnect = Reconnect::with_backoff(1, second, second);
  let (stop_tx, stop) = oneshot::channel::<()>();
  let stop = async {
    let _ = stop.await;
  };
  let follow = follow_into(&mut store, &pooled, &filters, reconnect, || NOW, stop);
  let script = async {
    let r1 = &mut remotes[0];
    r1.accept().await;
    let lagged = r1.sub.clone();
    // A burst, then silence: the lag alone must close the old subscription.
    for _ in 0..8 {
      r1.send(event(OLD_41));
    }
    r1.accept().await;
    assert_eq!(*r1.closed.lock().unwrap(), [lagged]);
    r1.send(event(HIGH_42));
    tokio::time::sleep(second).await;
    stop_tx.send(()).unwrap();
  };
  let (reports, ()) = bounded_trace(async { tokio::join!(follow, script) }).await;

  let report = &reports[0];
  assert_eq!(report.reconnects, 1);
  assert!(report.end.is_none(), "{:?}", report.end);
  assert!(remotes[0].reqs.try_recv().is_err());
  assert_eq!(seen_on(&store, HIGH_42), [R1]);
}

#[tokio::test(start_paused = true)]
async fn closed_at_capacity_one_never_reconnects() {
  let config = PoolConfig::default()
    .with_operation_capacity(1)
    .with_retry_attempts(1);
  let (pooled, mut remotes, _driver) = relays_with(&[R1], config);
  let mut store = EventStore::new();
  let filters = [alice_profiles()];
  let second = Duration::from_secs(1);
  let reconnect = Reconnect::with_backoff(1, second, second);
  let follow = follow_into(&mut store, &pooled, &filters, reconnect, || NOW, pending());
  let script = async {
    let remote = &mut remotes[0];
    remote.accept().await;
    remote.close("blocked: not allowed");
    tokio::time::sleep(2 * second).await;
    assert!(remote.reqs.try_recv().is_err(), "CLOSED caused another REQ");
  };
  let (reports, ()) = tokio::time::timeout(Duration::from_secs(5), async {
    bounded_trace(async { tokio::join!(follow, script) }).await
  })
  .await
  .expect("CLOSED did not finish follow");
  let [report] = &reports[..] else {
    panic!("expected one relay")
  };
  assert_eq!(report.reconnects, 0);
  assert!(report.last_reconnect_error.is_none());
  assert!(matches!(&report.end,
    Some(FetchEnd::Closed { message }) if message == "blocked: not allowed"));
  assert_eq!(report.accepted, 0);
  assert_eq!(store.revision(), 0);
}

#[tokio::test(start_paused = true)]
async fn stop_during_backoff_counts_no_retry() {
  let (pooled, mut remotes, _driver) = relays(&[R1]);
  let mut store = EventStore::new();
  let filters = [alice_profiles()];
  let second = Duration::from_secs(1);
  let (stop_tx, stop) = oneshot::channel::<()>();
  let follow = follow_into(
    &mut store,
    &pooled,
    &filters,
    Reconnect::with_backoff(1, second, second),
    || NOW,
    async {
      let _ = stop.await;
    },
  );
  let script = async {
    let remote = &mut remotes[0];
    remote.accept().await;
    remote.disconnect();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(remote.reqs.try_recv().is_err());
    stop_tx.send(()).unwrap();
  };
  let (reports, ()) = bounded_trace(async { tokio::join!(follow, script) }).await;
  assert_eq!(reports[0].reconnects, 0);
  assert!(reports[0].last_reconnect_error.is_some());
  assert!(!reports[0].is_complete());
  assert!(matches!(reports[0].end, Some(FetchEnd::Failed(_))));
}

#[tokio::test(start_paused = true)]
async fn stop_ready_at_retry_deadline_starts_no_attempt() {
  let (pooled, mut remotes, _driver) = relays(&[R1]);
  let mut store = EventStore::new();
  let filters = [alice_profiles()];
  let second = Duration::from_secs(1);
  let (stop_tx, stop) = oneshot::channel::<()>();
  let mut follow = Box::pin(follow_into(
    &mut store,
    &pooled,
    &filters,
    Reconnect::with_backoff(1, second, second),
    || NOW,
    async {
      let _ = stop.await;
    },
  ));
  assert!(follow.as_mut().now_or_never().is_none());
  remotes[0].accept().await;
  remotes[0].disconnect();
  tokio::task::yield_now().await;
  assert!(follow.as_mut().now_or_never().is_none());
  tokio::time::advance(second).await;
  stop_tx.send(()).unwrap();
  let reports = follow.await;
  assert_eq!(reports[0].reconnects, 0);
  assert!(reports[0].last_reconnect_error.is_some());
  assert!(matches!(reports[0].end, Some(FetchEnd::Failed(_))));
  assert!(remotes[0].reqs.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn reconnect_failed_open_counts_started_attempt() {
  let (pooled, mut remotes, _driver) = relays(&[R1]);
  let mut store = EventStore::new();
  let filters = [alice_profiles()];
  let second = Duration::from_secs(1);
  let follow = follow_into(
    &mut store,
    &pooled,
    &filters,
    Reconnect::with_backoff(1, second, second),
    || NOW,
    pending(),
  );
  let script = async {
    remotes[0].accept().await;
    remotes[0].fail_next.store(true, Ordering::SeqCst);
    remotes[0].disconnect();
  };
  let (reports, ()) = bounded_trace(async { tokio::join!(follow, script) }).await;
  assert_eq!(reports[0].reconnects, 1);
  assert!(matches!(
    reports[0].end,
    Some(FetchEnd::Failed(
      applecider::relay::PooledRelayError::Relay(
        applecider::relay::RelayOperationError::Admission(SendError::NotOpen)
      )
    ))
  ));
  assert!(remotes[0].reqs.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn sibling_eose_does_not_reset_failed_relays_retry_budget() {
  let (pooled, mut remotes, _driver) = relays(&[R1, R2]);
  let mut store = EventStore::new();
  let (_, mut changes) = store.changes();
  let filters = [alice_profiles()];
  let second = Duration::from_secs(1);
  let follow = follow_into(
    &mut store,
    &pooled,
    &filters,
    Reconnect::with_backoff(1, second, second),
    || NOW,
    pending(),
  );
  let script = async {
    let [r1, r2] = &mut remotes[..] else {
      unreachable!()
    };
    r1.accept().await;
    r2.accept().await;
    r1.disconnect();
    r1.accept().await;
    r2.eose();
    r2.send(event(OLD_41));
    // Ingestion is a barrier: R2's ordered EOSE was processed before R1 fails.
    assert_eq!(next_change(&mut changes).await.0, id(OLD_41));
    r2.close("done");
    r1.disconnect();
  };
  let (reports, ()) = bounded_trace(async { tokio::join!(follow, script) }).await;
  assert_eq!(reports[0].reconnects, 1);
  assert!(matches!(reports[0].end, Some(FetchEnd::Failed(_))));
  assert_eq!(reports[1].reconnects, 0);
  assert!(remotes[0].reqs.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn reconnect_retains_immediate_pool_shutdown_error() {
  let (replies, _) = broadcast::channel(16);
  let (reqs_tx, reqs) = mpsc::unbounded_channel();
  let closed = Arc::new(Mutex::new(Vec::new()));
  let fail_next = Arc::new(AtomicBool::new(false));
  let socket = ManualSocket {
    replies: replies.clone(),
    reqs: reqs_tx,
    closed: closed.clone(),
    fail_next: fail_next.clone(),
  };
  let (pool, _driver) = RelayPool::new(
    ManualFactory(HashMap::from([(R1.to_owned(), socket)])),
    PoolConfig::default(),
  )
  .unwrap();
  let pooled = [pool.relay(R1).unwrap()];
  let mut remote = Remote {
    replies,
    reqs,
    closed,
    sub: String::new(),
    fail_next,
  };
  let mut store = EventStore::new();
  let filters = [alice_profiles()];
  let second = Duration::from_secs(1);
  let mut follow = Box::pin(follow_into(
    &mut store,
    &pooled,
    &filters,
    Reconnect::with_backoff(2, second, second),
    || NOW,
    pending(),
  ));
  assert!(follow.as_mut().now_or_never().is_none());
  remote.accept().await;
  remote.disconnect();
  tokio::task::yield_now().await;
  assert!(follow.as_mut().now_or_never().is_none());
  pool.shutdown();
  tokio::time::advance(second).await;
  // The retry's first child poll fails synchronously in the pooled guard.
  // Its ready error must survive the start notification, without another REQ.
  let reports = follow
    .as_mut()
    .now_or_never()
    .expect("immediate error was lost");
  assert_eq!(reports[0].reconnects, 1);
  assert!(matches!(
    reports[0].end,
    Some(FetchEnd::Failed(
      applecider::relay::PooledRelayError::PoolShutdown
    ))
  ));
  assert!(remote.reqs.try_recv().is_err());
}

#[path = "profile_trace/sdk.rs"]
mod sdk;

#[test]
fn lag_rebuild_discovers_unknown_ids() {
  use applecider::streams::Capacity;
  use std::collections::BTreeMap;
  type Projection = BTreeMap<String, (serde_json::Value, Vec<String>, Option<String>)>;

  // No prior IDs or author list: discovery comes entirely from public rows.
  fn recover(store: &EventStore) -> (u64, BoxStream<Result<StoreChange, StreamError>>, Projection) {
    let (revision, changes) = store.changes();
    let rows = store
      .entries()
      .map(|(event, sightings)| {
        let raw = event.as_event();
        let current = store
          .profile(&raw.pubkey)
          .and_then(|slot| slot.current())
          .map(|current| current.as_event().id.clone());
        (
          raw.id.clone(),
          (
            serde_json::to_value(raw).unwrap(),
            sightings
              .iter()
              .map(|relay| relay.as_str().to_owned())
              .collect(),
            current,
          ),
        )
      })
      .collect();
    (revision, changes, rows)
  }
  fn expected(rows: &[(&str, &[&str], Option<&str>)]) -> Projection {
    rows
      .iter()
      .map(|(json, sightings, current)| {
        (
          id(json),
          (
            serde_json::from_str(json).unwrap(),
            sightings.iter().map(|r| (*r).to_owned()).collect(),
            current.map(id),
          ),
        )
      })
      .collect()
  }
  fn change(changes: &mut BoxStream<Result<StoreChange, StreamError>>) -> StoreChange {
    changes.next().now_or_never().unwrap().unwrap().unwrap()
  }
  let mut store = EventStore::new().with_event_capacity(Capacity::new(3).unwrap());
  store.set_change_capacity(1).unwrap();
  let (revision, mut changes, rows) = recover(&store);
  assert_eq!(revision, 0);
  assert!(rows.is_empty());
  for (json, source) in [
    (HIGH_42, Some(R1)),
    (OLD_41, None),
    (BOB_50, Some(R1)),
    (fixtures::CAROL_50, Some(R2)),
  ] {
    store.insert(
      verified(json),
      source.map(|r| RelayIdentity::try_new(r).unwrap()),
      NOW,
    );
  }
  assert_eq!(
    changes.next().now_or_never().unwrap().unwrap(),
    Err(StreamError::Lagged { missed: 3 })
  );
  let (revision, mut changes, mut rows) = recover(&store);
  assert_eq!(revision, 4);
  assert_eq!(
    rows,
    expected(&[
      (OLD_41, &[], None),
      (BOB_50, &[R1], Some(BOB_50)),
      (fixtures::CAROL_50, &[R2], Some(fixtures::CAROL_50))
    ])
  );
  assert_eq!(
    store
      .profiles_of(ALICE)
      .map(|e| e.as_event().id.clone())
      .collect::<Vec<_>>(),
    [id(OLD_41)]
  );

  store.insert(
    verified(BOB_50),
    Some(RelayIdentity::try_new(R2).unwrap()),
    NOW,
  );
  let next = change(&mut changes);
  assert_eq!(next.revision, revision + 1);
  assert_eq!(next.id, id(BOB_50));
  assert_eq!(next.relay.as_ref().unwrap().as_str(), R2);
  assert!(!next.outcome.stored && next.outcome.sighted && !next.outcome.profile_changed);
  assert!(next.evicted.is_empty());
  rows.get_mut(&next.id).unwrap().1.push(R2.into());
  assert_eq!(rows, recover(&store).2);

  store.insert(
    verified(LOW_42),
    Some(RelayIdentity::try_new(R1).unwrap()),
    NOW,
  );
  store.insert(
    verified(BROKEN_43),
    Some(RelayIdentity::try_new(R2).unwrap()),
    NOW,
  );
  assert_eq!(
    changes.next().now_or_never().unwrap().unwrap(),
    Err(StreamError::Lagged { missed: 1 })
  );
  let (revision, mut changes, mut rows) = recover(&store);
  assert_eq!(revision, 7);
  assert_eq!(
    rows,
    expected(&[
      (fixtures::CAROL_50, &[R2], Some(fixtures::CAROL_50)),
      (LOW_42, &[R1], Some(BROKEN_43)),
      (BROKEN_43, &[R2], Some(BROKEN_43))
    ])
  );
  assert!(store.profile(ALICE).unwrap().content().unwrap().is_err());
  assert_eq!(
    store
      .profiles_of(ALICE)
      .map(|e| e.as_event().id.clone())
      .collect::<Vec<_>>(),
    [id(BROKEN_43), id(LOW_42)]
  );

  store.insert(
    verified(LOW_42),
    Some(RelayIdentity::try_new(R2).unwrap()),
    NOW,
  );
  let next = change(&mut changes);
  assert_eq!(next.revision, revision + 1);
  assert_eq!(next.id, id(LOW_42));
  assert_eq!(next.relay.as_ref().unwrap().as_str(), R2);
  assert!(!next.outcome.stored && next.outcome.sighted && !next.outcome.profile_changed);
  assert!(next.evicted.is_empty());
  rows.get_mut(&next.id).unwrap().1.push(R2.into());
  assert_eq!(
    rows,
    expected(&[
      (fixtures::CAROL_50, &[R2], Some(fixtures::CAROL_50)),
      (LOW_42, &[R1, R2], Some(BROKEN_43)),
      (BROKEN_43, &[R2], Some(BROKEN_43))
    ])
  );
  assert_eq!(rows, recover(&store).2);
  assert!(changes.next().now_or_never().is_none());
}
