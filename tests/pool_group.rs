//! Black-box adversarial checks for the public pool and group contracts.

use applecider::relay::{
  DynamicRelayGroup, GroupConfig, GroupOperationError, GroupRelayError, GroupRequestCondition,
  GroupRequestOptions, PoolDriver, Relay, RelayCapabilities, RelayEvent, RelayFactory, RelayGroup,
  RelayIdentity, RelayMessage, RelayPool, ReqAdmissionError, ReqMode, RequestEvent,
  TypedRelaySocket, all_conditions,
};
use applecider::streams::{BoxStream, Driver, OperationSpec, SendError};
use applecider::{Event, Filter};
use futures_util::{FutureExt, StreamExt, future::BoxFuture};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;

#[test]
fn fixed_group_default_error_implements_error() {
  fn assert_error<E: std::error::Error>() {}
  fn fixed_error<T, L>(_: OperationSpec<T, GroupOperationError<Infallible>, L>) {}

  assert_error::<GroupOperationError>();
  let (pool, _, _, _driver) = pool(None);
  let group = RelayGroup::new(pool, []).unwrap();
  fixed_error(group.subscribe(vec![Filter::default()]));
  fixed_error(group.request(vec![Filter::default()]));
  fixed_error(group.publish(Event {
    id: "id".into(),
    pubkey: "author".into(),
    created_at: 1,
    kind: 1,
    tags: vec![],
    content: String::new(),
    sig: "sig".into(),
  }));
}

#[derive(Clone, Debug)]
struct Parent;
impl applecider::relay::ParentSignal for Parent {}

#[derive(Clone)]
struct TestSocket {
  events: broadcast::Sender<RelayEvent<Parent>>,
  requests: Arc<AtomicUsize>,
  closes: Arc<AtomicUsize>,
  send_eose: bool,
  publications: Arc<AtomicUsize>,
}

impl TypedRelaySocket for TestSocket {
  type ParentEvent = Parent;

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    Box::pin(
      BroadcastStream::new(self.events.subscribe()).filter_map(|item| async move { item.ok() }),
    )
  }

  fn send_req(
    &self,
    id: String,
    _: Vec<Filter>,
    _: ReqMode,
    mut cleanup: applecider::streams::SendCleanup,
  ) -> BoxFuture<'static, Result<applecider::streams::SendCleanup, ReqAdmissionError>> {
    let events = self.events.clone();
    let requests = Arc::clone(&self.requests);
    let send_eose = self.send_eose;
    Box::pin(async move {
      cleanup.arm();
      requests.fetch_add(1, Ordering::SeqCst);
      tokio::task::yield_now().await;
      if send_eose {
        let _ = events.send(RelayEvent::Message(RelayMessage::Eose { id }));
      }
      Ok(cleanup)
    })
  }

  fn close_req(&self, _: String) -> Result<(), SendError> {
    self.closes.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
  fn send_event(
    &self,
    _: Event,
  ) -> BoxFuture<'static, Result<(), applecider::relay::RelaySendError<Self::ParentEvent>>> {
    self.publications.fetch_add(1, Ordering::SeqCst);
    Box::pin(async { Ok(()) })
  }
  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities::WIRE
  }
  fn shutdown(&self) {}
}

#[derive(Clone)]
struct TestFactory {
  publications: Arc<AtomicUsize>,
  creates: Arc<AtomicUsize>,
  requests: Arc<AtomicUsize>,
  closes: Arc<AtomicUsize>,
  fail: Option<RelayIdentity>,
  silent: Option<RelayIdentity>,
}

/// Test-only lease that makes membership-view cancellation observable without
/// peeking into a group's private shared state.
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

#[derive(Clone, Debug)]
struct MembershipError;

impl std::fmt::Display for MembershipError {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str("membership failed")
  }
}

impl std::error::Error for MembershipError {}

#[derive(Clone)]
struct SilentFactory {
  creates: Arc<AtomicUsize>,
  requests: Arc<AtomicUsize>,
  closes: Arc<AtomicUsize>,
  send_eose: bool,
}

#[derive(Clone)]
struct BurstFactory {
  event_count: usize,
}

impl RelayFactory for BurstFactory {
  type Socket = BurstSocket;
  type Error = Infallible;

  fn create(
    &self,
    _: &RelayIdentity,
    _: &applecider::relay::PoolConfig,
  ) -> Result<(Relay<BurstSocket>, Driver), Infallible> {
    let (events, _) = broadcast::channel(64);
    Ok((
      Relay::new(BurstSocket {
        events,
        event_count: self.event_count,
      }),
      Box::pin(async { Ok(()) }),
    ))
  }
}

#[derive(Clone)]
struct BurstSocket {
  events: broadcast::Sender<RelayEvent<Parent>>,
  event_count: usize,
}

impl TypedRelaySocket for BurstSocket {
  type ParentEvent = Parent;

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    Box::pin(
      BroadcastStream::new(self.events.subscribe()).filter_map(|item| async move { item.ok() }),
    )
  }

  fn send_req(
    &self,
    id: String,
    _: Vec<Filter>,
    _: ReqMode,
    mut cleanup: applecider::streams::SendCleanup,
  ) -> BoxFuture<'static, Result<applecider::streams::SendCleanup, ReqAdmissionError>> {
    let events = self.events.clone();
    let event_count = self.event_count;
    Box::pin(async move {
      cleanup.arm();
      tokio::task::yield_now().await;
      for _ in 0..event_count {
        let _ = events.send(RelayEvent::Message(RelayMessage::Event {
          id: id.clone(),
          event: Event {
            id: "duplicate-event".into(),
            pubkey: "author".into(),
            created_at: 1,
            kind: 1,
            tags: vec![],
            content: "burst".into(),
            sig: "signature".into(),
          },
        }));
      }
      let _ = events.send(RelayEvent::Message(RelayMessage::Eose { id }));
      Ok(cleanup)
    })
  }

  fn close_req(&self, _: String) -> Result<(), SendError> {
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

impl RelayFactory for SilentFactory {
  type Socket = TestSocket;
  type Error = FactoryError;

  fn create(
    &self,
    _: &RelayIdentity,
    _: &applecider::relay::PoolConfig,
  ) -> Result<(Relay<TestSocket>, Driver), FactoryError> {
    self.creates.fetch_add(1, Ordering::SeqCst);
    let (events, _) = broadcast::channel(16);
    Ok((
      Relay::new(TestSocket {
        publications: Arc::default(),
        events,
        requests: Arc::clone(&self.requests),
        closes: Arc::clone(&self.closes),
        send_eose: self.send_eose,
      }),
      Box::pin(async { Ok(()) }),
    ))
  }
}

fn tracked_membership(
  receiver: tokio::sync::mpsc::UnboundedReceiver<Result<Vec<RelayIdentity>, MembershipError>>,
  drops: Arc<AtomicUsize>,
) -> OperationSpec<Vec<RelayIdentity>, MembershipError, DropCounter> {
  let receiver = Arc::new(Mutex::new(Some(receiver)));
  OperationSpec::new(move || {
    let receiver = receiver
      .lock()
      .unwrap()
      .take()
      .expect("each test membership source activates once");
    Ok((
      DropCounter(Arc::clone(&drops)),
      Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(
        receiver,
      )),
    ))
  })
}

#[derive(Debug)]
struct FactoryError;
impl std::fmt::Display for FactoryError {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.write_str("factory rejected relay")
  }
}
impl std::error::Error for FactoryError {}

impl RelayFactory for TestFactory {
  type Socket = TestSocket;
  type Error = FactoryError;

  fn create(
    &self,
    identity: &RelayIdentity,
    _: &applecider::relay::PoolConfig,
  ) -> Result<(Relay<TestSocket>, Driver), FactoryError> {
    if self.fail.as_ref() == Some(identity) {
      return Err(FactoryError);
    }
    self.creates.fetch_add(1, Ordering::SeqCst);
    let (events, _) = broadcast::channel(16);
    Ok((
      Relay::new(TestSocket {
        publications: self.publications.clone(),
        events,
        requests: Arc::clone(&self.requests),
        closes: Arc::clone(&self.closes),
        send_eose: self.silent.as_ref() != Some(identity),
      }),
      Box::pin(async { Ok(()) }),
    ))
  }
}

fn pool(
  fail: Option<RelayIdentity>,
) -> (
  RelayPool<TestFactory>,
  Arc<AtomicUsize>,
  Arc<AtomicUsize>,
  PoolDriver<TestSocket>,
) {
  let creates = Arc::new(AtomicUsize::new(0));
  let requests = Arc::new(AtomicUsize::new(0));
  let closes = Arc::new(AtomicUsize::new(0));
  let (pool, _driver) = RelayPool::new(
    TestFactory {
      publications: Arc::default(),
      creates: Arc::clone(&creates),
      requests: Arc::clone(&requests),
      closes,
      fail,
      silent: None,
    },
    Default::default(),
  )
  .unwrap();
  (pool, creates, requests, _driver)
}

#[test]
fn pool_defaults_remain_immutable_across_independent_overrides() {
  let defaults = applecider::relay::PoolConfig::default();
  let first = defaults
    .clone()
    .with_retry_attempts(1)
    .with_operation_capacity(7);
  let second = defaults
    .clone()
    .with_retry_attempts(9)
    .with_operation_capacity(11);

  assert_eq!(defaults.retry_attempts(), 0);
  assert_eq!(defaults.operation_capacity(), 256);
  assert_eq!(first.retry_attempts(), 1);
  assert_eq!(first.operation_capacity(), 7);
  assert_eq!(second.retry_attempts(), 9);
  assert_eq!(second.operation_capacity(), 11);
}

#[tokio::test]
async fn pool_operation_capacity_is_runtime_effective_and_overridable() {
  let defaults = applecider::relay::PoolConfig::default().with_operation_capacity(1);
  let (pool, _driver) = RelayPool::new(BurstFactory { event_count: 4 }, defaults.clone()).unwrap();
  let pooled = pool.relay("wss://relay.example").unwrap();
  let overridden = pooled.clone().with_operation_capacity(8).unwrap();

  assert_eq!(defaults.operation_capacity(), 1);
  assert_eq!(pooled.operation_capacity(), 1);
  assert_eq!(overridden.operation_capacity(), 8);
  assert!(pooled.with_operation_capacity(0).is_err());

  let constrained = pool
    .relay("wss://relay.example")
    .unwrap()
    .request(vec![Filter::default()])
    .activate()
    .collect::<Vec<_>>()
    .await;
  assert!(constrained.iter().any(|item| matches!(
    item,
    Err(applecider::relay::PooledRelayError::Lagged { .. })
  )));

  assert!(matches!(constrained.last(), Some(Ok(RequestEvent::Eose))));

  let roomy = overridden
    .request(vec![Filter::default()])
    .activate()
    .collect::<Vec<_>>()
    .await;
  assert!(!roomy.iter().any(|item| matches!(
    item,
    Err(applecider::relay::PooledRelayError::Lagged { .. })
  )));
  assert_eq!(
    roomy
      .iter()
      .filter(|item| matches!(item, Ok(RequestEvent::Event(_))))
      .count(),
    4
  );
}

#[derive(Clone, Debug)]
struct LossParent(u64);
impl applecider::relay::ParentSignal for LossParent {
  fn stream_error(&self) -> Option<applecider::streams::StreamError> {
    Some(applecider::streams::StreamError::Lagged { missed: self.0 })
  }
}
#[derive(Clone)]
struct LossSocket {
  frames: broadcast::Sender<RelayEvent<LossParent>>,
  id: Arc<Mutex<Option<String>>>,
  attempts: Arc<AtomicUsize>,
  closes: Arc<AtomicUsize>,
  retry_eose: bool,
  fail_first: bool,
}
impl LossSocket {
  fn new(capacity: usize) -> Self {
    Self {
      frames: broadcast::channel(capacity).0,
      id: Arc::default(),
      attempts: Arc::default(),
      closes: Arc::default(),
      retry_eose: false,
      fail_first: false,
    }
  }
  fn reply(&self, burst: bool) {
    let id = self.id.lock().unwrap().clone().expect("request started");
    if burst {
      for n in 0..4 {
        self
          .frames
          .send(RelayEvent::Message(RelayMessage::Event {
            id: id.clone(),
            event: Event {
              id: format!("event-{n}"),
              pubkey: "author".into(),
              created_at: 1,
              kind: 1,
              tags: vec![],
              content: String::new(),
              sig: "sig".into(),
            },
          }))
          .unwrap();
      }
    }
    self
      .frames
      .send(RelayEvent::Message(RelayMessage::Eose { id }))
      .unwrap();
  }
}
impl TypedRelaySocket for LossSocket {
  type ParentEvent = LossParent;
  fn relay_events(&self) -> BoxStream<RelayEvent<LossParent>> {
    Box::pin(BroadcastStream::new(self.frames.subscribe()).map(|item| {
      item.unwrap_or_else(|error| {
        let tokio_stream::wrappers::errors::BroadcastStreamRecvError::Lagged(missed) = error;
        RelayEvent::Parent(LossParent(missed))
      })
    }))
  }
  fn send_req(
    &self,
    id: String,
    _: Vec<Filter>,
    _: ReqMode,
    mut cleanup: applecider::streams::SendCleanup,
  ) -> BoxFuture<'static, Result<applecider::streams::SendCleanup, ReqAdmissionError>> {
    let previous = self.attempts.fetch_add(1, Ordering::SeqCst);
    *self.id.lock().unwrap() = Some(id.clone());
    if previous == 0 && self.fail_first {
      return Box::pin(async { Err(ReqAdmissionError::Transport(SendError::Stopped)) });
    }
    cleanup.arm();
    if previous > 0 && self.retry_eose {
      self
        .frames
        .send(RelayEvent::Message(RelayMessage::Eose { id }))
        .unwrap();
    }
    Box::pin(async move { Ok(cleanup) })
  }
  fn close_req(&self, _: String) -> Result<(), SendError> {
    self.closes.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
  fn send_event(
    &self,
    _: Event,
  ) -> BoxFuture<'static, Result<(), applecider::relay::RelaySendError<LossParent>>> {
    Box::pin(async { Ok(()) })
  }
  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities::WIRE
  }
  fn shutdown(&self) {}
}
#[derive(Clone)]
struct LossFactory(std::collections::HashMap<RelayIdentity, LossSocket>);
impl RelayFactory for LossFactory {
  type Socket = LossSocket;
  type Error = Infallible;
  fn create(
    &self,
    id: &RelayIdentity,
    _: &applecider::relay::PoolConfig,
  ) -> Result<(Relay<LossSocket>, Driver), Infallible> {
    Ok((Relay::new(self.0[id].clone()), Box::pin(async { Ok(()) })))
  }
}
type LossItem = Result<
  applecider::relay::RelayTagged<
    RequestEvent,
    GroupRelayError<Infallible, applecider::relay::RelayOperationError<LossParent>>,
  >,
  GroupOperationError<String>,
>;
fn loss_group_error<E: std::fmt::Debug>(
  error: GroupOperationError<E>,
) -> GroupOperationError<String> {
  match error {
    GroupOperationError::Timeout { duration } => GroupOperationError::Timeout { duration },
    other => panic!("unexpected group error: {other:?}"),
  }
}
async fn pending_loss(op: &mut BoxStream<LossItem>) {
  for _ in 0..32 {
    let item = op.next().now_or_never();
    assert!(item.is_none(), "unexpected group output: {item:?}");
    tokio::task::yield_now().await;
  }
}

#[tokio::test(start_paused = true)]
async fn lagged_member_cannot_trigger_completion() {
  for dynamic in [false, true] {
    for socket_loss in [false, true] {
      for all in [false, true] {
        let members: Vec<_> = ["a", "b", "c"]
          .map(|name| RelayIdentity::try_new(format!("wss://{name}.example")).unwrap())
          .into();
        let sockets: Vec<_> = (0..3)
          .map(|_| LossSocket::new(if socket_loss { 1 } else { 16 }))
          .collect();
        let factory = LossFactory(
          members
            .iter()
            .cloned()
            .zip(sockets.iter().cloned())
            .collect(),
        );
        let (pool, _driver) = RelayPool::new(
          factory,
          applecider::relay::PoolConfig::default().with_operation_capacity(if socket_loss {
            16
          } else {
            1
          }),
        )
        .unwrap();
        let config =
          GroupConfig::try_new(8, 16, Duration::from_secs(1), Duration::from_secs(10)).unwrap();
        let options = GroupRequestOptions::from_config(&config).with_condition(if all {
          applecider::relay::all_current_relays_settled()
        } else {
          applecider::relay::complete_after_first_eose()
        });
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let mut op: BoxStream<LossItem> = if dynamic {
          let group = DynamicRelayGroup::new(pool, tracked_membership(rx, Arc::default()), config);
          tx.send(Ok(members.clone())).unwrap();
          Box::pin(
            group
              .request_with_options(vec![Filter::default()], options)
              .activate()
              .map(|item| item.map_err(loss_group_error)),
          )
        } else {
          Box::pin(
            RelayGroup::try_new(pool, members.clone(), config)
              .unwrap()
              .request_with_options(vec![Filter::default()], options)
              .activate()
              .map(|item| item.map_err(loss_group_error)),
          )
        };
        pending_loss(&mut op).await;
        if dynamic && all {
          sockets[0].reply(false);
          assert_eq!(op.next().await.unwrap().unwrap().relay, members[0]);
          tx.send(Ok(vec![members[1].clone(), members[2].clone()]))
            .unwrap();
          pending_loss(&mut op).await;
          *sockets[0].id.lock().unwrap() = None;
          tx.send(Ok(members.clone())).unwrap();
          pending_loss(&mut op).await;
        }
        sockets[0].reply(true);
        let lag = tokio::time::timeout(Duration::from_secs(1), op.next())
          .await
          .unwrap()
          .unwrap()
          .unwrap();
        assert_eq!(lag.relay, members[0]);
        if socket_loss {
          assert!(matches!(
            lag.outcome,
            Err(GroupRelayError::Operation(
              applecider::relay::PooledRelayError::Relay(
                applecider::relay::RelayOperationError::Lagged { missed: 4 }
              )
            ))
          ));
        } else {
          assert!(matches!(
            lag.outcome,
            Err(GroupRelayError::Operation(
              applecider::relay::PooledRelayError::Lagged { missed: 4 }
            ))
          ));
        }
        pending_loss(&mut op).await; // Retained EOSE from failed child must not escape.
        if dynamic && all {
          sockets[1].reply(false);
          assert_eq!(op.next().await.unwrap().unwrap().relay, members[1]);
          sockets[2].reply(false);
          assert_eq!(op.next().await.unwrap().unwrap().relay, members[2]);
          tx.send(Ok(vec![members[1].clone(), members[2].clone()]))
            .unwrap();
          pending_loss(&mut op).await; // Removal cannot settle disqualified original.
          *sockets[0].id.lock().unwrap() = None;
          tx.send(Ok(members.clone())).unwrap();
          pending_loss(&mut op).await;
          sockets[0].reply(false);
          let _ = op.next().await.unwrap().unwrap();
          pending_loss(&mut op).await;
        } else if !all {
          sockets[1].reply(false);
          let healthy = op.next().await.unwrap().unwrap();
          assert_eq!(healthy.relay, members[1]);
          tokio::time::advance(Duration::from_secs(1)).await;
          assert!(op.next().await.is_none()); // Healthy EOSE wins while C remains silent.
          continue;
        }
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(
          matches!(op.next().await.unwrap(), Err(GroupOperationError::Timeout { duration }) if duration == Duration::from_secs(10))
        );
        assert!(op.next().await.is_none());
      }
    }
  }
}

#[tokio::test(start_paused = true)]
async fn later_lag_retracts_only_its_own_eose_grace_contribution() {
  for socket_loss in [true, false] {
    for healthy_earlier in [false, true] {
      let members: Vec<_> = ["a", "b"]
        .map(|name| RelayIdentity::try_new(format!("wss://{name}.example")).unwrap())
        .into();
      let sockets: Vec<_> = (0..2)
        .map(|_| LossSocket::new(if socket_loss { 1 } else { 16 }))
        .collect();
      let (pool, _driver) = RelayPool::new(
        LossFactory(
          members
            .iter()
            .cloned()
            .zip(sockets.iter().cloned())
            .collect(),
        ),
        applecider::relay::PoolConfig::default().with_operation_capacity(if socket_loss {
          16
        } else {
          1
        }),
      )
      .unwrap();
      let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
      let group = DynamicRelayGroup::new(
        pool,
        tracked_membership(rx, Arc::default()),
        GroupConfig::try_new(8, 16, Duration::from_secs(1), Duration::from_secs(10)).unwrap(),
      );
      let mut op: BoxStream<LossItem> = Box::pin(
        group
          .request(vec![Filter::default()])
          .activate()
          .map(|item| item.map_err(loss_group_error)),
      );
      tx.send(Ok(members.clone())).unwrap();
      pending_loss(&mut op).await;
      sockets[0].reply(false);
      assert_eq!(op.next().await.unwrap().unwrap().relay, members[0]);
      tokio::time::advance(Duration::from_millis(500)).await;
      if healthy_earlier {
        sockets[1].reply(false);
        assert_eq!(op.next().await.unwrap().unwrap().relay, members[1]);
        tokio::time::advance(Duration::from_millis(250)).await;
        tx.send(Ok(vec![members[0].clone()])).unwrap();
        pending_loss(&mut op).await;
        *sockets[1].id.lock().unwrap() = None;
        tx.send(Ok(members.clone())).unwrap();
        pending_loss(&mut op).await;
        sockets[1].reply(false);
        assert_eq!(op.next().await.unwrap().unwrap().relay, members[1]);
      }
      tx.send(Ok(vec![members[1].clone()])).unwrap();
      pending_loss(&mut op).await;
      *sockets[0].id.lock().unwrap() = None;
      tx.send(Ok(members.clone())).unwrap();
      pending_loss(&mut op).await;
      sockets[0].reply(true);
      let lag = op.next().await.unwrap().unwrap();
      if socket_loss {
        assert!(matches!(
          lag.outcome,
          Err(GroupRelayError::Operation(
            applecider::relay::PooledRelayError::Relay(
              applecider::relay::RelayOperationError::Lagged { missed: 4 }
            )
          ))
        ));
      } else {
        assert!(matches!(
          lag.outcome,
          Err(GroupRelayError::Operation(
            applecider::relay::PooledRelayError::Lagged { missed: 4 }
          ))
        ));
      }
      pending_loss(&mut op).await;
      tokio::time::advance(Duration::from_millis(if healthy_earlier {
        250
      } else {
        500
      }))
      .await;
      pending_loss(&mut op).await; // Original A grace must have been retracted.
      if healthy_earlier {
        tokio::time::advance(Duration::from_millis(499)).await;
        pending_loss(&mut op).await;
        tokio::time::advance(Duration::from_millis(1)).await;
      } else {
        sockets[1].reply(false);
        assert_eq!(op.next().await.unwrap().unwrap().relay, members[1]);
        tokio::time::advance(Duration::from_secs(1)).await;
      }
      assert!(op.next().await.is_none());
    }
  }
}

#[tokio::test(start_paused = true)]
async fn configured_group_retry_keeps_lag_visible_and_retries_nonlag_failure() {
  for dynamic in [false, true] {
    for loss in [true, false] {
      let a = RelayIdentity::try_new("wss://a.example").unwrap();
      let b = RelayIdentity::try_new("wss://b.example").unwrap();
      let mut failing = LossSocket::new(1);
      failing.retry_eose = true;
      failing.fail_first = !loss;
      let silent = LossSocket::new(1);
      let (pool, _driver) = RelayPool::new(
        LossFactory([(a.clone(), failing.clone()), (b.clone(), silent)].into()),
        applecider::relay::PoolConfig::default().with_retry_attempts(1),
      )
      .unwrap();
      let config =
        GroupConfig::try_new(8, 16, Duration::from_secs(1), Duration::from_secs(10)).unwrap();
      let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
      let mut op: BoxStream<LossItem> = if dynamic {
        let group = DynamicRelayGroup::new(pool, tracked_membership(rx, Arc::default()), config);
        tx.send(Ok(vec![a.clone(), b])).unwrap();
        Box::pin(
          group
            .request(vec![Filter::default()])
            .activate()
            .map(|item| item.map_err(loss_group_error)),
        )
      } else {
        Box::pin(
          RelayGroup::try_new(pool, [a.clone(), b], config)
            .unwrap()
            .request(vec![Filter::default()])
            .activate()
            .map(|item| item.map_err(loss_group_error)),
        )
      };
      if loss {
        pending_loss(&mut op).await;
        failing.reply(true);
      }
      let item = tokio::time::timeout(Duration::from_secs(1), op.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
      assert_eq!(item.relay, a);
      if loss {
        assert!(
          matches!(
            item.outcome,
            Err(GroupRelayError::Operation(
              applecider::relay::PooledRelayError::Relay(
                applecider::relay::RelayOperationError::Lagged { missed: 4 }
              )
            ))
          ),
          "{item:?}"
        );
        pending_loss(&mut op).await;
        assert_eq!(failing.attempts.load(Ordering::SeqCst), 1);
      } else {
        assert!(matches!(item.outcome, Ok(RequestEvent::Eose)));
        assert_eq!(failing.attempts.load(Ordering::SeqCst), 2);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(op.next().await.is_none());
      }
    }
  }
}

type MembershipSender =
  tokio::sync::mpsc::UnboundedSender<Result<Vec<RelayIdentity>, MembershipError>>;

fn timed_group(
  dynamic: bool,
  condition: GroupRequestCondition,
  timeout: Duration,
  grace: Duration,
) -> (
  BoxStream<LossItem>,
  Vec<LossSocket>,
  MembershipSender,
  PoolDriver<LossSocket>,
) {
  let members: Vec<_> = ["a", "b", "c"]
    .map(|name| RelayIdentity::try_new(format!("wss://{name}.example")).unwrap())
    .into();
  let sockets: Vec<_> = (0..3).map(|_| LossSocket::new(16)).collect();
  let (pool, _driver) = RelayPool::new(
    LossFactory(
      members
        .iter()
        .cloned()
        .zip(sockets.iter().cloned())
        .collect(),
    ),
    Default::default(),
  )
  .unwrap();
  let config = GroupConfig::try_new(8, 16, grace, timeout).unwrap();
  let options = GroupRequestOptions::from_config(&config).with_condition(condition);
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let op: BoxStream<LossItem> = if dynamic {
    let group = DynamicRelayGroup::new(pool, tracked_membership(rx, Arc::default()), config);
    tx.send(Ok(members)).unwrap();
    Box::pin(
      group
        .request_with_options(vec![Filter::default()], options)
        .activate()
        .map(|item| item.map_err(loss_group_error)),
    )
  } else {
    Box::pin(
      RelayGroup::try_new(pool, members, config)
        .unwrap()
        .request_with_options(vec![Filter::default()], options)
        .activate()
        .map(|item| item.map_err(loss_group_error)),
    )
  };
  (op, sockets, tx, _driver)
}

async fn ends_now(op: &mut BoxStream<LossItem>) {
  for _ in 0..64 {
    match op.next().now_or_never() {
      Some(None) => return,
      Some(item) => panic!("unexpected item: {item:?}"),
      None => tokio::task::yield_now().await,
    }
  }
  panic!("condition failed to complete without advancing time");
}

#[tokio::test(start_paused = true)]
async fn nested_any_finishes_on_predicate_and_keeps_queued_trigger() {
  for dynamic in [false, true] {
    for reverse in [false, true] {
      for before in [false, true] {
        for nested in [false, true] {
          let mut branches = vec![
            if nested {
              GroupRequestCondition::All(vec![
                GroupRequestCondition::FirstEose,
                GroupRequestCondition::Predicate(Arc::new(|_, _| false)),
              ])
            } else {
              GroupRequestCondition::FirstEose
            },
            GroupRequestCondition::Predicate(Arc::new(
              |_, item| matches!(item, RequestEvent::Event(event) if event.id == "event-2"),
            )),
          ];
          if reverse {
            branches.reverse();
          }
          let (mut op, sockets, _membership, _driver) = timed_group(
            dynamic,
            GroupRequestCondition::Any(branches),
            Duration::from_secs(10),
            Duration::from_secs(1),
          );
          pending_loss(&mut op).await;
          if !before {
            sockets[2].reply(false);
            assert!(matches!(
              op.next().await.unwrap().unwrap().outcome,
              Ok(RequestEvent::Eose)
            ));
            tokio::time::advance(Duration::from_millis(500)).await;
          }
          // Genuine source loss is an earlier tagged terminal error, not a synthetic marker.
          for _ in 0..17 {
            sockets[0]
              .frames
              .send(RelayEvent::Message(RelayMessage::Notice("overflow".into())))
              .unwrap();
          }
          let error = op.next().await.unwrap().unwrap();
          assert_eq!(
            error.relay,
            RelayIdentity::try_new("wss://a.example").unwrap()
          );
          assert!(matches!(
            error.outcome,
            Err(GroupRelayError::Operation(
              applecider::relay::PooledRelayError::Relay(
                applecider::relay::RelayOperationError::Lagged { missed: 1 }
              )
            ))
          ));
          let start = tokio::time::Instant::now();
          sockets[1].reply(true);
          for n in 0..3 {
            let item = op.next().await.unwrap().unwrap();
            assert_eq!(
              item.relay,
              RelayIdentity::try_new("wss://b.example").unwrap()
            );
            assert!(
              matches!(item.outcome, Ok(RequestEvent::Event(event)) if event.id == format!("event-{n}"))
            );
          }
          ends_now(&mut op).await;
          assert_eq!(start.elapsed(), Duration::ZERO);
        }
      }
    }
  }
}

fn marker(socket: &LossSocket, name: &str) {
  socket
    .frames
    .send(RelayEvent::Message(RelayMessage::Event {
      id: socket.id.lock().unwrap().clone().unwrap(),
      event: Event {
        id: name.into(),
        pubkey: "author".into(),
        created_at: 1,
        kind: 1,
        tags: vec![],
        content: String::new(),
        sig: "sig".into(),
      },
    }))
    .unwrap();
}

fn marker_condition() -> GroupRequestCondition {
  GroupRequestCondition::Predicate(Arc::new(
    |_, item| matches!(item, RequestEvent::Event(event) if event.id.starts_with("marker")),
  ))
}

#[tokio::test(start_paused = true)]
async fn nested_all_uses_eose_deadline_without_restarting_on_predicate() {
  for dynamic in [false, true] {
    for reverse in [false, true] {
      for late in [false, true] {
        for shape in 0..3 {
          let never = || GroupRequestCondition::Predicate(Arc::new(|_, _| false));
          let first = if shape == 1 {
            GroupRequestCondition::Any(vec![never(), GroupRequestCondition::FirstEose])
          } else {
            GroupRequestCondition::FirstEose
          };
          let mut branches = vec![first, marker_condition()];
          if reverse {
            branches.reverse();
          }
          let all = GroupRequestCondition::All(branches);
          let condition = if shape == 2 {
            GroupRequestCondition::Any(vec![never(), all])
          } else {
            all
          };
          let (mut op, sockets, _membership, _driver) = timed_group(
            dynamic,
            condition,
            Duration::from_secs(10),
            Duration::from_secs(1),
          );
          pending_loss(&mut op).await;
          sockets[0].reply(false);
          assert!(matches!(
            op.next().await.unwrap().unwrap().outcome,
            Ok(RequestEvent::Eose)
          ));
          tokio::time::advance(Duration::from_millis(if late { 1500 } else { 500 })).await;
          pending_loss(&mut op).await;
          marker(&sockets[1], "marker");
          assert!(matches!(
            op.next().await.unwrap().unwrap().outcome,
            Ok(RequestEvent::Event(_))
          ));
          if !late {
            tokio::time::advance(Duration::from_millis(250)).await;
            marker(&sockets[1], "marker-again");
            assert!(matches!(
              op.next().await.unwrap().unwrap().outcome,
              Ok(RequestEvent::Event(_))
            ));
            tokio::time::advance(Duration::from_millis(249)).await;
            pending_loss(&mut op).await;
            tokio::time::advance(Duration::from_millis(1)).await;
          }
          ends_now(&mut op).await;
        }
      }
    }
  }
}

#[tokio::test(start_paused = true)]
async fn hard_timeout_wins_when_eose_grace_is_ready_at_same_instant() {
  for dynamic in [false, true] {
    let (mut op, sockets, _membership, _driver) = timed_group(
      dynamic,
      GroupRequestCondition::FirstEose,
      Duration::from_secs(1),
      Duration::from_secs(1),
    );
    pending_loss(&mut op).await;
    sockets[0].reply(false);
    assert!(matches!(
      op.next().await.unwrap().unwrap().outcome,
      Ok(RequestEvent::Eose)
    ));
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(
      matches!(op.next().await.unwrap(), Err(GroupOperationError::Timeout { duration }) if duration == Duration::from_secs(1))
    );
    assert!(op.next().await.is_none());
  }
}

#[tokio::test(start_paused = true)]
async fn extreme_eose_grace_remains_bounded_by_outer_timeout() {
  for dynamic in [false, true] {
    let (mut op, sockets, _membership, _driver) = timed_group(
      dynamic,
      GroupRequestCondition::FirstEose,
      Duration::from_secs(1),
      Duration::MAX,
    );
    pending_loss(&mut op).await;
    sockets[0].reply(false);
    assert!(matches!(
      op.next().await.unwrap().unwrap().outcome,
      Ok(RequestEvent::Eose)
    ));
    pending_loss(&mut op).await;
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(
      matches!(op.next().await.unwrap(), Err(GroupOperationError::Timeout { duration }) if duration == Duration::from_secs(1))
    );
    assert!(op.next().await.is_none());
  }
}

fn capacity_operation(
  group: &DynamicRelayGroup<TestFactory, MembershipError>,
  mode: &str,
) -> BoxStream<Result<(), GroupOperationError<applecider::streams::ShareError<MembershipError>>>> {
  match mode {
    "subscribe" => Box::pin(
      group
        .subscribe(vec![Filter::default()])
        .activate()
        .map(|item| item.map(|_| ())),
    ),
    "request" => Box::pin(
      group
        .request(vec![Filter::default()])
        .activate()
        .map(|item| item.map(|_| ())),
    ),
    "publish" => Box::pin(
      group
        .publish(Event {
          id: "id".into(),
          pubkey: "author".into(),
          created_at: 1,
          kind: 1,
          tags: vec![],
          content: String::new(),
          sig: "sig".into(),
        })
        .activate()
        .map(|item| item.map(|_| ())),
    ),
    _ => unreachable!(),
  }
}

#[tokio::test(start_paused = true)]
async fn membership_overflow_is_not_zero_loss_lag_and_starts_no_excess_children() {
  for mode in ["subscribe", "request", "publish"] {
    for later in [false, true] {
      let creates = Arc::new(AtomicUsize::new(0));
      let requests = Arc::new(AtomicUsize::new(0));
      let publications = Arc::new(AtomicUsize::new(0));
      let closes = Arc::new(AtomicUsize::new(0));
      let drops = Arc::new(AtomicUsize::new(0));
      let (pool, _driver) = RelayPool::new(
        TestFactory {
          publications: publications.clone(),
          creates: creates.clone(),
          requests: requests.clone(),
          closes: closes.clone(),
          fail: None,
          silent: None,
        },
        Default::default(),
      )
      .unwrap();
      let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
      let config =
        GroupConfig::try_new(2, 16, Duration::from_secs(5), Duration::from_secs(30)).unwrap();
      let group = DynamicRelayGroup::new(pool, tracked_membership(rx, drops.clone()), config);
      let mut op = capacity_operation(&group, mode);
      assert_eq!(creates.load(Ordering::SeqCst), 0);
      let a = RelayIdentity::try_new("wss://a.example/").unwrap();
      let alias = RelayIdentity::try_new("WSS://a.example:443/").unwrap();
      let b = RelayIdentity::try_new("wss://b.example/").unwrap();
      let c = RelayIdentity::try_new("wss://c.example/").unwrap();
      if later {
        // Below bound, then exactly at bound despite duplicate canonical identities.
        for (snapshot, count) in [
          (vec![], 0),
          (vec![a.clone()], 1),
          (vec![a.clone(), alias.clone(), b.clone()], 2),
        ] {
          tx.send(Ok(snapshot)).unwrap();
          tokio::time::timeout(Duration::from_millis(1), async {
            loop {
              assert!(
                op.next()
                  .await
                  .expect("valid membership ended operation")
                  .is_ok()
              );
            }
          })
          .await
          .unwrap_err();
          assert_eq!(creates.load(Ordering::SeqCst), count);
          assert_eq!(
            requests.load(Ordering::SeqCst) + publications.load(Ordering::SeqCst),
            count
          );
        }
      }
      tx.send(Ok(vec![a, alias, b, c])).unwrap();
      let result = tokio::time::timeout(Duration::from_secs(1), op.next())
        .await
        .unwrap()
        .unwrap();
      let error = result.unwrap_err();
      assert!(
        matches!(
          error,
          GroupOperationError::TooManyMembers {
            capacity: 2,
            actual: 3
          }
        ),
        "{error:?}"
      );
      assert_eq!(
        error.to_string(),
        "group membership has 3 distinct relays, exceeding capacity 2"
      );
      assert!(op.next().await.is_none());
      assert!(op.next().await.is_none());
      let expected = if later { 2 } else { 0 };
      assert_eq!(creates.load(Ordering::SeqCst), expected);
      assert_eq!(
        requests.load(Ordering::SeqCst),
        if mode == "publish" { 0 } else { expected }
      );
      assert_eq!(
        publications.load(Ordering::SeqCst),
        if mode == "publish" { expected } else { 0 }
      );
      drop(op);
      let expected_closes = if mode == "publish" { 0 } else { expected };
      for _ in 0..64 {
        if drops.load(Ordering::SeqCst) == 1 && closes.load(Ordering::SeqCst) == expected_closes {
          break;
        }
        tokio::task::yield_now().await;
      }
      assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "membership dependency not released"
      );
      assert_eq!(
        closes.load(Ordering::SeqCst),
        expected_closes,
        "request cleanup count"
      );
    }
  }
}

#[tokio::test(start_paused = true)]
async fn actual_membership_source_loss_keeps_its_nonzero_lag_count() {
  for mode in ["subscribe", "request", "publish"] {
    let (pool, creates, _, _driver) = pool(None);
    let relay = RelayIdentity::try_new("wss://a.example/").unwrap();
    let membership: OperationSpec<Vec<RelayIdentity>, MembershipError, ()> =
      OperationSpec::new(move || {
        Ok((
          (),
          Box::pin(
            futures_util::stream::iter(vec![Ok(vec![relay.clone()]); 4])
              .chain(futures_util::stream::pending()),
          ),
        ))
      });
    let group = DynamicRelayGroup::new(
      pool,
      membership,
      GroupConfig::try_new(2, 16, Duration::from_secs(5), Duration::from_secs(30)).unwrap(),
    );
    let mut op = capacity_operation(&group, mode);
    let error = tokio::time::timeout(Duration::from_secs(1), op.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap_err();
    assert!(matches!(
      error,
      GroupOperationError::Membership(applecider::streams::ShareError::Lagged { missed: 2 })
    ));
    let source = std::error::Error::source(&error)
      .unwrap()
      .downcast_ref::<applecider::streams::ShareError<MembershipError>>()
      .unwrap();
    assert!(matches!(
      source,
      applecider::streams::ShareError::Lagged { missed: 2 }
    ));
    assert_eq!(creates.load(Ordering::SeqCst), 0);
    assert!(op.next().await.is_none());
  }
}

#[tokio::test(start_paused = true)]
async fn late_member_cannot_settle_silent_original() {
  for initially_empty in [false, true] {
    let a = RelayIdentity::try_new("wss://a.example").unwrap();
    let b = RelayIdentity::try_new("wss://b.example").unwrap();
    let c = RelayIdentity::try_new("wss://c.example").unwrap();
    let creates = Arc::new(AtomicUsize::new(0));
    let requests = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let (pool, _driver) = RelayPool::new(
      TestFactory {
        publications: Arc::default(),
        creates: creates.clone(),
        requests: requests.clone(),
        closes: closes.clone(),
        fail: None,
        silent: Some(b.clone()),
      },
      Default::default(),
    )
    .unwrap();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let group = DynamicRelayGroup::new(
      pool,
      tracked_membership(rx, Arc::default()),
      GroupConfig::default(),
    );
    let options = GroupRequestOptions::from_config(&GroupConfig::default())
      .with_condition(applecider::relay::all_current_relays_settled());
    let mut op = group
      .request_with_options(vec![Filter::default()], options)
      .activate();
    assert_eq!(creates.load(Ordering::SeqCst), 0);
    if initially_empty {
      tx.send(Ok(vec![])).unwrap();
      assert!(
        tokio::time::timeout(Duration::from_millis(1), op.next())
          .await
          .is_err()
      );
    }
    tx.send(Ok(vec![a.clone(), b.clone(), a.clone()])).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(1), op.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(first.relay, a);
    assert!(matches!(first.outcome, Ok(RequestEvent::Eose)));
    tx.send(Ok(vec![a.clone(), b.clone(), c.clone()])).unwrap();
    let late = tokio::time::timeout(Duration::from_secs(1), op.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(late.relay, c);
    assert!(matches!(late.outcome, Ok(RequestEvent::Eose)));
    assert_eq!(requests.load(Ordering::SeqCst), 3);
    assert!(
      tokio::time::timeout(Duration::from_secs(1), op.next())
        .await
        .is_err(),
      "late C substituted for silent B"
    );
    tx.send(Ok(vec![b.clone(), c.clone()])).unwrap();
    assert!(
      tokio::time::timeout(Duration::from_millis(1), op.next())
        .await
        .is_err()
    );
    tx.send(Ok(vec![a.clone(), b.clone(), c.clone()])).unwrap();
    let repeated = tokio::time::timeout(Duration::from_secs(1), op.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(repeated.relay, a);
    assert!(matches!(repeated.outcome, Ok(RequestEvent::Eose)));
    assert_eq!(requests.load(Ordering::SeqCst), 4);
    assert!(
      tokio::time::timeout(Duration::from_millis(1), op.next())
        .await
        .is_err(),
      "re-added original A settled twice"
    );
    tx.send(Ok(vec![a, c])).unwrap();
    assert!(
      tokio::time::timeout(Duration::from_secs(1), op.next())
        .await
        .unwrap()
        .is_none()
    );
    for _ in 0..64 {
      if closes.load(Ordering::SeqCst) == 4 {
        break;
      }
      tokio::task::yield_now().await;
    }
    assert_eq!(closes.load(Ordering::SeqCst), 4);
    assert!(op.next().await.is_none());
  }
}

#[tokio::test(start_paused = true)]
async fn original_failure_is_forwarded_before_dynamic_settlement() {
  for (delayed, lookup_failure) in [(false, false), (false, true), (true, false), (true, true)] {
    let relay = RelayIdentity::try_new("wss://failed.example").unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let (pool, _driver) = RelayPool::new(
      TestFactory {
        publications: Arc::default(),
        creates: Arc::default(),
        requests: requests.clone(),
        closes: Arc::default(),
        fail: lookup_failure.then(|| relay.clone()),
        silent: Some(relay.clone()),
      },
      Default::default(),
    )
    .unwrap();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let group = DynamicRelayGroup::new(
      pool.clone(),
      tracked_membership(rx, Arc::default()),
      GroupConfig::default(),
    );
    let options = GroupRequestOptions::from_config(&GroupConfig::default())
      .with_condition(applecider::relay::all_current_relays_settled());
    let mut op = group
      .request_with_options(vec![Filter::default()], options)
      .activate();
    tx.send(Ok(vec![relay.clone()])).unwrap();
    if !lookup_failure {
      assert!(
        tokio::time::timeout(Duration::from_millis(1), op.next())
          .await
          .is_err()
      );
      assert_eq!(requests.load(Ordering::SeqCst), 1);
      assert_eq!(
        pool.remove_identity(&relay),
        applecider::relay::PoolRemoval::Removed
      );
    }
    let item = tokio::time::timeout(Duration::from_secs(1), op.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(item.relay, relay);
    if lookup_failure {
      assert!(matches!(item.outcome, Err(GroupRelayError::Pool(_))));
    } else {
      assert!(matches!(
        item.outcome,
        Err(GroupRelayError::Operation(
          applecider::relay::PooledRelayError::Removed
        ))
      ));
    }
    if delayed {
      tokio::time::advance(2 * GroupConfig::default().request_timeout()).await;
    }
    assert!(
      tokio::time::timeout(Duration::from_secs(1), op.next())
        .await
        .unwrap()
        .is_none()
    );
    assert!(op.next().await.is_none());
  }
}

#[tokio::test(start_paused = true)]
async fn dynamic_grace_forwards_later_items_and_source_exhaustion_can_finish_sooner() {
  for source_ends in [false, true] {
    let a = RelayIdentity::try_new("wss://a.example").unwrap();
    let b = RelayIdentity::try_new("wss://b.example").unwrap();
    let (pool, _, requests, _driver) = pool(None);
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let config =
      GroupConfig::try_new(64, 4096, Duration::from_secs(1), Duration::from_secs(10)).unwrap();
    let group = DynamicRelayGroup::new(pool, tracked_membership(rx, Arc::default()), config);
    let mut op = group.request(vec![Filter::default()]).activate();
    tx.send(Ok(vec![a.clone()])).unwrap();
    let item = tokio::time::timeout(Duration::from_secs(1), op.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert!(matches!(item.outcome, Ok(RequestEvent::Eose)));
    let started = tokio::time::Instant::now();
    if source_ends {
      drop(tx);
      assert!(
        tokio::time::timeout(Duration::from_millis(1), op.next())
          .await
          .unwrap()
          .is_none()
      );
      assert_eq!(started.elapsed(), Duration::ZERO);
    } else {
      tokio::time::advance(Duration::from_millis(500)).await;
      tx.send(Ok(vec![a, b.clone()])).unwrap();
      let later = tokio::time::timeout(Duration::from_millis(1), op.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
      assert_eq!(later.relay, b);
      assert!(matches!(later.outcome, Ok(RequestEvent::Eose)));
      assert_eq!(requests.load(Ordering::SeqCst), 2);
      tokio::time::advance(Duration::from_millis(499)).await;
      assert!(op.next().now_or_never().is_none());
      tokio::time::advance(Duration::from_millis(1)).await;
      assert!(op.next().await.is_none());
      assert_eq!(started.elapsed(), Duration::from_secs(1));
    }
  }
}

#[tokio::test(start_paused = true)]
async fn rapid_membership_snapshots_use_the_child_owners_activation_set() {
  let a = RelayIdentity::try_new("wss://a.example").unwrap();
  let b = RelayIdentity::try_new("wss://b.example").unwrap();
  let (pool, _, requests, _driver) = pool(None);
  let membership: OperationSpec<Vec<RelayIdentity>, Infallible, ()> =
    OperationSpec::new(move || {
      Ok((
        (),
        Box::pin(
          futures_util::stream::iter([Ok(vec![a.clone(), b.clone()]), Ok(vec![a.clone()])])
            .chain(futures_util::stream::pending()),
        ),
      ))
    });
  let group = DynamicRelayGroup::new(pool, membership, GroupConfig::default());
  let options = GroupRequestOptions::from_config(&GroupConfig::default())
    .with_condition(applecider::relay::all_current_relays_settled());
  let mut op = group
    .request_with_options(vec![Filter::default()], options)
    .activate();
  let first = tokio::time::timeout(Duration::from_secs(1), op.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  assert!(matches!(first.outcome, Ok(RequestEvent::Eose)));
  assert_eq!(requests.load(Ordering::SeqCst), 1);
  assert!(
    tokio::time::timeout(Duration::from_secs(1), op.next())
      .await
      .expect("completion used a separately replayed membership snapshot")
      .is_none()
  );
}

#[tokio::test]
async fn dynamic_request_options_deduplicate_before_composite_completion() {
  let first = RelayIdentity::try_new("wss://dynamic-one.example").unwrap();
  let second = RelayIdentity::try_new("wss://dynamic-two.example").unwrap();
  let (pool, _driver) =
    RelayPool::new(BurstFactory { event_count: 1 }, Default::default()).unwrap();
  let membership: OperationSpec<Vec<RelayIdentity>, Infallible, ()> = OperationSpec::new({
    let first = first.clone();
    let second = second.clone();
    move || {
      Ok((
        (),
        Box::pin(futures_util::stream::iter([Ok(vec![
          first.clone(),
          second.clone(),
        ])])),
      ))
    }
  });
  let config =
    GroupConfig::try_new(64, 1, Duration::from_millis(1), Duration::from_secs(1)).unwrap();
  let options = GroupRequestOptions::from_config(&config)
    .with_condition(applecider::relay::all_current_relays_settled());
  let group = DynamicRelayGroup::new(pool, membership, config);
  let values = group
    .request_with_options(vec![Filter::default()], options)
    .activate()
    .collect::<Vec<_>>()
    .await;

  assert_eq!(
    values
      .iter()
      .filter(
        |item| matches!(item, Ok(tagged) if matches!(tagged.outcome, Ok(RequestEvent::Event(_))))
      )
      .count(),
    1,
    "dynamic request dedup retains only the first relay provenance"
  );
  assert_eq!(
    values
      .iter()
      .filter(|item| matches!(item, Ok(tagged) if matches!(tagged.outcome, Ok(RequestEvent::Eose))))
      .count(),
    2,
    "all-current completion observes both activation-time members"
  );
}

#[tokio::test(start_paused = true)]
async fn group_requests_preserve_eose_before_outer_timeout() {
  let relay = RelayIdentity::try_new("wss://complete.example").unwrap();
  let config =
    GroupConfig::try_new(64, 4096, Duration::from_secs(1), Duration::from_secs(10)).unwrap();
  let (pool, _, _, _driver) = pool(None);
  let fixed = RelayGroup::try_new(pool.clone(), [relay.clone()], config.clone()).unwrap();
  let membership: OperationSpec<Vec<RelayIdentity>, Infallible, ()> = OperationSpec::new({
    let relay = relay.clone();
    move || {
      Ok((
        (),
        Box::pin(futures_util::stream::iter([Ok(vec![relay.clone()])])),
      ))
    }
  });
  let dynamic = DynamicRelayGroup::new(pool, membership, config);

  let mut fixed_request = fixed.request(vec![Filter::default()]).activate();
  assert!(matches!(
    fixed_request.next().await,
    Some(Ok(tagged)) if matches!(tagged.outcome, Ok(RequestEvent::Eose))
  ));
  tokio::time::advance(Duration::from_secs(1)).await;
  assert!(fixed_request.next().await.is_none());

  let mut dynamic_request = dynamic.request(vec![Filter::default()]).activate();
  assert!(matches!(
    dynamic_request.next().await,
    Some(Ok(tagged)) if matches!(tagged.outcome, Ok(RequestEvent::Eose))
  ));
  tokio::time::advance(Duration::from_secs(1)).await;
  assert!(dynamic_request.next().await.is_none());
}

#[tokio::test]
async fn group_all_condition_is_activation_local_across_separate_events() {
  let first = RelayIdentity::try_new("wss://first-latch.example").unwrap();
  let second = RelayIdentity::try_new("wss://second-latch.example").unwrap();
  let (pool, _, _, _driver) = pool(None);
  let config =
    GroupConfig::try_new(64, 4096, Duration::from_millis(1), Duration::from_secs(1)).unwrap();
  let group = RelayGroup::try_new(pool, [first.clone(), second.clone()], config.clone()).unwrap();
  let condition = all_conditions([
    GroupRequestCondition::Predicate(Arc::new({
      let first = first.clone();
      move |relay, event| relay == &first && matches!(event, RequestEvent::Eose)
    })),
    GroupRequestCondition::Predicate(Arc::new({
      let second = second.clone();
      move |relay, event| relay == &second && matches!(event, RequestEvent::Eose)
    })),
  ]);
  let options = GroupRequestOptions::from_config(&config).with_condition(condition);

  for _ in 0..2 {
    let values = group
      .request_with_options(vec![Filter::default()], options.clone())
      .activate()
      .collect::<Vec<_>>()
      .await;
    assert_eq!(
      values
        .iter()
        .filter(
          |item| matches!(item, Ok(tagged) if matches!(tagged.outcome, Ok(RequestEvent::Eose)))
        )
        .count(),
      2,
      "each activation must latch both distinct relay predicates afresh"
    );
  }
}

#[tokio::test]
async fn group_deduplication_keeps_first_provenance_and_reemits_after_bounded_eviction() {
  use applecider::streams::{Capacity, Tagged, dedup_lru_by};

  let values = dedup_lru_by(
    futures_util::stream::iter([
      Tagged {
        key: "first",
        value: Some("event-a"),
      },
      Tagged {
        key: "second",
        value: Some("event-a"),
      },
      Tagged {
        key: "status",
        value: None,
      },
      Tagged {
        key: "third",
        value: Some("event-b"),
      },
      Tagged {
        key: "after-eviction",
        value: Some("event-a"),
      },
    ]),
    Capacity::new(1).unwrap(),
    |item| item.value,
  )
  .collect::<Vec<_>>()
  .await;

  assert_eq!(
    values.iter().map(|item| item.key).collect::<Vec<_>>(),
    vec!["first", "status", "third", "after-eviction"]
  );
}

#[tokio::test]
async fn fixed_group_is_cold_deduplicates_members_and_activations_stay_independent() {
  let relay = RelayIdentity::try_new("wss://relay.example").unwrap();
  let (pool, creates, requests, _driver) = pool(None);
  let group = RelayGroup::new(pool, [relay.clone(), relay]).unwrap();
  let spec = group.request(vec![Filter::default()]);
  assert_eq!(
    creates.load(Ordering::SeqCst),
    0,
    "constructing a group must not create a relay"
  );

  let mut first = spec.activate();
  let mut second = spec.activate();
  let (first_eose, second_eose) = tokio::join!(first.next(), second.next());
  assert!(
    matches!(first_eose, Some(Ok(tagged)) if matches!(tagged.outcome, Ok(RequestEvent::Eose)))
  );
  assert!(
    matches!(second_eose, Some(Ok(tagged)) if matches!(tagged.outcome, Ok(RequestEvent::Eose)))
  );
  assert_eq!(
    creates.load(Ordering::SeqCst),
    1,
    "the pool must share one physical relay"
  );
  assert_eq!(
    requests.load(Ordering::SeqCst),
    2,
    "each group activation must own one child operation"
  );
}

#[tokio::test(start_paused = true)]
async fn fixed_request_keeps_partial_failure_provenance_and_finishes_after_grace() {
  let healthy = RelayIdentity::try_new("wss://healthy.example").unwrap();
  let rejected = RelayIdentity::try_new("wss://rejected.example").unwrap();
  let silent = RelayIdentity::try_new("wss://silent.example").unwrap();
  let creates = Arc::new(AtomicUsize::new(0));
  let requests = Arc::new(AtomicUsize::new(0));
  let (pool, _driver) = RelayPool::new(
    TestFactory {
      publications: Arc::default(),
      creates,
      requests,
      closes: Arc::new(AtomicUsize::new(0)),
      fail: Some(rejected.clone()),
      silent: Some(silent.clone()),
    },
    Default::default(),
  )
  .unwrap();
  let group = RelayGroup::new(pool, [healthy.clone(), rejected.clone(), silent]).unwrap();
  let mut operation = group.request(vec![Filter::default()]).activate();

  let first = operation.next().await.unwrap().unwrap();
  let second = operation.next().await.unwrap().unwrap();
  let tagged = [first, second];
  assert!(
    tagged
      .iter()
      .any(|item| item.relay == healthy && matches!(item.outcome, Ok(RequestEvent::Eose)))
  );
  assert!(
    tagged
      .iter()
      .any(|item| item.relay == rejected && matches!(item.outcome, Err(GroupRelayError::Pool(_))))
  );
  assert!(
    operation.next().now_or_never().is_none(),
    "EOSE must remain observable before the grace deadline"
  );
  tokio::time::advance(Duration::from_secs(5)).await;
  assert!(
    operation.next().await.is_none(),
    "first EOSE must end the group after exactly one grace interval"
  );
}

#[tokio::test]
async fn dynamic_open_empty_membership_waits_then_starts_exactly_one_child() {
  let relay = RelayIdentity::try_new("wss://later.example").unwrap();
  let (pool, creates, requests, _driver) = pool(None);
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let receiver = Arc::new(std::sync::Mutex::new(Some(rx)));
  let membership: OperationSpec<Vec<RelayIdentity>, Infallible, ()> =
    OperationSpec::new(move || {
      let rx = receiver
        .lock()
        .unwrap()
        .take()
        .expect("test membership activates once");
      Ok((
        (),
        Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(rx)),
      ))
    });
  let group = DynamicRelayGroup::new(pool, membership, GroupConfig::default());
  let mut operation = group.request(vec![Filter::default()]).activate();

  assert!(
    tokio::time::timeout(Duration::from_millis(10), operation.next())
      .await
      .is_err(),
    "an open empty membership must stay pending"
  );
  assert_eq!(creates.load(Ordering::SeqCst), 0);
  tx.send(Ok(vec![relay.clone(), relay.clone()])).unwrap();
  let value = operation.next().await.unwrap().unwrap();
  assert_eq!(value.relay, relay);
  assert!(matches!(value.outcome, Ok(RequestEvent::Eose)));
  assert_eq!(
    creates.load(Ordering::SeqCst),
    1,
    "duplicate membership identities must create one child"
  );
  assert_eq!(requests.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn dynamic_membership_removal_cancels_only_the_removed_live_child() {
  let relay = RelayIdentity::try_new("wss://removed.example").unwrap();
  let creates = Arc::new(AtomicUsize::new(0));
  let requests = Arc::new(AtomicUsize::new(0));
  let closes = Arc::new(AtomicUsize::new(0));
  let (pool, _driver) = RelayPool::new(
    TestFactory {
      publications: Arc::default(),
      creates: Arc::clone(&creates),
      requests,
      closes: Arc::clone(&closes),
      fail: None,
      silent: None,
    },
    Default::default(),
  )
  .unwrap();
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let receiver = Arc::new(std::sync::Mutex::new(Some(rx)));
  let membership: OperationSpec<Vec<RelayIdentity>, Infallible, ()> =
    OperationSpec::new(move || {
      let rx = receiver
        .lock()
        .unwrap()
        .take()
        .expect("test membership activates once");
      Ok((
        (),
        Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(rx)),
      ))
    });
  let group = DynamicRelayGroup::new(pool, membership, GroupConfig::default());
  let mut operation = group.subscribe(vec![Filter::default()]).activate();

  tx.send(Ok(vec![relay])).unwrap();
  assert!(
    matches!(operation.next().await, Some(Ok(tagged)) if matches!(tagged.outcome, Ok(applecider::relay::SubscriptionEvent::Eose)))
  );
  assert_eq!(creates.load(Ordering::SeqCst), 1);
  tx.send(Ok(vec![])).unwrap();
  for _ in 0..64 {
    assert!(operation.next().now_or_never().is_none());
    if closes.load(Ordering::SeqCst) == 1 {
      break;
    }
    tokio::task::yield_now().await;
  }
  assert_eq!(
    closes.load(Ordering::SeqCst),
    1,
    "removing one member must drop its live child once"
  );
}

#[tokio::test(start_paused = true)]
async fn dynamic_request_timeout_is_one_group_terminal_outcome() {
  let (pool, _, _, _driver) = pool(None);
  let membership: OperationSpec<Vec<RelayIdentity>, Infallible, ()> =
    OperationSpec::new(|| Ok(((), Box::pin(futures_util::stream::pending()))));
  let config =
    GroupConfig::try_new(64, 4096, Duration::from_secs(5), Duration::from_secs(1)).unwrap();
  let group = DynamicRelayGroup::new(pool, membership, config);
  let mut operation = group.request(vec![Filter::default()]).activate();
  tokio::time::advance(Duration::from_secs(1)).await;
  assert!(matches!(
    operation.next().await,
    Some(Err(GroupOperationError::Timeout { .. }))
  ));
  assert!(
    operation.next().await.is_none(),
    "timeout must fuse the operation tree and emit no synthetic child results"
  );
}

#[tokio::test(start_paused = true)]
async fn dynamic_all_silent_request_times_out_at_group_boundary_and_tears_down_once() {
  let first = RelayIdentity::try_new("wss://silent-one.example").unwrap();
  let second = RelayIdentity::try_new("wss://silent-two.example").unwrap();
  let creates = Arc::new(AtomicUsize::new(0));
  let requests = Arc::new(AtomicUsize::new(0));
  let closes = Arc::new(AtomicUsize::new(0));
  let (pool, _driver) = RelayPool::new(
    SilentFactory {
      creates: Arc::clone(&creates),
      requests: Arc::clone(&requests),
      closes: Arc::clone(&closes),
      send_eose: false,
    },
    Default::default(),
  )
  .unwrap();
  let (membership_tx, membership_rx) = tokio::sync::mpsc::unbounded_channel();
  let membership_drops = Arc::new(AtomicUsize::new(0));
  let config =
    GroupConfig::try_new(64, 4096, Duration::from_secs(5), Duration::from_secs(1)).unwrap();
  let group = DynamicRelayGroup::new(
    pool,
    tracked_membership(membership_rx, Arc::clone(&membership_drops)),
    config,
  );
  let mut operation = group.request(vec![Filter::default()]).activate();

  membership_tx.send(Ok(vec![first, second])).unwrap();
  for _ in 0..8 {
    assert!(
      operation.next().now_or_never().is_none(),
      "all-silent children must leave the request pending before its whole deadline"
    );
    tokio::task::yield_now().await;
    if creates.load(Ordering::SeqCst) == 2 {
      break;
    }
  }
  assert_eq!(creates.load(Ordering::SeqCst), 2);
  assert_eq!(requests.load(Ordering::SeqCst), 2);
  // `send_req` deliberately yields before arming its close-on-drop guard.
  // Give both admitted children a deterministic poll turn before the deadline.
  tokio::task::yield_now().await;
  assert!(operation.next().now_or_never().is_none());

  tokio::time::advance(Duration::from_secs(1)).await;
  assert!(matches!(
    operation.next().await,
    Some(Err(GroupOperationError::Timeout { duration })) if duration == Duration::from_secs(1)
  ));
  assert!(
    operation.next().await.is_none(),
    "a whole timeout must fuse the group result"
  );
  drop(operation);
  for _ in 0..4 {
    tokio::task::yield_now().await;
    if membership_drops.load(Ordering::SeqCst) == 1 {
      break;
    }
  }

  assert_eq!(
    closes.load(Ordering::SeqCst),
    2,
    "the group boundary must cancel every active silent child exactly once"
  );
  assert_eq!(
    membership_drops.load(Ordering::SeqCst),
    1,
    "the active membership dependency must be released exactly once"
  );
}

#[tokio::test(start_paused = true)]
async fn dynamic_request_competing_terminal_schedules_fuse_one_outcome_and_cleanup_once() {
  // These are deliberately scheduled at the same paused-clock boundary.  The
  // public contract permits either winner, but never two terminal outcomes or
  // repeated cancellation of the one active child/dependency tree.
  for membership_error_first in [true, false] {
    let relay = RelayIdentity::try_new("wss://race.example").unwrap();
    let closes = Arc::new(AtomicUsize::new(0));
    let requests = Arc::new(AtomicUsize::new(0));
    let (pool, _driver) = RelayPool::new(
      SilentFactory {
        creates: Arc::new(AtomicUsize::new(0)),
        requests: Arc::clone(&requests),
        closes: Arc::clone(&closes),
        send_eose: false,
      },
      Default::default(),
    )
    .unwrap();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let membership_drops = Arc::new(AtomicUsize::new(0));
    let config =
      GroupConfig::try_new(64, 4096, Duration::from_secs(5), Duration::from_secs(1)).unwrap();
    let group = DynamicRelayGroup::new(
      pool,
      tracked_membership(rx, Arc::clone(&membership_drops)),
      config,
    );
    let mut operation = group.request(vec![Filter::default()]).activate();
    tx.send(Ok(vec![relay])).unwrap();
    for _ in 0..8 {
      assert!(operation.next().now_or_never().is_none());
      tokio::task::yield_now().await;
      if requests.load(Ordering::SeqCst) == 1 {
        break;
      }
    }
    assert_eq!(
      requests.load(Ordering::SeqCst),
      1,
      "the raced request has one active child"
    );
    tokio::task::yield_now().await;
    assert!(operation.next().now_or_never().is_none());

    if membership_error_first {
      tx.send(Err(MembershipError)).unwrap();
      tokio::time::advance(Duration::from_secs(1)).await;
    } else {
      tokio::time::advance(Duration::from_secs(1)).await;
      tx.send(Err(MembershipError)).unwrap();
    }
    let terminal = operation.next().await;
    assert!(
      matches!(
        terminal,
        Some(Err(GroupOperationError::Membership(_)))
          | Some(Err(GroupOperationError::Timeout { .. }))
      ),
      "membership failure and deadline must race to one typed group terminal result"
    );
    assert!(
      operation.next().await.is_none(),
      "a fused request cannot emit a second terminal result"
    );
    drop(operation);
    for _ in 0..4 {
      tokio::task::yield_now().await;
      if membership_drops.load(Ordering::SeqCst) == 1 {
        break;
      }
    }
    assert_eq!(
      closes.load(Ordering::SeqCst),
      1,
      "the raced child is cancelled at most once"
    );
    assert_eq!(
      membership_drops.load(Ordering::SeqCst),
      1,
      "the raced membership view is dropped once"
    );
  }
}

#[tokio::test]
async fn dynamic_request_completion_membership_change_child_terminal_and_drop_are_single_terminal_paths()
 {
  // Membership completion while empty: normal EOF is the sole terminal path.
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let drops = Arc::new(AtomicUsize::new(0));
  let (pool, _driver) = RelayPool::new(
    SilentFactory {
      creates: Arc::new(AtomicUsize::new(0)),
      requests: Arc::new(AtomicUsize::new(0)),
      closes: Arc::new(AtomicUsize::new(0)),
      send_eose: false,
    },
    Default::default(),
  )
  .unwrap();
  let group = DynamicRelayGroup::new(
    pool,
    tracked_membership(rx, Arc::clone(&drops)),
    GroupConfig::default(),
  );
  let mut empty = group.request(vec![Filter::default()]).activate();
  drop(tx);
  assert!(empty.next().await.is_none());
  assert!(empty.next().await.is_none(), "normal completion is fused");
  for _ in 0..4 {
    tokio::task::yield_now().await;
  }
  assert_eq!(drops.load(Ordering::SeqCst), 1);

  // A membership removal then completion cancels its one former child once.
  let relay = RelayIdentity::try_new("wss://changed.example").unwrap();
  let closes = Arc::new(AtomicUsize::new(0));
  let requests = Arc::new(AtomicUsize::new(0));
  let drops = Arc::new(AtomicUsize::new(0));
  let (pool, _driver) = RelayPool::new(
    SilentFactory {
      creates: Arc::new(AtomicUsize::new(0)),
      requests: Arc::clone(&requests),
      closes: Arc::clone(&closes),
      send_eose: false,
    },
    Default::default(),
  )
  .unwrap();
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let group = DynamicRelayGroup::new(
    pool,
    tracked_membership(rx, Arc::clone(&drops)),
    GroupConfig::default(),
  );
  let mut changed = group.request(vec![Filter::default()]).activate();
  tx.send(Ok(vec![relay])).unwrap();
  for _ in 0..8 {
    let _ = changed.next().now_or_never();
    tokio::task::yield_now().await;
    if requests.load(Ordering::SeqCst) == 1 {
      break;
    }
  }
  tx.send(Ok(vec![])).unwrap();
  drop(tx);
  assert!(changed.next().await.is_none());
  assert!(changed.next().await.is_none());
  for _ in 0..4 {
    tokio::task::yield_now().await;
  }
  assert_eq!(closes.load(Ordering::SeqCst), 1);
  assert_eq!(drops.load(Ordering::SeqCst), 1);

  // A child EOSE plus membership completion also produces one normal EOF.
  let relay = RelayIdentity::try_new("wss://terminal-child.example").unwrap();
  let closes = Arc::new(AtomicUsize::new(0));
  let drops = Arc::new(AtomicUsize::new(0));
  let (pool, _driver) = RelayPool::new(
    SilentFactory {
      creates: Arc::new(AtomicUsize::new(0)),
      requests: Arc::new(AtomicUsize::new(0)),
      closes: Arc::clone(&closes),
      send_eose: true,
    },
    Default::default(),
  )
  .unwrap();
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let group = DynamicRelayGroup::new(
    pool,
    tracked_membership(rx, Arc::clone(&drops)),
    GroupConfig::default(),
  );
  let mut child_terminal = group.request(vec![Filter::default()]).activate();
  tx.send(Ok(vec![relay])).unwrap();
  drop(tx);
  assert!(
    matches!(child_terminal.next().await, Some(Ok(tagged)) if matches!(tagged.outcome, Ok(RequestEvent::Eose)))
  );
  assert!(child_terminal.next().await.is_none());
  assert!(child_terminal.next().await.is_none());
  for _ in 0..4 {
    tokio::task::yield_now().await;
  }
  assert_eq!(closes.load(Ordering::SeqCst), 1);
  assert_eq!(drops.load(Ordering::SeqCst), 1);

  // Caller cancellation emits no invented result and releases each dependency once.
  let relay = RelayIdentity::try_new("wss://dropped.example").unwrap();
  let closes = Arc::new(AtomicUsize::new(0));
  let requests = Arc::new(AtomicUsize::new(0));
  let drops = Arc::new(AtomicUsize::new(0));
  let (pool, _driver) = RelayPool::new(
    SilentFactory {
      creates: Arc::new(AtomicUsize::new(0)),
      requests: Arc::clone(&requests),
      closes: Arc::clone(&closes),
      send_eose: false,
    },
    Default::default(),
  )
  .unwrap();
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let group = DynamicRelayGroup::new(
    pool,
    tracked_membership(rx, Arc::clone(&drops)),
    GroupConfig::default(),
  );
  let mut cancelled = group.request(vec![Filter::default()]).activate();
  tx.send(Ok(vec![relay])).unwrap();
  for _ in 0..8 {
    let _ = cancelled.next().now_or_never();
    tokio::task::yield_now().await;
    if requests.load(Ordering::SeqCst) == 1 {
      break;
    }
  }
  tokio::task::yield_now().await;
  assert!(cancelled.next().now_or_never().is_none());
  drop(cancelled);
  for _ in 0..4 {
    tokio::task::yield_now().await;
  }
  assert_eq!(closes.load(Ordering::SeqCst), 1);
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[ignore = "manual release benchmark"]
async fn bench_relay_membership() {
  let (pool, creates, requests, _driver) = pool(None);
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let membership = tracked_membership(rx, Arc::new(AtomicUsize::new(0)));
  let group = DynamicRelayGroup::new(pool, membership, GroupConfig::default());
  let mut live = group.subscribe(vec![Filter::default()]).activate();
  let relays: Vec<_> = (0..16)
    .map(|i| RelayIdentity::try_new(format!("wss://r{i}.example")).unwrap())
    .collect();

  // Alternate disjoint groups. Wait for every new subscription before switching.
  let (groups, _) = relays.as_chunks::<8>();
  let start = std::time::Instant::now();
  for members in groups.iter().cycle().take(500) {
    tx.send(Ok(members.to_vec())).unwrap();
    for _ in members {
      let reply = live.next().await.unwrap().unwrap();
      assert!(matches!(
        reply.outcome,
        Ok(applecider::relay::SubscriptionEvent::Eose)
      ));
    }
  }
  println!("replace 8 live relays: {:?}/update", start.elapsed() / 500);
  assert_eq!(creates.load(Ordering::SeqCst), 16);
  assert_eq!(requests.load(Ordering::SeqCst), 500 * 8);
}

async fn completion_group(dynamic: bool, predicate: bool, delayed: bool) {
  let condition = if predicate {
    // Nested readiness must commit just as a direct predicate does.
    all_conditions([
      GroupRequestCondition::Any(vec![
        marker_condition(),
        GroupRequestCondition::Predicate(Arc::new(|_, _| false)),
      ]),
      marker_condition(),
    ])
  } else {
    applecider::relay::all_current_relays_settled()
  };
  let (mut op, sockets, _membership, _driver) = timed_group(
    dynamic,
    condition,
    Duration::from_secs(2),
    Duration::from_secs(1),
  );
  pending_loss(&mut op).await;
  for socket in &sockets {
    assert_eq!(socket.attempts.load(Ordering::SeqCst), 1);
  }
  if predicate {
    marker(&sockets[0], "marker-terminal");
    let trigger = tokio::time::timeout(Duration::from_secs(1), op.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert_eq!(
      trigger.relay,
      RelayIdentity::try_new("wss://a.example").unwrap()
    );
    assert!(
      matches!(trigger.outcome, Ok(RequestEvent::Event(event)) if event.id == "marker-terminal")
    );
  } else {
    for (index, socket) in sockets.iter().enumerate() {
      socket.reply(false);
      let trigger = tokio::time::timeout(Duration::from_secs(1), op.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
      assert_eq!(
        trigger.relay,
        RelayIdentity::try_new(format!("wss://{}.example", ["a", "b", "c"][index])).unwrap()
      );
      assert!(matches!(trigger.outcome, Ok(RequestEvent::Eose)));
      if index < 2 {
        pending_loss(&mut op).await;
      }
    }
  }
  if delayed {
    tokio::time::advance(Duration::from_secs(4)).await;
  }
  ends_now(&mut op).await;
  ends_now(&mut op).await;
  for socket in &sockets {
    assert_eq!(socket.attempts.load(Ordering::SeqCst), 1);
  }
}

macro_rules! completion_group_case {
  ($name:ident, $dynamic:expr, $predicate:expr, $delayed:expr) => {
    #[tokio::test(start_paused = true)]
    async fn $name() {
      completion_group($dynamic, $predicate, $delayed).await;
    }
  };
}
completion_group_case!(completion_fixed_settled_immediate, false, false, false);
completion_group_case!(completion_fixed_settled_delayed, false, false, true);
completion_group_case!(completion_dynamic_settled_immediate, true, false, false);
completion_group_case!(completion_dynamic_settled_delayed, true, false, true);
completion_group_case!(completion_fixed_predicate_immediate, false, true, false);
completion_group_case!(completion_fixed_predicate_delayed, false, true, true);
completion_group_case!(completion_dynamic_predicate_immediate, true, true, false);
completion_group_case!(completion_dynamic_predicate_delayed, true, true, true);

#[tokio::test(start_paused = true)]
async fn held_request_releases_reply_view_on_eose_or_closed() {
  for eose in [true, false] {
    let socket = LossSocket::new(16);
    let mut op = Relay::new(socket.clone())
      .request(vec![Filter::default()])
      .activate();
    assert!(op.next().now_or_never().is_none());
    assert_eq!(socket.frames.receiver_count(), 1);
    if eose {
      socket.reply(false);
    } else {
      socket
        .frames
        .send(RelayEvent::Message(RelayMessage::Closed {
          id: socket.id.lock().unwrap().clone().unwrap(),
          message: "done".into(),
        }))
        .unwrap();
    }
    let first = op.next().await.unwrap().unwrap();
    assert!(matches!(
      (first, eose),
      (RequestEvent::Eose, true) | (RequestEvent::Closed { .. }, false)
    ));
    assert_eq!(socket.frames.receiver_count(), 0);
    assert_eq!(socket.closes.load(Ordering::SeqCst), usize::from(eose));
    assert!(op.next().await.is_none());
    assert_eq!(socket.frames.receiver_count(), 0);
    assert_eq!(socket.closes.load(Ordering::SeqCst), usize::from(eose));
  }
}

#[tokio::test(start_paused = true)]
async fn held_predicate_result_releases_all_children_and_membership() {
  for dynamic in [false, true] {
    let (mut op, sockets, membership, _driver) = timed_group(
      dynamic,
      marker_condition(),
      Duration::from_secs(10),
      Duration::from_secs(1),
    );
    pending_loss(&mut op).await;
    let views = || {
      sockets
        .iter()
        .map(|s| s.frames.receiver_count())
        .sum::<usize>()
    };
    assert_eq!(views(), 3);
    marker(&sockets[0], "marker-done");
    assert!(
      matches!(op.next().await.unwrap().unwrap().outcome, Ok(RequestEvent::Event(e)) if e.id == "marker-done")
    );
    for _ in 0..32 {
      tokio::task::yield_now().await;
    }
    assert_eq!(views(), 0);
    for socket in &sockets {
      assert_eq!(socket.closes.load(Ordering::SeqCst), 1);
    }
    if dynamic {
      assert!(membership.is_closed());
    }
    ends_now(&mut op).await;
    assert_eq!(views(), 0);
  }
}

#[tokio::test(start_paused = true)]
async fn request_errors_remain_final_across_deadline() {
  use applecider::relay::RelayOperationError as E;
  let span = Duration::from_secs(5);
  for delayed in [false, true] {
    for case in ["invalid", "admission", "lag"] {
      let mut socket = LossSocket::new(1);
      socket.fail_first = case == "admission";
      let filters = if case == "invalid" {
        vec![]
      } else {
        vec![Filter::default()]
      };
      let mut op = Relay::new(socket.clone())
        .request_with_timeout(filters, span)
        .activate();
      if case == "lag" {
        assert!(op.next().now_or_never().is_none());
        socket.reply(true);
      }
      let first = op.next().await.unwrap().unwrap_err();
      assert!(matches!(
        (case, &first),
        ("invalid", E::InvalidInput(_))
          | ("admission", E::Admission(SendError::Stopped))
          | ("lag", E::Lagged { missed: 4 })
      ));
      assert_eq!(
        socket.attempts.load(Ordering::SeqCst),
        usize::from(case != "invalid")
      );
      if delayed {
        tokio::time::advance(span * 2).await;
      }
      let second = op.next().await;
      assert!(second.is_none(), "{case} after {first:?}: {second:?}");
      assert!(op.next().await.is_none());
    }
  }
}

#[tokio::test(start_paused = true)]
async fn group_sleep_across_deadlines_uses_observed_eligibility() {
  use GroupRequestCondition::FirstEose;
  for dynamic in [false, true] {
    for (hard, grace, condition, send_marker, expect_timeout) in [
      (1, 1, FirstEose, false, true),
      (1, 10, FirstEose, false, true),
      (
        10,
        1,
        all_conditions([FirstEose, marker_condition()]),
        false,
        true,
      ),
      (10, 1, FirstEose, false, false),
      (
        10,
        1,
        all_conditions([
          FirstEose,
          GroupRequestCondition::Any(vec![marker_condition()]),
        ]),
        true,
        false,
      ),
    ] {
      let (mut op, sockets, _membership, _driver) = timed_group(
        dynamic,
        condition,
        Duration::from_secs(hard),
        Duration::from_secs(grace),
      );
      pending_loss(&mut op).await;
      sockets[0].reply(false);
      assert!(matches!(
        op.next().await.unwrap().unwrap().outcome,
        Ok(RequestEvent::Eose)
      ));
      if send_marker {
        marker(&sockets[1], "marker-ready");
        assert!(matches!(
          op.next().await.unwrap().unwrap().outcome,
          Ok(RequestEvent::Event(_))
        ));
      }
      tokio::time::advance(Duration::from_secs(20)).await;
      if expect_timeout {
        assert!(
          matches!(op.next().await, Some(Err(GroupOperationError::Timeout { duration })) if duration == Duration::from_secs(hard))
        );
      }
      ends_now(&mut op).await;
      ends_now(&mut op).await;
    }
  }
}

#[tokio::test(start_paused = true)]
async fn unobserved_group_reply_cannot_beat_timeout() {
  for dynamic in [false, true] {
    for grace in [false, true] {
      for service_timer in [true, false] {
        let hard = Duration::from_secs(10);
        let condition = if grace {
          GroupRequestCondition::FirstEose
        } else {
          marker_condition()
        };
        let (mut op, sockets, _membership, _driver) =
          timed_group(dynamic, condition, hard, Duration::from_secs(1));
        pending_loss(&mut op).await;
        if grace {
          sockets[0].reply(false);
          assert!(matches!(
            op.next().await.unwrap().unwrap().outcome,
            Ok(RequestEvent::Eose)
          ));
          pending_loss(&mut op).await;
        }
        marker(&sockets[1], "marker-queued");
        for _ in 0..4 {
          tokio::task::yield_now().await;
        }
        let start = tokio::time::Instant::now();
        let resume = async {
          assert!(start.elapsed() >= 2 * hard);
          op.next().await
        };
        let advance = tokio::time::advance(2 * hard);
        let next = if service_timer {
          advance.await;
          resume.await
        } else {
          // advance moves the clock before yielding to the timer driver.
          tokio::join!(biased; advance, resume).1
        };
        if grace {
          assert!(next.is_none(), "{next:?}");
        } else {
          assert!(
            matches!(next, Some(Err(GroupOperationError::Timeout { duration })) if duration == hard),
            "{next:?}"
          );
        }
        ends_now(&mut op).await;
      }
    }
  }
}

#[tokio::test(start_paused = true)]
async fn membership_failure_ends_request_before_deadline() {
  let (pool, _, _, _driver) = pool(None);
  let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
  let config = GroupConfig::default();
  let span = config.request_timeout();
  let group = DynamicRelayGroup::new(pool, tracked_membership(rx, Arc::default()), config);
  let mut op = group.request(vec![Filter::default()]).activate();
  tx.send(Err(MembershipError)).unwrap();
  assert!(matches!(
    op.next().await,
    Some(Err(GroupOperationError::Membership(
      applecider::streams::ShareError::Source(MembershipError)
    )))
  ));
  tokio::time::advance(2 * span).await;
  assert!(op.next().await.is_none());
  assert!(op.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn fixed_child_failure_does_not_settle_all_originals() {
  let failed = RelayIdentity::try_new("wss://failed.example").unwrap();
  let (pool, _, _, _driver) = pool(Some(failed.clone()));
  let config = GroupConfig::default();
  let span = config.request_timeout();
  let options = GroupRequestOptions::from_config(&config)
    .with_condition(GroupRequestCondition::AllCurrentRelaysSettled);
  let group = RelayGroup::try_new(pool, [failed.clone()], config).unwrap();
  let mut op = group
    .request_with_options(vec![Filter::default()], options)
    .activate();
  let item = op.next().await.unwrap().unwrap();
  assert_eq!(item.relay, failed);
  assert!(matches!(item.outcome, Err(GroupRelayError::Pool(_))));
  // Without another poll, source exhaustion has not been observed.
  tokio::time::advance(2 * span).await;
  assert!(
    matches!(op.next().await, Some(Err(GroupOperationError::Timeout { duration })) if duration == span)
  );
  assert!(op.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn live_terminal_error_releases_demand_before_nested_taps_finish() {
  use applecider::relay::RelayOperationError;
  let span = Duration::from_secs(1);
  for cancel in [false, true] {
    let socket = LossSocket::new(1);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let record = |name| {
      let calls = calls.clone();
      move || calls.lock().unwrap().push(name)
    };
    let inner = record("inner item");
    let outer = record("outer item");
    let mut op = Relay::new(socket.clone())
      .subscribe(vec![Filter::default()])
      .tap(move |_| inner(), record("inner EOF"), record("inner drop"))
      .retry(1, |_| false)
      .repeat(1)
      .tap(move |_| outer(), record("outer EOF"), record("outer drop"))
      .timeout(span, RelayOperationError::Timeout { duration: span })
      .activate();
    assert!(op.next().now_or_never().is_none());
    socket.reply(true);
    assert!(matches!(
      op.next().await,
      Some(Err(RelayOperationError::Lagged { missed: 4 }))
    ));
    assert_eq!(socket.frames.receiver_count(), 0);
    assert_eq!(socket.closes.load(Ordering::SeqCst), 1);
    let observed = calls.lock().unwrap().clone();
    assert_eq!(observed, ["inner item", "outer item"]);
    tokio::time::advance(2 * span).await;
    if !cancel {
      assert!(op.next().await.is_none());
      assert!(op.next().await.is_none());
    }
    drop(op);
    let expected = if cancel {
      ["outer drop", "inner drop"]
    } else {
      ["inner EOF", "outer EOF"]
    };
    assert_eq!(&calls.lock().unwrap()[2..], expected);
    assert_eq!(socket.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(socket.closes.load(Ordering::SeqCst), 1);
  }
}

#[tokio::test(start_paused = true)]
async fn group_live_dedup_and_recoverable_lag_preserve_eose_and_deadline() {
  use applecider::relay::{PoolConfig, PooledRelayError, SubscriptionEvent};
  let limit = Duration::from_secs(1);
  for capacity in [1, 8] {
    let (pool, _driver) = RelayPool::new(
      BurstFactory { event_count: 4 },
      PoolConfig::default().with_operation_capacity(capacity),
    )
    .unwrap();
    let group =
      RelayGroup::new(pool, [RelayIdentity::try_new("wss://a.example").unwrap()]).unwrap();
    let mut op = group
      .subscribe(vec![Filter::default()])
      .timeout(limit, GroupOperationError::Timeout { duration: limit })
      .activate();
    let first = op.next().await.unwrap().unwrap().outcome;
    if capacity == 1 {
      assert!(matches!(
        first,
        Err(GroupRelayError::Operation(PooledRelayError::Lagged {
          missed: 4
        }))
      ));
    } else {
      assert!(matches!(first, Ok(SubscriptionEvent::Event(_))));
    }
    assert!(matches!(
      op.next().await.unwrap().unwrap().outcome,
      Ok(SubscriptionEvent::Eose)
    ));
    tokio::time::advance(2 * limit).await;
    assert!(
      matches!(op.next().await, Some(Err(GroupOperationError::Timeout { duration })) if duration == limit)
    );
    assert!(op.next().await.is_none());
  }
}

#[tokio::test]
async fn pooled_live_drop_attempts_close_before_same_turn_shutdown() {
  let closes = Arc::new(AtomicUsize::new(0));
  let (pool, driver) = RelayPool::new(
    TestFactory {
      publications: Arc::default(),
      creates: Arc::default(),
      requests: Arc::default(),
      closes: closes.clone(),
      fail: None,
      silent: None,
    },
    Default::default(),
  )
  .unwrap();
  let relay = pool.relay("wss://one.example").unwrap();
  let open = || relay.subscribe(vec![Filter::default()]).activate();
  let mut feed = open();
  let mut sibling = open();
  for live in [&mut feed, &mut sibling] {
    assert!(matches!(
      tokio::time::timeout(Duration::from_secs(1), live.next()).await,
      Ok(Some(Ok(applecider::relay::SubscriptionEvent::Eose)))
    ));
  }
  assert_eq!(closes.load(Ordering::SeqCst), 0);
  drop(sibling);
  tokio::time::timeout(Duration::from_secs(1), async {
    while closes.load(Ordering::SeqCst) == 0 {
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap();
  assert_eq!(closes.load(Ordering::SeqCst), 1);
  // No task switch between releasing the final reader and sealing the socket.
  drop(feed);
  assert!(pool.shutdown());
  assert_eq!(closes.load(Ordering::SeqCst), 2, "feed cleanup deferred");
  driver.await.unwrap();
  tokio::task::yield_now().await;
  assert_eq!(closes.load(Ordering::SeqCst), 2);
}
