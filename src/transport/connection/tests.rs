use super::fixtures::{FakeConnector, fake_transport, wait_for_state};
use super::*;

struct PendingConnector {
  attempts: AtomicUsize,
}

struct ReadyConnector {
  result: Mutex<Option<oneshot::Receiver<BoxTransport>>>,
  delivered: Arc<AtomicBool>,
}

impl TransportConnector for ReadyConnector {
  fn connect(&self, _: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    let result = self.result.lock().unwrap().take().unwrap();
    let delivered = self.delivered.clone();
    Box::pin(async move {
      let transport = result.await.unwrap();
      delivered.store(true, Ordering::Release);
      Ok(transport)
    })
  }
}

impl TransportConnector for PendingConnector {
  fn connect(&self, _url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.attempts.fetch_add(1, Ordering::SeqCst);
    Box::pin(std::future::pending())
  }
}

fn config() -> ConnectionConfig {
  ConnectionConfig {
    idle_timeout: Duration::from_secs(5),
    connect_timeout: Duration::from_secs(2),
    command_capacity: 8,
    event_capacity: 8,
    backoff: BackoffConfig {
      initial_delay: Duration::from_secs(1),
      multiplier: 1.5,
      max_delay: Duration::from_secs(10),
    },
    websocket: WebSocketConfig::default(),
    stable_interval: Duration::from_secs(60),
  }
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "release measurement of 10,000 lease cycles on one open loopback WebSocket"]
async fn bench_open_socket_lease_cycles() {
  use std::hint::black_box;
  use std::time::Instant as WallClock;
  use tokio::net::TcpListener;
  use tokio_tungstenite::{accept_async, tungstenite::Message};

  timeout(Duration::from_secs(10), async {
    let setup = WallClock::now();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}", listener.local_addr().unwrap());
    let (seen, mut observed) = mpsc::channel(2);
    let peer = tokio::spawn(async move {
      let (stream, _) = listener.accept().await.unwrap();
      let mut wire = accept_async(stream).await.unwrap();
      for expected in ["before", "after"] {
        let frame = tokio::select! {
          extra = listener.accept() => panic!("extra connection: {extra:?}"),
          frame = wire.next() => frame.unwrap().unwrap(),
        };
        assert_eq!(frame, Message::Text(expected.into()));
        seen.send(()).await.unwrap();
      }
      let frame = tokio::select! {
        extra = listener.accept() => panic!("extra connection: {extra:?}"),
        frame = wire.next() => frame.unwrap().unwrap(),
      };
      assert!(matches!(frame, Message::Close(_)));
      wire.flush().await.unwrap();
      listener
    });
    let (socket, driver) = managed_socket(endpoint, ConnectionConfig::default()).unwrap();
    let driver = tokio::spawn(driver);
    let sibling = socket.lease();
    sibling.wait_open().await.unwrap();
    sibling
      .send(SocketFrame::Text("before".into()))
      .await
      .unwrap();
    observed.recv().await.unwrap();
    println!("lease_setup elapsed_ns={}", setup.elapsed().as_nanos());
    let extra = socket.lease();
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 2);
    assert_eq!(sibling.scope.demand.load(Ordering::Acquire), 2);
    drop(extra);
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
    assert_eq!(sibling.scope.demand.load(Ordering::Acquire), 1);

    // Current-thread batches do not poll the driver concurrently. Only lease
    // acquisition/drop is timed; real socket setup and peer probes stay out.
    for batch in 0..=9 {
      assert!(matches!(socket.current_state(), ConnectionState::Open));
      assert!(Arc::ptr_eq(&socket.scope(), &sibling.scope));
      assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
      assert_eq!(sibling.scope.demand.load(Ordering::Acquire), 1);
      let started = WallClock::now();
      for _ in 0..10_000 {
        drop(black_box(socket.lease()));
      }
      let elapsed_ns = started.elapsed().as_nanos();
      assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
      assert_eq!(sibling.scope.demand.load(Ordering::Acquire), 1);
      assert!(matches!(socket.current_state(), ConnectionState::Open));
      if batch == 0 {
        println!("lease_warmup cycles=10000 elapsed_ns={elapsed_ns}");
      } else {
        println!("lease_sample batch={batch} cycles=10000 elapsed_ns={elapsed_ns}");
      }
    }

    sibling
      .send(SocketFrame::Text("after".into()))
      .await
      .unwrap();
    observed.recv().await.unwrap();
    let teardown = WallClock::now();
    drop(sibling);
    socket.shutdown();
    let (driver, peer) = timeout(Duration::from_secs(2), async { tokio::join!(driver, peer) })
      .await
      .unwrap();
    driver.unwrap().unwrap();
    let listener = peer.unwrap();
    assert!(listener.accept().now_or_never().is_none());
    println!(
      "lease_teardown connections=1 elapsed_ns={}",
      teardown.elapsed().as_nanos()
    );
  })
  .await
  .unwrap();
}

#[tokio::test(start_paused = true)]
async fn cooldown_wait_is_cancelled_when_all_demand_drops() {
  let gate = ConstructionBackoff::new(BackoffConfig::default(), Duration::from_secs(60));
  gate.record_failure(ConnectionFailure::Setup);
  let calls = Arc::new(AtomicUsize::new(0));
  let waiter = {
    let gate = gate.clone();
    let calls = calls.clone();
    tokio::spawn(async move {
      gate.wait().await;
      calls.fetch_add(1, Ordering::SeqCst);
    })
  };
  tokio::task::yield_now().await;
  waiter.abort();
  tokio::time::advance(Duration::from_secs(10)).await;
  assert_eq!(calls.load(Ordering::SeqCst), 0);
  assert_eq!(gate.failed_attempts(), 1);
}

#[tokio::test(start_paused = true)]
async fn stable_session_resets_bounded_backoff() {
  let gate = ConstructionBackoff::new(
    BackoffConfig {
      initial_delay: Duration::from_secs(1),
      multiplier: 2.0,
      max_delay: Duration::from_secs(3),
    },
    Duration::from_secs(60),
  );
  gate.record_failure(ConnectionFailure::Transport);
  gate.record_failure(ConnectionFailure::AbnormalClose);
  assert_eq!(gate.remaining_cooldown(), Duration::from_secs(2));
  gate.record_open();
  tokio::time::advance(Duration::from_secs(59)).await;
  gate.refresh_stability();
  assert_eq!(gate.failed_attempts(), 2);
  tokio::time::advance(Duration::from_secs(1)).await;
  gate.refresh_stability();
  assert_eq!(gate.failed_attempts(), 0);
}

#[tokio::test(start_paused = true)]
async fn backoff_of_duration_max_saturates_without_poisoning() {
  let never = BackoffConfig {
    initial_delay: Duration::MAX,
    multiplier: 1.0,
    max_delay: Duration::MAX,
  };
  let doubling = BackoffConfig {
    initial_delay: Duration::from_secs(1),
    multiplier: 2.0,
    max_delay: Duration::MAX,
  };
  // Doubling from one second first overflowed at the 64th failure.
  for (config, failures) in [(never, 1), (doubling, 200)] {
    let gate = ConstructionBackoff::new(config, Duration::from_secs(60));
    for _ in 0..failures {
      gate.record_failure(ConnectionFailure::Setup);
    }
    assert_eq!(gate.failed_attempts(), failures);
    assert!(gate.remaining_cooldown() > Duration::from_secs(86_400 * 365 * 29));
  }
}

#[tokio::test(start_paused = true)]
async fn stable_interval_of_duration_max_keeps_the_session_open() {
  let (transport, mut peer) = fake_transport();
  let mut config = config();
  config.stable_interval = Duration::MAX;
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector).unwrap();
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  lease.send(SocketFrame::Text("open".into())).await.unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("open".into()))
  );
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn zero_idle_releases_at_once_and_duration_max_never_does() {
  for idle_timeout in [Duration::ZERO, Duration::MAX] {
    let (transport, _peer) = fake_transport();
    let mut config = config();
    config.idle_timeout = idle_timeout;
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    drop(lease);
    if idle_timeout.is_zero() {
      wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    } else {
      tokio::time::advance(Duration::from_secs(86_400 * 365)).await;
      assert!(matches!(
        socket.current_state(),
        ConnectionState::KeepingAlive { .. }
      ));
    }
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn state_observation_is_passive_during_idle_and_cooldown() {
  let connector = Arc::new(PendingConnector {
    attempts: AtomicUsize::new(0),
  });
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let task = tokio::spawn(driver);
  let mut first = socket.state();
  let mut second = socket.state();
  assert!(matches!(first.next().await, Some(ConnectionState::Dormant)));
  assert!(matches!(
    second.next().await,
    Some(ConnectionState::Dormant)
  ));
  tokio::time::advance(Duration::from_secs(30)).await;
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
  socket.shutdown();
  task.await.unwrap().unwrap();
}

#[tokio::test]
async fn pending_handshake_shutdown_releases_resources_without_late_effects() {
  let connector = Arc::new(PendingConnector {
    attempts: AtomicUsize::new(0),
  });
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let task = tokio::spawn(driver);
  let lease = socket.lease();
  wait_for_state(&socket, |state| {
    matches!(state, ConnectionState::Connecting { .. })
  })
  .await;
  let mut backoff = socket.backoff_state();
  assert!(matches!(backoff.next().await, Some(BackoffState::Ready)));
  socket.shutdown();
  task.await.unwrap().unwrap();
  drop(lease);
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
  assert!(matches!(socket.current_state(), ConnectionState::Stopped));
}

#[tokio::test(start_paused = true)]
async fn connect_timeout_finishes_the_waiter_and_event_view() {
  let connector = Arc::new(PendingConnector {
    attempts: AtomicUsize::new(0),
  });
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let driver = tokio::spawn(driver);
  let mut events = socket.subscribe();
  assert_eq!(
    timeout(Duration::from_secs(3), events.wait_open())
      .await
      .unwrap(),
    Err(LeaseSendError::Write(ConnectionError::ConnectTimeout))
  );
  assert!(
    matches!(events.next().await, Some(Ok(ConnectionEvent::Disconnected { cause, will_retry: false })) if *cause == ConnectionError::ConnectTimeout)
  );
  assert!(events.next().await.is_none());
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[test]
fn connection_config_rejects_each_invalid_field() {
  let mut invalid = config();
  invalid.command_capacity = 0;
  assert_eq!(
    invalid.validate(),
    Err(ConnectionConfigError::ZeroCommandCapacity)
  );

  let mut invalid = config();
  invalid.event_capacity = 0;
  assert_eq!(
    invalid.validate(),
    Err(ConnectionConfigError::ZeroEventCapacity)
  );

  let mut invalid = config();
  invalid.connect_timeout = Duration::ZERO;
  assert_eq!(
    invalid.validate(),
    Err(ConnectionConfigError::ZeroConnectTimeout)
  );

  for multiplier in [0.0, 0.5, f64::NAN, f64::INFINITY] {
    let mut invalid = config();
    invalid.backoff.multiplier = multiplier;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::InvalidBackoffMultiplier)
    );
  }

  let mut invalid = config();
  invalid.backoff.max_delay = invalid.backoff.initial_delay - Duration::from_millis(1);
  assert_eq!(
    invalid.validate(),
    Err(ConnectionConfigError::MaxBackoffBelowInitial)
  );
}

#[test]
fn public_constructor_inventory_is_fallible() {
  assert!(crate::streams::Multicast::<u8>::try_new(0).is_err());
  assert!(crate::streams::Replay::<u8>::try_new(0, 1).is_err());
  assert!(
    ConnectionConfig::try_new(
      Duration::ZERO,
      Duration::from_secs(1),
      1,
      1,
      BackoffConfig::default(),
    )
    .is_ok()
  );
  assert!(managed_socket("not a websocket url", config()).is_err());
  assert!(
    managed_socket_with_connector(
      "not a websocket url",
      config(),
      FakeConnector::new(Vec::new()),
    )
    .is_err()
  );
}

async fn yield_driver() {
  for _ in 0..4 {
    tokio::task::yield_now().await;
  }
}

#[tokio::test(start_paused = true)]
async fn no_io_before_the_host_runs_socket_driver() {
  use futures_util::FutureExt;

  let (transport, _peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let lease = socket.lease();
  let subscription = socket.subscribe();
  let mut view = socket.events();
  assert!(view.next().now_or_never().is_none());
  yield_driver().await;
  let pre_driver_calls = connector.attempts.load(Ordering::SeqCst);
  let driver = tokio::spawn(driver);
  lease.wait_open().await.unwrap();
  subscription.wait_open().await.unwrap();
  assert!(matches!(
    view.next().await,
    Some(ManagedSocketEvent::Connection(ConnectionEvent::Opened))
  ));
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert_eq!(
    pre_driver_calls, 0,
    "demand performed I/O without host polling driver"
  );
}

#[tokio::test]
async fn cancellation_hides_a_limit_recorded_before_session_retirement() {
  let (socket, driver) = managed_socket("ws://127.0.0.1:1", config()).unwrap();
  let mut events = socket.subscribe();
  // The adapter observed a limit, but shutdown won before the driver
  // committed the terminal cause. No socket I/O is needed for this race.
  events
    .lease
    .scope
    .read_limit
    .set(ReadLimit {
      size: 17,
      max_size: 16,
    })
    .unwrap();
  assert_eq!(events.read_limit(), None);
  drop(driver);
  assert!(matches!(
    events.next().await,
    Some(Ok(ConnectionEvent::Cancelled))
  ));
  assert_eq!(events.read_limit(), None);
}

#[tokio::test(start_paused = true)]
async fn late_demand_cannot_reopen_a_stopped_lifecycle() {
  use futures_util::FutureExt;

  let connector = FakeConnector::new(Vec::new());
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  socket.shutdown();
  driver.await.unwrap();
  let lease = socket.lease();
  assert_eq!(lease.wait_open().await, Err(LeaseSendError::DriverStopped));
  let mut late = socket.events();
  assert!(matches!(
    late.next().now_or_never(),
    Some(Some(ManagedSocketEvent::Connection(
      ConnectionEvent::Cancelled
    )))
  ));
  assert!(late.next().await.is_none());
  yield_driver().await;
  assert!(matches!(socket.current_state(), ConnectionState::Stopped));
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
}

async fn poll_driver_until<F: Future>(driver: &mut SocketDriver, waiting: F) -> F::Output {
  tokio::pin!(waiting);
  futures_util::future::poll_fn(|cx| {
    assert!(Pin::new(&mut *driver).poll(cx).is_pending());
    waiting.as_mut().poll(cx)
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn pausing_driver_polling_pauses_socket_reads_and_writes() {
  use futures_util::FutureExt;

  let (transport, mut peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, mut driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let lease = socket.lease();
  poll_driver_until(&mut driver, lease.wait_open())
    .await
    .unwrap();
  let sending = lease.send(SocketFrame::Text("outbound".into()));
  tokio::pin!(sending);
  assert!(sending.as_mut().now_or_never().is_none());
  yield_driver().await;
  assert!(
    peer.outgoing.try_recv().is_err(),
    "write progressed while driver was paused"
  );
  poll_driver_until(&mut driver, sending).await.unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("outbound".into()))
  );

  let mut events = socket.subscribe();
  peer
    .incoming
    .send(Ok(SocketFrame::Text("inbound".into())))
    .unwrap();
  yield_driver().await;
  assert!(
    events.next().now_or_never().is_none(),
    "read progressed while driver was paused"
  );
  let incoming = poll_driver_until(&mut driver, events.next()).await;
  assert!(
    matches!(incoming, Some(Ok(ConnectionEvent::Frame { frame })) if *frame == SocketFrame::Text("inbound".into()))
  );
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
  socket.shutdown();
  driver.await.unwrap();
}

#[test]
fn demand_before_driver_poll_does_not_require_a_tokio_runtime() {
  use futures_util::FutureExt;

  let connector = FakeConnector::new(Vec::new());
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let lease = socket.lease();
  let mut view = socket.events();
  assert!(view.next().now_or_never().is_none());
  assert!(lease.wait_open().now_or_never().is_none());
  drop(driver);
  assert_eq!(
    lease.wait_open().now_or_never(),
    Some(Err(LeaseSendError::DriverStopped))
  );
  assert!(matches!(
    view.next().now_or_never(),
    Some(Some(ManagedSocketEvent::Connection(
      ConnectionEvent::Cancelled
    )))
  ));
  assert!(matches!(socket.current_state(), ConnectionState::Stopped));
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn dropping_a_polled_driver_releases_io_and_ends_active_views() {
  let (transport, peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, mut driver) =
    managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
  let lease = socket.lease();
  poll_driver_until(&mut driver, lease.wait_open())
    .await
    .unwrap();
  let mut events = socket.subscribe();
  drop(driver);
  assert!(
    peer.incoming.is_closed(),
    "driver left transport receiver alive"
  );
  assert!(matches!(socket.current_state(), ConnectionState::Stopped));
  assert_eq!(lease.wait_open().await, Err(LeaseSendError::DriverStopped));
  assert!(matches!(
    events.next().await,
    Some(Ok(ConnectionEvent::Cancelled))
  ));
  assert!(events.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn driver_owns_finite_session_and_keepalive() {
  let (transport, _peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) = managed_socket_with_connector(
    "wss://example.test",
    ConnectionConfig::default(),
    connector.clone(),
  )
  .unwrap();
  let task = tokio::spawn(driver);

  yield_driver().await;
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
  let demand = socket.lease();
  demand.wait_open().await.unwrap();
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
  drop(demand);
  wait_for_state(&socket, |state| {
    matches!(state, ConnectionState::KeepingAlive { .. })
  })
  .await;
  tokio::time::advance(Duration::from_secs(59)).await;
  assert!(
    socket.current_state().is_open()
      || matches!(socket.current_state(), ConnectionState::KeepingAlive { .. })
  );
  tokio::time::advance(Duration::from_secs(1)).await;
  yield_driver().await;
  assert!(matches!(socket.current_state(), ConnectionState::Dormant));

  socket.shutdown();
  task.await.unwrap().unwrap();

  let rejected = FakeConnector::new(Vec::new());
  assert!(
    managed_socket_with_connector("https://example.test", config(), rejected.clone()).is_err()
  );
  assert_eq!(rejected.attempts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn wait_open_captures_sender_from_same_live_session() {
  let (transport, peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
  let driver = tokio::spawn(driver);
  let first = socket.lease();
  first.wait_open().await.unwrap();

  peer
    .incoming
    .send(Err(ConnectionError::Read("terminal race".into())))
    .unwrap();
  wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
  let waiting = {
    let socket = socket.clone();
    tokio::spawn(async move {
      let lease = socket.lease();
      lease.wait_open().await
    })
  };
  tokio::task::yield_now().await;
  socket.shutdown();
  assert!(matches!(
    waiting.await.unwrap(),
    Err(LeaseSendError::DriverStopped)
  ));
  driver.await.unwrap().unwrap();
}

#[tokio::test]
async fn command_capacity_beyond_tokio_limit_still_opens() {
  let (transport, mut peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let mut config = config();
  config.command_capacity = usize::MAX;
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector).unwrap();
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  lease.send(SocketFrame::Text("sent".into())).await.unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("sent".into()))
  );
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn finite_session_schedule_backstop_never_reaches_replacement() {
  enum Schedule {
    TerminalBeforeSend,
    SendBeforeTerminal,
    ShutdownDuringSend,
    DemandDropDuringConnect,
    RenewedDemandAfterTerminal,
  }

  for schedule in [
    Schedule::TerminalBeforeSend,
    Schedule::SendBeforeTerminal,
    Schedule::ShutdownDuringSend,
    Schedule::DemandDropDuringConnect,
    Schedule::RenewedDemandAfterTerminal,
  ] {
    if matches!(schedule, Schedule::DemandDropDuringConnect) {
      let connector = Arc::new(PendingConnector {
        attempts: AtomicUsize::new(0),
      });
      let (socket, driver) =
        managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
      let driver = tokio::spawn(driver);
      let demand = socket.lease();
      wait_for_state(&socket, |state| {
        matches!(state, ConnectionState::Connecting { .. })
      })
      .await;
      drop(demand);
      wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
      socket.shutdown();
      driver.await.unwrap().unwrap();
      continue;
    }

    let (first, first_peer) = fake_transport();
    let (second, mut second_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
    let mut cfg = config();
    cfg.backoff.initial_delay = Duration::ZERO;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", cfg, connector.clone()).unwrap();
    let driver = tokio::spawn(driver);
    let old = socket.lease();
    old.wait_open().await.unwrap();

    if matches!(
      schedule,
      Schedule::SendBeforeTerminal | Schedule::ShutdownDuringSend
    ) {
      old
        .send(SocketFrame::Text("old-before-terminal".into()))
        .await
        .unwrap();
    }
    if matches!(schedule, Schedule::ShutdownDuringSend) {
      socket.shutdown();
      driver.await.unwrap().unwrap();
      assert!(matches!(
        old
          .send(SocketFrame::Text("old-after-shutdown".into()))
          .await,
        Err(LeaseSendError::DriverStopped | LeaseSendError::NotOpen)
      ));
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
      continue;
    }

    first_peer
      .incoming
      .send(Err(ConnectionError::Read("old terminal".into())))
      .unwrap();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    let fresh = socket.lease();
    fresh.wait_open().await.unwrap();
    assert!(matches!(
      old.send(SocketFrame::Text("stale".into())).await,
      Err(LeaseSendError::Write(ConnectionError::Read(reason))) if reason == "old terminal"
    ));
    assert!(second_peer.outgoing.try_recv().is_err());
    fresh.send(SocketFrame::Text("fresh".into())).await.unwrap();
    assert_eq!(
      second_peer.outgoing.recv().await,
      Some(SocketFrame::Text("fresh".into()))
    );
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
    drop((old, fresh));
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn terminal_session_requires_retry_resubscription() {
  let (first, first_peer) = fake_transport();
  let (second, _second_peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let task = tokio::spawn(driver);
  let demand = socket.lease();
  demand.wait_open().await.unwrap();
  first_peer
    .incoming
    .send(Err(ConnectionError::Read("reset".into())))
    .unwrap();
  wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
  tokio::time::advance(Duration::from_secs(20)).await;
  yield_driver().await;
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

  let retry = socket.lease();
  tokio::time::advance(Duration::from_secs(1)).await;
  retry.wait_open().await.unwrap();
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
  drop((retry, demand));
  socket.shutdown();
  task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn cancelled_cooldown_never_constructs() {
  for _ in 0..32 {
    let connector = FakeConnector::new(vec![
      Err(ConnectionError::Connect("offline".into())),
      Err(ConnectionError::Connect("must not run".into())),
    ]);
    let (socket, mut driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let initial = socket.lease();
    assert!(matches!(
      poll_driver_until(&mut driver, initial.wait_open()).await,
      Err(LeaseSendError::Write(ConnectionError::Connect(reason))) if reason == "offline"
    ));
    let retry = socket.lease();
    let retry_scope = retry.scope.clone();
    // Poll the real owner into cooldown before cancelling its fresh demand.
    poll_driver_until(&mut driver, async {
      assert!(retry.wait_open().now_or_never().is_none());
    })
    .await;
    drop(retry);
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
    assert_eq!(retry_scope.demand.load(Ordering::Acquire), 0);
    tokio::time::advance(Duration::from_secs(20)).await;
    poll_driver_until(&mut driver, std::future::ready(())).await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    assert!(matches!(socket.current_state(), ConnectionState::Dormant));
    drop(initial);
    socket.shutdown();
    driver.await.unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn shutdown_during_cooldown_never_constructs() {
  for _ in 0..32 {
    let connector = FakeConnector::new(vec![
      Err(ConnectionError::Connect("offline".into())),
      Err(ConnectionError::Connect("must not run".into())),
    ]);
    let (socket, mut driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let initial = socket.lease();
    assert!(
      poll_driver_until(&mut driver, initial.wait_open())
        .await
        .is_err()
    );
    let retry = socket.lease();
    poll_driver_until(&mut driver, async {
      assert!(retry.wait_open().now_or_never().is_none());
    })
    .await;
    socket.shutdown();
    tokio::time::advance(Duration::from_secs(20)).await;
    driver.await.unwrap();
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    assert_eq!(retry.wait_open().await, Err(LeaseSendError::DriverStopped));
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
  }
}

#[tokio::test(start_paused = true)]
async fn cancelled_ready_connection_never_publishes_open() {
  for _ in 0..32 {
    let (transport, peer) = fake_transport();
    let (ready, result) = oneshot::channel();
    let delivered = Arc::new(AtomicBool::new(false));
    let connector = Arc::new(ReadyConnector {
      result: Mutex::new(Some(result)),
      delivered: delivered.clone(),
    });
    let (socket, mut driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let lease = socket.lease();
    let scope = lease.scope.clone();
    let mut events = scope.events.subscribe();
    poll_driver_until(&mut driver, async {
      assert!(lease.wait_open().now_or_never().is_none());
    })
    .await;
    drop(lease);
    assert!(ready.send(transport).is_ok());
    poll_driver_until(&mut driver, std::future::ready(())).await;
    while let Some(Some(event)) = events.next().now_or_never() {
      assert!(!matches!(event, Ok(ConnectionEvent::Opened)));
    }
    assert!(matches!(
      *scope.state.borrow(),
      SessionState::Ended(LeaseSendError::NotOpen)
    ));
    assert!(peer.incoming.is_closed());
    if delivered.load(Ordering::Acquire) {
      assert!(peer.closed.load(Ordering::Acquire));
    }
    socket.shutdown();
    driver.await.unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn ready_connection_with_kept_demand_opens_and_sends() {
  let (transport, mut peer) = fake_transport();
  let (ready, result) = oneshot::channel();
  let delivered = Arc::new(AtomicBool::new(false));
  let connector = Arc::new(ReadyConnector {
    result: Mutex::new(Some(result)),
    delivered: delivered.clone(),
  });
  let (socket, mut driver) =
    managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
  let lease = socket.lease();
  poll_driver_until(&mut driver, async {
    assert!(lease.wait_open().now_or_never().is_none());
  })
  .await;
  assert!(ready.send(transport).is_ok());
  poll_driver_until(&mut driver, lease.wait_open())
    .await
    .unwrap();
  assert!(delivered.load(Ordering::Acquire));
  poll_driver_until(&mut driver, lease.send(SocketFrame::Text("kept".into())))
    .await
    .unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("kept".into()))
  );
  socket.shutdown();
  driver.await.unwrap();
  assert!(peer.closed.load(Ordering::Acquire));
}

#[tokio::test]
async fn typed_outcome_categories_are_distinct() {
  #[derive(Debug)]
  enum ScopedOutcome {
    Lifecycle(ConnectionState),
    Protocol(crate::relay::protocol::Nip01DecodeError),
    Timeout(ConnectionError),
    Cancellation(ConnectionEvent),
    Lag(StreamError),
    Saturation(LeaseSendError),
  }

  let outcomes = [
    ScopedOutcome::Lifecycle(ConnectionState::Dormant),
    ScopedOutcome::Protocol(crate::relay::protocol::decode_relay_message("not-json").unwrap_err()),
    ScopedOutcome::Timeout(ConnectionError::ConnectTimeout),
    ScopedOutcome::Cancellation(ConnectionEvent::Cancelled),
    ScopedOutcome::Lag(StreamError::Lagged { missed: 1 }),
    ScopedOutcome::Saturation(LeaseSendError::Saturated),
  ];
  let discriminants: std::collections::HashSet<_> =
    outcomes.iter().map(std::mem::discriminant).collect();
  assert_eq!(discriminants.len(), outcomes.len());
  assert!(matches!(
    &outcomes[0],
    ScopedOutcome::Lifecycle(ConnectionState::Dormant)
  ));
  assert!(matches!(
    &outcomes[1],
    ScopedOutcome::Protocol(error) if error.raw == "not-json"
  ));
  assert!(matches!(
    &outcomes[2],
    ScopedOutcome::Timeout(ConnectionError::ConnectTimeout)
  ));
  assert!(matches!(
    &outcomes[3],
    ScopedOutcome::Cancellation(ConnectionEvent::Cancelled)
  ));
  assert!(matches!(
    &outcomes[4],
    ScopedOutcome::Lag(StreamError::Lagged { missed: 1 })
  ));
  assert!(matches!(
    &outcomes[5],
    ScopedOutcome::Saturation(LeaseSendError::Saturated)
  ));

  let connector = Arc::new(PendingConnector {
    attempts: AtomicUsize::new(0),
  });
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
  let mut events = socket.subscribe();
  let task = tokio::spawn(driver);
  wait_for_state(&socket, |state| {
    matches!(state, ConnectionState::Connecting { .. })
  })
  .await;
  socket.shutdown();
  assert!(matches!(
    events.next().await,
    Some(Ok(ConnectionEvent::Cancelled))
  ));
  assert!(events.next().await.is_none(), "cancellation ends this view");
  assert!(events.next().await.is_none(), "terminal view stays ended");
  task.await.unwrap().unwrap();
}

#[tokio::test]
async fn remains_dormant_until_demand_exists() {
  let (transport, _peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let task = tokio::spawn(driver);

  yield_driver().await;
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
  assert!(matches!(socket.current_state(), ConnectionState::Dormant));

  let _lease = socket.lease();
  wait_for_state(&socket, ConnectionState::is_open).await;
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

  socket.shutdown();
  task.await.unwrap().unwrap();
}

#[tokio::test]
async fn subscribers_share_transport_and_send_receive_in_parallel() {
  let (transport, mut peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let task = tokio::spawn(driver);
  let mut first = socket.subscribe();
  let mut second = socket.subscribe();
  first.wait_open().await.unwrap();

  first
    .send(SocketFrame::Text("outbound".into()))
    .await
    .unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("outbound".into()))
  );

  peer
    .incoming
    .send(Ok(SocketFrame::Text("inbound".into())))
    .unwrap();
  let matches_frame = |event: &ConnectionEvent| matches!(event, ConnectionEvent::Frame { frame, .. } if **frame == SocketFrame::Text("inbound".into()));
  while !matches_frame(&first.next().await.unwrap().unwrap()) {}
  while !matches_frame(&second.next().await.unwrap().unwrap()) {}
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

  socket.shutdown();
  task.await.unwrap().unwrap();
}

#[tokio::test]
async fn reports_lag_only_to_the_slow_subscriber() {
  let (transport, peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let mut cfg = config();
  cfg.event_capacity = 2;
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", cfg, connector).unwrap();
  let task = tokio::spawn(driver);
  let mut slow = socket.subscribe();
  slow.wait_open().await.unwrap();

  for number in 0..6 {
    peer
      .incoming
      .send(Ok(SocketFrame::Text(number.to_string())))
      .unwrap();
  }
  yield_driver().await;
  assert!(matches!(
    slow.next().await,
    Some(Err(StreamError::Lagged { missed })) if missed >= 4
  ));

  socket.shutdown();
  task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn last_demand_starts_keepalive_and_new_demand_cancels_it() {
  let (transport, _peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
  let task = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  drop(lease);
  wait_for_state(&socket, |state| {
    matches!(state, ConnectionState::KeepingAlive { .. })
  })
  .await;

  tokio::time::advance(Duration::from_secs(4)).await;
  let replacement = socket.lease();
  replacement.wait_open().await.unwrap();
  assert!(matches!(socket.current_state(), ConnectionState::Open));

  drop(replacement);
  wait_for_state(&socket, |state| {
    matches!(state, ConnectionState::KeepingAlive { .. })
  })
  .await;
  tokio::time::advance(Duration::from_secs(5)).await;
  yield_driver().await;
  assert!(matches!(socket.current_state(), ConnectionState::Dormant));

  socket.shutdown();
  task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn dropping_demand_cancels_backoff() {
  let connector = FakeConnector::new(vec![Err(ConnectionError::Connect("offline".into()))]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let task = tokio::spawn(driver);
  let lease = socket.lease();
  while connector.attempts.load(Ordering::SeqCst) == 0 {
    tokio::task::yield_now().await;
  }
  wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
  drop(lease);
  wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
  tokio::time::advance(Duration::from_secs(20)).await;
  yield_driver().await;
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

  socket.shutdown();
  task.await.unwrap().unwrap();
}

#[tokio::test]
async fn dropping_demand_cancels_an_in_progress_connect() {
  let connector = Arc::new(PendingConnector {
    attempts: AtomicUsize::new(0),
  });
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let task = tokio::spawn(driver);
  let lease = socket.lease();
  wait_for_state(&socket, |state| {
    matches!(state, ConnectionState::Connecting { .. })
  })
  .await;
  let attempts_before_drop = connector.attempts.load(Ordering::SeqCst);
  drop(lease);
  wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
  yield_driver().await;
  assert_eq!(
    connector.attempts.load(Ordering::SeqCst),
    attempts_before_drop
  );

  socket.shutdown();
  task.await.unwrap().unwrap();
}

#[tokio::test]
async fn shutdown_closes_transport_and_stops_driver() {
  let (transport, peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
  let task = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();

  socket.shutdown();
  task.await.unwrap().unwrap();
  assert!(peer.closed.load(Ordering::Acquire));
  assert!(matches!(socket.current_state(), ConnectionState::Stopped));
  assert!(matches!(
    lease.wait_open().await,
    Err(LeaseSendError::DriverStopped)
  ));
}

#[tokio::test]
async fn dropping_all_handles_and_demand_stops_driver() {
  let (transport, peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
  let task = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();

  drop(lease);
  drop(socket);
  task.await.unwrap().unwrap();
  assert!(peer.closed.load(Ordering::Acquire));
}

#[tokio::test]
async fn clean_remote_close_requires_fresh_demand() {
  let (first_transport, first_peer) = fake_transport();
  let (second_transport, _second_peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(first_transport), Ok(second_transport)]);
  let mut cfg = config();
  cfg.backoff.initial_delay = Duration::ZERO;
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", cfg, connector.clone()).unwrap();
  let task = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  drop(first_peer.incoming);
  wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
  yield_driver().await;
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
  let retry = socket.lease();
  wait_for_state(&socket, |state| matches!(state, ConnectionState::Open)).await;
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);

  drop(retry);
  socket.shutdown();
  task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn event_view_registers_before_poll_and_releases_its_demand_on_drop() {
  use futures_util::FutureExt;

  let connector = Arc::new(PendingConnector {
    attempts: AtomicUsize::new(0),
  });
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
  let driver = tokio::spawn(driver);
  let mut events = socket.events();
  assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
  assert_eq!(socket.scope().events.send(ConnectionEvent::Opened), 1);
  assert!(matches!(
    events.next().now_or_never(),
    Some(Some(ManagedSocketEvent::Connection(
      ConnectionEvent::Opened
    )))
  ));
  assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
  drop(events);
  assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
  assert_eq!(socket.scope().events.send(ConnectionEvent::Opened), 0);
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn relay_operations_stay_inert_and_drop_demand_during_admission() {
  use crate::relay::{Nip01Codec, Relay};
  use futures_util::FutureExt;

  for operation_kind in 0..3 {
    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let driver = tokio::spawn(driver);
    let relay = Relay::new(Nip01Codec::new(socket.clone()));
    let operation = || -> BoxStream<()> {
      match operation_kind {
        0 => Box::pin(
          relay
            .subscribe(vec![crate::Filter::default()])
            .activate()
            .map(|_| ()),
        ),
        1 => Box::pin(
          relay
            .request(vec![crate::Filter::default()])
            .activate()
            .map(|_| ()),
        ),
        _ => Box::pin(
          relay
            .publish(crate::Event {
              id: "fixture".into(),
              pubkey: "author".into(),
              created_at: 1,
              kind: 1,
              tags: vec![],
              content: String::new(),
              sig: "unverified".into(),
            })
            .activate()
            .map(|_| ()),
        ),
      }
    };
    drop(operation());
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
    assert_eq!(socket.scope().events.send(ConnectionEvent::Opened), 0);
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);

    let mut operation = operation();
    assert!(operation.next().now_or_never().is_none());
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::Connecting { .. })
    })
    .await;
    assert!(socket.shared.demand.load(Ordering::Acquire) > 0);
    drop(operation);
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
    assert_eq!(socket.scope().events.send(ConnectionEvent::Opened), 0);
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }
}
