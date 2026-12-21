use super::fixtures::{FakeConnector, fake_transport, wait_for_state};
use super::*;

enum Block {
  FailReady,
  FailSend(Arc<AtomicUsize>),
  Flush,
  Ready(Arc<AtomicBool>),
  ReadyUntil {
    blocked: Arc<AtomicBool>,
    polled: Arc<AtomicBool>,
  },
  FlushAndClose,
  FlushUntil(Arc<AtomicBool>),
  FailFlushAfter(Arc<AtomicBool>),
  Busy(Arc<(AtomicUsize, AtomicUsize)>),
  Close,
}

struct BlockedTransport {
  inner: BoxTransport,
  at: Block,
}

struct ShutdownOnConnect {
  socket: Mutex<Option<ManagedSocket>>,
  transport: Mutex<Option<BoxTransport>>,
}

impl TransportConnector for ShutdownOnConnect {
  fn connect(&self, _: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    let socket = self.socket.lock().unwrap().take().unwrap();
    let transport = self.transport.lock().unwrap().take().unwrap();
    Box::pin(async move {
      socket.shutdown();
      Ok(transport)
    })
  }
}

#[tokio::test(start_paused = true)]
async fn redial_publishes_ready() {
  let (transport, mut peer) = fake_transport();
  let (replacement, replacement_peer) = fake_transport();
  let failure = ConnectionError::Connect("scripted refusal".into());
  let connector = FakeConnector::new(vec![Err(failure.clone()), Ok(transport), Ok(replacement)]);
  let mut config = ConnectionConfig {
    stable_interval: Duration::from_secs(5),
    ..ConnectionConfig::default()
  };
  config.backoff.initial_delay = Duration::from_secs(1);
  config.backoff.multiplier = 2.0;
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector.clone()).unwrap();
  let driver = tokio::spawn(driver);
  let mut lifecycle = socket.state();
  let mut backoff = socket.backoff_state();
  assert!(matches!(
    lifecycle.next().await,
    Some(ConnectionState::Dormant)
  ));
  assert!(matches!(backoff.next().await, Some(BackoffState::Ready)));
  tokio::task::yield_now().await;
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
  let first = socket.lease();
  assert_eq!(
    first.wait_open().await,
    Err(LeaseSendError::Write(failure.clone()))
  );
  assert!(
    matches!(backoff.next().await, Some(BackoffState::CoolingDown { failed_attempts: 1, cause, .. }) if *cause == failure)
  );
  drop(first);
  // Passive observers do not redial, even after cooldown has elapsed.
  tokio::time::advance(Duration::from_secs(1)).await;
  assert!(matches!(
    lifecycle.next().await,
    Some(ConnectionState::Dormant)
  ));
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
  let fresh = socket.lease();
  fresh.wait_open().await.unwrap();
  assert!(matches!(socket.current_state(), ConnectionState::Open));
  assert!(
    matches!(
      backoff.next().now_or_never(),
      Some(Some(BackoffState::Ready))
    ),
    "open redial retained stale cooldown"
  );
  fresh
    .send(SocketFrame::Text("redial".into()))
    .await
    .unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("redial".into()))
  );
  assert_eq!(socket.shared.construction_backoff.failed_attempts(), 1);
  // Fail before stability. Opening made construction Ready without forgetting
  // the first failure, so the next cooldown must double.
  let early_failure = ConnectionError::Read("early failure".into());
  let failed_at = Instant::now();
  peer.incoming.send(Err(early_failure.clone())).unwrap();
  wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
  assert!(
    matches!(backoff.next().await, Some(BackoffState::CoolingDown { failed_attempts: 2, retry_at, cause }) if retry_at == failed_at + Duration::from_secs(2) && *cause == early_failure)
  );
  drop(fresh);
  // Retain both passive observers beyond cooldown, without acquiring demand.
  tokio::time::advance(Duration::from_secs(2)).await;
  assert!(matches!(
    lifecycle.next().await,
    Some(ConnectionState::Dormant)
  ));
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
  let stable = socket.lease();
  stable.wait_open().await.unwrap();
  assert!(matches!(
    backoff.next().now_or_never(),
    Some(Some(BackoffState::Ready))
  ));
  tokio::time::advance(Duration::from_secs(5) - Duration::from_millis(1)).await;
  tokio::task::yield_now().await;
  assert_eq!(socket.shared.construction_backoff.failed_attempts(), 2);
  tokio::time::advance(Duration::from_millis(1)).await;
  tokio::task::yield_now().await;
  assert_eq!(socket.shared.construction_backoff.failed_attempts(), 0);
  let failed_at = Instant::now();
  replacement_peer
    .incoming
    .send(Err(ConnectionError::Read("stable failure".into())))
    .unwrap();
  wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
  assert!(
    matches!(backoff.next().await, Some(BackoffState::CoolingDown { failed_attempts: 1, retry_at, .. }) if retry_at == failed_at + Duration::from_secs(1))
  );
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_owns_transport_returned_by_a_concurrent_connect() {
  use futures_util::FutureExt;

  let (transport, _peer) = fake_transport();
  let connector = Arc::new(ShutdownOnConnect {
    socket: Mutex::new(None),
    transport: Mutex::new(Some(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::Close,
    }))),
  });
  let config = ConnectionConfig::default();
  let close_timeout = config.websocket.close_timeout;
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector.clone()).unwrap();
  *connector.socket.lock().unwrap() = Some(socket.clone());
  let mut driver = tokio::spawn(driver);
  let lease = socket.lease();
  assert_eq!(lease.wait_open().await, Err(LeaseSendError::DriverStopped));
  // The rejected-open close must stay owned for its full deadline.
  assert!((&mut driver).now_or_never().is_none());
  tokio::time::advance(close_timeout).await;
  driver.await.unwrap().unwrap();
  assert!(matches!(socket.current_state(), ConnectionState::Stopped));
}

impl Stream for BlockedTransport {
  type Item = Result<SocketFrame, ConnectionError>;
  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    let incoming = self.inner.as_mut().poll_next(cx);
    if matches!(incoming, Poll::Ready(Some(Ok(_))))
      && let Block::Busy(counts) = &self.at
      && counts.0.fetch_add(1, Ordering::SeqCst) == 0
    {
      assert!(
        counts.1.load(Ordering::SeqCst) < 32,
        "reads starved behind writes"
      );
    }
    incoming
  }
}

impl Sink<SocketFrame> for BlockedTransport {
  type Error = ConnectionError;
  fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    if let Block::FailReady = &self.at {
      return Poll::Ready(Err(ConnectionError::Write("not ready".into())));
    }
    if let Block::ReadyUntil { blocked, polled } = &self.at
      && blocked.load(Ordering::Acquire)
    {
      polled.store(true, Ordering::Release);
      return Poll::Pending;
    }
    if let Block::Ready(polled) = &self.at {
      polled.store(true, Ordering::Release);
      return Poll::Pending;
    }
    self.inner.as_mut().poll_ready(cx)
  }
  fn start_send(mut self: Pin<&mut Self>, frame: SocketFrame) -> Result<(), Self::Error> {
    if let Block::FailSend(attempts) = &self.at {
      attempts.fetch_add(1, Ordering::SeqCst);
      return Err(ConnectionError::Write("send failed".into()));
    }
    if let Block::Busy(counts) = &self.at
      && counts.1.fetch_add(1, Ordering::SeqCst) == 0
    {
      assert!(
        counts.0.load(Ordering::SeqCst) < 128,
        "write admission starved behind reads"
      );
    }
    self.inner.as_mut().start_send(frame)
  }
  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    match &self.at {
      Block::Flush | Block::FlushAndClose => Poll::Pending,
      Block::FlushUntil(open) if !open.load(Ordering::Acquire) => Poll::Pending,
      Block::FailFlushAfter(open) => {
        if open.load(Ordering::Acquire) {
          Poll::Ready(Err(ConnectionError::Write("released flush failure".into())))
        } else {
          Poll::Pending
        }
      }
      _ => self.inner.as_mut().poll_flush(cx),
    }
  }
  fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    match &self.at {
      Block::Close | Block::FlushAndClose | Block::Ready(_) => Poll::Pending,
      _ => self.inner.as_mut().poll_close(cx),
    }
  }
}

#[tokio::test(start_paused = true)]
async fn blocked_flush_preserves_reads_and_expires() {
  let (transport, mut peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::Flush,
  }))]);
  let config = ConnectionConfig {
    idle_timeout: Duration::from_secs(5),
    ..ConnectionConfig::default()
  };
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector).unwrap();
  let driver = tokio::spawn(driver);
  let mut sibling = socket.subscribe();
  sibling.wait_open().await.unwrap();
  assert!(matches!(
    sibling.next().await,
    Some(Ok(ConnectionEvent::Opened))
  ));
  socket
    .try_send(SocketFrame::Text("blocked".into()))
    .unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("blocked".into()))
  );
  peer
    .incoming
    .send(Ok(SocketFrame::Text("inbound".into())))
    .unwrap();
  assert!(matches!(
    timeout(Duration::from_secs(1), sibling.next()).await.expect("read blocked behind flush"),
    Some(Ok(ConnectionEvent::Frame { frame })) if *frame == SocketFrame::Text("inbound".into())
  ));
  drop(sibling);
  tokio::time::advance(Duration::from_secs(5) - Duration::from_millis(1)).await;
  tokio::task::yield_now().await;
  assert!(!peer.closed.load(Ordering::Acquire));
  assert!(matches!(
    socket.current_state(),
    ConnectionState::KeepingAlive { .. }
  ));
  tokio::time::advance(Duration::from_millis(1)).await;
  tokio::task::yield_now().await;
  assert!(
    peer.closed.load(Ordering::Acquire),
    "idle expiry blocked behind flush"
  );
  assert!(peer.outgoing.try_recv().is_err());
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn blocked_write_deadline_resolves_active_and_queued_senders() {
  let (transport, mut peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::FlushAndClose,
  }))]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
      .unwrap();
  let mut driver = tokio::spawn(driver);
  let mut events = socket.subscribe();
  events.wait_open().await.unwrap();
  assert!(matches!(
    events.next().await,
    Some(Ok(ConnectionEvent::Opened))
  ));
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  let first = lease.send(SocketFrame::Text("first".into()));
  tokio::pin!(first);
  assert!(first.as_mut().now_or_never().is_none());
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("first".into()))
  );
  let second = lease.send(SocketFrame::Text("queued".into()));
  tokio::pin!(second);
  assert!(second.as_mut().now_or_never().is_none());
  tokio::time::advance(WRITE_TIMEOUT - Duration::from_millis(1)).await;
  tokio::task::yield_now().await;
  assert!(first.as_mut().now_or_never().is_none());
  assert!(second.as_mut().now_or_never().is_none());
  assert!(events.next().now_or_never().is_none());
  tokio::time::advance(Duration::from_millis(1)).await;
  tokio::task::yield_now().await;
  let expected = Err(LeaseSendError::Write(ConnectionError::Write(
    "active write timed out".into(),
  )));
  assert_eq!(first.as_mut().now_or_never(), Some(expected.clone()));
  assert_eq!(second.as_mut().now_or_never(), Some(expected.clone()));
  assert_eq!(
    lease.send(SocketFrame::Text("stale".into())).await,
    expected
  );
  assert!(matches!(
    events.next().await,
    Some(Ok(ConnectionEvent::Disconnected { .. }))
  ));
  assert!(events.next().await.is_none());
  assert!(peer.outgoing.try_recv().is_err());
  socket.shutdown();
  assert!((&mut driver).now_or_never().is_none());
  tokio::time::advance(Duration::from_secs(5) - Duration::from_millis(1)).await;
  tokio::task::yield_now().await;
  assert!((&mut driver).now_or_never().is_none());
  tokio::time::advance(Duration::from_millis(1)).await;
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn pending_readiness_has_write_deadline_and_bounded_shutdown() {
  for shutdown in [false, true] {
    let (transport, mut peer) = fake_transport();
    let polled = Arc::new(AtomicBool::new(false));
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::Ready(polled.clone()),
    }))]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
        .unwrap();
    let mut driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    let sending = lease.send(SocketFrame::Text("never started".into()));
    tokio::pin!(sending);
    assert!(sending.as_mut().now_or_never().is_none());
    tokio::task::yield_now().await;
    assert!(polled.load(Ordering::Acquire));
    if shutdown {
      socket.shutdown();
    } else {
      tokio::time::advance(WRITE_TIMEOUT - Duration::from_millis(1)).await;
      tokio::task::yield_now().await;
      assert!(sending.as_mut().now_or_never().is_none());
      tokio::time::advance(Duration::from_millis(1)).await;
    }
    tokio::task::yield_now().await;
    let expected = if shutdown {
      LeaseSendError::DriverStopped
    } else {
      LeaseSendError::Write(ConnectionError::Write("active write timed out".into()))
    };
    assert_eq!(sending.as_mut().now_or_never(), Some(Err(expected)));
    assert!(peer.outgoing.try_recv().is_err());
    socket.shutdown();
    assert!((&mut driver).now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(5)).await;
    driver.await.unwrap().unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn dropped_driver_loses_ack_with_indeterminate_started_write() {
  let (transport, mut peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::Flush,
  }))]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
      .unwrap();
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  let mut sending = Box::pin(socket.send_tracked(SocketFrame::Text("started".into())));
  assert!(sending.as_mut().now_or_never().is_none());
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("started".into()))
  );
  driver.abort();
  assert!(driver.await.unwrap_err().is_cancelled());
  assert!(matches!(
    sending.await,
    Err(WriteFailure::Indeterminate(LeaseSendError::DriverStopped))
  ));
  assert!(peer.outgoing.try_recv().is_err());
  assert!(matches!(socket.current_state(), ConnectionState::Stopped));
}

#[tokio::test(start_paused = true)]
async fn failed_active_write_is_indeterminate_but_queued_write_is_unsent() {
  let (transport, mut peer) = fake_transport();
  let release = Arc::new(AtomicBool::new(false));
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::FailFlushAfter(release.clone()),
  }))]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
      .unwrap();
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  let mut first = Box::pin(socket.send_tracked(SocketFrame::Text("first".into())));
  assert!(first.as_mut().now_or_never().is_none());
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("first".into()))
  );
  let mut queued = Box::pin(socket.send_tracked(SocketFrame::Text("queued".into())));
  assert!(queued.as_mut().now_or_never().is_none());
  release.store(true, Ordering::Release);
  peer
    .incoming
    .send(Ok(SocketFrame::Text("wake".into())))
    .unwrap();
  assert!(
    matches!(first.await, Err(WriteFailure::Indeterminate(LeaseSendError::Write(ConnectionError::Write(cause)))) if cause == "released flush failure")
  );
  assert!(
    matches!(queued.await, Err(WriteFailure::Unsent(LeaseSendError::Write(ConnectionError::Write(cause)))) if cause == "released flush failure")
  );
  assert!(peer.outgoing.try_recv().is_err());
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn scoped_cleanup_arms_at_start_send_and_survives_active_cancellation() {
  for started in [false, true] {
    let (transport, mut peer) = fake_transport();
    let ready_polled = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicUsize::new(0));
    let at = if started {
      Block::Flush
    } else {
      Block::Ready(ready_polled.clone())
    };
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at,
    }))]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
        .unwrap();
    let driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    let count = calls.clone();
    let mut send = socket.send_scoped(
      SocketFrame::Text("scoped".into()),
      SendCleanup::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
      }),
    );
    assert!(send.as_mut().now_or_never().is_none());
    if started {
      assert_eq!(
        peer.outgoing.recv().await,
        Some(SocketFrame::Text("scoped".into()))
      );
    } else {
      tokio::task::yield_now().await;
      assert!(ready_polled.load(Ordering::Acquire));
      assert!(peer.outgoing.try_recv().is_err());
    }
    drop(send);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    socket.shutdown();
    tokio::time::advance(Duration::from_secs(5)).await;
    driver.await.unwrap().unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), usize::from(started));
  }
}

#[tokio::test(start_paused = true)]
async fn scoped_cleanup_survives_queued_cancellation_but_not_prequeue_drop() {
  let (transport, mut peer) = fake_transport();
  let open = Arc::new(AtomicBool::new(false));
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::FlushUntil(open.clone()),
  }))]);
  let config = ConnectionConfig {
    command_capacity: 1,
    ..ConnectionConfig::default()
  };
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector).unwrap();
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  socket
    .try_send(SocketFrame::Text("blocker".into()))
    .unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("blocker".into()))
  );
  let queued = Arc::new(AtomicUsize::new(0));
  let prequeue = Arc::new(AtomicUsize::new(0));
  for (text, count) in [("queued", queued.clone()), ("prequeue", prequeue.clone())] {
    let cleanup = SendCleanup::new(move || {
      count.fetch_add(1, Ordering::SeqCst);
    });
    let mut send = socket.send_scoped(SocketFrame::Text(text.into()), cleanup);
    assert!(send.as_mut().now_or_never().is_none());
    drop(send);
  }
  assert_eq!(queued.load(Ordering::SeqCst), 0);
  assert_eq!(prequeue.load(Ordering::SeqCst), 0);
  open.store(true, Ordering::Release);
  peer
    .incoming
    .send(Ok(SocketFrame::Text("wake".into())))
    .unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("queued".into()))
  );
  lease
    .send(SocketFrame::Text("barrier".into()))
    .await
    .unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("barrier".into()))
  );
  assert_eq!(queued.load(Ordering::SeqCst), 1);
  assert_eq!(prequeue.load(Ordering::SeqCst), 0);
  assert!(peer.outgoing.try_recv().is_err());
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn blocked_flush_release_preserves_fifo_and_queue_bound() {
  let (transport, mut peer) = fake_transport();
  let open = Arc::new(AtomicBool::new(false));
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::FlushUntil(open.clone()),
  }))]);
  let config = ConnectionConfig {
    command_capacity: 1,
    ..ConnectionConfig::default()
  };
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector).unwrap();
  let driver = tokio::spawn(driver);
  let mut events = socket.subscribe();
  events.wait_open().await.unwrap();
  assert!(matches!(
    events.next().await,
    Some(Ok(ConnectionEvent::Opened))
  ));
  socket.try_send(SocketFrame::Text("first".into())).unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("first".into()))
  );
  socket.try_send(SocketFrame::Text("second".into())).unwrap();
  assert_eq!(
    socket.try_send(SocketFrame::Text("overflow".into())),
    Err(LeaseSendError::Saturated)
  );
  open.store(true, Ordering::Release);
  peer
    .incoming
    .send(Ok(SocketFrame::Text("wake".into())))
    .unwrap();
  assert!(matches!(
    events.next().await,
    Some(Ok(ConnectionEvent::Frame { .. }))
  ));
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("second".into()))
  );
  assert!(peer.outgoing.try_recv().is_err());
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn busy_reads_and_queued_writes_both_progress() {
  let (transport, mut peer) = fake_transport();
  let counts = Arc::new((AtomicUsize::new(0), AtomicUsize::new(0)));
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::Busy(counts.clone()),
  }))]);
  let config = ConnectionConfig {
    command_capacity: 32,
    event_capacity: 256,
    ..ConnectionConfig::default()
  };
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector).unwrap();
  let driver = tokio::spawn(driver);
  let mut events = socket.subscribe();
  events.wait_open().await.unwrap();
  assert!(matches!(
    events.next().await,
    Some(Ok(ConnectionEvent::Opened))
  ));
  for i in 0..128 {
    peer
      .incoming
      .send(Ok(SocketFrame::Text(i.to_string())))
      .unwrap();
  }
  for i in 0..32 {
    socket.try_send(SocketFrame::Text(i.to_string())).unwrap();
  }
  for i in 0..32 {
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text(i.to_string()))
    );
  }
  for i in 0..128 {
    assert!(
      matches!(events.next().await, Some(Ok(ConnectionEvent::Frame { frame })) if *frame == SocketFrame::Text(i.to_string()))
    );
  }
  assert_eq!(counts.0.load(Ordering::SeqCst), 128);
  assert_eq!(counts.1.load(Ordering::SeqCst), 32);
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn shutdown_interrupts_a_pending_write_and_ends_its_view_once() {
  let (transport, mut peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::Flush,
  }))]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
      .unwrap();
  let driver = tokio::spawn(driver);
  let mut events = socket.subscribe();
  events.wait_open().await.unwrap();
  assert!(matches!(
    events.next().await,
    Some(Ok(ConnectionEvent::Opened))
  ));
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  let sending = tokio::spawn(async move { lease.send(SocketFrame::Text("pending".into())).await });
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("pending".into()))
  );
  socket.shutdown();
  timeout(Duration::from_secs(1), driver)
    .await
    .expect("shutdown hung behind write")
    .unwrap()
    .unwrap();
  assert_eq!(sending.await.unwrap(), Err(LeaseSendError::DriverStopped));
  assert!(peer.closed.load(Ordering::Acquire));
  assert!(matches!(
    events.next().await,
    Some(Ok(ConnectionEvent::Cancelled))
  ));
  assert!(events.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn terminal_result_precedes_close_and_shutdown_waits_for_replaced_session_close() {
  use futures_util::FutureExt;

  let (transport, peer) = fake_transport();
  let (replacement, _replacement_peer) = fake_transport();
  let connector = FakeConnector::new(vec![
    Ok(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::Close,
    })),
    Ok(replacement),
  ]);
  let mut config = ConnectionConfig::default();
  config.backoff.initial_delay = Duration::ZERO;
  let close_timeout = config.websocket.close_timeout;
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector).unwrap();
  let mut driver = tokio::spawn(driver);
  let mut old = socket.subscribe();
  old.wait_open().await.unwrap();
  assert!(matches!(
    old.next().await,
    Some(Ok(ConnectionEvent::Opened))
  ));
  peer
    .incoming
    .send(Err(ConnectionError::Read(
      "terminal before teardown".into(),
    )))
    .unwrap();
  assert!(matches!(
    timeout(Duration::from_secs(1), old.next()).await.unwrap(),
    Some(Ok(ConnectionEvent::Disconnected { .. }))
  ));
  assert!(old.next().await.is_none());
  let fresh = socket.lease();
  fresh.wait_open().await.unwrap();
  socket.shutdown();
  assert!((&mut driver).now_or_never().is_none());
  tokio::time::advance(close_timeout).await;
  driver.await.unwrap().unwrap();
  assert!(matches!(socket.current_state(), ConnectionState::Stopped));
}

#[tokio::test(start_paused = true)]
async fn dying_session_command_cannot_cross_into_replacement() {
  let (first, first_peer) = fake_transport();
  let (second, mut second_peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
  let mut config = ConnectionConfig::default();
  config.backoff.initial_delay = Duration::ZERO;
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector).unwrap();
  let driver = tokio::spawn(driver);
  let old = socket.lease();
  old.wait_open().await.unwrap();

  first_peer
    .incoming
    .send(Err(ConnectionError::Read("terminal".into())))
    .unwrap();
  wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
  let fresh = socket.lease();
  fresh.wait_open().await.unwrap();

  assert!(matches!(
    old.send(SocketFrame::Text("stale".into())).await,
    Err(LeaseSendError::Write(ConnectionError::Read(error))) if error == "terminal"
  ));
  assert!(second_peer.outgoing.try_recv().is_err());
  fresh.send(SocketFrame::Text("fresh".into())).await.unwrap();
  assert_eq!(
    second_peer.outgoing.recv().await,
    Some(SocketFrame::Text("fresh".into()))
  );

  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn failed_session_waiters_and_views_cannot_join_a_replacement() {
  let failure = ConnectionError::Connect("scripted refusal".into());
  let (transport, mut peer) = fake_transport();
  let connector = FakeConnector::new(vec![Err(failure.clone()), Ok(transport)]);
  let mut config = ConnectionConfig::default();
  config.backoff.initial_delay = Duration::ZERO;
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector.clone()).unwrap();
  let driver = tokio::spawn(driver);
  let old_socket = socket.for_operation();
  let mut deferred = old_socket.events();
  let mut old = socket.subscribe();
  let lease = socket.lease();
  let (first, second) = timeout(Duration::from_secs(1), async {
    tokio::join!(old.wait_open(), lease.wait_open())
  })
  .await
  .expect("setup failure left waiters pending");
  assert_eq!(first, Err(LeaseSendError::Write(failure.clone())));
  assert_eq!(second, first);
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
  tokio::time::advance(Duration::from_secs(30)).await;
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

  let mut fresh = socket.subscribe();
  fresh.wait_open().await.unwrap();
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
  assert_eq!(lease.wait_open().await, first);
  assert_eq!(old.send(SocketFrame::Text("stale".into())).await, first);
  assert_eq!(
    old_socket.try_send(SocketFrame::Text("stale".into())),
    first
  );
  assert!(
    matches!(deferred.next().await, Some(ManagedSocketEvent::Connection(ConnectionEvent::Disconnected { cause, .. })) if *cause == failure)
  );
  assert!(deferred.next().await.is_none());
  assert!(peer.outgoing.try_recv().is_err());
  assert!(
    matches!(old.next().await, Some(Ok(ConnectionEvent::Disconnected { cause, will_retry: false })) if *cause == failure)
  );
  assert!(old.next().await.is_none());
  assert!(matches!(
    fresh.next().await,
    Some(Ok(ConnectionEvent::Opened))
  ));
  fresh.send(SocketFrame::Text("fresh".into())).await.unwrap();
  assert_eq!(
    peer.outgoing.recv().await,
    Some(SocketFrame::Text("fresh".into()))
  );
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert_eq!(lease.wait_open().await, first);
}

#[tokio::test(start_paused = true)]
async fn terminal_session_outcomes_survive_lag_and_do_not_end_replacements() {
  for failure in [
    None,
    Some(ConnectionError::Read("scripted I/O failure".into())),
  ] {
    let (transport, peer) = fake_transport();
    let (replacement, replacement_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport), Ok(replacement)]);
    let mut config = ConnectionConfig {
      event_capacity: 1,
      ..ConnectionConfig::default()
    };
    config.backoff.initial_delay = Duration::ZERO;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector.clone()).unwrap();
    let driver = tokio::spawn(driver);
    let mut old = socket.subscribe();
    old.wait_open().await.unwrap();
    for _ in 0..4 {
      peer
        .incoming
        .send(Ok(SocketFrame::Text("old".into())))
        .unwrap();
    }
    if let Some(error) = &failure {
      peer.incoming.send(Err(error.clone())).unwrap();
    }
    drop(peer.incoming);
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    let mut fresh = socket.subscribe();
    fresh.wait_open().await.unwrap();
    let mut terminals = 0;
    while let Some(event) = old.next().await {
      if let Ok(ConnectionEvent::Disconnected {
        cause,
        will_retry: false,
      }) = event
      {
        assert_eq!(
          *cause,
          failure
            .clone()
            .unwrap_or(ConnectionError::RemoteClosed(None))
        );
        terminals += 1;
      }
    }
    assert_eq!(terminals, 1);
    assert!(matches!(
      fresh.next().await,
      Some(Ok(ConnectionEvent::Opened))
    ));
    replacement_peer
      .incoming
      .send(Ok(SocketFrame::Text("fresh".into())))
      .unwrap();
    assert!(
      matches!(fresh.next().await, Some(Ok(ConnectionEvent::Frame { frame })) if *frame == SocketFrame::Text("fresh".into()))
    );
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
    socket.shutdown();
    driver.await.unwrap().unwrap();
    assert!(matches!(
      fresh.next().await,
      Some(Ok(ConnectionEvent::Cancelled))
    ));
    assert!(fresh.next().await.is_none());
  }
}

#[tokio::test]
async fn managed_peer_drop_without_close_is_abnormal() {
  use tokio_tungstenite::tungstenite::protocol::Role;

  let (client_io, server_io) = tokio::io::duplex(1024);
  let client =
    tokio_tungstenite::WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
  let server =
    tokio_tungstenite::WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
  let connector = FakeConnector::new(vec![Ok(crate::transport::websocket::adapt_stream(client))]);
  let mut config = ConnectionConfig::default();
  config.backoff.initial_delay = Duration::from_millis(1);
  let (socket, driver) =
    managed_socket_with_connector("ws://example.test", config, connector).unwrap();
  let driver = tokio::spawn(driver);
  let mut events = socket.subscribe();
  events.wait_open().await.unwrap();
  drop(server);

  let cause = loop {
    if let Some(Ok(ConnectionEvent::Disconnected { cause, .. })) = events.next().await {
      break cause;
    }
  };
  assert!(matches!(
    cause.as_ref(),
    ConnectionError::RemoteClosed(Some(_)) | ConnectionError::Read(_)
  ));
  assert!(matches!(
    socket.backoff_state().next().await,
    Some(BackoffState::CoolingDown {
      failed_attempts: 1,
      ..
    })
  ));

  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[test]
fn websocket_validation_preserves_causal_error() {
  type InvalidCase = (fn(&mut WebSocketConfig), WebSocketError);
  let cases: [InvalidCase; 6] = [
    (
      |config: &mut WebSocketConfig| config.max_message_size = 0,
      WebSocketError::ZeroMaxMessageSize,
    ),
    (
      |config: &mut WebSocketConfig| config.max_frame_size = 0,
      WebSocketError::ZeroMaxFrameSize,
    ),
    (
      |config: &mut WebSocketConfig| config.write_buffer_size = 0,
      WebSocketError::ZeroWriteBufferSize,
    ),
    (
      |config: &mut WebSocketConfig| config.max_write_buffer_size = 1,
      WebSocketError::MaxWriteBufferBelowWriteBuffer,
    ),
    (
      |config: &mut WebSocketConfig| config.max_write_buffer_size = config.write_buffer_size,
      WebSocketError::MaxWriteBufferBelowWriteBuffer,
    ),
    (
      |config: &mut WebSocketConfig| config.close_timeout = Duration::ZERO,
      WebSocketError::ZeroCloseTimeout,
    ),
  ];

  for (invalidate, expected) in cases {
    let mut config = ConnectionConfig::default();
    invalidate(&mut config.websocket);
    assert_eq!(
      config.validate(),
      Err(ConnectionConfigError::InvalidWebSocketConfig(
        expected.clone()
      ))
    );
    let connector = FakeConnector::new(Vec::new());
    assert!(matches!(
      managed_socket_with_connector("wss://example.test", config, connector.clone()),
      Err(ManagedSocketSetupError::InvalidConfig(
        ConnectionConfigError::InvalidWebSocketConfig(actual)
      )) if actual == expected
    ));
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
  }
}

#[tokio::test(start_paused = true)]
async fn shutdown_sends_only_typed_request_cleanup_on_the_original_session() {
  use crate::relay::{Nip01Codec, TypedRelaySocket};

  let (transport, mut peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
      .unwrap();
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  let codec = Nip01Codec::new(socket.for_operation());
  for id in ["feed", "profile"] {
    let req = SocketFrame::Text(format!(r#"["REQ","{id}",{{}}]"#));
    lease.send(req.clone()).await.unwrap();
    assert_eq!(
      timeout(Duration::from_secs(1), peer.outgoing.recv())
        .await
        .expect("expected outgoing frame"),
      Some(req)
    );
  }

  // Stop before the driver can dequeue any of these writes.
  let mut ordinary = Box::pin(socket.send_tracked(SocketFrame::Text("publish".into())));
  assert!(ordinary.as_mut().now_or_never().is_none());
  socket
    .try_send(SocketFrame::Text(r#"["CLOSE","raw"]"#.into()))
    .unwrap();
  codec.close_req("feed".into()).unwrap();
  codec.close_req("profile".into()).unwrap();
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert!(matches!(
    ordinary.await,
    Err(WriteFailure::Unsent(LeaseSendError::DriverStopped))
  ));
  for id in ["feed", "profile"] {
    assert_eq!(
      timeout(Duration::from_secs(1), peer.outgoing.recv())
        .await
        .expect("expected outgoing frame"),
      Some(SocketFrame::Text(format!(r#"["CLOSE","{id}"]"#)))
    );
  }
  assert!(peer.outgoing.try_recv().is_err());
  assert!(peer.closed.load(Ordering::Acquire));
  assert!(codec.close_req("late".into()).is_err());
}

#[tokio::test(start_paused = true)]
async fn request_cleanup_and_socket_close_share_one_shutdown_deadline() {
  use crate::relay::{Nip01Codec, TypedRelaySocket};

  for stalled_ready in [true, false] {
    let (transport, mut peer) = fake_transport();
    let polled = Arc::new(AtomicBool::new(false));
    let at = if stalled_ready {
      Block::Ready(polled.clone())
    } else {
      Block::FlushAndClose
    };
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at,
    }))]);
    let mut config = ConnectionConfig::default();
    config.websocket.close_timeout = Duration::from_millis(150);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    let codec = Nip01Codec::new(socket.for_operation());
    codec.close_req("feed".into()).unwrap();
    tokio::task::yield_now().await;
    if stalled_ready {
      assert!(polled.load(Ordering::Acquire));
    } else {
      assert_eq!(
        timeout(Duration::from_secs(1), peer.outgoing.recv())
          .await
          .expect("expected outgoing frame"),
        Some(SocketFrame::Text(r#"["CLOSE","feed"]"#.into()))
      );
    }
    codec.close_req("profile".into()).unwrap();
    socket.shutdown();
    timeout(Duration::from_millis(160), driver)
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert!(peer.outgoing.try_recv().is_err());
  }
}

#[tokio::test(start_paused = true)]
async fn failed_request_cleanup_never_retries_or_advances_to_another_write() {
  use crate::relay::{Nip01Codec, TypedRelaySocket};

  let (transport, mut peer) = fake_transport();
  let release = Arc::new(AtomicBool::new(false));
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::FailFlushAfter(release.clone()),
  }))]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
      .unwrap();
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  let codec = Nip01Codec::new(socket.for_operation());
  codec.close_req("feed".into()).unwrap();
  assert_eq!(
    timeout(Duration::from_secs(1), peer.outgoing.recv())
      .await
      .expect("expected outgoing frame"),
    Some(SocketFrame::Text(r#"["CLOSE","feed"]"#.into()))
  );
  codec.close_req("profile".into()).unwrap();
  release.store(true, Ordering::Release);
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert!(peer.outgoing.try_recv().is_err());
  assert!(peer.closed.load(Ordering::Acquire));
}

#[tokio::test(start_paused = true)]
async fn request_cleanup_survives_shutdown_while_ordinary_write_waits_for_readiness() {
  use crate::relay::{Nip01Codec, TypedRelaySocket};

  let (transport, mut peer) = fake_transport();
  let blocked = Arc::new(AtomicBool::new(true));
  let polled = Arc::new(AtomicBool::new(false));
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::ReadyUntil {
      blocked: blocked.clone(),
      polled: polled.clone(),
    },
  }))]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
      .unwrap();
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  let codec = Nip01Codec::new(socket.for_operation());
  let mut ordinary = Box::pin(socket.send_tracked(SocketFrame::Text("publish".into())));
  assert!(ordinary.as_mut().now_or_never().is_none());
  tokio::task::yield_now().await;
  assert!(polled.load(Ordering::Acquire));
  codec.close_req("feed".into()).unwrap();
  socket.shutdown();
  blocked.store(false, Ordering::Release);
  driver.await.unwrap().unwrap();
  let outcome = ordinary.await;
  assert_eq!(
    timeout(Duration::from_secs(1), peer.outgoing.recv())
      .await
      .expect("expected outgoing frame"),
    Some(SocketFrame::Text(r#"["CLOSE","feed"]"#.into()))
  );
  assert!(peer.outgoing.try_recv().is_err());
  assert!(matches!(
    outcome,
    Err(WriteFailure::Unsent(LeaseSendError::DriverStopped))
  ));
  assert!(peer.closed.load(Ordering::Acquire));
}

#[tokio::test(start_paused = true)]
async fn request_cleanup_stops_when_flush_resumes_at_deadline() {
  use crate::relay::{Nip01Codec, TypedRelaySocket};

  let (transport, mut peer) = fake_transport();
  let release = Arc::new(AtomicBool::new(false));
  let at = Block::FlushUntil(release.clone());
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at,
  }))]);
  let mut config = ConnectionConfig::default();
  let delay = Duration::from_millis(150);
  config.websocket.close_timeout = delay;
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", config, connector).unwrap();
  tokio::pin!(driver);
  let lease = socket.lease();
  assert!(driver.as_mut().now_or_never().is_none());
  lease.wait_open().await.unwrap();
  let codec = Nip01Codec::new(socket.for_operation());
  codec.close_req("feed".into()).unwrap();
  assert!(driver.as_mut().now_or_never().is_none());
  assert_eq!(
    timeout(Duration::from_secs(1), peer.outgoing.recv())
      .await
      .expect("expected outgoing frame"),
    Some(SocketFrame::Text(r#"["CLOSE","feed"]"#.into()))
  );
  codec.close_req("profile".into()).unwrap();
  socket.shutdown();
  assert!(driver.as_mut().now_or_never().is_none());
  tokio::time::advance(delay).await;
  release.store(true, Ordering::Release);
  driver.await.unwrap();
  assert!(peer.outgoing.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn request_cleanup_stops_after_first_failed_send_at_shutdown() {
  use crate::relay::{Nip01Codec, TypedRelaySocket};

  let (transport, mut peer) = fake_transport();
  let attempts = Arc::new(AtomicUsize::new(0));
  let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
    inner: transport,
    at: Block::FailSend(attempts.clone()),
  }))]);
  let (socket, driver) =
    managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
      .unwrap();
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  let codec = Nip01Codec::new(socket.for_operation());
  codec.close_req("feed".into()).unwrap();
  codec.close_req("profile".into()).unwrap();
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert_eq!(attempts.load(Ordering::SeqCst), 1);
  assert!(peer.outgoing.try_recv().is_err());
  assert!(peer.closed.load(Ordering::Acquire));
}

#[tokio::test(start_paused = true)]
async fn request_cleanup_requires_a_successful_flush_and_ready_sink() {
  use crate::relay::{Nip01Codec, TypedRelaySocket};

  for at in [
    Block::FailReady,
    Block::FailFlushAfter(Arc::new(AtomicBool::new(true))),
  ] {
    let (inner, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport { inner, at }))]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
        .unwrap();
    let driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    let codec = Nip01Codec::new(socket.for_operation());
    codec.close_req("feed".into()).unwrap();
    socket.shutdown();
    timeout(Duration::from_secs(1), driver)
      .await
      .unwrap()
      .unwrap()
      .unwrap();
    assert!(peer.outgoing.try_recv().is_err());
    assert!(peer.closed.load(Ordering::Acquire));
  }
}

#[tokio::test(start_paused = true)]
async fn request_cleanup_does_not_drain_after_peer_failure() {
  use crate::relay::{Nip01Codec, TypedRelaySocket};

  let (transport, mut peer) = fake_transport();
  let connector = FakeConnector::new(vec![Ok(transport)]);
  let (socket, driver) = managed_socket_with_connector(
    "wss://example.test",
    ConnectionConfig::default(),
    connector.clone(),
  )
  .unwrap();
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  let codec = Nip01Codec::new(socket.for_operation());
  let req = SocketFrame::Text(r#"["REQ","feed",{}]"#.into());
  lease.send(req.clone()).await.unwrap();
  assert_eq!(peer.outgoing.try_recv().unwrap(), req);
  let error = ConnectionError::Read("peer failed".into());
  peer.incoming.send(Err(error.clone())).unwrap();
  codec.close_req("feed".into()).unwrap();
  wait_for_state(&socket, |s| matches!(s, ConnectionState::Dormant)).await;
  assert_eq!(lease.wait_open().await, Err(LeaseSendError::Write(error)));
  socket.shutdown();
  timeout(Duration::from_secs(1), driver)
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  assert!(peer.outgoing.try_recv().is_err());
  assert!(peer.closed.load(Ordering::Acquire));
  assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
}
