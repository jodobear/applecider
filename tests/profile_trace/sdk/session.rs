use super::*;
use applecider::relay::{PoolDriverError, RelayPoolError};
use applecider::sdk::ReadSession;
use applecider::streams::DriverError;

// Keep one child pending until the test lets the pool drain.
struct Factory(ManualFactory, Mutex<Option<Driver>>);

impl RelayFactory for Factory {
  type Socket = ManualSocket;
  type Error = Infallible;

  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<ManualSocket>, Driver), Infallible> {
    let (relay, _) = self.0.create(identity, config)?;
    Ok((relay, self.1.lock().unwrap().take().unwrap()))
  }
}

fn fixture() -> (Factory, Remote, oneshot::Sender<Result<(), DriverError>>) {
  let (factory, mut peers) = scripted_sockets(&[R1], 16);
  let (finish, done) = oneshot::channel();
  let driver: Driver = Box::pin(async move { done.await.expect("simulated child panic") });
  (
    Factory(factory, Mutex::new(Some(driver))),
    peers.pop().unwrap(),
    finish,
  )
}

#[tokio::test(start_paused = true)]
async fn shutdown_waits_for_pool_and_keeps_verified_rows_on_timeout_and_child_failure() {
  bounded_trace(async {
    let (factory, mut peer, finish) = fixture();
    let size = Capacity::new(1).unwrap();
    let (session, relay) = ReadSession::open(factory, R1, EventStore::new(), size, || NOW).unwrap();
    let client = session.client();
    assert!(
      client
        .timeline(&alice_profiles(), size)
        .await
        .unwrap()
        .events
        .is_empty()
    );
    assert!(peer.reqs.try_recv().is_err());
    let (report, ()) = tokio::join!(
      client.refresh(&relay, alice_profiles(), Duration::from_secs(1)),
      async {
        peer.accept().await;
        peer.send(forged_high());
        peer.send(event(HIGH_42));
      }
    );
    let report = report.unwrap();
    assert!(report.is_timeout());
    assert_eq!((report.invalid, report.accepted), (1, 1));
    assert!(peer.reqs.try_recv().is_err());
    let mut stopping = Box::pin(session.shutdown());
    assert!(stopping.as_mut().now_or_never().is_none());
    tokio::task::yield_now().await;
    assert!(stopping.as_mut().now_or_never().is_none());
    finish
      .send(Err(DriverError("child failed".into())))
      .unwrap();
    let end = stopping.await;
    assert_eq!(seen_on(&end.store.unwrap(), HIGH_42), [R1]);
    let failure = end.shutdown.unwrap_err();
    assert!(failure.store.is_none() && failure.network.is_none());
    let Some(PoolDriverError::ChildDriver { error, .. }) = failure.pool else {
      panic!("missing child failure");
    };
    assert_eq!(error.0, "child failed");
  })
  .await;
}

#[tokio::test(start_paused = true)]
async fn cancelling_refresh_leaves_live_sibling_running_after_eose() {
  bounded_trace(async {
    let (factory, mut peer, finish) = fixture();
    let (session, relay) = ReadSession::open(
      factory,
      R1,
      EventStore::new(),
      Capacity::new(2).unwrap(),
      || NOW,
    )
    .unwrap();
    let client = session.client();
    let mut live = client.follow(&relay, alice_profiles()).await.unwrap();
    peer.accept().await;
    let sub = peer.sub.clone();
    peer.eose();
    live.changed().await.unwrap();
    assert!(live.report().is_complete());
    let mut refresh = Box::pin(client.refresh(&relay, alice_profiles(), Duration::from_secs(5)));
    tokio::select! {
      _ = peer.accept() => (),
      _ = &mut refresh => panic!("silent refresh ended"),
    }
    drop(refresh);
    let cancelled = std::mem::replace(&mut peer.sub, sub);
    peer.send(event(HIGH_42));
    live.changed().await.unwrap();
    assert_eq!(live.report().accepted, 1);
    while peer.closed.lock().unwrap().is_empty() {
      tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(*peer.closed.lock().unwrap(), [cancelled]);
    let (end, ()) = tokio::join!(session.shutdown(), async { finish.send(Ok(())).unwrap() });
    end.shutdown.unwrap();
    assert_eq!(seen_on(&end.store.unwrap(), HIGH_42), [R1]);
    assert_eq!(live.changed().await, Err(ReadError::Ended));
    assert!(live.initial().await.unwrap().is_clean());
    assert_eq!(live.eose_revision(), Some(0));
  })
  .await;
}

#[tokio::test(start_paused = true)]
async fn aborting_owner_during_silent_req_releases_both_drivers_despite_cloned_handles() {
  bounded_trace(async {
    let (factory, mut peer, mut finish) = fixture();
    let (clock, released) = oneshot::channel::<()>();
    let size = Capacity::new(1).unwrap();
    let (session, relay) = ReadSession::open(factory, R1, EventStore::new(), size, move || {
      let _ = &clock;
      NOW
    })
    .unwrap();
    let client = session.client().clone();
    let pool = session.pool().clone();
    let owner = tokio::spawn(async move {
      session
        .client()
        .refresh(&relay, alice_profiles(), Duration::from_secs(60))
        .await
    });
    peer.accept().await;
    owner.abort();
    assert!(owner.await.unwrap_err().is_cancelled());
    finish.closed().await;
    assert!(released.await.is_err());
    assert!(matches!(
      client.timeline(&alice_profiles(), size).await,
      Err(ReadError::Ended)
    ));
    assert!(matches!(pool.relay(R1), Err(RelayPoolError::Shutdown)));
    assert_eq!(*peer.closed.lock().unwrap(), [peer.sub]);
  })
  .await;
}

#[tokio::test(start_paused = true)]
async fn profile_refresh_updates_two_local_views_while_the_feed_remains_open() {
  bounded_trace(async {
    let (factory, mut peer, finish) = fixture();
    let mut store = EventStore::new();
    store.insert(verified(OLD_41), None, NOW);
    let (session, relay) =
      ReadSession::open(factory, R1, store, Capacity::new(2).unwrap(), || NOW).unwrap();
    let client = session.client();
    let mut first = client.watch_profile(ALICE).await.unwrap();
    let mut second = client.watch_profile(ALICE).await.unwrap();
    for view in [&mut first, &mut second] {
      assert_eq!(current_id(&view.next().await.unwrap()), id(OLD_41));
    }
    let deadline = Duration::from_secs(2);
    assert!(matches!(
      client.refresh_profile(&relay, "invalid", deadline).await,
      Err(ReadError::InvalidKey(_))
    ));
    assert!(peer.reqs.try_recv().is_err());
    let mut live = client.follow(&relay, Filter::default()).await.unwrap();
    peer.accept().await;
    let feed = peer.sub.clone();
    assert!(live.initial().now_or_never().is_none());
    peer.eose();
    assert!(live.initial().await.unwrap().is_clean());
    let (report, ()) = tokio::join!(client.refresh_profile(&relay, ALICE, deadline), async {
      let mut expected = alice_profiles();
      expected.limit = Some(1);
      assert_eq!(peer.accept().await, [expected]);
      peer.send(event(LOW_42));
      peer.eose();
    });
    assert!(report.unwrap().is_clean());
    for view in [&mut first, &mut second] {
      assert_eq!(current_id(&view.next().await.unwrap()), id(LOW_42));
    }
    drop(first);
    assert!(peer.reqs.try_recv().is_err());
    peer.sub = feed;
    peer.send(event(BROKEN_43));
    assert_eq!(current_id(&second.next().await.unwrap()), id(BROKEN_43));
    peer.eose();
    peer.close("blocked");
    while live.report().is_complete() {
      live.changed().await.unwrap();
    }
    assert!(matches!(
      live.initial().await.unwrap().end,
      Some(FetchEnd::Closed { .. })
    ));
    assert_eq!(live.eose_revision(), Some(1));
    finish.send(Ok(())).unwrap();
    session.shutdown().await.shutdown.unwrap();
  })
  .await;
}

#[tokio::test(start_paused = true)]
async fn dropping_pending_shutdown_aborts_the_stalled_pool_driver() {
  bounded_trace(async {
    let (factory, mut peer, mut finish) = fixture();
    let size = Capacity::new(1).unwrap();
    let (session, relay) = ReadSession::open(factory, R1, EventStore::new(), size, || NOW).unwrap();
    let mut live = session
      .client()
      .follow(&relay, alice_profiles())
      .await
      .unwrap();
    peer.accept().await;
    let mut shutdown = Box::pin(session.shutdown());
    assert!(shutdown.as_mut().now_or_never().is_none());
    tokio::task::yield_now().await;
    assert!(!finish.is_closed());
    drop(shutdown);
    finish.closed().await;
    assert!(matches!(live.initial().await, Err(ReadError::Ended)));
  })
  .await;
}

#[tokio::test(start_paused = true)]
async fn interrupted_read_and_both_task_panics_remain_visible() {
  bounded_trace(async {
    let (factory, mut peer, finish) = fixture();
    let size = Capacity::new(1).unwrap();
    let (session, relay) = ReadSession::open(factory, R1, EventStore::new(), size, || {
      panic!("simulated clock panic")
    })
    .unwrap();
    let (read, ()) = tokio::join!(
      session
        .client()
        .refresh(&relay, alice_profiles(), Duration::from_secs(5)),
      async {
        peer.accept().await;
        peer.send(event(HIGH_42));
      }
    );
    assert!(read.unwrap().end.is_none());
    drop(finish);
    let end = session.shutdown().await;
    assert!(end.store.is_none());
    let failure = end.shutdown.unwrap_err();
    assert!(failure.store.unwrap().is_panic());
    assert!(failure.network.unwrap().is_panic());
    assert!(failure.pool.is_none());
  })
  .await;
}

#[test]
fn denied_relay_returns_before_spawning_tasks() {
  use applecider::relay::{ReadRelayError, ReadRelayFactory};
  let size = Capacity::new(1).unwrap();
  let mut store = EventStore::new();
  store.insert(verified(OLD_41), None, NOW);
  let mut profile = store.watch_profile(ALICE).unwrap();
  let revision = store.revision();
  let Err(error) = ReadSession::open(ReadRelayFactory::loopback(), R1, store, size, || NOW) else {
    panic!("public relay opened by a loopback session")
  };
  assert!(matches!(
    error.reason,
    RelayPoolError::Factory(ReadRelayError::Denied)
  ));
  let mut store = *error.store;
  assert_eq!(store.revision(), revision);
  assert_eq!(
    current_id(&profile.next().now_or_never().unwrap().unwrap()),
    id(OLD_41)
  );
  store.insert(verified(LOW_42), None, NOW);
  assert_eq!(
    current_id(&profile.next().now_or_never().unwrap().unwrap()),
    id(LOW_42)
  );
}
