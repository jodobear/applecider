use super::*;
use applecider::store::InsertOutcome;

#[tokio::test(start_paused = true)]
async fn import_checks_future_drift_against_the_driver_clock() {
  bounded_trace(async {
    let size = Capacity::new(1).unwrap();
    let event = verified(fixtures::CAROL_2100);
    let cutoff = event.as_event().created_at - 900;
    for now in [cutoff - 1, cutoff] {
      let (client, driver) = Client::<ManualSocket>::open(EventStore::new(), size, move || now);
      let owner = tokio::spawn(driver);
      let outcome = client.import(event.clone()).await.unwrap();
      assert_eq!(outcome.stored, now == cutoff);
      assert_eq!(outcome.future_dated, now < cutoff);
      client.shutdown();
      assert_eq!(owner.await.unwrap().revision(), u64::from(now == cutoff));
    }
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn local_import_notifies_once_and_relay_echo_only_adds_source() {
  bounded_trace(async {
    let (pool, mut peers, _driver) = relays(&[R1]);
    let (client, driver) = Client::open(EventStore::new(), Capacity::new(2).unwrap(), || NOW);
    let owner = tokio::spawn(driver);
    let mut inserts = client.watch_inserts().await.unwrap();
    let mut profile = client.watch_profile(ALICE).await.unwrap();
    assert!(profile.next().await.unwrap().current.is_none());
    let mut view = client.observe(Filter::default(), Capacity::new(2).unwrap());
    assert_eq!(view.next().await.unwrap().unwrap().revision, 0);
    assert!(event::VerifiedEvent::try_from(forged_high()).is_err());
    let outcome = client.import(verified(OLD_41)).await.unwrap();
    assert!(outcome.stored && outcome.profile_changed && !outcome.sighted);
    let change = inserts.next().await.unwrap().unwrap();
    assert_eq!(
      (change.revision, change.id, change.relay),
      (1, id(OLD_41), None)
    );
    assert_eq!(current_id(&profile.next().await.unwrap()), id(OLD_41));
    let page = view.next().await.unwrap().unwrap();
    assert_eq!(page.revision, 1);
    assert_eq!(page.events[0].as_event().id, id(OLD_41));
    assert_eq!(
      client.import(verified(OLD_41)).await.unwrap(),
      InsertOutcome::default()
    );
    assert!(inserts.next().now_or_never().is_none());
    assert!(view.next().now_or_never().is_none());
    assert!(peers[0].reqs.try_recv().is_err());
    let mut live = client.follow(&pool[0], alice_profiles()).await.unwrap();
    peers[0].accept().await;
    peers[0].send(event(OLD_41));
    peers[0].eose();
    while !live.report().is_complete() {
      live.changed().await.unwrap();
    }
    assert_eq!(view.next().await.unwrap().unwrap().revision, 2);
    assert!(inserts.next().now_or_never().is_none());
    assert!(profile.next().now_or_never().is_none());
    client.shutdown();
    let store = owner.await.unwrap();
    assert_eq!((store.len(), store.revision()), (1, 2));
    assert_eq!(seen_on(&store, OLD_41), [R1]);
    assert!(matches!(
      client.import(verified(LOW_42)).await,
      Err(ReadError::Ended)
    ));
    assert!(inserts.next().now_or_never().is_none());
    assert!(profile.next().now_or_never().is_none());
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn refused_import_keeps_revision_and_watch_state() {
  bounded_trace(async {
    let size = Capacity::new(1).unwrap();
    let (client, driver) =
      Client::<ManualSocket>::open(EventStore::new().with_event_capacity(size), size, || NOW);
    let owner = tokio::spawn(driver);
    let mut inserts = client.watch_inserts().await.unwrap();
    let mut profile = client.watch_profile(ALICE).await.unwrap();
    assert!(profile.next().await.unwrap().current.is_none());
    assert!(client.import(verified(OLD_41)).await.unwrap().stored);
    assert_eq!(inserts.next().await.unwrap().unwrap().revision, 1);
    assert_eq!(current_id(&profile.next().await.unwrap()), id(OLD_41));
    assert!(
      client
        .import(verified(fixtures::NOTE_60))
        .await
        .unwrap()
        .dropped
    );
    assert!(
      client
        .import(verified(fixtures::CAROL_2100))
        .await
        .unwrap()
        .future_dated
    );
    let page = client.timeline(&Filter::default(), size).await.unwrap();
    assert_eq!(page.revision, 1);
    assert_eq!(page.events[0].as_event().id, id(OLD_41));
    let refused = client
      .timeline(
        &Filter {
          kinds: Some(vec![1]),
          ..Filter::default()
        },
        size,
      )
      .await
      .unwrap();
    assert_eq!(refused.revision, 1);
    assert!(refused.events.is_empty());
    assert!(inserts.next().now_or_never().is_none());
    assert!(profile.next().now_or_never().is_none());
    client.shutdown();
    assert_eq!(owner.await.unwrap().revision(), 1);
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn abandoned_import_and_shutdown_skip_queued_admission() {
  let size = Capacity::new(1).unwrap();
  let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
  let clock_calls = calls.clone();
  let (client, driver) = Client::<ManualSocket>::open(EventStore::new(), size, move || {
    clock_calls.fetch_add(1, Ordering::SeqCst);
    NOW
  });
  assert!(client.import(verified(OLD_41)).now_or_never().is_none());
  let owner = tokio::spawn(driver);
  // FIFO command proves the abandoned import was processed first.
  assert_eq!(
    client
      .timeline(&Filter::default(), size)
      .await
      .unwrap()
      .revision,
    0
  );
  client.shutdown();
  assert!(owner.await.unwrap().is_empty());
  assert_eq!(calls.load(Ordering::SeqCst), 0);

  let clock_calls = calls.clone();
  let (client, driver) = Client::<ManualSocket>::open(EventStore::new(), size, move || {
    clock_calls.fetch_add(1, Ordering::SeqCst);
    NOW
  });
  let mut queued = Box::pin(client.import(verified(OLD_41)));
  assert!(queued.as_mut().now_or_never().is_none());
  client.shutdown();
  assert!(driver.await.is_empty());
  assert!(matches!(queued.await, Err(ReadError::Ended)));
  assert_eq!(calls.load(Ordering::SeqCst), 0);
}
