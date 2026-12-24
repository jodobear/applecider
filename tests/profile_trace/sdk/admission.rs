use super::*;
use applecider::sdk::{Client, PageProgress, ReadError};
use applecider::streams::Capacity;
use serde_json::json;

fn notes() -> Filter {
  Filter {
    kinds: Some(vec![1]),
    ..Filter::default()
  }
}

#[tokio::test(start_paused = true)]
async fn delayed_reader_keeps_the_first_eose_revision() {
  use fixtures::{CAROL_NOTE_2100, NOTE_60};

  bounded_trace(async {
    let (pool, mut remote, _driver) = relays(&[R1]);
    let r = &mut remote[0];
    let size = Capacity::new(3).unwrap();
    let mut store = EventStore::new();
    store.insert(verified(OLD_41), None, NOW);
    let (client, driver) = Client::open(store, size, || NOW);
    let task = tokio::spawn(driver);
    let mut inserts = client.watch_inserts().await.unwrap();
    let mut live = client.follow(&pool[0], notes()).await.unwrap();
    r.accept().await;
    assert_eq!(live.eose_revision(), None);
    r.send(event(NOTE_60));
    r.eose();
    r.send(event(CAROL_NOTE_2100));

    // Let both notes commit before the caller even polls initial().
    let first = inserts.next().await.unwrap().unwrap();
    let next = inserts.next().await.unwrap().unwrap();
    assert_eq!(first.id, id(NOTE_60));
    assert_eq!(next.id, id(CAROL_NOTE_2100));
    assert!(live.initial().await.unwrap().is_clean());
    let page = client.observe(notes(), size).next().await.unwrap().unwrap();
    assert_eq!(page.events[0].as_event().id, next.id);
    assert_eq!(page.revision, next.revision);
    assert_eq!(live.eose_revision(), Some(first.revision));
    assert!(next.revision > first.revision);

    client.shutdown();
    assert_eq!(task.await.unwrap().revision(), next.revision);
  })
  .await
}

/// Queue abandoned snapshot reads until direct admission fails fast.
fn fill_queue(client: &Client<ManualSocket>) -> usize {
  let size = Capacity::new(1).unwrap();
  for queued in 0.. {
    match Box::pin(client.timeline(&notes(), size)).now_or_never() {
      None => {}
      Some(Err(ReadError::Busy)) => return queued,
      _ => panic!("an idle driver cannot answer"),
    }
  }
  unreachable!()
}

#[tokio::test(start_paused = true)]
async fn observe_waits_out_a_full_queue_and_stops_on_shutdown() {
  bounded_trace(async {
    let (pool, mut remote, _driver) = relays(&[R1]);
    let r = &mut remote[0];
    let size = Capacity::new(1).unwrap();
    let (client, driver) = Client::open(EventStore::new(), size, || NOW);
    assert_eq!(fill_queue(&client), 32);
    let mut feed = client.observe(notes(), size);
    assert!(feed.next().now_or_never().is_none());
    let task = tokio::spawn(driver);
    let first = feed.next().await.unwrap().unwrap();
    assert_eq!(first.revision, 0);

    // A write lands while the queue is full again. The next snapshot waits.
    let _live = client.follow(&pool[0], notes()).await.unwrap();
    r.accept().await;
    r.send(event(fixtures::NOTE_60));
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(fill_queue(&client), 32);
    let page = feed.next().await.unwrap().unwrap();
    assert_eq!(page.revision, 1);
    assert_eq!(page.events[0].as_event().id, id(fixtures::NOTE_60));

    // Shutdown ends a waiting observer even if the driver never runs.
    let (idle, _unpolled) = Client::<ManualSocket>::open(EventStore::new(), size, || NOW);
    fill_queue(&idle);
    let mut waiting = idle.observe(notes(), size);
    assert!(waiting.next().now_or_never().is_none());
    idle.shutdown();
    assert!(matches!(waiting.next().await, Some(Err(ReadError::Ended))));
    assert!(waiting.next().await.is_none());

    client.shutdown();
    assert_eq!(task.await.unwrap().revision(), 1);
    assert!(matches!(
      feed.next().await,
      Some(Err(ReadError::Ended)) | None
    ));
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn shutdown_ends_an_observer_waiting_for_a_revision() {
  bounded_trace(async {
    let size = Capacity::new(1).unwrap();
    let (client, driver) = Client::<ManualSocket>::open(EventStore::new(), size, || NOW);
    tokio::pin!(driver);
    let mut feed = client.observe(notes(), size);
    tokio::select! {
      page = feed.next() => assert_eq!(page.unwrap().unwrap().revision, 0),
      _ = &mut driver => panic!("driver ended before the first snapshot"),
    }
    assert!(feed.next().now_or_never().is_none());
    client.shutdown();
    // The observer can stop before the host polls the driver again.
    assert!(feed.next().await.is_none());
    assert_eq!(driver.await.revision(), 0);
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn dropping_the_last_lease_frees_its_slot_for_the_next_follow() {
  bounded_trace(async {
    let (pool, _remote, _driver) = relays(&[R1]);
    let (client, driver) = Client::open(EventStore::new(), Capacity::new(1).unwrap(), || NOW);
    let task = tokio::spawn(driver);
    let mut lease = client.follow(&pool[0], notes()).await.unwrap();
    for _ in 0..200 {
      drop(lease);
      lease = client.follow(&pool[0], notes()).await.unwrap();
    }

    // A remaining clone keeps the read, so the cap still holds.
    let clone = lease.clone();
    drop(lease);
    for _ in 0..20 {
      assert_eq!(
        client.follow(&pool[0], notes()).await.err(),
        Some(ReadError::Busy)
      );
    }
    drop(clone);
    let last = client.follow(&pool[0], notes()).await.unwrap();
    client.shutdown();
    task.await.unwrap();
    assert!(last.report().end.is_none());
    assert_eq!(last.eose_revision(), None);
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn released_slots_are_reused_beside_busy_leases() {
  bounded_trace(async {
    let (pool, mut remote, _driver) = buffered_relays(&[R1], PoolConfig::default(), 1024);
    let r = &mut remote[0];
    let (client, driver) = Client::open(EventStore::new(), Capacity::new(3).unwrap(), || NOW);
    let task = tokio::spawn(driver);
    let mut hot = client.follow(&pool[0], notes()).await.unwrap();
    r.accept().await;
    let shared = client.follow(&pool[0], notes()).await.unwrap();
    let other = shared.clone();
    let mut spare = client.follow(&pool[0], notes()).await.unwrap();
    // Replies keep another read ready while slots change hands.
    for _ in 0..200 {
      r.send(event(fixtures::NOTE_60));
      drop(spare);
      spare = client.follow(&pool[0], notes()).await.unwrap();
      r.send(event(fixtures::NOTE_60));
      assert_eq!(
        client.follow(&pool[0], notes()).await.err(),
        Some(ReadError::Busy)
      );
    }
    while hot.report().accepted < 400 {
      hot.changed().await.unwrap();
    }
    drop(shared);
    assert_eq!(
      client.follow(&pool[0], notes()).await.err(),
      Some(ReadError::Busy)
    );
    drop(other);
    let _last = client.follow(&pool[0], notes()).await.unwrap();
    client.shutdown();
    assert_eq!(task.await.unwrap().len(), 1);
    assert_eq!(
      client.follow(&pool[0], notes()).await.err(),
      Some(ReadError::Ended)
    );
    drop(spare);
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn shutdown_after_admission_returns_the_partial_refresh() {
  bounded_trace(async {
    let (pool, mut remote, _driver) = relays(&[R1]);
    let r = &mut remote[0];
    let (client, driver) = Client::open(EventStore::new(), Capacity::new(1).unwrap(), || NOW);
    let task = tokio::spawn(driver);
    let refresh = client.refresh(&pool[0], alice_profiles(), Duration::from_secs(5));
    let (report, ()) = tokio::join!(refresh, async {
      r.accept().await;
      r.send(forged_high());
      r.send(event(OLD_41));
      tokio::time::sleep(Duration::from_millis(1)).await;
      client.shutdown();
    });
    let report = report.unwrap();
    assert!(report.end.is_none());
    assert!(!report.is_complete());
    assert_eq!((report.accepted, report.invalid), (1, 1));
    assert_eq!(task.await.unwrap().len(), 1);
    assert!(matches!(
      client
        .refresh(&pool[0], alice_profiles(), Duration::from_secs(5))
        .await,
      Err(ReadError::Ended)
    ));
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn shutdown_after_a_dropped_page_keeps_the_cursor() {
  bounded_trace(async {
    let (pool, mut remote, _driver) = relays(&[R1]);
    let r = &mut remote[0];
    let size = Capacity::new(1).unwrap();
    let mut store = EventStore::new().with_event_capacity(size);
    store.insert(verified(OLD_41), None, NOW);
    let (client, driver) = Client::open(store, size, || NOW);
    let task = tokio::spawn(driver);
    let _pin = client.watch_profile(ALICE).await.unwrap();
    let mut pages = client.history(&pool[0], notes(), size);
    let original = pages.pending().cloned().unwrap();
    let (page, ()) = tokio::join!(pages.next_page(Duration::from_secs(5)), async {
      r.accept().await;
      r.send(event(fixtures::NOTE_60));
      tokio::time::sleep(Duration::from_millis(1)).await;
      client.shutdown();
    });
    let page = page.unwrap().unwrap();
    assert_eq!(page.progress, PageProgress::Interrupted);
    assert_eq!(page.report.dropped, 1);
    assert!(page.report.end.is_none());
    assert_eq!(json!(pages.pending()), json!(original));
    assert!(matches!(
      pages.next_page(Duration::from_secs(5)).await,
      Err(ReadError::Ended)
    ));
    assert_eq!(json!(pages.pending()), json!(original));
    assert_eq!(task.await.unwrap().revision(), 1);
  })
  .await
}
