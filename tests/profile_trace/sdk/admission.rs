use super::*;
use applecider::sdk::{Client, ReadError};
use applecider::streams::Capacity;

fn notes() -> Filter {
  Filter {
    kinds: Some(vec![1]),
    ..Filter::default()
  }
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
    let (pool, mut remote) = relays(&[R1]);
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
async fn dropping_the_last_lease_frees_its_slot_for_the_next_follow() {
  bounded_trace(async {
    let (pool, _remote) = relays(&[R1]);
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
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn released_slots_are_reused_beside_busy_leases() {
  bounded_trace(async {
    let (pool, mut remote) = buffered_relays(&[R1], PoolConfig::default(), 1024);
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
