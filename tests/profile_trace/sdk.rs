#[path = "sdk/import.rs"]
mod import;

use super::*;
use applecider::sdk::{Client, ReadError};
use applecider::streams::Capacity;

#[tokio::test(start_paused = true)]
async fn shared_follow_survives_partial_refresh_and_releases_last_reader() {
  bounded_trace(async {
    let (pool, mut remote, _driver) = relays(&[R1, R2]);
    let (client, driver) = Client::open(EventStore::new(), Capacity::new(3).unwrap(), || NOW);
    let task = tokio::spawn(driver);
    let mut feed = client.observe(
      Filter {
        kinds: Some(vec![1]),
        ..Filter::default()
      },
      Capacity::new(1).unwrap(),
    );
    assert!(feed.next().await.unwrap().unwrap().events.is_empty());
    let first = client.follow(&pool[0], Filter::default()).await.unwrap();
    let mut second = first.clone();
    let [a, b] = &mut remote[..] else {
      unreachable!()
    };
    a.accept().await;
    let live = a.sub.clone();
    a.send(event(OLD_41));
    a.eose();
    while !second.report().is_complete() {
      second.changed().await.unwrap();
    }
    drop(first);
    let mut alice = client.watch_profile(ALICE).await.unwrap();
    assert_eq!(current_id(&alice.next().await.unwrap()), id(OLD_41));
    let bob_key = event(BOB_50).pubkey;
    let mut bob = client.watch_profile(&bob_key).await.unwrap();
    assert!(bob.next().await.unwrap().current.is_none());
    assert!(a.reqs.try_recv().is_err() && b.reqs.try_recv().is_err());
    let f = Filter {
      authors: Some(vec![bob_key]),
      kinds: Some(vec![0]),
      ..Filter::default()
    };
    let duration = Duration::from_secs(5);
    let good = client.refresh(&pool[0], f.clone(), duration);
    let silent = client.refresh(&pool[1], f, duration);
    let (ok, timeout, ()) = tokio::join!(good, silent, async {
      a.accept().await;
      b.accept().await;
      a.send(event(BOB_50));
      a.eose();
      a.sub = live.clone();
      a.send(forged_high());
      a.send(event(HIGH_42));
      assert_eq!(current_id(&bob.next().await.unwrap()), id(BOB_50));
      assert_eq!(current_id(&alice.next().await.unwrap()), id(HIGH_42));
    });
    let ok = ok.unwrap();
    assert!(ok.is_complete());
    assert!(!ok.is_timeout());
    let timeout = timeout.unwrap();
    assert!(timeout.is_timeout());
    assert_eq!(timeout.accepted, 0);
    assert!(matches!(
      timeout.end,
      Some(FetchEnd::Failed(
        applecider::relay::PooledRelayError::Relay(
          applecider::relay::RelayOperationError::Timeout { duration: elapsed }
        )
      )) if elapsed == duration
    ));
    assert!(b.reqs.try_recv().is_err());
    drop(bob);
    assert!(!a.closed.lock().unwrap().contains(&live));
    a.send(event(LOW_42));
    assert_eq!(current_id(&alice.next().await.unwrap()), id(LOW_42));
    a.send(event(fixtures::NOTE_60));
    while second.report().accepted < 4 {
      second.changed().await.unwrap();
    }
    let page = feed.next().await.unwrap().unwrap();
    assert_eq!(page.events[0].as_event().id, id(fixtures::NOTE_60));
    assert_eq!(second.report().invalid, 1);
    drop(second);
    // No subsequent command should be needed to wake cancellation.
    while !a.closed.lock().unwrap().contains(&live) {
      tokio::time::sleep(Duration::from_millis(1)).await;
    }
    client.shutdown();
    let store = task.await.unwrap();
    assert_eq!(seen_on(&store, BOB_50), [R1]);
    assert_eq!(store.revision(), page.revision);
    assert_eq!(
      a.closed
        .lock()
        .unwrap()
        .iter()
        .filter(|v| **v == live)
        .count(),
      1
    );
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn admission_is_bounded_and_shutdown_bypasses_the_queue() {
  let (pool, mut remotes, _driver) = relays(&[R1]);
  let (client, driver) = Client::open(EventStore::new(), Capacity::new(1).unwrap(), || NOW);
  // Leave the driver unpolled. An abandoned open and a full queue must
  // neither put REQ on the wire nor stop shutdown from taking effect.
  let mut commands = Vec::new();
  let mut full = false;
  for _ in 0..100 {
    let mut open = Box::pin(client.follow(&pool[0], alice_profiles()));
    match open.as_mut().now_or_never() {
      None => commands.push(open),
      Some(Err(ReadError::Busy)) => {
        full = true;
        break;
      }
      _ => panic!("an unpolled driver cannot admit reads"),
    }
  }
  assert!(full && !commands.is_empty());
  client.shutdown();
  assert!(bounded_trace(driver).await.is_empty());
  for cmd in commands {
    assert!(matches!(cmd.await, Err(ReadError::Ended)))
  }
  assert!(remotes[0].reqs.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn abandoned_open_saturation_and_terminal_status() {
  bounded_trace(async {
    let (pool, mut remotes, _driver) = relays(&[R1]);
    let r = &mut remotes[0];
    let (client, driver) = Client::open(EventStore::new(), Capacity::new(1).unwrap(), || NOW);
    assert!(
      client
        .follow(&pool[0], alice_profiles())
        .now_or_never()
        .is_none()
    );
    let task = tokio::spawn(driver);
    assert!(matches!(
      client
        .refresh(&pool[0], alice_profiles(), Duration::ZERO)
        .await,
      Err(ReadError::ZeroTimeout)
    ));
    assert!(matches!(
      client.watch_profile("invalid").await,
      Err(ReadError::InvalidKey(_))
    ));
    let mut live = client.follow(&pool[0], alice_profiles()).await.unwrap();
    r.accept().await;
    assert!(matches!(
      client.follow(&pool[0], alice_profiles()).await,
      Err(ReadError::Busy)
    ));
    assert!(r.reqs.try_recv().is_err());
    assert!(!live.report().is_timeout());
    r.send(event(BOB_50));
    r.eose();
    while !live.report().is_complete() {
      live.changed().await.unwrap();
    }
    assert_eq!(live.report().unmatched, 1);
    r.close("blocked");
    while !matches!(live.report().end, Some(FetchEnd::Closed { .. })) {
      live.changed().await.unwrap();
    }
    assert!(
      matches!(live.report().end, Some(FetchEnd::Closed { message }) if message == "blocked")
    );
    assert!(!live.report().is_timeout());
    assert_eq!(live.changed().await, Err(ReadError::Ended));
    client.shutdown();
    assert!(task.await.unwrap().is_empty());
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn refresh_deadline_keeps_accepted_rows_without_retry() {
  bounded_trace(async {
    let (pool, mut remotes, _driver) = relays(&[R1]);
    let r = &mut remotes[0];
    let (client, driver) = Client::open(EventStore::new(), Capacity::new(1).unwrap(), || NOW);
    let task = tokio::spawn(driver);
    let budget = Duration::from_secs(3);
    let start = tokio::time::Instant::now();
    let (result, ()) = tokio::join!(client.refresh(&pool[0], alice_profiles(), budget), async {
      r.accept().await;
      r.send(event(OLD_41));
    });
    let report = result.unwrap();
    assert_eq!(start.elapsed(), budget);
    assert!(report.is_timeout());
    assert_eq!((report.accepted, report.reconnects), (1, 0));
    assert!(r.reqs.try_recv().is_err());
    client.shutdown();
    assert_eq!(seen_on(&task.await.unwrap(), OLD_41), [R1]);
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_refresh_keeps_verified_data_and_rejects_late_frames() {
  bounded_trace(async {
    let (pool, mut remotes, _driver) = relays(&[R1]);
    let r = &mut remotes[0];
    let (client, driver) = Client::open(EventStore::new(), Capacity::new(2).unwrap(), || NOW);
    let task = tokio::spawn(driver);
    let mut alice = client.watch_profile(ALICE).await.unwrap();
    assert!(alice.next().await.unwrap().current.is_none());
    let mut refresh = Box::pin(client.refresh(&pool[0], alice_profiles(), Duration::from_secs(10)));
    tokio::select! {
      _ = &mut refresh => panic!("refresh ended before EOSE"),
      _ = async {
        r.accept().await;
        r.send(event(OLD_41));
        assert_eq!(current_id(&alice.next().await.unwrap()), id(OLD_41));
      } => {}
    }
    let retired = r.sub.clone();
    drop(refresh);
    let mut live = client.follow(&pool[0], alice_profiles()).await.unwrap();
    r.accept().await;
    let active = r.sub.clone();
    assert_ne!(active, retired);
    r.sub = retired.clone();
    r.send(event(BROKEN_43));
    r.sub = active.clone();
    r.send(event(LOW_42));
    assert_eq!(current_id(&alice.next().await.unwrap()), id(LOW_42));
    assert_eq!(live.report().accepted, 1);
    client.shutdown();
    let store = task.await.unwrap();
    assert!(store.get(&id(BROKEN_43)).is_none());
    assert_eq!(seen_on(&store, OLD_41), [R1]);
    assert!(r.closed.lock().unwrap().contains(&retired));
    assert!(r.closed.lock().unwrap().contains(&active));
    assert!(matches!(
      client.follow(&pool[0], alice_profiles()).await,
      Err(ReadError::Ended)
    ));
    while live.changed().await.is_ok() {}
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn eose_with_a_refused_insert_keeps_the_prior_revision() {
  bounded_trace(async {
    let (pool, mut remotes, _driver) = relays(&[R1]);
    let size = Capacity::new(1).unwrap();
    let mut store = EventStore::new().with_event_capacity(size);
    store.insert(verified(OLD_41), None, NOW);
    let (client, driver) = Client::open(store, size, || NOW);
    let task = tokio::spawn(driver);
    let _pin = client.watch_profile(ALICE).await.unwrap();
    let notes = Filter {
      kinds: Some(vec![1]),
      ..Filter::default()
    };
    let (report, ()) = tokio::join!(
      client.refresh(&pool[0], notes.clone(), Duration::from_secs(5)),
      async {
        remotes[0].accept().await;
        remotes[0].send(event(fixtures::NOTE_60));
        remotes[0].eose();
      }
    );
    let report = report.unwrap();
    assert!(report.is_complete());
    assert_eq!((report.accepted, report.dropped), (0, 1));
    let page = client.timeline(&notes, size).await.unwrap();
    assert_eq!(page.revision, 1);
    assert!(page.events.is_empty());
    client.shutdown();
    assert_eq!(task.await.unwrap().len(), 1);
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn profile_eose_distinguishes_refusal_from_retention() {
  bounded_trace(async {
    for slots in [1, 2] {
      let (pool, mut remotes, _driver) = relays(&[R1]);
      let one = Capacity::new(1).unwrap();
      let mut store = EventStore::new().with_event_capacity(Capacity::new(slots).unwrap());
      assert!(store.insert(verified(BOB_50), None, NOW).stored);
      let (client, driver) = Client::open(store, one, || NOW);
      let task = tokio::spawn(driver);
      let bob = event(BOB_50).pubkey;
      let _pin = client.watch_profile(&bob).await.unwrap();

      let (report, ()) = tokio::join!(
        client.refresh(&pool[0], alice_profiles(), Duration::from_secs(5)),
        async {
          let remote = &mut remotes[0];
          assert_eq!(
            serde_json::json!(remote.accept().await),
            serde_json::json!([{"authors": [ALICE], "kinds": [0]}])
          );
          remote.send(event(OLD_41));
          remote.eose();
        }
      );
      let report = report.unwrap();
      assert!(report.is_complete());
      let page = client.timeline(&alice_profiles(), one).await.unwrap();
      client.shutdown();
      let store = task.await.unwrap();
      assert!(store.get(&id(BOB_50)).is_some());
      assert_eq!(store.revision(), page.revision);
      let current = store.profile(ALICE).and_then(|slot| slot.current());
      if slots == 1 {
        assert_eq!((report.accepted, report.dropped), (0, 1));
        assert_eq!(page.revision, 1);
        assert!(page.events.is_empty());
        assert!(current.is_none());
        assert!(store.seen_on(&id(OLD_41)).is_none());
      } else {
        assert_eq!((report.accepted, report.dropped), (1, 0));
        assert_eq!(page.revision, 2);
        assert_eq!(current.unwrap().as_event().id, id(OLD_41));
        assert_eq!(page.events[0].as_event().id, id(OLD_41));
        assert_eq!(seen_on(&store, OLD_41), [R1]);
      }
    }
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn reconnect_is_explicit_and_retired_frames_cannot_fill_the_gap() {
  bounded_trace(async {
    let (pool, mut remote, _driver) = relays(&[R1]);
    let r = &mut remote[0];
    let (client, driver) = Client::open(EventStore::new(), Capacity::new(2).unwrap(), || NOW);
    let task = tokio::spawn(driver);
    let mut old = client.follow(&pool[0], alice_profiles()).await.unwrap();
    r.accept().await;
    r.send(event(OLD_41));
    r.eose();
    while !old.report().is_complete() {
      old.changed().await.unwrap();
    }
    r.disconnect();
    while old.changed().await.is_ok() {}
    assert!(!old.report().is_timeout());
    assert!(matches!(old.report().end, Some(FetchEnd::Failed(_))));
    assert!(r.reqs.try_recv().is_err());
    let retired = r.sub.clone();
    let mut fresh = client.follow(&pool[0], alice_profiles()).await.unwrap();
    r.accept().await;
    assert_ne!(retired, r.sub);
    let active = std::mem::replace(&mut r.sub, retired);
    r.send(event(BROKEN_43));
    r.sub = active;
    r.send(event(LOW_42));
    r.eose();
    while !fresh.report().is_complete() {
      fresh.changed().await.unwrap();
    }
    assert_eq!(fresh.report().accepted, 1);
    client.shutdown();
    let store = task.await.unwrap();
    assert_eq!(store.len(), 2);
    assert!(store.get(&id(BROKEN_43)).is_none());
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn local_read_and_shutdown_make_progress_during_a_burst() {
  bounded_trace(async {
    let (pool, mut remote, _driver) = buffered_relays(&[R1], PoolConfig::default(), 1024);
    let r = &mut remote[0];
    let size = Capacity::new(1).unwrap();
    let (client, driver) = Client::open(EventStore::new(), size, || NOW);
    let task = tokio::spawn(driver);
    let mut live = client.follow(&pool[0], alice_profiles()).await.unwrap();
    r.accept().await;
    let note = event(OLD_41);
    for _ in 0..1024 {
      r.send(note.clone());
    }
    live.changed().await.unwrap();
    let page = client.timeline(&alice_profiles(), size).await.unwrap();
    assert_eq!(page.events[0].as_event().id, note.id);
    assert!(live.report().accepted < 1024);
    client.shutdown();
    assert_eq!(task.await.unwrap().revision(), 1);
    assert!(r.closed.lock().unwrap().contains(&r.sub));
  })
  .await
}

#[tokio::test(flavor = "current_thread")]
async fn driver_returns_control_during_a_verified_burst() {
  use std::future::{Future, poll_fn};
  use std::sync::atomic::AtomicUsize;

  bounded_trace(async {
    let (pool, mut remote, _driver) = buffered_relays(&[R1], PoolConfig::default(), 512);
    let r = &mut remote[0];
    let applies = Arc::new(AtomicUsize::new(0));
    let clock_calls = applies.clone();
    let size = Capacity::new(1).unwrap();
    let (client, driver) = Client::open(EventStore::new(), size, move || {
      clock_calls.fetch_add(1, Ordering::SeqCst);
      NOW
    });
    let mut driver = Box::pin(driver);
    let task = tokio::spawn(poll_fn(move |cx| {
      let before = applies.load(Ordering::SeqCst);
      let result = driver.as_mut().poll(cx);
      let processed = applies.load(Ordering::SeqCst) - before;
      // Leave sibling monitors frequent opportunities to poll during verified
      // ingestion. Eight permits small batches without prescribing a yield
      // algorithm or making a wall-clock promise on a particular host.
      assert!(
        processed <= 8,
        "driver applied {processed} events in one poll"
      );
      result
    }));
    let mut live = client.follow(&pool[0], alice_profiles()).await.unwrap();
    r.accept().await;
    for _ in 0..256 {
      r.send(event(OLD_41));
    }
    r.eose();
    while !live.report().is_complete() {
      live.changed().await.unwrap();
      let report = live.report();
      if report.accepted > 0 {
        // Reading a report never exposes a partially applied event.
        let page = client.timeline(&alice_profiles(), size).await.unwrap();
        assert_eq!(page.revision, 1);
        assert_eq!(page.events[0].as_event().id, id(OLD_41));
      }
    }
    let report = live.report();
    assert_eq!(
      (report.accepted, report.invalid, report.dropped),
      (256, 0, 0)
    );
    drop(live);
    client.shutdown();
    let store = task.await.unwrap();
    assert_eq!((store.len(), store.revision()), (1, 1));
    assert_eq!(seen_on(&store, OLD_41), [R1]);
    assert_eq!(
      r.closed.lock().unwrap().as_slice(),
      std::slice::from_ref(&r.sub)
    );
  })
  .await
}

#[path = "sdk/admission.rs"]
mod admission;
#[path = "sdk/history.rs"]
mod history;
#[path = "sdk/session.rs"]
mod session;

#[tokio::test]
#[ignore = "manual release measurement with APPLECIDER_NOTES signed fixture"]
async fn bench_live_timeline_with_profile_refresh() {
  tokio::time::timeout(Duration::from_secs(180), measure_live_timeline())
    .await
    .expect("manual timeline replay stalled");
}

async fn measure_live_timeline() {
  use std::time::Instant;

  let input = std::fs::read(std::env::var_os("APPLECIDER_NOTES").unwrap()).unwrap();
  let mut rows: Vec<Event> = serde_json::from_slice(&input).unwrap();
  assert!((512..=65_536).contains(&rows.len()));
  assert!(rows.iter().all(|row| row.kind == 1));
  rows.sort_by(applecider::compare_events_newest_first);
  let (newest, cached) = rows.split_at(256);
  let mut store = EventStore::new();
  for row in cached {
    let verified = applecider::VerifiedEvent::try_from(row.clone()).unwrap();
    assert!(store.insert(verified, None, NOW).stored);
  }

  let (pool, mut remotes, _driver) = relays(&[R1, R2]);
  let [notes, profiles] = &mut remotes[..] else {
    unreachable!()
  };
  let (client, driver) = Client::open(store, Capacity::new(2).unwrap(), || NOW);
  let task = tokio::spawn(driver);
  let size = Capacity::new(50).unwrap();
  let wire = Filter {
    kinds: Some(vec![1]),
    ..Filter::default()
  };
  let mut filter = wire.clone();
  if let Some(count) = std::env::var_os("APPLECIDER_BENCH_AUTHORS") {
    let count: usize = count.to_str().unwrap().parse().unwrap();
    assert!((257..=rows.len()).contains(&count));
    // Keep all 256 incoming notes and sample the cached authors evenly.
    let sampled = count - newest.len();
    let authors: Vec<_> = newest
      .iter()
      .chain((0..sampled).map(|i| &cached[i * cached.len() / sampled]))
      .map(|row| row.pubkey.clone())
      .collect();
    assert_eq!(
      authors
        .iter()
        .collect::<std::collections::HashSet<_>>()
        .len(),
      count
    );
    filter.authors = Some(authors);
  }
  let author_count = filter.authors.as_ref().map_or(0, Vec::len);
  let cached_page: Vec<_> = cached
    .iter()
    .filter(|row| {
      filter
        .authors
        .as_ref()
        .is_none_or(|authors| authors.contains(&row.pubkey))
    })
    .take(size.get())
    .map(|row| &row.id)
    .collect();
  let mut feed = client.observe(filter.clone(), size);
  let mut slow = client.observe(filter, size);
  for view in [&mut feed, &mut slow] {
    let page = view.next().await.unwrap().unwrap();
    assert_eq!(page.revision, cached.len() as u64);
    assert!(
      page
        .events
        .iter()
        .map(|row| &row.as_event().id)
        .eq(cached_page.iter().copied())
    );
  }
  let mut alice = client.watch_profile(ALICE).await.unwrap();
  assert!(alice.next().await.unwrap().current.is_none());
  let mut live = client.follow(&pool[0], wire).await.unwrap();
  notes.accept().await;
  notes.eose();
  while !live.report().is_complete() {
    live.changed().await.unwrap();
  }
  let mut latency = Vec::new();
  let refresh = client.refresh(&pool[1], alice_profiles(), Duration::from_secs(30));
  let (report, ()) = tokio::join!(refresh, async {
    profiles.accept().await;
    let mut revision = cached.len() as u64;
    for (i, batch) in newest.as_chunks::<4>().0.iter().rev().enumerate() {
      if i == 0 || i == 32 {
        let profile = if i == 0 { OLD_41 } else { LOW_42 };
        profiles.send(event(profile));
        assert_eq!(current_id(&alice.next().await.unwrap()), id(profile));
        revision += 1;
      }
      let start = Instant::now();
      for row in batch {
        notes.send(row.clone());
      }
      notes.send(batch[0].clone());
      revision += 4;
      loop {
        let page = feed.next().await.unwrap().unwrap();
        if page.revision == revision {
          latency.push(start.elapsed().as_nanos());
          let offered = &newest[newest.len() - (i + 1) * 4..];
          let expected = offered
            .iter()
            .map(|row| &row.id)
            .chain(cached_page.iter().copied())
            .take(size.get());
          assert!(
            page
              .events
              .iter()
              .map(|row| &row.as_event().id)
              .eq(expected)
          );
          break;
        }
        assert!(page.revision < revision);
      }
      while live.report().accepted < (i + 1) * 5 {
        live.changed().await.unwrap();
      }
    }
    profiles.eose();
  });
  let report = report.unwrap();
  assert!(report.is_complete());
  assert_eq!(report.accepted, 2);
  assert_eq!(live.report().accepted, 320);
  let last = slow.next().await.unwrap().unwrap();
  assert!(
    last
      .events
      .iter()
      .map(|e| &e.as_event().id)
      .eq(newest[..50].iter().map(|e| &e.id))
  );
  client.shutdown();
  assert_eq!(task.await.unwrap().revision(), last.revision);
  latency.sort_unstable();
  println!(
    "rows={} authors={author_count} bursts={} p50_ns={} p95_ns={} max_ns={}",
    rows.len(),
    latency.len(),
    latency[31],
    latency[60],
    latency[63]
  );
}

#[tokio::test(start_paused = true)]
async fn slow_insert_reader_recovers_current_rows_but_cannot_reconstruct_evicted_history() {
  bounded_trace(async {
    let (pool, mut remotes, _driver) = relays(&[R1]);
    let mut store = EventStore::new().with_event_capacity(Capacity::new(2).unwrap());
    store.set_change_capacity(1).unwrap();
    let (client, driver) = Client::open(store, Capacity::new(4).unwrap(), || NOW);
    let owner = tokio::spawn(driver);
    let size = Capacity::new(2).unwrap();
    let mut slow = client.watch_inserts().await.unwrap();
    let mut latest = client.observe(Filter::default(), size);
    let start = latest.next().await.unwrap().unwrap().revision;
    assert_eq!(start, 0);
    let mut fast = client.watch_inserts().await.unwrap();
    let live = client.follow(&pool[0], Filter::default()).await.unwrap();
    let peer = &mut remotes[0];
    peer.accept().await;
    for row in [OLD_41, BOB_50, fixtures::NOTE_60] {
      peer.send(event(row));
      assert_eq!(fast.next().await.unwrap().unwrap().id, id(row));
    }
    let Some(Err(StreamError::Lagged { missed })) = slow.next().await else {
      panic!("expected explicit insert lag");
    };
    assert_eq!(missed, 2);
    // This trace starts before any changes and has no sighting-only commits.
    // Record missing revisions independently of the view's recovery watermark.
    let mut audit = vec![Err(start + 1..=start + missed)];
    let current = latest.next().await.unwrap().unwrap();
    assert_eq!(current.revision, 3);
    let ids = |page: &applecider::store::Timeline| {
      page
        .events
        .iter()
        .map(|v| v.as_event().id.clone())
        .collect::<Vec<_>>()
    };
    assert_eq!(ids(&current), [id(fixtures::NOTE_60), id(BOB_50)]);
    let recovery = client.timeline(&Filter::default(), size).await.unwrap();
    assert_eq!(ids(&recovery), ids(&current));
    let tail = slow.next().await.unwrap().unwrap();
    assert_eq!(tail.revision, recovery.revision);
    audit.push(Ok((tail.revision, tail.id)));
    assert!(!ids(&recovery).contains(&id(OLD_41)));
    peer.send(event(LOW_42));
    let resumed = slow.next().await.unwrap().unwrap();
    assert_eq!(resumed.revision, recovery.revision + 1);
    audit.push(Ok((resumed.revision, resumed.id)));
    let next = latest.next().await.unwrap().unwrap();
    assert_eq!(next.revision, 4);
    assert_eq!(ids(&next), [id(fixtures::NOTE_60), id(LOW_42)]);
    assert_eq!(
      audit,
      [
        Err(1..=2),
        Ok((3, id(fixtures::NOTE_60))),
        Ok((4, id(LOW_42)))
      ]
    );
    assert!(peer.reqs.try_recv().is_err());
    drop(live);
    client.shutdown();
    assert_eq!(owner.await.unwrap().revision(), resumed.revision);
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn insert_lag_counts_changes_while_recovery_keeps_ordered_evidence() {
  use fixtures::{CAROL_50, CAROL_NOTE_2100, NOTE_60, STRAY_D_44};

  bounded_trace(async {
    let (pool, mut peers, _driver) = relays(&[R1, R2]);
    let size = Capacity::new(2).unwrap();
    let mut store = EventStore::new().with_event_capacity(size);
    store.set_change_capacity(2).unwrap();
    let (start, mut changes) = store.changes();
    assert_eq!(start, 0);
    let (client, driver) = Client::open(store, size, || NOW);
    let owner = tokio::spawn(driver);
    let mut slow = client.watch_inserts().await.unwrap();
    let mut fast = client.watch_inserts().await.unwrap();
    let mut view = client.watch_inserts().await.unwrap();
    let mut latest = client.observe(Filter::default(), size);
    assert_eq!(latest.next().await.unwrap().unwrap().revision, start);
    let mut live = Vec::new();
    for (relay, peer) in pool.iter().zip(&mut peers) {
      live.push(client.follow(relay, Filter::default()).await.unwrap());
      peer.accept().await;
    }

    // Each entry names one commit, including sightings filtered by watch_inserts.
    let ledger = [
      (0, OLD_41, true),
      (1, OLD_41, false),
      (0, BOB_50, true),
      (1, BOB_50, false),
      (0, NOTE_60, true),
      (0, LOW_42, true),
      (0, BROKEN_43, true),
      (0, STRAY_D_44, true),
      (0, CAROL_50, true),
      (0, CAROL_NOTE_2100, true),
      (1, NOTE_60, true),
      (0, BOB_50, true),
    ];
    let mut history = Vec::new();
    let mut watermark = start;
    let mut applied = Vec::new();
    for (index, (source, row, stored)) in ledger.into_iter().enumerate() {
      let revision = index as u64 + 1;
      peers[source].send(event(row));
      let commit = changes.next().await.unwrap().unwrap();
      assert_eq!((commit.revision, &commit.id), (revision, &id(row)));
      assert_eq!(commit.relay.as_ref().unwrap().as_str(), [R1, R2][source]);
      assert_eq!(commit.outcome.stored, stored);
      if stored {
        assert_eq!(fast.next().await.unwrap().unwrap(), commit);
      } else {
        assert!(fast.next().now_or_never().is_none());
      }
      match revision {
        1 => {
          assert_eq!(view.next().await.unwrap().unwrap(), commit);
          history.push(slow.next().await.unwrap());
          // A duplicate frame from the same relay produces no commit.
          peers[0].send(event(row));
          while live[0].report().accepted < 2 {
            live[0].changed().await.unwrap();
          }
          assert!(changes.next().now_or_never().is_none());
        }
        2 => {
          // Both readers consumed the sighting without yielding an insert.
          for reader in [&mut slow, &mut view] {
            assert!(reader.next().now_or_never().is_none());
          }
        }
        6 | 10 => {
          // At 6 the overwritten changes are 3 and 4, including a sighting.
          // Last delivered insert + missed would incorrectly suggest 2 and 3.
          let missed = if revision == 6 { 2 } else { 1 };
          let lag = Err(StreamError::Lagged { missed });
          assert_eq!(view.next().await.unwrap(), lag);
          let gap = slow.next().await.unwrap();
          assert_eq!(gap, lag);
          history.push(gap);
          history.push(slow.next().await.unwrap());
          view = client.watch_inserts().await.unwrap();
          if revision == 10 {
            drop(live.remove(0));
            while !peers[0].closed.lock().unwrap().contains(&peers[0].sub) {
              tokio::time::sleep(Duration::from_millis(1)).await;
            }
          }
        }
        7 | 11 => {
          // A commit landed after re-registration and before this snapshot.
          let page = client.timeline(&Filter::default(), size).await.unwrap();
          let observed = latest.next().await.unwrap().unwrap();
          let ids = |t: &applecider::store::Timeline| {
            t.events
              .iter()
              .map(|v| v.as_event().id.clone())
              .collect::<Vec<_>>()
          };
          let expected = if revision == 7 {
            [BROKEN_43, LOW_42]
          } else {
            [CAROL_NOTE_2100, NOTE_60]
          };
          assert_eq!(ids(&page), expected.map(id));
          assert_eq!(ids(&observed), ids(&page));
          assert_eq!((page.revision, observed.revision), (revision, revision));
          watermark = page.revision;
          // The continuing reader still owes both records, even when the
          // snapshot supersedes them for display.
          history.push(slow.next().await.unwrap());
          history.push(slow.next().await.unwrap());
          if revision == 11 {
            assert!(peers.iter_mut().all(|p| p.reqs.try_recv().is_err()));
            let old = peers[0].sub.clone();
            live.push(client.follow(&pool[0], Filter::default()).await.unwrap());
            peers[0].accept().await;
            assert_ne!(peers[0].sub, old);
          }
        }
        12 => history.push(slow.next().await.unwrap()),
        _ => {}
      }
      if matches!(revision, 7 | 11 | 12) {
        let record = view.next().await.unwrap().unwrap();
        assert_eq!(record, commit);
        if record.revision > watermark {
          applied.push(record.revision);
        }
      }
    }
    assert_eq!(applied, [12]);
    let audit: Vec<_> = history
      .into_iter()
      .map(|entry| {
        entry
          .map(|c| (c.revision, c.id))
          .map_err(|StreamError::Lagged { missed }| missed)
      })
      .collect();
    assert_eq!(
      audit,
      [
        Ok((1, id(OLD_41))),
        Err(2),
        Ok((5, id(NOTE_60))),
        Ok((6, id(LOW_42))),
        Ok((7, id(BROKEN_43))),
        Err(1),
        Ok((9, id(CAROL_50))),
        Ok((10, id(CAROL_NOTE_2100))),
        Ok((11, id(NOTE_60))),
        Ok((12, id(BOB_50))),
      ]
    );
    assert!(peers.iter_mut().all(|p| p.reqs.try_recv().is_err()));
    drop(live);
    client.shutdown();
    let store = owner.await.unwrap();
    assert_eq!((store.revision(), store.len()), (12, 2));
    drop(store);
    for reader in [&mut fast, &mut slow, &mut view, &mut changes] {
      assert!(reader.next().await.is_none());
    }
  })
  .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_after_lease_check_commits_only_the_admitted_event() {
  bounded_trace(async {
    for refresh in [false, true] {
      let (pool, mut peers, _driver) = relays(&[R1]);
      let (entered, admitted) = oneshot::channel();
      let entered = Mutex::new(Some(entered));
      let (resume, gate) = std::sync::mpsc::channel();
      let gate = Mutex::new(gate);
      let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
      let clock_calls = calls.clone();
      let size = Capacity::new(2).unwrap();
      let (client, driver) = Client::open(EventStore::new(), size, move || {
        if clock_calls.fetch_add(1, Ordering::SeqCst) == 0 {
          let _ = entered.lock().unwrap().take().unwrap().send(());
          // Bound synchronous waiting too. Dropping the test's sender on
          // failure disconnects this gate, so runtime shutdown cannot hang.
          gate
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .expect("test did not release admitted event");
        }
        NOW
      });
      // JoinSet aborts owned tasks if any assertion or outer timeout fails.
      let mut owners = tokio::task::JoinSet::new();
      owners.spawn(driver);
      let mut inserts = client.watch_inserts().await.unwrap();
      let mut pending =
        Box::pin(client.refresh(&pool[0], alice_profiles(), Duration::from_secs(20)));
      let live = if refresh {
        assert!(pending.as_mut().now_or_never().is_none());
        None
      } else {
        Some(client.follow(&pool[0], alice_profiles()).await.unwrap())
      };
      let peer = &mut peers[0];
      peer.accept().await;
      peer.send(event(OLD_41));
      admitted.await.unwrap();
      assert!(inserts.next().now_or_never().is_none());
      // Queue another frame while synchronous admission is paused.
      peer.send(event(HIGH_42));
      drop(pending);
      drop(live);
      resume.send(()).unwrap();
      // FIFO local command observes the completed synchronous admission.
      assert_eq!(
        client
          .timeline(&Filter::default(), size)
          .await
          .unwrap()
          .revision,
        1
      );
      let commit = inserts.next().await.unwrap().unwrap();
      assert_eq!((commit.revision, commit.id), (1, id(OLD_41)));
      while !peer.closed.lock().unwrap().contains(&peer.sub) {
        tokio::task::yield_now().await;
      }
      assert_eq!(peer.closed.lock().unwrap().len(), 1);
      let retired = peer.sub.clone();
      let mut next = client.follow(&pool[0], alice_profiles()).await.unwrap();
      peer.accept().await;
      let active = peer.sub.clone();
      assert_ne!(active, retired);
      peer.sub = retired;
      peer.send(event(LOW_42));
      peer.sub = active;
      peer.eose();
      while !next.report().is_complete() {
        next.changed().await.unwrap();
      }
      assert_eq!(next.report().accepted, 0);
      let page = client.timeline(&Filter::default(), size).await.unwrap();
      assert_eq!(page.revision, 1);
      assert_eq!(page.events.len(), 1);
      assert_eq!(page.events[0].as_event().id, id(OLD_41));
      assert_eq!(calls.load(Ordering::SeqCst), 1);
      assert!(inserts.next().now_or_never().is_none());
      assert!(peer.reqs.try_recv().is_err());
      drop(next);
      client.shutdown();
      assert_eq!(owners.join_next().await.unwrap().unwrap().revision(), 1);
    }
  })
  .await
}
