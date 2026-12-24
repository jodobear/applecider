use super::*;
use applecider::sdk::PageProgress;
use serde_json::json;

const TIMEOUT: Duration = Duration::from_secs(3);

// Seven notes signed with published test key 1. Three compete at second 100.
fn notes() -> Vec<Event> {
  let mut events: Vec<Event> = serde_json::from_str(include_str!("history.json")).unwrap();
  events.sort_by(applecider::compare_events_newest_first);
  events
}

fn interval() -> Filter {
  Filter {
    since: Some(98),
    until: Some(105),
    kinds: Some(vec![1]),
    authors: Some(vec![notes()[0].pubkey.clone()]),
    ..Filter::default()
  }
}

#[tokio::test(start_paused = true)]
async fn reduced_cap_flags_a_gap_and_still_reaches_older_notes() {
  for first in [2, 5] {
    bounded_trace(async {
      let rows = notes();
      let (pool, mut remote, _driver) = relays(&[R1, R2]);
      let r = &mut remote[0];
      let size = Capacity::new(7).unwrap();
      let (client, driver) = Client::open(EventStore::new(), size, || NOW);
      let task = tokio::spawn(driver);
      let mut pages = client.history(&pool[0], interval(), size);
      let mut gaps = Vec::new();
      for i in 0..10 {
        let Some(next) = pages.pending().cloned() else {
          break;
        };
        let (result, ()) = tokio::join!(pages.next_page(TIMEOUT), async {
          let filters = r.accept().await;
          assert_eq!(json!(filters), json!([next]));
          let expected = Filter {
            until: next.until,
            limit: Some(7),
            ..interval()
          };
          assert_eq!(json!(next), json!(expected));
          for row in
            rows
              .iter()
              .filter(|row| next.matches(row))
              .take(if i == 0 { first } else { 2 })
          {
            r.send(row.clone());
          }
          r.eose();
        });
        let page = result.unwrap().unwrap();
        assert!(page.report.is_complete());
        if let PageProgress::Gap(second) = page.progress {
          gaps.push(second);
        }
      }
      assert!(pages.next_page(TIMEOUT).await.unwrap().is_none());
      assert!(gaps.contains(&100));
      let feed = client.timeline(&interval(), size).await.unwrap();
      assert_eq!(feed.events.len(), 6);
      assert_eq!(feed.events.last().unwrap().as_event().created_at, 99);

      // Try only the unresolved second on a different source. A sighting
      // from R2 must not credit R1 for the missing note.
      let second = Filter {
        since: Some(100),
        until: Some(100),
        limit: Some(3),
        ..interval()
      };
      let mut repair = client.history(&pool[1], second.clone(), size);
      let other = &mut remote[1];
      let (result, ()) = tokio::join!(repair.next_page(TIMEOUT), async {
        assert_eq!(json!(other.accept().await), json!([second]));
        for row in rows.iter().filter(|r| r.created_at == 100) {
          other.send(row.clone());
        }
        other.eose();
      });
      assert_eq!(
        result.unwrap().unwrap().progress,
        PageProgress::Overlap(100)
      );
      let repaired = client.timeline(&interval(), size).await.unwrap();
      assert_eq!(repaired.events.len(), 7);
      client.shutdown();
      let store = task.await.unwrap();
      for (i, row) in rows.iter().enumerate() {
        let sources: Vec<_> = store
          .seen_on(&row.id)
          .unwrap()
          .iter()
          .map(|r| r.as_str())
          .collect();
        let expected: &[_] = match i {
          3 | 4 => &[R1, R2],
          5 => &[R2],
          _ => &[R1],
        };
        assert_eq!(sources, expected);
      }
    })
    .await;
  }
}

#[tokio::test(start_paused = true)]
async fn timeout_forgery_and_cancellation_preserve_the_request() {
  bounded_trace(async {
    let (pool, mut remote, _driver) = relays(&[R1]);
    let r = &mut remote[0];
    let size = Capacity::new(2).unwrap();
    let (client, driver) = Client::open(EventStore::new(), size, || NOW);
    let task = tokio::spawn(driver);
    let mut pages = client.history(&pool[0], interval(), size);
    let original = pages.pending().unwrap().clone();
    tokio::select! {
      _ = pages.next_page(TIMEOUT) => panic!("premature reply"),
      _ = r.accept() => {}
    }
    assert!(matches!(
      pages.next_page(Duration::ZERO).await,
      Err(ReadError::ZeroTimeout)
    ));
    assert!(r.reqs.try_recv().is_err());
    for timeout in [true, false] {
      let (result, ()) = tokio::join!(pages.next_page(TIMEOUT), async {
        assert_eq!(json!(r.accept().await), json!([original]));
        let mut note = notes()[0].clone();
        r.send(note.clone());
        if !timeout {
          note.content.clear();
          r.send(note);
          r.eose();
        }
      });
      let page = result.unwrap().unwrap();
      assert_eq!(page.progress, PageProgress::Interrupted);
      assert_eq!(page.report.accepted, 1);
      assert_eq!(page.report.is_timeout(), timeout);
      assert_eq!(page.report.invalid, usize::from(!timeout));
      assert!(r.reqs.try_recv().is_err());
      assert_eq!(json!(pages.pending()), json!(original));
    }
    client.shutdown();
    assert_eq!(task.await.unwrap().len(), 1);
  })
  .await
}

#[tokio::test(start_paused = true)]
async fn zero_limit_skips_contact_and_full_store_blocks_progress() {
  bounded_trace(async {
    let (pool, mut remote, _driver) = relays(&[R1]);
    let size = Capacity::new(1).unwrap();
    let mut store = EventStore::new().with_event_capacity(size);
    store.insert(verified(OLD_41), None, NOW);
    let (client, driver) = Client::open(store, size, || NOW);
    let task = tokio::spawn(driver);
    let _pin = client.watch_profile(ALICE).await.unwrap();
    let zero = Filter {
      limit: Some(0),
      ..interval()
    };
    assert!(
      client
        .history(&pool[0], zero, size)
        .next_page(TIMEOUT)
        .await
        .unwrap()
        .is_none()
    );
    let mut cursor = client.history(&pool[0], interval(), size);
    let original = cursor.pending().cloned().unwrap();
    let (response, ()) = tokio::join!(cursor.next_page(TIMEOUT), async {
      assert_eq!(json!(remote[0].accept().await), json!([original]));
      remote[0].send(notes()[0].clone());
      remote[0].eose();
    });
    let page = response.unwrap().unwrap();
    assert_eq!(page.report.dropped, 1);
    assert_eq!(page.progress, PageProgress::Interrupted);
    assert_eq!(json!(cursor.pending()), json!(original));
    client.shutdown();
    assert_eq!(task.await.unwrap().revision(), 1);
  })
  .await
}

#[cfg(unix)]
#[path = "../../support/checkpoint.rs"]
mod checkpoint;

#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn restart_preserves_the_missing_second_and_requires_a_new_source_choice() {
  use applecider::sdk::HistoryGap;
  const BUDGET: usize = 64 * 1024;
  bounded_trace(async {
    let dir = checkpoint::Scratch::new();
    let path = dir.0.join("gap");
    let rows: Vec<_> = notes()
      .into_iter()
      .filter(|e| e.created_at == 100)
      .collect();
    assert_eq!(rows.len(), 3);
    let scope = Filter {
      since: Some(100),
      until: Some(100),
      ..interval()
    };
    let primary = RelayIdentity::try_new(R1).unwrap();
    let size = Capacity::new(3).unwrap();
    {
      let (pool, mut peers, _driver) = relays(&[R1]);
      let (client, driver) = Client::open(EventStore::new(), size, || NOW);
      let task = tokio::spawn(driver);
      let mut pages = client.history(&pool[0], scope.clone(), Capacity::new(1).unwrap());
      let peer = &mut peers[0];
      for progress in [PageProgress::Overlap(100), PageProgress::Gap(100)] {
        let (page, ()) = tokio::join!(pages.next_page(TIMEOUT), async {
          assert_eq!(
            peer.accept().await,
            [Filter {
              limit: Some(1),
              ..scope.clone()
            }]
          );
          peer.send(rows[0].clone());
          peer.eose();
        });
        let page = page.unwrap().unwrap();
        assert_eq!(page.progress, progress);
        if let PageProgress::Gap(second) = page.progress {
          HistoryGap::new(primary.clone(), scope.clone(), second)
            .unwrap()
            .save(&path, BUDGET)
            .unwrap();
        }
      }
      assert!(pages.pending().is_none());
      assert_eq!(peer.closed.lock().unwrap().len(), 2);
      client.shutdown();
      task
        .await
        .unwrap()
        .save_checkpoint(&dir.path(), BUDGET)
        .unwrap();
    }
    let before = std::fs::read(&path).unwrap();
    let (pool, mut peers, _driver) = relays(&[R1, R2]);
    let gap = HistoryGap::load(&path, BUDGET, &primary, &scope).unwrap();
    let store = EventStore::load_checkpoint(&dir.path(), BUDGET).unwrap();
    let (client, driver) = Client::open(store, size, || NOW);
    let task = tokio::spawn(driver);
    assert_eq!(client.timeline(&scope, size).await.unwrap().events.len(), 1);
    assert!(peers.iter_mut().all(|p| p.reqs.try_recv().is_err()));
    let (empty, ()) = tokio::join!(client.refresh(&pool[1], gap.filter(size), TIMEOUT), async {
      let peer = &mut peers[1];
      assert_eq!(
        peer.accept().await,
        [Filter {
          limit: Some(3),
          ..scope.clone()
        }]
      );
      peer.eose();
    });
    let empty = empty.unwrap();
    assert!(empty.is_complete());
    assert_eq!(empty.accepted, 0);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(peers[1].closed.lock().unwrap().len(), 1);
    assert!(peers.iter_mut().all(|p| p.reqs.try_recv().is_err()));
    // Only a separate host decision starts the next repair attempt.
    let gap = HistoryGap::load(&path, BUDGET, &primary, &scope).unwrap();
    assert_eq!(gap.second(), 100);
    let (report, ()) = tokio::join!(client.refresh(&pool[1], gap.filter(size), TIMEOUT), async {
      let peer = &mut peers[1];
      assert_eq!(
        peer.accept().await,
        [Filter {
          limit: Some(3),
          ..scope
        }]
      );
      for row in &rows {
        peer.send(row.clone());
      }
      peer.eose();
    });
    assert!(report.unwrap().is_complete());
    client.shutdown();
    let store = task.await.unwrap();
    assert_eq!(store.len(), 3);
    for (index, row) in rows.iter().enumerate() {
      let sources: Vec<_> = store
        .seen_on(&row.id)
        .unwrap()
        .iter()
        .map(RelayIdentity::as_str)
        .collect();
      let expected: &[_] = if index == 0 { &[R1, R2] } else { &[R2] };
      assert_eq!(sources, expected);
    }
    assert!(peers[0].closed.lock().unwrap().is_empty());
    assert_eq!(peers[1].closed.lock().unwrap().len(), 2);
    assert!(peers.iter_mut().all(|p| p.reqs.try_recv().is_err()));
    assert_eq!(std::fs::read(&path).unwrap(), before);
  })
  .await;
}

#[tokio::test(start_paused = true)]
async fn bounded_page_cancellation_and_missing_size_leave_live_sibling_open() {
  use applecider::client::{FetchLimits, FetchStop};
  bounded_trace(async {
    let (pool, mut peers, _driver) =
      relays_with(&[R1], PoolConfig::default().with_retry_attempts(2));
    let peer = &mut peers[0];
    let size = Capacity::new(2).unwrap();
    let (client, driver) = Client::open(EventStore::new(), size, || NOW);
    let task = tokio::spawn(driver);
    let mut live = client.follow(&pool[0], interval()).await.unwrap();
    peer.accept().await;
    let sibling = peer.sub.clone();
    let mut pages = client.history(&pool[0], interval(), size);
    let original = pages.pending().unwrap().clone();
    let limits = FetchLimits {
      candidates_per_relay: 2,
      total_candidates: 2,
      total_event_bytes: 1000,
    };
    assert!(matches!(
      pages.next_page_bounded(Duration::ZERO, limits).await,
      Err(ReadError::ZeroTimeout)
    ));
    let mut request = Box::pin(pages.next_page_bounded(TIMEOUT, limits));
    tokio::select! {
      _ = &mut request => panic!("premature reply"),
      filter = peer.accept() => assert_eq!(filter.as_slice(), std::slice::from_ref(&original)),
    }
    assert!(matches!(
      client.refresh(&pool[0], interval(), TIMEOUT).await,
      Err(ReadError::Busy)
    ));
    // Neither slot is available. Zero limits must finish without admission.
    let mut other = client.history(&pool[0], interval(), size);
    for (zero, stop) in [
      (
        FetchLimits {
          candidates_per_relay: 0,
          ..limits
        },
        FetchStop::RelayCandidates,
      ),
      (
        FetchLimits {
          total_candidates: 0,
          ..limits
        },
        FetchStop::TotalCandidates,
      ),
      (
        FetchLimits {
          total_event_bytes: 0,
          ..limits
        },
        FetchStop::TotalEventBytes,
      ),
    ] {
      let Some(Ok(Some(page))) = other.next_page_bounded(TIMEOUT, zero).now_or_never() else {
        panic!("zero budget should return the interruption on first poll");
      };
      assert_eq!(page.progress, PageProgress::Interrupted);
      assert_eq!(page.fetch.stop, Some(stop));
      assert!(page.fetch.report.end.is_none());
      assert_eq!(other.pending(), Some(&original));
    }
    drop(request);
    let cancelled = peer.sub.clone();
    assert_eq!(pages.pending(), Some(&original));
    let start = tokio::time::Instant::now();
    let (page, ()) = tokio::join!(pages.next_page_bounded(TIMEOUT, limits), async {
      assert_eq!(
        peer.accept().await.as_slice(),
        std::slice::from_ref(&original)
      );
      // ManualSocket supplies no wire lengths. Leave the request silent after EVENT.
      peer.send(notes()[0].clone());
    });
    let page = page.unwrap().unwrap();
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(page.progress, PageProgress::Interrupted);
    assert_eq!(page.fetch.stop, Some(FetchStop::MissingEventBytes));
    assert_eq!((page.fetch.candidates, page.fetch.event_bytes), (0, 0));
    assert!(page.fetch.report.end.is_none());
    assert_eq!(pages.pending(), Some(&original));
    assert_eq!(
      client.timeline(&interval(), size).await.unwrap().revision,
      0
    );
    assert_eq!(*peer.closed.lock().unwrap(), [cancelled, peer.sub.clone()]);
    peer.sub = sibling;
    peer.send(notes()[1].clone());
    peer.eose();
    assert_eq!(live.initial().await.unwrap().accepted, 1);
    assert!(peer.reqs.try_recv().is_err());
    drop(live);
    client.shutdown();
    assert_eq!(task.await.unwrap().len(), 1);
  })
  .await
}
