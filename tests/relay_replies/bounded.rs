//! Verify budgets and CLOSE through the managed socket and pool.
use super::*;
use applecider::{
  client::{BoundedFetch, FetchError, FetchLimits, FetchStop, fetch_bounded_into},
  sdk::{PageProgress, ReadSession},
  store::EventStore,
  streams::Capacity,
};
use fixtures::{ALICE, BOB_50, HIGH_42, NOTE_60, NOW, OLD_41, id, verified};
use std::future::pending;

const LIMITS: FetchLimits = FetchLimits {
  candidates_per_relay: 10,
  total_candidates: 20,
  total_event_bytes: 10_000,
};

fn page(objects: fn() -> Vec<String>) -> Reply {
  Reply::Candidates {
    objects,
    eose: true,
  }
}

async fn fetch(
  store: &mut EventStore,
  scripts: &[Reply],
  limits: FetchLimits,
  stop: impl Future<Output = ()>,
) -> BoundedFetch<FetchError<Nip01Codec<ManagedSocket>>> {
  let logs: Vec<_> = scripts.iter().map(|_| CommandLog::default()).collect();
  fetch_logged(store, scripts, &logs, limits, stop).await
}

type CommandLog = Arc<Mutex<Vec<Value>>>;

async fn fetch_logged(
  store: &mut EventStore,
  scripts: &[Reply],
  logs: &[CommandLog],
  limits: FetchLimits,
  stop: impl Future<Output = ()>,
) -> BoundedFetch<FetchError<Nip01Codec<ManagedSocket>>> {
  let mut pools = Vec::new();
  let mut relays = Vec::new();
  for (index, &reply) in scripts.iter().enumerate() {
    let commands = &logs[index];
    let (pool, driver) = RelayPool::new(
      CountingFactory {
        reply,
        commands: commands.clone(),
      },
      PoolConfig::default().with_retry_attempts(2),
    )
    .unwrap();
    relays.push(pool.relay(format!("wss://r{index}.test/")).unwrap());
    pools.push((pool, tokio::spawn(driver), commands));
  }
  let filter = Filter {
    kinds: Some(vec![0]),
    limit: Some(1),
    ..Filter::default()
  };
  let result = fetch_bounded_into(store, &relays, &[filter], limits, LIMIT, NOW, stop).await;
  for (pool, driver, commands) in pools {
    pool.shutdown();
    driver.await.unwrap().unwrap();
    let sent = commands.lock().unwrap();
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(sent[0][0], "REQ");
    assert_eq!(sent[1], json!(["CLOSE", sent[0][1]]));
  }
  result
}

fn pretty() -> Vec<String> {
  let value: Value = serde_json::from_str(OLD_41).unwrap();
  vec![serde_json::to_string_pretty(&value).unwrap()]
}

#[tokio::test(start_paused = true)]
async fn counts_original_object_bytes_at_boundary_and_refuses_one_over() {
  for (script, bytes) in [(page(pretty), 387), (page(|| vec![OLD_41.into()]), 358)] {
    for fits in [false, true] {
      let mut store = EventStore::new();
      let limits = FetchLimits {
        total_event_bytes: bytes - usize::from(!fits),
        ..LIMITS
      };
      let result = fetch(&mut store, &[script], limits, pending()).await;
      let source = &result.reports[0];
      let used = if fits { (1, bytes) } else { (0, 0) };
      assert_eq!((result.candidates, result.event_bytes), used);
      assert_eq!((source.candidates, source.event_bytes), used);
      assert_eq!(source.stop, (!fits).then_some(FetchStop::TotalEventBytes));
      assert_eq!(source.report.is_complete(), fits);
      assert_eq!(store.len(), usize::from(fits));
      assert_eq!(store.seen_on(&id(OLD_41)).is_some(), fits);
    }
  }
}

fn noisy() -> Vec<String> {
  let forged = HIGH_42.replace(r#""sig":"ba"#, r#""sig":"fa"#);
  assert_ne!(forged, HIGH_42);
  vec![
    forged,
    NOTE_60.into(),
    r#"{"content":"\ud800","extra":"é"}"#.into(),
    OLD_41.into(),
    OLD_41.into(),
    HIGH_42.into(),
  ]
}

#[tokio::test(start_paused = true)]
async fn charge_before_filter_and_verification_without_losing_sibling_sightings() {
  let scripts = [page(noisy), page(|| vec![HIGH_42.into(), OLD_41.into()])];
  for (per_relay, total, stop) in [
    (5, 20, Some(FetchStop::RelayCandidates)),
    (10, 9, Some(FetchStop::TotalCandidates)),
    (6, 12, None),
  ] {
    let limits = FetchLimits {
      candidates_per_relay: per_relay,
      total_candidates: total,
      ..LIMITS
    };
    let mut store = EventStore::new();
    let result = fetch(&mut store, &scripts, limits, pending()).await;
    let [first, sibling] = result.reports.as_slice() else {
      panic!()
    };
    assert_eq!(first.stop, stop);
    let n = if stop.is_some() { 5 } else { 6 };
    let bytes: usize = noisy().iter().take(n).map(String::len).sum();
    assert_eq!((first.candidates, first.event_bytes), (n, bytes));
    let r = &first.report;
    assert_eq!(r.relay.as_str(), "wss://r0.test/");
    assert_eq!(
      (r.invalid, r.id_mismatch, r.unmatched, r.undecodable),
      (1, 0, 1, 1)
    );
    assert_eq!(r.accepted, n - 3);
    assert_eq!(r.is_complete(), stop.is_none());
    assert_eq!(sibling.stop, None);
    assert!(sibling.report.is_complete());
    assert_eq!(sibling.report.relay.as_str(), "wss://r1.test/");
    assert_eq!(sibling.report.accepted, 2);
    assert_eq!(result.candidates, n + 2);
    assert_eq!(result.event_bytes, bytes + HIGH_42.len() + OLD_41.len());
    assert_eq!(store.len(), 2);
    let seen = store.seen_on(&id(HIGH_42)).unwrap();
    assert_eq!(seen.contains(&r.relay), stop.is_none());
    assert!(seen.contains(&sibling.report.relay));
    assert_eq!(store.seen_on(&id(OLD_41)).unwrap().len(), 2);
  }
}

#[tokio::test(start_paused = true)]
async fn byte_shares_protect_sibling_and_include_undecodable_objects() {
  let scripts = [
    page(|| vec!["{}".into(), OLD_41.into(), HIGH_42.into()]),
    page(|| vec![OLD_41.into()]),
  ];
  for (total, fits) in [(718, false), (719, true)] {
    let mut store = EventStore::new();
    let limits = FetchLimits {
      total_event_bytes: total,
      ..LIMITS
    };
    let result = fetch(&mut store, &scripts, limits, pending()).await;
    let first = &result.reports[0];
    assert_eq!(first.stop, Some(FetchStop::TotalEventBytes));
    assert_eq!(first.report.undecodable, 1);
    assert_eq!(first.report.accepted, usize::from(fits));
    assert_eq!(result.event_bytes, if fits { 718 } else { 360 });
    assert!(result.reports[1].report.is_complete());
    let seen = store.seen_on(&id(OLD_41)).unwrap();
    assert!(seen.contains(&result.reports[1].report.relay));
    assert_eq!(seen.contains(&first.report.relay), fits);
    assert!(store.get(&id(HIGH_42)).is_none());
  }
}

#[tokio::test(start_paused = true)]
async fn refusal_then_eose_leaves_revision_and_local_result_unchanged() {
  let one = Capacity::new(1).unwrap();
  let mut store = EventStore::new().with_event_capacity(one);
  let _watch = store.watch_profile(ALICE).unwrap();
  store.insert(verified(OLD_41), None, NOW);
  let revision = store.revision();
  let scripts = [page(|| vec![BOB_50.into()])];
  let result = fetch(&mut store, &scripts, LIMITS, pending()).await;
  assert_eq!(result.candidates, 1);
  let report = &result.reports[0].report;
  assert!(report.is_complete());
  assert_eq!((report.dropped, report.accepted), (1, 0));
  assert_eq!(store.revision(), revision);
  let filter = Filter {
    ids: Some(vec![id(BOB_50)]),
    ..Filter::default()
  };
  assert!(store.timeline(&filter, one).events.is_empty());
  assert!(store.seen_on(&id(BOB_50)).is_none());
}

#[tokio::test(start_paused = true)]
async fn deadline_and_stop_keep_prior_rows_without_retrying() {
  for cancel in [false, true] {
    let scripts = [Reply::Candidates {
      objects: || vec![OLD_41.into()],
      eose: false,
    }];
    let mut store = EventStore::new();
    let started = tokio::time::Instant::now();
    let stop = tokio::time::sleep(if cancel { LIMIT / 2 } else { LIMIT * 2 });
    let limits = FetchLimits {
      candidates_per_relay: 1,
      ..LIMITS
    };
    let result = fetch(&mut store, &scripts, limits, stop).await;
    assert_eq!(started.elapsed(), if cancel { LIMIT / 2 } else { LIMIT });
    let first = &result.reports[0];
    assert_eq!(first.stop, cancel.then_some(FetchStop::Cancelled));
    assert_eq!(first.report.is_timeout(), !cancel);
    assert_eq!(first.report.end.is_none(), cancel);
    assert_eq!(first.report.accepted, 1);
    assert!(
      store
        .seen_on(&id(OLD_41))
        .unwrap()
        .contains(&first.report.relay)
    );
  }
}

#[tokio::test(start_paused = true)]
async fn first_excess_closes_without_eose_or_waiting_for_timeout() {
  let mut store = EventStore::new();
  let scripts = [Reply::Candidates {
    objects: || vec![OLD_41.into(), HIGH_42.into(), BOB_50.into()],
    eose: false,
  }];
  let limits = FetchLimits {
    total_candidates: 1,
    ..LIMITS
  };
  let started = tokio::time::Instant::now();
  let result = fetch(&mut store, &scripts, limits, pending()).await;
  assert_eq!(started.elapsed(), Duration::ZERO);
  assert_eq!(result.reports[0].stop, Some(FetchStop::TotalCandidates));
  assert_eq!((result.candidates, result.event_bytes), (1, 358));
  assert_eq!(store.len(), 1);
  assert!(store.get(&id(OLD_41)).is_some());
}

#[tokio::test(start_paused = true)]
async fn exhaustion_closes_only_the_noisy_request_before_sibling_timeout() {
  let scripts = [noisy as fn() -> Vec<String>, Vec::new].map(|objects| Reply::Candidates {
    objects,
    eose: false,
  });
  let logs = [CommandLog::default(), CommandLog::default()];
  let limits = FetchLimits {
    candidates_per_relay: 1,
    ..LIMITS
  };
  let mut store = EventStore::new();
  let (result, ()) = tokio::join!(
    fetch_logged(&mut store, &scripts, &logs, limits, pending()),
    async {
      tokio::time::sleep(LIMIT / 2).await;
      let sent = logs[0].lock().unwrap();
      assert_eq!(sent.len(), 2);
      assert_eq!(sent[1], json!(["CLOSE", sent[0][1]]));
      assert_eq!(logs[1].lock().unwrap().len(), 1);
    }
  );
  assert_eq!(result.reports[0].stop, Some(FetchStop::RelayCandidates));
  assert!(result.reports[1].report.is_timeout());
}

#[tokio::test(start_paused = true)]
async fn empty_allowances_and_immediate_cancellation_never_send() {
  let commands = Arc::new(Mutex::new(Vec::new()));
  let (pool, driver) = RelayPool::new(
    CountingFactory {
      reply: Reply::Eose,
      commands: commands.clone(),
    },
    PoolConfig::default(),
  )
  .unwrap();
  let driver = tokio::spawn(driver);
  let relays = [pool.relay("wss://example.test/").unwrap()];
  let mut store = EventStore::new();
  for (limits, expected) in [
    (
      FetchLimits {
        candidates_per_relay: 0,
        ..LIMITS
      },
      FetchStop::RelayCandidates,
    ),
    (
      FetchLimits {
        total_candidates: 0,
        ..LIMITS
      },
      FetchStop::TotalCandidates,
    ),
    (
      FetchLimits {
        total_event_bytes: 0,
        ..LIMITS
      },
      FetchStop::TotalEventBytes,
    ),
    (LIMITS, FetchStop::Cancelled),
  ] {
    let result = fetch_bounded_into(
      &mut store,
      &relays,
      &[Filter::default()],
      limits,
      LIMIT,
      NOW,
      async {},
    )
    .await;
    assert_eq!(result.reports[0].stop, Some(expected));
    assert_eq!((result.candidates, result.event_bytes), (0, 0));
  }
  pool.shutdown();
  driver.await.unwrap().unwrap();
  assert!(commands.lock().unwrap().is_empty());
}

fn history_session(
  reply: Reply,
) -> (
  ReadSession<CountingFactory>,
  applecider::relay::PooledRelay<Nip01Codec<ManagedSocket>>,
  CommandLog,
) {
  let commands = CommandLog::default();
  let (session, relay) = ReadSession::open(
    CountingFactory {
      reply,
      commands: commands.clone(),
    },
    "wss://r0.test/",
    EventStore::new(),
    Capacity::new(1).unwrap(),
    || NOW,
  )
  .unwrap();
  (session, relay.with_retry_attempts(2), commands)
}

#[tokio::test(start_paused = true)]
async fn unreadable_event_key_keeps_history_pending_after_eose() {
  let (session, relay, commands) = history_session(page(|| vec![r#"{"\ud800":1}"#.into()]));
  let mut pages = session
    .client()
    .history(&relay, Filter::default(), Capacity::new(1).unwrap());
  let original = pages.pending().cloned();
  let page = pages
    .next_page_bounded(LIMIT, LIMITS)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(page.progress, PageProgress::Interrupted);
  assert_eq!(pages.pending(), original.as_ref());
  assert_eq!((page.fetch.candidates, page.fetch.event_bytes), (1, 12));
  assert_eq!(page.fetch.report.undecodable, 1);
  assert!(page.fetch.report.is_complete());
  assert!(!page.fetch.report.is_clean());
  let end = session.shutdown().await;
  end.shutdown.unwrap();
  assert_eq!(end.store.unwrap().revision(), 0);
  let sent = commands.lock().unwrap();
  assert_eq!(sent.len(), 2);
  assert_eq!(sent[1], json!(["CLOSE", sent[0][1]]));
}

#[tokio::test(start_paused = true)]
async fn protected_local_import_interrupts_history_even_after_eose() {
  let one = Capacity::new(1).unwrap();
  let (session, relay) = ReadSession::open(
    CountingFactory {
      reply: page(|| vec![BOB_50.into()]),
      commands: CommandLog::default(),
    },
    "wss://r0.test/",
    EventStore::new().with_event_capacity(one),
    one,
    || NOW,
  )
  .unwrap();
  let client = session.client();
  let _watch = client.watch_profile(ALICE).await.unwrap();
  assert!(client.import(verified(OLD_41)).await.unwrap().stored);
  let filter = Filter {
    ids: Some(vec![id(BOB_50)]),
    ..Filter::default()
  };
  let mut pages = client.history(&relay, filter.clone(), one);
  let pending = pages.pending().cloned();
  let page = pages
    .next_page_bounded(LIMIT, LIMITS)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(page.progress, PageProgress::Interrupted);
  assert_eq!(pages.pending(), pending.as_ref());
  assert_eq!(page.fetch.stop, None);
  assert_eq!(page.fetch.candidates, 1);
  assert!(page.fetch.report.is_complete());
  assert_eq!(page.fetch.report.dropped, 1);
  let snapshot = client.timeline_when_ready(&filter, one).await.unwrap();
  assert_eq!(snapshot.revision, 1);
  assert!(snapshot.events.is_empty());
  let end = session.shutdown().await;
  end.shutdown.unwrap();
  assert_eq!(end.store.unwrap().revision(), 1);
}

#[tokio::test(start_paused = true)]
async fn bounded_history_charges_before_verification_and_stops_before_excess() {
  for (candidates, stop) in [(5, Some(FetchStop::TotalCandidates)), (6, None)] {
    let (session, relay, commands) = history_session(Reply::Candidates {
      objects: noisy,
      eose: stop.is_none(),
    });
    let filter = Filter {
      kinds: Some(vec![0]),
      ..Filter::default()
    };
    let mut pages = session
      .client()
      .history(&relay, filter, Capacity::new(1).unwrap());
    let original = pages.pending().cloned();
    let limits = FetchLimits {
      total_candidates: candidates,
      ..LIMITS
    };
    let started = tokio::time::Instant::now();
    let page = pages
      .next_page_bounded(LIMIT, limits)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(page.progress, PageProgress::Interrupted);
    assert_eq!(pages.pending(), original.as_ref());
    let fetch = page.fetch;
    assert_eq!(fetch.stop, stop);
    assert_eq!(fetch.candidates, candidates);
    let bytes: usize = noisy().iter().take(candidates).map(String::len).sum();
    assert_eq!(fetch.event_bytes, bytes);
    let report = fetch.report;
    assert_eq!(report.is_complete(), stop.is_none());
    assert_eq!(report.end.is_none(), stop.is_some());
    assert_eq!(
      (report.invalid, report.unmatched, report.undecodable),
      (1, 1, 1)
    );
    assert_eq!(report.accepted, candidates - 3);
    let end = session.shutdown().await;
    end.shutdown.unwrap();
    let store = end.store.unwrap();
    assert_eq!(store.len(), candidates - 4);
    assert!(store.get(&id(OLD_41)).is_some());
    assert_eq!(store.get(&id(HIGH_42)).is_some(), stop.is_none());
    let sent = commands.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1], json!(["CLOSE", sent[0][1]]));
  }
}

#[tokio::test(start_paused = true)]
async fn bounded_history_retries_same_overlap_only_on_request_and_reports_gap() {
  fn ties() -> Vec<String> {
    let rows: Vec<Event> =
      serde_json::from_str(include_str!("../profile_trace/sdk/history.json")).unwrap();
    rows
      .iter()
      .filter(|row| row.created_at == 100)
      .map(|row| serde_json::to_string_pretty(row).unwrap())
      .collect()
  }
  let (session, relay, commands) = history_session(page(|| ties()[..2].to_vec()));
  let size = Capacity::new(2).unwrap();
  let filter = Filter {
    since: Some(99),
    until: Some(105),
    ..Filter::default()
  };
  let mut pages = session.client().history(&relay, filter, size);
  let objects = ties();
  assert_eq!(objects.len(), 3);
  let bytes = objects[0].len() + objects[1].len();
  let exact = FetchLimits {
    candidates_per_relay: 2,
    total_candidates: 2,
    total_event_bytes: bytes,
  };
  let first = pages
    .next_page_bounded(LIMIT, exact)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(first.progress, PageProgress::Overlap(100));
  assert!(first.fetch.report.is_clean());
  assert_eq!(
    (first.fetch.candidates, first.fetch.event_bytes),
    (2, bytes)
  );
  let overlap = pages.pending().unwrap().clone();
  assert_eq!(overlap.until, Some(100));
  for (limits, stop) in [
    (
      FetchLimits {
        total_event_bytes: bytes - 1,
        ..exact
      },
      FetchStop::TotalEventBytes,
    ),
    (
      FetchLimits {
        candidates_per_relay: 1,
        ..exact
      },
      FetchStop::RelayCandidates,
    ),
  ] {
    let page = pages
      .next_page_bounded(LIMIT, limits)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(page.progress, PageProgress::Interrupted);
    assert_eq!(page.fetch.stop, Some(stop));
    assert_eq!(
      (page.fetch.candidates, page.fetch.event_bytes),
      (1, objects[0].len())
    );
    assert_eq!(page.fetch.report.accepted, 1);
    assert!(page.fetch.report.end.is_none());
    assert_eq!(pages.pending(), Some(&overlap));
  }
  let retry = pages
    .next_page_bounded(LIMIT, exact)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(retry.progress, PageProgress::Gap(100));
  assert_eq!(retry.fetch.report.relay, *relay.identity());
  assert_eq!(pages.pending().unwrap().until, Some(99));
  let end = session.shutdown().await;
  end.shutdown.unwrap();
  let store = end.store.unwrap();
  assert_eq!(store.len(), 2);
  assert!(store.seen_on(&id(&objects[2])).is_none());
  let sent = commands.lock().unwrap();
  assert_eq!(sent.len(), 8);
  for [req, close] in sent[2..].as_chunks::<2>().0 {
    assert_eq!(*req, json!(["REQ", req[1], overlap]));
    assert_eq!(*close, json!(["CLOSE", req[1]]));
  }
}

#[tokio::test(start_paused = true)]
async fn bounded_history_keeps_exact_fit_on_timeout_or_driver_shutdown_without_retry() {
  for shutdown in [false, true] {
    let (session, relay, commands) = history_session(Reply::Candidates {
      objects: || vec![OLD_41.into()],
      eose: false,
    });
    let client = session.client();
    let mut inserts = client.watch_inserts().await.unwrap();
    let mut pages = client.history(&relay, Filter::default(), Capacity::new(1).unwrap());
    let original = pages.pending().cloned();
    let limits = FetchLimits {
      candidates_per_relay: 1,
      total_candidates: 1,
      total_event_bytes: 358,
    };
    let (page, ()) = timeout(LIMIT * 2, async {
      tokio::join!(pages.next_page_bounded(LIMIT, limits), async {
        inserts.next().await.unwrap().unwrap();
        if shutdown {
          client.shutdown();
        }
      })
    })
    .await
    .unwrap();
    let page = page.unwrap().unwrap();
    assert_eq!(page.progress, PageProgress::Interrupted);
    assert_eq!(pages.pending(), original.as_ref());
    assert_eq!(page.fetch.stop, shutdown.then_some(FetchStop::Cancelled));
    assert_eq!(page.fetch.report.is_timeout(), !shutdown);
    assert_eq!(page.fetch.report.end.is_none(), shutdown);
    assert_eq!(page.fetch.report.accepted, 1);
    assert_eq!((page.fetch.candidates, page.fetch.event_bytes), (1, 358));
    let end = session.shutdown().await;
    end.shutdown.unwrap();
    assert!(end.store.unwrap().get(&id(OLD_41)).is_some());
    let sent = commands.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[1], json!(["CLOSE", sent[0][1]]));
  }
}
