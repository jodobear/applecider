//! Fetching from scripted relays into a store through the public API.

use applecider::client::{FetchEnd, FetchError, Reconnect, RelayFetch, fetch_into, follow_into};
use applecider::relay::{
  PoolConfig, PooledRelayError, Relay, RelayCapabilities, RelayEvent, RelayFactory, RelayIdentity,
  RelayMessage, RelayOperationError, RelayPool, ReqAdmissionError, ReqMode, TypedRelaySocket,
  decode_relay_message,
};
use applecider::store::EventStore;
use applecider::streams::{BoxStream, Driver, SendError};
use applecider::{Event, Filter};
use futures_util::{StreamExt, future::BoxFuture};
use std::collections::HashMap;
use std::convert::Infallible;
use std::future::pending;
use std::sync::{
  Arc,
  atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;

// The unit-test fixtures, read through the public API. This file uses a subset.
#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::event::{Event, VerifiedEvent};
}
use fixtures::{ALICE, BOB_50, HIGH_42, LOW_42, NOTE_60, NOW, OLD_41, event, id, verified};

#[derive(Clone, Debug)]
struct Parent;
impl applecider::relay::ParentSignal for Parent {}

/// Replies to every REQ with a notice, an unsupported AUTH frame, a broken
/// EVENT frame for another subscription, `undecodable` broken EVENT frames for
/// this one and its events, then EOSE unless `silent`.
#[derive(Clone)]
struct Script {
  undecodable: usize,
  events: Vec<Event>,
  silent: bool,
}

#[derive(Clone)]
struct ScriptedSocket {
  replies: broadcast::Sender<RelayEvent<Parent>>,
  script: Script,
  sends: Arc<AtomicUsize>,
}

impl TypedRelaySocket for ScriptedSocket {
  type ParentEvent = Parent;

  fn relay_events(&self) -> BoxStream<RelayEvent<Parent>> {
    let replies = BroadcastStream::new(self.replies.subscribe());
    Box::pin(replies.filter_map(|item| async move { item.ok() }))
  }

  fn send_req(
    &self,
    id: String,
    _: Vec<Filter>,
    _: ReqMode,
    mut cleanup: applecider::streams::SendCleanup,
  ) -> BoxFuture<'static, Result<applecider::streams::SendCleanup, ReqAdmissionError>> {
    self.sends.fetch_add(1, Ordering::Relaxed);
    let (replies, script) = (self.replies.clone(), self.script.clone());
    Box::pin(async move {
      cleanup.arm();
      tokio::task::yield_now().await;
      let _ = replies.send(RelayEvent::Message(RelayMessage::Notice("slow".into())));
      let elsewhere = format!(r#"["EVENT","elsewhere",{}]"#, lone_surrogate_note());
      for raw in [r#"["AUTH","challenge"]"#, &elsewhere] {
        let error = decode_relay_message(raw).unwrap_err();
        let _ = replies.send(RelayEvent::DecodeError(error));
      }
      for _ in 0..script.undecodable {
        let raw = format!(r#"["EVENT","{id}",{}]"#, lone_surrogate_note());
        let error = decode_relay_message(&raw).unwrap_err();
        let _ = replies.send(RelayEvent::DecodeError(error));
      }
      for event in script.events {
        let id = id.clone();
        let _ = replies.send(RelayEvent::Message(RelayMessage::Event { id, event }));
      }
      if !script.silent {
        let _ = replies.send(RelayEvent::Message(RelayMessage::Eose { id }));
      }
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

struct ScriptedFactory(HashMap<String, Script>);

impl RelayFactory for ScriptedFactory {
  type Socket = ScriptedSocket;
  type Error = Infallible;

  fn create(
    &self,
    identity: &RelayIdentity,
    _: &PoolConfig,
  ) -> Result<(Relay<ScriptedSocket>, Driver), Infallible> {
    let (replies, _) = broadcast::channel(16);
    let script = self.0[identity.as_str()].clone();
    let socket = ScriptedSocket {
      replies,
      script,
      sends: Arc::default(),
    };
    Ok((Relay::new(socket), Box::pin(async { Ok(()) })))
  }
}

async fn request_bob(
  filters: &[Filter],
  follow: bool,
) -> (RelayFetch<FetchError<ScriptedSocket>>, EventStore, usize) {
  #[derive(Clone)]
  struct Factory(ScriptedSocket);
  impl RelayFactory for Factory {
    type Socket = ScriptedSocket;
    type Error = Infallible;
    fn create(
      &self,
      _: &RelayIdentity,
      _: &PoolConfig,
    ) -> Result<(Relay<ScriptedSocket>, Driver), Infallible> {
      Ok((Relay::new(self.0.clone()), Box::pin(async { Ok(()) })))
    }
  }
  let sends = Arc::new(AtomicUsize::new(0));
  let socket = ScriptedSocket {
    replies: broadcast::channel(16).0,
    script: Script {
      undecodable: 0,
      events: vec![event(BOB_50)],
      silent: false,
    },
    sends: sends.clone(),
  };
  let (pool, _driver) = RelayPool::new(Factory(socket), PoolConfig::default()).unwrap();
  let relays = [pool.relay("wss://bob.example/").unwrap()];
  let mut store = EventStore::new();
  let mut reports = if follow {
    follow_into(
      &mut store,
      &relays,
      filters,
      Reconnect::NEVER,
      || NOW,
      tokio::time::sleep(Duration::from_secs(1)),
    )
    .await
  } else {
    fetch_into(
      &mut store,
      &relays,
      filters,
      Duration::from_secs(1),
      NOW,
      pending(),
    )
    .await
  };
  assert_eq!(reports.len(), 1);
  (reports.remove(0), store, sends.load(Ordering::Relaxed))
}

#[tokio::test(start_paused = true)]
async fn malformed_filter_never_sends_or_credits_bob_in_fetch_or_follow() {
  for follow in [false, true] {
    for mixed in [false, true] {
      let mut filters = vec![serde_json::from_str(r#"{"author":["alice"]}"#).unwrap()];
      if mixed {
        filters.push(Filter::default());
      }
      let (report, store, sends) = request_bob(&filters, follow).await;
      assert!(
        matches!(
          &report.end,
          Some(FetchEnd::Failed(PooledRelayError::Relay(
            RelayOperationError::InvalidInput(_)
          )))
        ),
        "{report:?}"
      );
      assert_eq!(sends, 0);
      assert_eq!(report.accepted, 0);
      assert!(store.is_empty());
      assert_eq!(store.revision(), 0);
      assert!(store.seen_on(&id(BOB_50)).is_none());
    }
  }
}

#[tokio::test(start_paused = true)]
async fn empty_selector_branch_allows_matching_alternative_in_fetch_and_follow() {
  for follow in [false, true] {
    let filters = [
      serde_json::from_str(r##"{"#p":[]}"##).unwrap(),
      Filter::default(),
    ];
    let (report, store, sends) = request_bob(&filters, follow).await;
    assert_eq!(sends, 1);
    assert_eq!(report.accepted, 1);
    assert_eq!(store.revision(), 1);
    assert_eq!(seen_on(&store, BOB_50), ["wss://bob.example/"]);
  }
}

/// NOTE_60's JSON with its content replaced by a lone surrogate escape.
fn lone_surrogate_note() -> String {
  let note = NOTE_60.replace(r#""content":"not a profile""#, r#""content":"\ud800""#);
  assert_ne!(note, NOTE_60);
  note
}

#[test]
fn only_the_lone_surrogate_breaks_the_test_frame() {
  let frame = |note: &str| format!(r#"["EVENT","s",{note}]"#);
  assert!(decode_relay_message(&frame(NOTE_60)).is_ok());
  assert!(decode_relay_message(&frame(&lone_surrogate_note())).is_err());
}

/// HIGH_42's ID with altered content.
fn forged_high(content: &str) -> Event {
  let mut forged = event(HIGH_42);
  forged.content = content.into();
  forged
}

/// HIGH_42 with one signature byte changed.
fn bad_sig_high() -> Event {
  let mut forged = event(HIGH_42);
  let flipped = if forged.sig.starts_with('0') {
    "1"
  } else {
    "0"
  };
  forged.sig.replace_range(..1, flipped);
  forged
}

fn seen_on(store: &EventStore, json: &str) -> Vec<String> {
  let relays = store.seen_on(&id(json)).unwrap();
  relays
    .iter()
    .map(|relay| relay.as_str().to_owned())
    .collect()
}

#[tokio::test(start_paused = true)]
async fn fetch_credits_verified_matching_copies_counts_rejections_and_keeps_partial_results() {
  let (r1, r2, r3) = (
    "wss://r1.example/",
    "wss://r2.example/",
    "wss://r3.example/",
  );
  let script = |undecodable, events: &[Event], silent| Script {
    undecodable,
    events: events.to_vec(),
    silent,
  };
  let scripts = HashMap::from([
    (
      r1.to_owned(),
      script(
        1,
        &[
          forged_high(r#"{"name":"mallory"}"#),
          forged_high("{\"name\":\"a\u{1}\"}"),
          bad_sig_high(),
          event(HIGH_42),
          event(BOB_50),
          event(NOTE_60),
        ],
        false,
      ),
    ),
    (r2.to_owned(), script(0, &[event(HIGH_42)], false)),
    (r3.to_owned(), script(2, &[event(LOW_42)], true)),
  ]);
  // Pool retries must not resend the timed-out request.
  let config = PoolConfig::default().with_retry_attempts(2);
  let (pool, _driver) = RelayPool::new(ScriptedFactory(scripts), config).unwrap();
  let relays: Vec<_> = [r1, r2, r3]
    .into_iter()
    .map(|url| pool.relay(url).unwrap())
    .collect();
  let mut store = EventStore::new();
  store.insert(verified(OLD_41), None, NOW);
  let filter: Filter = serde_json::from_value(serde_json::json!({
    "authors": [ALICE],
    "kinds": [0],
  }))
  .unwrap();

  let timeout = Duration::from_secs(5);
  let started = tokio::time::Instant::now();
  let reports = fetch_into(&mut store, &relays, &[filter], timeout, NOW, pending()).await;
  assert_eq!(started.elapsed(), timeout);

  let counts: Vec<_> = reports
    .iter()
    .map(|r| {
      (
        r.relay.as_str(),
        r.accepted,
        r.unmatched,
        (r.invalid, r.id_mismatch, r.id_mismatch_control),
        r.undecodable,
        r.is_complete(),
      )
    })
    .collect();
  assert_eq!(
    counts,
    [
      (r1, 1, 2, (3, 2, 1), 1, true),
      (r2, 1, 0, (0, 0, 0), 0, true),
      (r3, 1, 0, (0, 0, 0), 2, false),
    ]
  );
  assert!(matches!(
    reports[2].end,
    Some(FetchEnd::Failed(PooledRelayError::Relay(
      RelayOperationError::Timeout { .. }
    )))
  ));

  assert_eq!(store.len(), 3);
  assert_eq!(seen_on(&store, HIGH_42), [r1, r2]);
  assert_eq!(seen_on(&store, LOW_42), [r3]);
  assert_eq!(seen_on(&store, OLD_41), Vec::<String>::new());
  let current = store.profile(ALICE).unwrap().current().unwrap();
  assert_eq!(current.as_event().id, id(LOW_42));
}

#[tokio::test(start_paused = true)]
async fn follow_counts_undecodable_frames_for_its_own_subscription() {
  let r1 = "wss://r1.example/";
  let script = Script {
    undecodable: 2,
    events: vec![event(LOW_42)],
    silent: false,
  };
  let scripts = HashMap::from([(r1.to_owned(), script)]);
  let (pool, _driver) = RelayPool::new(ScriptedFactory(scripts), PoolConfig::default()).unwrap();
  let relays = [pool.relay(r1).unwrap()];
  let mut store = EventStore::new();
  let filter: Filter =
    serde_json::from_value(serde_json::json!({ "authors": [ALICE], "kinds": [0] })).unwrap();

  let stop = tokio::time::sleep(Duration::from_secs(1));
  let reports = follow_into(
    &mut store,
    &relays,
    &[filter],
    Reconnect::NEVER,
    || NOW,
    stop,
  )
  .await;

  // The broken frame for another subscription is not counted.
  let report = &reports[0];
  assert_eq!((report.accepted, report.undecodable), (1, 2));
  assert!(report.is_complete());
}

#[tokio::test(start_paused = true)]
async fn a_stopped_fetch_returns_early_and_keeps_what_was_accepted() {
  let r1 = "wss://r1.example/";
  let script = Script {
    undecodable: 0,
    events: vec![event(LOW_42)],
    silent: true,
  };
  let scripts = HashMap::from([(r1.to_owned(), script)]);
  let (pool, _driver) = RelayPool::new(ScriptedFactory(scripts), PoolConfig::default()).unwrap();
  let relays = [pool.relay(r1).unwrap()];
  let mut store = EventStore::new();
  let filter: Filter =
    serde_json::from_value(serde_json::json!({ "authors": [ALICE], "kinds": [0] })).unwrap();

  let started = tokio::time::Instant::now();
  let stop = tokio::time::sleep(Duration::from_secs(1));
  let timeout = Duration::from_secs(5);
  let reports = fetch_into(&mut store, &relays, &[filter], timeout, NOW, stop).await;

  assert_eq!(started.elapsed(), Duration::from_secs(1));
  assert_eq!(reports[0].accepted, 1);
  assert!(reports[0].end.is_none());
  assert_eq!(seen_on(&store, LOW_42), [r1]);
}

#[tokio::test(start_paused = true)]
async fn a_request_that_lags_stays_failed_even_if_eose_follows() {
  let r1 = "wss://r1.example/";
  let script = Script {
    undecodable: 0,
    events: vec![event(LOW_42); 8],
    silent: false,
  };
  let scripts = HashMap::from([(r1.to_owned(), script)]);
  // A view of two values cannot hold eight events and the EOSE.
  let config = PoolConfig::default().with_operation_capacity(2);
  let (pool, _driver) = RelayPool::new(ScriptedFactory(scripts), config).unwrap();
  let relays = [pool.relay(r1).unwrap()];
  let mut store = EventStore::new();
  let filter: Filter =
    serde_json::from_value(serde_json::json!({ "authors": [ALICE], "kinds": [0] })).unwrap();

  let timeout = Duration::from_secs(5);
  let reports = fetch_into(&mut store, &relays, &[filter], timeout, NOW, pending()).await;

  assert!(
    matches!(
      reports[0].end,
      Some(FetchEnd::Failed(PooledRelayError::Lagged { .. }))
    ),
    "{:?}",
    reports[0].end
  );
}

#[test]
#[ignore = "manual release benchmark"]
fn bench_relay_frames() {
  use std::hint::black_box;
  use std::time::Instant;

  let profile = format!(r#"["EVENT","sub",{LOW_42}]"#);
  // Synthetic tags invalidate the signature. Use this frame only for decoding.
  let mut tagged = event(LOW_42);
  tagged.tags = vec![vec!["p".into(), ALICE.into()]; 64];
  let large = serde_json::to_string(&("EVENT", "sub", tagged)).unwrap();
  for (name, raw, count) in [("profile", &profile, 30_000), ("64 tags", &large, 3_000)] {
    let start = Instant::now();
    for _ in 0..count {
      black_box(decode_relay_message(black_box(raw)).unwrap());
    }
    println!("decode {name}: {:?}/frame", start.elapsed() / count);
  }

  let filter = Filter {
    authors: Some(vec![ALICE.into()]),
    kinds: Some(vec![0]),
    ..Filter::default()
  };
  let relay = RelayIdentity::try_new("wss://relay.example").unwrap();
  let mut store = EventStore::new();
  store.insert(verified(LOW_42), Some(relay.clone()), NOW);
  let start = Instant::now();
  for _ in 0..3_000 {
    let RelayMessage::Event { event, .. } = decode_relay_message(black_box(&profile)).unwrap()
    else {
      panic!("expected EVENT");
    };
    assert!(filter.matches(&event));
    let checked = applecider::VerifiedEvent::try_from(event).unwrap();
    black_box(store.insert(checked, Some(relay.clone()), NOW));
  }
  println!(
    "decode, match, verify, repeat insert: {:?}/frame",
    start.elapsed() / 3_000
  );
  assert_eq!(store.revision(), 1);
}

#[tokio::test(start_paused = true)]
async fn bounded_fetch_refuses_unknown_event_size_before_ingestion() {
  use applecider::client::{FetchLimits, FetchStop, fetch_bounded_into};
  let url = "wss://r1.example/";
  let script = Script {
    undecodable: 1,
    events: vec![event(OLD_41)],
    silent: false,
  };
  let scripts = HashMap::from([(url.to_owned(), script)]);
  let (pool, _driver) = RelayPool::new(ScriptedFactory(scripts), PoolConfig::default()).unwrap();
  let relay = pool.relay(url).unwrap();
  let limits = FetchLimits {
    candidates_per_relay: 2,
    total_candidates: 2,
    total_event_bytes: 1000,
  };
  let mut store = EventStore::new();
  let result = fetch_bounded_into(
    &mut store,
    &[relay.clone(), relay],
    &[Filter::default()],
    limits,
    Duration::from_secs(1),
    NOW,
    pending(),
  )
  .await;
  assert_eq!(result.reports[1].stop, Some(FetchStop::DuplicateRelay));
  let first = &result.reports[0];
  assert_eq!(first.stop, Some(FetchStop::MissingEventBytes));
  assert_eq!(first.report.undecodable, 1);
  assert!(first.report.end.is_none());
  assert_eq!(
    (result.candidates, result.event_bytes),
    (1, lone_surrogate_note().len())
  );
  assert_eq!(store.revision(), 0);
}
