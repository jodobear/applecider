#![cfg(unix)]

use applecider::Filter;
use applecider::event::VerifyErrorKind;
use applecider::relay::RelayIdentity;
use applecider::store::{CheckpointError, EventStore};
use applecider::streams::Capacity;
use futures_util::{FutureExt, StreamExt};
use std::fs;
use std::io;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::Path;

#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::event::{Event, VerifiedEvent};
}
use fixtures::{
  ALICE, BOB_50, CAROL_50, CAROL_NOTE_2100, HIGH_42, LOW_42, NOTE_60, NOW, OLD_41, event, id,
  verified,
};

const BUDGET: usize = 64 * 1024;

#[path = "support/checkpoint.rs"]
mod checkpoint;
use checkpoint::Scratch;

fn capacity(value: usize) -> Capacity {
  Capacity::new(value).unwrap()
}

fn current_id(store: &EventStore, pubkey: &str) -> Option<String> {
  store
    .profile(pubkey)?
    .current()
    .map(|event| event.as_event().id.clone())
}

fn snapshot(store: &EventStore) -> Vec<String> {
  store
    .timeline(&Filter::default(), capacity(10))
    .events
    .iter()
    .map(|event| event.as_event().id.clone())
    .collect()
}

#[tokio::test]
async fn a_restored_relay_list_needs_a_fresh_destination_choice() {
  use applecider::{
    relay::{WebSocketPool, WebSocketRelayFactory},
    sdk::{RelayPurpose, WebSocketClient, relay_list_filter},
  };
  use futures_util::SinkExt;
  use serde_json::{Value, json};
  use std::time::Duration;
  use tokio::{net::TcpListener, time::timeout};
  use tokio_tungstenite::{accept_async, tungstenite::Message};

  const DEADLINE: Duration = Duration::from_secs(3);

  async fn respond(peer: &TcpListener, filter: Value, events: &[Value]) {
    let mut socket = accept_async(peer.accept().await.unwrap().0).await.unwrap();
    let receive = |value: Result<Message, tokio_tungstenite::tungstenite::Error>| {
      serde_json::from_str::<Value>(&value.unwrap().into_text().unwrap()).unwrap()
    };
    let request = receive(socket.next().await.unwrap());
    let id = request[1].as_str().unwrap();
    assert!(!id.is_empty());
    assert_eq!(request, json!(["REQ", id, filter]));
    for row in events {
      socket
        .send(Message::text(json!(["EVENT", id, row]).to_string()))
        .await
        .unwrap();
    }
    socket
      .send(Message::text(json!(["EOSE", id]).to_string()))
      .await
      .unwrap();
    assert_eq!(receive(socket.next().await.unwrap()), json!(["CLOSE", id]));
    assert!(matches!(
      socket.next().await,
      None | Some(Ok(Message::Close(_)))
    ));
  }

  timeout(Duration::from_secs(10), async {
    let mut peers = Vec::new();
    for _ in 0..4 {
      peers.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let urls: Vec<_> = peers
      .iter()
      .map(|p| RelayIdentity::try_new(format!("ws://{}", p.local_addr().unwrap())).unwrap())
      .collect();
    let list = fixtures::signed(
      3,
      10002,
      45,
      &[
        &["r", urls[1].as_str()],
        &["r", urls[2].as_str(), "write"],
        &["r", urls[3].as_str()],
      ],
      "",
    );
    let author = list.as_event().pubkey.parse().unwrap();
    let mut forged = json!(list.as_event());
    forged["content"] = json!("changed");
    let events = [forged, json!(list.as_event())];
    let dir = Scratch::new();
    let (pool, network) = WebSocketPool::new(WebSocketRelayFactory, Default::default()).unwrap();
    let network = tokio::spawn(network);
    let source = pool.relay(urls[0].as_str()).unwrap();
    let (client, driver) = WebSocketClient::open(EventStore::new(), capacity(3), || NOW);
    let task = tokio::spawn(driver);
    let original = async {
      let report = client
        .refresh(&source, relay_list_filter(author), DEADLINE)
        .await
        .unwrap();
      assert!(report.is_complete());
      assert_eq!((report.invalid, report.accepted), (1, 1));
      let preview = client
        .relay_routes(
          author,
          45..=45,
          RelayPurpose::AuthorPosts,
          &urls[1..2],
          capacity(1),
        )
        .await
        .unwrap()
        .unwrap();
      assert_eq!(preview.relays, urls[1..2]);
      assert_eq!(preview.omitted, 2);
      client.shutdown();
      let store = task.await.unwrap();
      pool.shutdown();
      network.await.unwrap().unwrap();
      store.save_checkpoint(&dir.path(), BUDGET).unwrap();
    };
    tokio::join!(
      original,
      respond(
        &peers[0],
        json!({"authors":[list.as_event().pubkey],"kinds":[10002],"limit":1}),
        &events
      )
    );

    let restored = EventStore::load_checkpoint(&dir.path(), BUDGET).unwrap();
    let (client, driver) = WebSocketClient::open(restored, capacity(3), || NOW);
    let task = tokio::spawn(driver);
    let preview = |allowed| {
      client.relay_routes(
        author,
        45..=45,
        RelayPurpose::AuthorPosts,
        allowed,
        capacity(1),
      )
    };
    assert!(preview(&[]).await.unwrap().unwrap().relays.is_empty());
    let selected = preview(&urls[2..3]).await.unwrap().unwrap();
    assert_eq!(selected.relays, urls[2..3]);
    assert_eq!(selected.list_id, list.as_event().id);
    let (pool, network) = WebSocketPool::new(WebSocketRelayFactory, Default::default()).unwrap();
    let network = tokio::spawn(network);
    let relay = pool.relay(selected.relays[0].as_str()).unwrap();
    let feed = json!({"authors":[list.as_event().pubkey],"kinds":[1],"limit":3});
    let read = async {
      let report = client
        .refresh(
          &relay,
          serde_json::from_value(feed.clone()).unwrap(),
          DEADLINE,
        )
        .await
        .unwrap();
      assert!(report.is_complete());
      assert_eq!(report.accepted, 0);
      client.shutdown();
      assert_eq!(task.await.unwrap().len(), 1);
      pool.shutdown();
      network.await.unwrap().unwrap();
    };
    tokio::join!(read, respond(&peers[2], feed.clone(), &[]));
    for peer in peers {
      assert!(
        timeout(Duration::from_millis(20), peer.accept())
          .await
          .is_err()
      );
    }
  })
  .await
  .unwrap();
}

#[test]
fn restart_preserves_rank_changes_without_a_revision() {
  let relay = RelayIdentity::try_new("wss://source.example/").unwrap();
  let bob = event(BOB_50).pubkey;
  for drop_carol in [false, true] {
    let scratch = Scratch::new();
    let path = scratch.path();
    let mut store = EventStore::new().with_event_capacity(capacity(1));
    assert!(store.insert(verified(HIGH_42), None, NOW).profile_changed);
    assert!(
      store
        .insert(verified(BOB_50), Some(relay.clone()), NOW)
        .sighted
    );
    if drop_carol {
      let watch = store.watch_profile(&bob).unwrap();
      let outcome = store.insert(verified(CAROL_50), Some(relay.clone()), NOW);
      assert!(outcome.dropped && !outcome.stored && !outcome.sighted && !outcome.profile_changed);
      assert!(store.seen_on(&id(CAROL_50)).is_none());
      drop(watch);
    }
    assert_eq!(store.revision(), 2);
    store.save_checkpoint(&path, BUDGET).unwrap();
    drop(store);

    let mut restored = EventStore::load_checkpoint(&path, BUDGET).unwrap();
    assert_eq!(restored.revision(), 2);
    assert_eq!(snapshot(&restored), [id(BOB_50)]);
    assert_eq!(current_id(&restored, &bob), Some(id(BOB_50)));
    assert!(current_id(&restored, ALICE).is_none());
    assert!(restored.seen_on(&id(BOB_50)).unwrap().iter().eq([&relay]));
    assert!(restored.seen_on(&id(CAROL_50)).is_none());
    let (revision, mut changes) = restored.changes();
    assert_eq!(revision, 2);
    assert!(changes.next().now_or_never().is_none());

    let outcome = restored.insert(verified(OLD_41), None, NOW);
    assert!(outcome.stored && !outcome.sighted && !outcome.dropped);
    assert_eq!(outcome.profile_changed, drop_carol);
    assert_eq!(current_id(&restored, ALICE), drop_carol.then(|| id(OLD_41)));
    let change = changes.next().now_or_never().unwrap().unwrap().unwrap();
    assert_eq!((change.revision, change.evicted), (3, vec![id(BOB_50)]));
    assert_eq!(snapshot(&restored), [id(OLD_41)]);
  }
}

#[test]
fn restart_restores_age_and_absent_slots_after_resize() {
  let scratch = Scratch::new();
  let path = scratch.path();
  let mut store = EventStore::new().with_event_capacity(capacity(3));
  for json in [HIGH_42, OLD_41, BOB_50, NOTE_60] {
    assert!(store.insert(verified(json), None, NOW).stored);
  }
  // Alice's older history remains. The winner and its current slot left.
  assert!(current_id(&store, ALICE).is_none());
  let relay = RelayIdentity::try_new("wss://history.example/feed").unwrap();
  assert!(
    store
      .insert(verified(OLD_41), Some(relay.clone()), NOW)
      .sighted
  );
  // Resizing need not evict until the next admission.
  let store = store.with_event_capacity(capacity(2));
  store.save_checkpoint(&path, BUDGET).unwrap();
  drop(store);

  let mut restored = EventStore::load_checkpoint(&path, BUDGET).unwrap();
  assert_eq!(restored.len(), 3);
  assert_eq!(restored.revision(), 5);
  assert_eq!(snapshot(&restored), [id(NOTE_60), id(BOB_50), id(OLD_41)]);
  assert!(current_id(&restored, ALICE).is_none());
  assert_eq!(
    restored.profiles_of(ALICE).next().unwrap().as_event().id,
    id(OLD_41)
  );
  assert!(restored.seen_on(&id(OLD_41)).unwrap().iter().eq([&relay]));
  let (_, mut changes) = restored.changes();
  assert!(restored.insert(verified(LOW_42), None, NOW).profile_changed);
  let change = changes.next().now_or_never().unwrap().unwrap().unwrap();
  assert_eq!(change.revision, 6);
  assert_eq!(change.evicted, [id(OLD_41), id(BOB_50)]);
  assert_eq!(snapshot(&restored), [id(NOTE_60), id(LOW_42)]);
}

#[test]
fn restart_preserves_cutoff_recording_order() {
  let scratch = Scratch::new();
  let path = scratch.path();
  let mut store = EventStore::new().with_event_capacity(capacity(2));
  for json in [HIGH_42, BOB_50, CAROL_50, NOTE_60] {
    assert!(store.insert(verified(json), None, NOW).stored);
  }
  store.save_checkpoint(&path, BUDGET).unwrap();
  drop(store);
  let mut restored = EventStore::load_checkpoint(&path, BUDGET).unwrap();
  // Carol's eviction remembers her rank and expires the oldest cutoff, Alice.
  assert!(restored.insert(verified(CAROL_NOTE_2100), None, NOW).stored);
  assert!(restored.insert(verified(OLD_41), None, NOW).profile_changed);
  assert_eq!(current_id(&restored, ALICE), Some(id(OLD_41)));
}

#[test]
fn save_requires_no_readers_and_a_fresh_destination() {
  let scratch = Scratch::new();
  let path = scratch.path();
  let mut store = EventStore::new();
  assert!(store.insert(verified(HIGH_42), None, NOW).stored);
  let view = store.watch_profile(ALICE).unwrap();
  assert!(matches!(
    store.save_checkpoint(&path, BUDGET),
    Err(CheckpointError::ActiveReaders)
  ));
  drop(view);
  let (_, changes) = store.changes();
  assert!(matches!(
    store.save_checkpoint(&path, BUDGET),
    Err(CheckpointError::ActiveReaders)
  ));
  drop(changes);
  assert!(matches!(
    store.save_checkpoint(&path, 1),
    Err(CheckpointError::TooLarge)
  ));
  assert_eq!(fs::read_dir(&scratch.0).unwrap().count(), 0);

  store.save_checkpoint(&path, BUDGET).unwrap();
  let original = fs::read(&path).unwrap();
  assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o177, 0);
  assert!(store.insert(verified(NOTE_60), None, NOW).stored);
  let error = store.save_checkpoint(&path, BUDGET).unwrap_err();
  assert!(
    matches!(error, CheckpointError::Io(error) if error.kind() == io::ErrorKind::AlreadyExists)
  );
  assert_eq!(fs::read(&path).unwrap(), original);
  assert_eq!(fs::read_dir(&scratch.0).unwrap().count(), 1);
  assert_eq!(
    EventStore::load_checkpoint(&path, original.len())
      .unwrap()
      .revision(),
    1
  );
  assert!(matches!(
    EventStore::load_checkpoint(&path, original.len() - 1),
    Err(CheckpointError::TooLarge)
  ));

  let second = scratch.0.join("empty");
  let empty = EventStore::new();
  empty.save_checkpoint(&second, BUDGET).unwrap();
  let size = fs::read(&second).unwrap().len();
  let path = scratch.0.join("exact");
  empty.save_checkpoint(&path, size).unwrap();
  assert!(EventStore::load_checkpoint(&path, size).unwrap().is_empty());
}

fn load_error(path: &Path, image: &serde_json::Value) -> CheckpointError {
  fs::write(path, serde_json::to_vec(image).unwrap()).unwrap();
  EventStore::load_checkpoint(path, BUDGET).unwrap_err()
}

#[test]
fn restore_rejects_corrupt_or_inconsistent_checkpoints() {
  let scratch = Scratch::new();
  let path = scratch.path();
  let link = scratch.0.join("link");
  let mut store = EventStore::new();
  store.insert(verified(HIGH_42), None, NOW);
  store.save_checkpoint(&path, BUDGET).unwrap();
  symlink(&path, &link).unwrap();
  assert!(matches!(
    EventStore::load_checkpoint(&link, BUDGET),
    Err(CheckpointError::Invalid(_))
  ));
  let original = fs::read_to_string(&path).unwrap();
  fs::write(&path, &original[..original.len() - 2]).unwrap();
  assert!(matches!(
    EventStore::load_checkpoint(&path, BUDGET),
    Err(CheckpointError::Decode(_))
  ));
  let image: serde_json::Value = serde_json::from_str(&original).unwrap();
  let mut tampered = image.clone();
  let signature = tampered["rows"][0]["event"]["sig"].as_str().unwrap();
  // Change a low bit in S, keeping the encoding and the signed event ID valid.
  let mut signature = signature.to_owned();
  signature.replace_range(signature.len() - 1.., "1");
  tampered["rows"][0]["event"]["sig"] = signature.into();
  assert!(matches!(
    load_error(&path, &tampered),
    CheckpointError::Event(VerifyErrorKind::InvalidSignature)
  ));
  for (key, value) in [
    ("version", 2.into()),
    ("capacity", 0.into()),
    ("revision", u64::MAX.into()),
    ("current", serde_json::json!([id(NOTE_60)])),
  ] {
    let mut tampered = image.clone();
    tampered[key] = value;
    assert!(
      matches!(load_error(&path, &tampered), CheckpointError::Invalid(_)),
      "{key}"
    );
  }
  let mut tampered = image.clone();
  tampered["rows"][0]["seen_on"] = serde_json::json!(["wss://source.example"]);
  assert!(matches!(
    load_error(&path, &tampered),
    CheckpointError::Invalid(_)
  ));
  tampered = image.clone();
  tampered["rows"][0]["revision"] = 2.into();
  assert!(matches!(
    load_error(&path, &tampered),
    CheckpointError::Invalid(_)
  ));
}

#[test]
fn empty_store_cannot_have_evicted_a_profile() {
  let scratch = Scratch::new();
  let path = scratch.path();
  EventStore::new().save_checkpoint(&path, BUDGET).unwrap();
  let mut image: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
  let high = event(HIGH_42);
  image["cutoffs"] = serde_json::json!([{
    "pubkey": high.pubkey, "created_at": high.created_at, "id": high.id,
  }]);
  assert!(matches!(
    load_error(&path, &image),
    CheckpointError::Invalid(_)
  ));
}

#[test]
fn unresolved_history_gap_survives_interruption_and_eviction_without_granting_a_route() {
  use applecider::sdk::HistoryGap;
  let dir = Scratch::new();
  let gap_path = dir.0.join("gap");
  let primary = RelayIdentity::try_new("wss://first.example/").unwrap();
  let second = RelayIdentity::try_new("wss://second.example/").unwrap();
  let query: Filter = serde_json::from_value(
    serde_json::json!({"authors":[ALICE],"kinds":[1],"#p":["one"],"since":41,"until":60,"limit":7}),
  )
  .unwrap();
  let gap = HistoryGap::new(primary.clone(), query.clone(), 50).unwrap();
  assert!(matches!(
    gap.save(&gap_path, 1),
    Err(CheckpointError::TooLarge)
  ));
  assert!(!gap_path.exists());
  let staged = dir.0.join("gap.tmp");
  fs::write(&staged, b"{").unwrap();
  assert!(gap.save(&gap_path, BUDGET).is_err());
  assert!(HistoryGap::load(&gap_path, BUDGET, &primary, &query).is_err());
  fs::remove_file(&staged).unwrap();
  gap.save(&gap_path, BUDGET).unwrap();
  let before = fs::read(&gap_path).unwrap();
  assert_eq!(
    fs::metadata(&gap_path).unwrap().permissions().mode() & 0o077,
    0
  );
  assert!(gap.save(&gap_path, BUDGET).is_err());
  let conflict = HistoryGap::new(primary.clone(), query.clone(), 51).unwrap();
  assert!(conflict.save(&gap_path, BUDGET).is_err());
  // A crash after the link but before staging cleanup leaves both names.
  fs::hard_link(&gap_path, &staged).unwrap();
  assert_eq!(
    HistoryGap::load(&gap_path, BUDGET, &primary, &query)
      .unwrap()
      .second(),
    50
  );
  assert!(conflict.save(&gap_path, BUDGET).is_err());
  fs::remove_file(&staged).unwrap();
  assert_eq!(fs::read(&gap_path).unwrap(), before);
  let mut different_limit = query.clone();
  different_limit.limit = Some(8);
  assert!(HistoryGap::load(&gap_path, BUDGET, &primary, &different_limit).is_err());
  for (field, value) in [("version", 2), ("second", 40), ("second", 61)] {
    let mut record: serde_json::Value = serde_json::from_slice(&before).unwrap();
    record[field] = value.into();
    let damaged = dir.0.join("unsupported");
    fs::write(&damaged, serde_json::to_vec(&record).unwrap()).unwrap();
    assert!(matches!(
      HistoryGap::load(&damaged, BUDGET, &primary, &query),
      Err(CheckpointError::Invalid(_))
    ));
  }
  assert!(HistoryGap::load(&gap_path, before.len() - 1, &primary, &query).is_err());
  assert!(HistoryGap::load(&gap_path, BUDGET, &second, &query).is_err());
  let mut broader = query.clone();
  broader.tags.clear();
  assert!(HistoryGap::load(&gap_path, BUDGET, &primary, &broader).is_err());
  let mut store = EventStore::new().with_event_capacity(capacity(1));
  store.insert(verified(NOTE_60), Some(primary.clone()), NOW);
  store.insert(verified(BOB_50), Some(second.clone()), NOW);
  store.save_checkpoint(&dir.path(), BUDGET).unwrap();
  assert!(
    EventStore::load_checkpoint(&dir.path(), BUDGET)
      .unwrap()
      .get(&id(NOTE_60))
      .is_none()
  );
  for cap in [1, 3, 10] {
    let restored = HistoryGap::load(&gap_path, before.len(), &primary, &query).unwrap();
    assert_eq!(restored.second(), 50);
    assert_eq!(
      serde_json::to_value(restored.filter(capacity(cap))).unwrap(),
      serde_json::json!({"authors":[ALICE],"kinds":[1],"#p":["one"],"since":50,"until":50,"limit":cap.min(7)})
    );
  }
  assert_eq!(fs::read(&gap_path).unwrap(), before);
  for invalid in [b"{".as_slice(), br#"{"version":99}"#] {
    let damaged = dir.0.join("damaged");
    fs::write(&damaged, invalid).unwrap();
    assert!(HistoryGap::load(&damaged, BUDGET, &primary, &query).is_err());
  }
}

#[test]
fn history_gap_refuses_invalid_scope_and_does_not_skip_second_zero() {
  use applecider::sdk::HistoryGap;
  let primary = RelayIdentity::try_new("wss://first.example/").unwrap();
  let make = |q: Filter, t| HistoryGap::new(primary.clone(), q, t);
  for query in [
    serde_json::json!({"limit":0}),
    serde_json::json!({"since":1}),
    serde_json::json!({"until":0,"since":1}),
    serde_json::json!({"other":["x"]}),
  ] {
    assert!(make(serde_json::from_value(query).unwrap(), 0).is_err());
  }
  let mut query = Filter {
    until: Some(0),
    ..Default::default()
  };
  assert!(make(query.clone(), 1).is_err());
  let gap = make(query.clone(), 0).unwrap();
  query.since = Some(0);
  query.limit = Some(5);
  assert_eq!(
    serde_json::to_value(gap.filter(capacity(5))).unwrap(),
    serde_json::to_value(query).unwrap()
  );
}

#[test]
fn v1_store_bytes_round_trip_independently_of_history_gaps() {
  let dir = Scratch::new();
  let prefix = r#"{"version":1,"capacity":2,"revision":1,"rows":[{"event":"#;
  let suffix = r#","revision":1,"seen_on":["wss://first.example/"]}],"current":[],"cutoffs":[]}"#;
  let original = [prefix, NOTE_60, suffix].concat();
  fs::write(dir.path(), &original).unwrap();
  let store = EventStore::load_checkpoint(&dir.path(), original.len()).unwrap();
  let source = RelayIdentity::try_new("wss://first.example/").unwrap();
  assert_eq!(store.revision(), 1);
  assert_eq!(snapshot(&store), [id(NOTE_60)]);
  assert!(store.seen_on(&id(NOTE_60)).unwrap().iter().eq([&source]));
  let saved = dir.0.join("restored");
  store.save_checkpoint(&saved, original.len()).unwrap();
  assert_eq!(fs::read_to_string(saved).unwrap(), original);
}
