#![cfg(unix)]

use applecider::Filter;
use applecider::event::VerifyErrorKind;
use applecider::relay::RelayIdentity;
use applecider::store::{CheckpointError, EventStore};
use applecider::streams::Capacity;
use futures_util::{FutureExt, StreamExt};
use std::fs::{self, DirBuilder};
use std::io;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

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

struct Scratch(PathBuf);

impl Scratch {
  fn new() -> Self {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
      "applecider-checkpoint-{}-{}",
      std::process::id(),
      NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    DirBuilder::new().mode(0o700).create(&path).unwrap();
    Self(path)
  }

  fn path(&self) -> PathBuf {
    self.0.join("store")
  }
}

impl Drop for Scratch {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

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
