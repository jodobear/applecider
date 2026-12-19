use super::{raw, verified};
use applecider::profile::ProfileContent;
use applecider::relay::RelayIdentity;
use applecider::sdk::WebSocketClient;
use applecider::store::EventStore;
use applecider::streams::{Capacity, Shutdown, StreamError};
use futures_util::{FutureExt, StreamExt};
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};

const NOW: u64 = 1000;

pub(super) fn observe(id: &str) -> Value {
  let run = tokio::runtime::Builder::new_current_thread()
    .build()
    .unwrap();
  match id {
    "store-callback-stop" => run.block_on(store_callback_stop()),
    "profile-derived-model" => run.block_on(profile_derived_model()),
    "profile-factory" => profile_factory(),
    _ => unreachable!("unknown core case {id}"),
  }
}

async fn store_callback_stop() -> Value {
  let (client, driver) =
    WebSocketClient::open(EventStore::new(), Capacity::new(1).unwrap(), || NOW);
  let owner = tokio::spawn(driver);
  let calls = Cell::new(0);
  let stop = Shutdown::new();
  let mut first = Box::pin(
    client
      .watch_inserts()
      .await
      .unwrap()
      .take_until(stop.cancelled())
      .inspect(|item| {
        item.as_ref().unwrap();
        calls.set(calls.get() + 1);
      }),
  );
  let mut sibling = client.watch_inserts().await.unwrap();
  client.shutdown();
  let mut store = owner.await.unwrap();

  assert!(first.next().now_or_never().is_none());
  assert!(store.insert(verified("LOW_42"), None, NOW).stored);
  assert_eq!(
    first.next().now_or_never().flatten().unwrap().unwrap().id,
    raw("LOW_42").id
  );
  stop.shutdown();
  assert!(store.insert(verified("NOTE_60"), None, NOW).stored);
  assert!(matches!(first.next().now_or_never(), Some(None)));
  drop(first);
  for name in ["LOW_42", "NOTE_60"] {
    assert_eq!(
      sibling.next().now_or_never().flatten().unwrap().unwrap().id,
      raw(name).id
    );
  }
  json!(calls.get())
}

async fn profile_derived_model() -> Value {
  let store = EventStore::new().with_event_capacity(Capacity::new(1).unwrap());
  let (client, driver) = WebSocketClient::open(store, Capacity::new(1).unwrap(), || NOW);
  let owner = tokio::spawn(driver);
  let key = raw("LOW_42").pubkey;
  let names = RefCell::new(Vec::new());
  let stop = Shutdown::new();
  let mut first = Box::pin(
    client
      .watch_profile_content(&key)
      .await
      .unwrap()
      .take_until(stop.cancelled())
      .inspect(|content| names.borrow_mut().push(content.name().map(str::to_owned))),
  );
  let mut sibling = client.watch_profile_content(&key).await.unwrap();
  let mut raw_watch = client.watch_profile(&key).await.unwrap();
  client.shutdown();
  let mut store = owner.await.unwrap();

  assert!(first.next().now_or_never().is_none());
  assert!(store.insert(verified("LOW_42"), None, NOW).stored);
  assert!(first.next().now_or_never().flatten().is_some());
  assert_eq!(
    sibling.next().now_or_never().flatten().unwrap().name(),
    Some("alice-x")
  );

  assert!(
    store
      .insert(verified("BROKEN_43"), None, NOW)
      .profile_changed
  );
  assert!(first.next().now_or_never().is_none());
  assert!(sibling.next().now_or_never().is_none());
  assert_eq!(
    raw_watch
      .next()
      .now_or_never()
      .flatten()
      .unwrap()
      .current
      .unwrap()
      .as_event()
      .id,
    raw("BROKEN_43").id
  );

  stop.shutdown();
  assert!(
    store
      .insert(verified("STRAY_D_44"), None, NOW)
      .profile_changed
  );
  assert!(matches!(first.next().now_or_never(), Some(None)));
  drop(first);
  assert_eq!(
    sibling.next().now_or_never().flatten().unwrap().name(),
    Some("alice-d")
  );
  drop(sibling);
  drop(raw_watch);
  assert!(store.insert(verified("NOTE_60"), None, NOW).stored);
  assert!(store.profile(&key).is_none());
  json!(names.into_inner())
}

fn profile_factory() -> Value {
  let draft = ProfileContent::default()
    .with_name("Alice")
    .with_about("hi")
    .into_draft(123);
  json!({
    "kind": draft.kind.as_u16(),
    "created_at": draft.created_at.unwrap().as_secs(),
    "tags": draft.tags.iter().map(|tag| tag.as_slice()).collect::<Vec<_>>(),
    "content": serde_json::from_str::<Value>(&draft.content).unwrap(),
  })
}

#[tokio::test]
async fn insert_watch_keeps_order_after_eviction_and_reports_lag() {
  let mut store = EventStore::new().with_event_capacity(Capacity::new(1).unwrap());
  store.set_change_capacity(2).unwrap();
  let (client, driver) = WebSocketClient::open(store, Capacity::new(1).unwrap(), || NOW);
  let owner = tokio::spawn(driver);
  let mut reader = client.watch_inserts().await.unwrap();
  let mut slow = client.watch_inserts().await.unwrap();
  client.shutdown();
  let mut store = owner.await.unwrap();

  for name in ["OLD_41", "LOW_42"] {
    assert!(store.insert(verified(name), None, NOW).stored);
  }
  assert!(store.get(&raw("OLD_41").id).is_none());
  for name in ["OLD_41", "LOW_42"] {
    let change = reader.next().now_or_never().flatten().unwrap().unwrap();
    assert_eq!(change.id, raw(name).id);
  }

  let duplicate = store.insert(
    verified("LOW_42"),
    Some(RelayIdentity::try_new("wss://a.example/").unwrap()),
    NOW,
  );
  assert!(duplicate.sighted && !duplicate.stored);
  assert!(reader.next().now_or_never().is_none());
  assert!(store.insert(verified("NOTE_60"), None, NOW).stored);
  assert!(matches!(
    slow.next().now_or_never(),
    Some(Some(Err(StreamError::Lagged { missed: 2 })))
  ));
  assert_eq!(
    slow.next().now_or_never().flatten().unwrap().unwrap().id,
    raw("NOTE_60").id
  );
}

#[test]
fn profile_draft_edits_preserve_other_fields_and_zero_time() {
  let draft = ProfileContent::parse(r#"{"name":"Old","custom":{"flag":true}}"#)
    .unwrap()
    .with_name("Alice")
    .with_about("")
    .into_draft(0);
  let content: Value = serde_json::from_str(&draft.content).unwrap();
  assert_eq!(
    content,
    json!({"name":"Alice","about":"","custom":{"flag":true}})
  );
  assert_eq!(draft.created_at.unwrap().as_secs(), 0);
}
