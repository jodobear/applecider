//! Preview a feed or mention route using a caller's own ordered relay set.
use applecider::{
  relay::RelayIdentity,
  sdk::{RelayPurpose, RouteError, WebSocketClient, relay_list_filter},
  store::EventStore,
  streams::Capacity,
};
use nostr::key::PublicKey;
use serde_json::json;

#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::{Event, VerifiedEvent};
}
use fixtures::{NOW, signed};

fn peer(name: &str) -> RelayIdentity {
  RelayIdentity::try_new(format!("wss://{name}.example/")).unwrap()
}

#[tokio::test]
async fn routes_intersect_host_order_and_direction_without_expanding_demand() {
  let list = signed(
    3,
    10002,
    45,
    &[
      &["r", "wss://denied.example"],
      &["r", "wss://read.example", "read"],
      &["r", "wss://write.example", "write"],
      &["r", "wss://BOTH.example:443/"],
      &["other", "wss://other.example"],
    ],
    "",
  );
  let author: PublicKey = list.as_event().pubkey.parse().unwrap();
  assert_eq!(
    serde_json::to_value(relay_list_filter(author)).unwrap(),
    json!({"authors":[list.as_event().pubkey],"kinds":[10002],"limit":1})
  );
  let mut store = EventStore::new();
  store.insert(list.clone(), Some(peer("other")), NOW);
  store.insert(
    signed(1, 10002, 46, &[&["r", "wss://other.example"]], ""),
    None,
    NOW,
  );
  store.insert(
    signed(3, 1, 47, &[&["r", "wss://other.example"]], ""),
    None,
    NOW,
  );
  let one = Capacity::new(1).unwrap();
  let (client, driver) = WebSocketClient::open(store, one, || NOW);
  let task = tokio::spawn(driver);
  let allowed = ["other", "both", "both", "write", "read"].map(peer);
  for (purpose, second) in [
    (RelayPurpose::AuthorPosts, "write"),
    (RelayPurpose::Mentions, "read"),
  ] {
    let routes = client
      .relay_routes(
        author,
        45..=45,
        purpose,
        &allowed,
        Capacity::new(3).unwrap(),
      )
      .await
      .unwrap()
      .unwrap();
    assert_eq!(routes.list_id, list.as_event().id);
    assert_eq!(routes.revision, 3);
    assert_eq!(routes.relays, [peer("both"), peer(second)]);
    assert_eq!(routes.omitted, 1);
    let limited = client
      .relay_routes(author, 0..=NOW, purpose, &allowed, one)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(limited.relays, [peer("both")]);
    assert_eq!(limited.omitted, 2);
    let mut reversed = allowed.clone();
    reversed.reverse();
    let first = client
      .relay_routes(author, 45..=45, purpose, &reversed, one)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(first.relays, [peer(second)]);
    assert_eq!(first.omitted, 2);
    let denied = client
      .relay_routes(author, 0..=NOW, purpose, &[], one)
      .await
      .unwrap()
      .unwrap();
    assert!(denied.relays.is_empty());
    assert_eq!(denied.omitted, 3);
  }
  client.shutdown();
  assert_eq!(task.await.unwrap().revision(), 3);
  let error = client
    .relay_routes(author, 0..=NOW, RelayPurpose::AuthorPosts, &allowed, one)
    .await
    .unwrap_err();
  assert!(matches!(error, RouteError::Read(_)));
  let cause = std::error::Error::source(&error).unwrap();
  assert!(!cause.to_string().is_empty());
  assert_eq!(error.to_string(), cause.to_string());
}

#[tokio::test]
async fn a_bad_winning_relay_list_never_falls_back() {
  let good = signed(3, 10002, 45, &[&["r", "wss://old.example"]], "");
  let author = good.as_event().pubkey.parse().unwrap();
  let one = Capacity::new(1).unwrap();
  for tags in [
    vec![&["r"][..]],
    vec![&["r", "https://bad.example"]],
    vec![&["r", "wss://old.example", "other"]],
    vec![&["r", "wss://old.example", "read", "write"]],
    vec![
      &["r", "wss://old.example", "read"],
      &["r", "wss://OLD.example/", "write"],
    ],
    vec![&["r", "wss://old.example"], &["r", "wss://old.example"]],
  ] {
    let mut store = EventStore::new();
    store.insert(good.clone(), None, NOW);
    let bad = signed(3, 10002, 46, &tags, "");
    store.insert(bad.clone(), None, NOW);
    let (client, driver) = WebSocketClient::open(store, one, || NOW);
    let task = tokio::spawn(driver);
    let allowed = [peer("old")];
    let routes =
      |range| client.relay_routes(author, range, RelayPurpose::AuthorPosts, &allowed, one);
    assert!(matches!(
      routes(0..=NOW).await,
      Err(RouteError::Malformed { list_id, index })
        if list_id == bad.as_event().id && index == tags.len() - 1
    ));
    for range in [47..=NOW, 0..=45] {
      assert!(matches!(
        routes(range).await,
        Err(RouteError::OutsideWindow { list_id, created_at: 46 })
          if list_id == bad.as_event().id
      ));
    }
    client.shutdown();
    assert_eq!(task.await.unwrap().len(), 2);
  }
}

#[tokio::test]
async fn equal_second_lists_keep_one_winner_and_missing_differs_from_empty() {
  let mut lists = [
    signed(3, 10002, 45, &[&["r", "wss://a.example"]], ""),
    signed(3, 10002, 45, &[&["r", "wss://b.example"]], ""),
  ];
  lists.sort_by_key(|row| row.as_event().id.clone());
  let author = lists[0].as_event().pubkey.parse().unwrap();
  let winning = RelayIdentity::try_new(&lists[0].as_event().tags[0][1]).unwrap();
  let empty = signed(1, 10002, 45, &[], "");
  let other = empty.as_event().pubkey.parse().unwrap();
  let missing = fixtures::ALICE.parse().unwrap();
  let cap = Capacity::new(2).unwrap();
  for order in [[0, 1], [1, 0]] {
    let mut store = EventStore::new();
    for i in order {
      store.insert(lists[i].clone(), None, NOW);
    }
    store.insert(empty.clone(), None, NOW);
    let (client, driver) = WebSocketClient::open(store, cap, || NOW);
    let task = tokio::spawn(driver);
    let allowed = [peer("a"), peer("b")];
    let routes = |key| client.relay_routes(key, 0..=NOW, RelayPurpose::AuthorPosts, &allowed, cap);
    assert!(routes(missing).await.unwrap().is_none());
    let none = routes(other).await.unwrap().unwrap();
    assert!(none.relays.is_empty());
    assert_eq!(none.omitted, 0);
    let actual = routes(author).await.unwrap().unwrap();
    assert_eq!(actual.list_id, lists[0].as_event().id);
    assert_eq!(actual.relays.as_slice(), std::slice::from_ref(&winning));
    client.shutdown();
    task.await.unwrap();
  }
}

#[tokio::test]
async fn too_new_valid_list_does_not_restore_a_stale_destination() {
  let older = signed(3, 10002, 45, &[&["r", "wss://a.example"]], "");
  let later = signed(3, 10002, 60, &[&["r", "wss://b.example"]], "");
  let author = older.as_event().pubkey.parse().unwrap();
  let one = Capacity::new(1).unwrap();
  let mut store = EventStore::new();
  store.insert(older, None, NOW);
  store.insert(later.clone(), None, NOW);
  let (client, driver) = WebSocketClient::open(store, one, || NOW);
  let task = tokio::spawn(driver);
  let result = client
    .relay_routes(
      author,
      45..=59,
      RelayPurpose::AuthorPosts,
      &[peer("a")],
      one,
    )
    .await;
  assert!(matches!(
    result,
    Err(RouteError::OutsideWindow { list_id, created_at: 60 })
      if list_id == later.as_event().id
  ));
  client.shutdown();
  assert_eq!(task.await.unwrap().len(), 2);
}
