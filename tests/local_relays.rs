//! Tests against real relays on this machine. They are ignored by default;
//! start the relays first, then run them on their own:
//!
//! ```sh
//! docker compose -f dev/relays/compose.yaml up -d --wait
//! cargo test --locked --test local_relays -- --ignored
//! ```
//!
//! Every start of the relays begins with empty databases, and the tests can
//! run again without a restart.

use futures_util::StreamExt;
use rustic_applesauce::Filter;
use rustic_applesauce::client::fetch_into;
use rustic_applesauce::relay::{PoolConfig, PublishAck, RelayPool, WebSocketRelayFactory};
use rustic_applesauce::store::EventStore;
use std::future::pending;
use std::time::Duration;

// The unit-test fixtures, read through the public API. This file uses a subset.
#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use rustic_applesauce::event::{Event, VerifiedEvent};
}
use fixtures::{ALICE, HIGH_42, LOW_42, NOW, OLD_41, event, id};

/// strfry and nostr-rs-relay, as started by `dev/relays/compose.yaml`.
const RELAYS: [&str; 2] = ["ws://127.0.0.1:7777/", "ws://127.0.0.1:7778/"];

fn install_crypto() {
  // A second install in the same process fails harmlessly.
  let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

#[tokio::test]
#[ignore = "needs the relays in dev/relays/compose.yaml"]
async fn both_relay_implementations_store_and_return_signed_profiles() {
  install_crypto();
  let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let driver = tokio::spawn(driver);
  let relays: Vec<_> = RELAYS.iter().map(|url| pool.relay(url).unwrap()).collect();

  // Kind 0 is replaceable, so each relay keeps only the newer profile it was
  // given. Each gets a different newer one; only the store sees both.
  let published: [&[&str]; 2] = [&[OLD_41, HIGH_42], &[OLD_41, LOW_42]];
  for (relay, events) in relays.iter().zip(published) {
    for json in events {
      let publish = relay.publish_with_timeout(event(json), Duration::from_secs(5));
      let ack = publish.activate().next().await.unwrap();
      let ack = ack.unwrap_or_else(|error| panic!("{}: {error}", relay.identity()));
      // A rerun finds the events already there. NIP-01 prefixes say so.
      let PublishAck { accepted, message } = &ack;
      let known = message.starts_with("duplicate:") || message.starts_with("replaced:");
      assert!(*accepted || known, "{}: {ack:?}", relay.identity());
    }
  }

  let mut store = EventStore::new();
  let filter: Filter =
    serde_json::from_value(serde_json::json!({ "authors": [ALICE], "kinds": [0] })).unwrap();
  let timeout = Duration::from_secs(5);
  let reports = fetch_into(&mut store, &relays, &[filter], timeout, NOW, pending()).await;

  for report in &reports {
    assert!(report.is_complete(), "{}: {:?}", report.relay, report.end);
    assert_eq!(
      (report.accepted, report.invalid),
      (1, 0),
      "{}",
      report.relay
    );
  }
  let current = store.profile(ALICE).unwrap().current().unwrap();
  assert_eq!(current.as_event().id, id(LOW_42));
  assert_eq!(store.len(), 2);
  for (relay, json) in relays.iter().zip([HIGH_42, LOW_42]) {
    let seen_on = store.seen_on(&id(json)).unwrap();
    assert!(seen_on.iter().eq([relay.identity()]), "{seen_on:?}");
  }

  pool.shutdown();
  driver.await.unwrap().unwrap();
}
