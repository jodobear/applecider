//! Run with `cargo run --example bounded_signer`. Uses loopback peers only.
//! Host supplies signing and approval. No keys, signer protocol or durable grants.
//! Production hosts must persist intent before dispatch and own signer deadlines.
use applecider::{
  Event,
  event::note_draft,
  relay::{PoolConfig, RelayConfig, RelayIdentity, WebSocketRelayFactory},
  sdk::{AccountSession, Attempt},
  streams::Capacity,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

// Recorded host response for this exact draft. Never create or store a private key.
const SIGNED: &str = r#"{"id":"e70d4db4b3711c26dbed7b7c10dd2710c490b02a8cd4c82f88d4508f117fbd08","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":60,"kind":1,"tags":[],"content":"not a profile","sig":"ce7ce8f2eeec8e95a682144bffef3389627977548e73f8eebe603b21e0b3d2224ac86f6b5c73c9d3ab8fa00deb26d7c100f27287307033460659dc1188e4fecc"}"#;

fn host_reply() -> Event {
  serde_json::from_str(SIGNED).expect("recorded host event")
}

fn account() -> AccountSession {
  AccountSession::new(
    host_reply().pubkey.parse().expect("recorded public key"),
    Capacity::new(5).expect("nonzero destination budget"),
  )
}

fn destination(peer: &TcpListener) -> RelayIdentity {
  RelayIdentity::try_new(format!("ws://{}", peer.local_addr().unwrap())).unwrap()
}

fn policy() -> PoolConfig {
  PoolConfig::default()
    .with_retry_attempts(0)
    .with_relay_config(RelayConfig {
      publish_timeout: Duration::from_millis(750),
      ..RelayConfig::default()
    })
}

// A peer checks the exact EVENT and rejects any second EVENT on this connection.
async fn peer(listener: &TcpListener, accepted: Option<bool>) {
  let (io, _) = listener.accept().await.unwrap();
  let mut ws = accept_async(io).await.unwrap();
  let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
  let event: Value = serde_json::from_str(SIGNED).unwrap();
  assert_eq!(
    serde_json::from_str::<Value>(&frame).unwrap(),
    json!(["EVENT", event])
  );
  if let Some(accepted) = accepted {
    ws.send(Message::text(
      json!(["OK", event["id"], accepted, "loopback reply"]).to_string(),
    ))
    .await
    .unwrap();
  }
  assert!(matches!(
    ws.next().await,
    None | Some(Ok(Message::Close(_)))
  ));
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
  tokio::time::timeout(Duration::from_secs(8), demo())
    .await
    .expect("bounded demo");
}

async fn demo() {
  let session = account();
  let draft = note_draft(host_reply().pubkey.parse().unwrap(), 60, "not a profile");
  // Review every signed field. Freeze the approved value before invoking the host.
  println!("Review draft: {draft:?}");
  let approved = draft.clone();
  let event = tokio::time::timeout(
    Duration::from_secs(2),
    session.sign(
      &draft,
      |candidate| candidate == &approved,
      async |_| Ok::<_, std::io::Error>(host_reply()),
    ),
  )
  .await
  .expect("host signer deadline")
  .expect("host reply matches approved draft and verifies");

  let mut peers = Vec::new();
  for _ in 0..5 {
    peers.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
  }
  let destinations: Vec<_> = peers.iter().map(destination).collect();
  let config = policy();
  // Fifth destination is denied. Fourth fails before WebSocket admission.
  // Record intent here in a real host. Never auto-resend an unknown result.
  let (reports, (), (), (), _) = tokio::join!(
    session.publish_once(
      &event,
      &destinations,
      &WebSocketRelayFactory,
      &config,
      |signed, relay| signed.as_event().id == event.as_event().id && relay != &destinations[4]
    ),
    peer(&peers[0], Some(true)),
    peer(&peers[1], Some(false)),
    peer(&peers[2], None),
    async {
      drop(peers[3].accept().await.unwrap());
    }
  );
  let reports = reports.unwrap();
  assert!(matches!(reports[0].outcome, Attempt::Accepted(_)));
  assert!(matches!(reports[1].outcome, Attempt::Rejected(_)));
  assert!(matches!(reports[2].outcome, Attempt::Unknown(_)));
  assert!(matches!(reports[3].outcome, Attempt::Unsent(_)));
  assert!(matches!(reports[4].outcome, Attempt::Denied));
  // Results follow input order, including destinations with no network demand.
  for (destination, report) in destinations.iter().zip(reports) {
    println!("{destination:?}: {:?}", report.outcome);
    report.retirement.expect("driver retired");
  }
  for listener in &peers {
    assert!(
      tokio::time::timeout(Duration::from_millis(20), listener.accept())
        .await
        .is_err()
    );
  }
  session.revoke();
}

#[cfg(test)]
mod tests;
