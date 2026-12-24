//! Run with `cargo run --locked --example bounded_signer`. All peers use loopback.
//! The host owns the signing key. Only its public identity enters the session.
mod loopback;

use applecider::{
  Event,
  event::note_draft,
  relay::WebSocketRelayFactory,
  sdk::{AccountSession, Attempt},
  streams::Capacity,
};
use loopback::{destination, peer, policy};
use nostr::{
  event::{AsyncSignEvent, UnsignedEvent},
  key::Keys,
};
use std::time::Duration;
use tokio::net::TcpListener;

async fn sign(
  signer: &impl AsyncSignEvent,
  draft: &UnsignedEvent,
) -> Result<Event, Box<dyn std::error::Error>> {
  let signed = signer.sign_event_async(draft.clone()).await?;
  Ok(serde_json::from_value(serde_json::to_value(signed)?)?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
  tokio::time::timeout(Duration::from_secs(8), demo())
    .await
    .expect("bounded demo");
}

async fn demo() {
  let signer = Keys::generate();
  let session = AccountSession::new(signer.public_key(), Capacity::new(5).unwrap());
  let draft = note_draft(signer.public_key(), 60, "Hello from loopback");
  // This host approves the fixed demo note. An interactive host asks the user.
  println!("Review draft: {draft:?}");
  let approved = draft.clone();
  // A timeout drops a pending future. It cannot interrupt synchronous signing
  // or cancel a request already sent to an external signer.
  let event = tokio::time::timeout(
    Duration::from_secs(2),
    session.sign(
      &draft,
      |candidate| candidate == &approved,
      async |request| sign(&signer, request).await,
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
    peer(&peers[0], event.as_event(), Some(true)),
    peer(&peers[1], event.as_event(), Some(false)),
    peer(&peers[2], event.as_event(), None),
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
    let status = match report.outcome {
      Attempt::Accepted(_) => "accepted",
      Attempt::Rejected(_) => "rejected",
      Attempt::Unknown(_) => "delivery unknown",
      Attempt::Unsent(_) => "unsent",
      Attempt::Denied => "denied",
      Attempt::Setup(_) => "setup failed",
      _ => "unrecognized outcome",
    };
    println!("{destination:?}: {status}");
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
