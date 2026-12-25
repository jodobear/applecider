//! Run with `cargo run --locked --example bounded_signer`. All peers use loopback.
//! The host owns the signing key. Only its public identity enters the session.
mod loopback;

use applecider::{
  Event,
  event::note_draft,
  relay::WebSocketRelayFactory,
  sdk::{AccountSession, Attempt, Publication},
  streams::Capacity,
};
use loopback::{destination, peer, policy};
use nostr::{
  event::{AsyncSignEvent, UnsignedEvent},
  key::Keys,
};
use std::{io::Write, time::Duration};
use tokio::net::TcpListener;

async fn sign(
  signer: &impl AsyncSignEvent,
  draft: &UnsignedEvent,
) -> Result<Event, Box<dyn std::error::Error>> {
  let signed = signer.sign_event_async(draft.clone()).await?;
  Ok(serde_json::from_value(serde_json::to_value(signed)?)?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  tokio::time::timeout(Duration::from_secs(8), demo())
    .await
    .expect("bounded demo")
}

async fn demo() -> Result<(), Box<dyn std::error::Error>> {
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
  let reporting = report_publications(&destinations, reports, std::io::stdout(), std::io::stderr());
  for listener in &peers {
    assert!(
      tokio::time::timeout(Duration::from_millis(20), listener.accept())
        .await
        .is_err()
    );
  }
  session.revoke();
  reporting?;
  Ok(())
}

// Results follow input order, including destinations with no network demand.
fn report_publications<P, E>(
  destinations: &[applecider::relay::RelayIdentity],
  reports: Vec<Publication<P, E>>,
  mut out: impl Write,
  mut errors: impl Write,
) -> std::io::Result<()> {
  let mut failed = false;
  // Try both streams for every relay, retaining the first write error.
  let mut output = Ok(());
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
    output = output.and(writeln!(out, "{destination:?}: {status}"));
    if let Err(error) = report.retirement {
      failed = true;
      output = output.and(writeln!(
        errors,
        "{destination:?}: driver retirement failed: {error}"
      ));
    }
  }
  output?;
  if failed {
    return Err(std::io::Error::other(
      "publication driver retirement failed",
    ));
  }
  Ok(())
}

#[cfg(test)]
mod tests;
