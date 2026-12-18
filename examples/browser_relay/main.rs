//! Loopback-only scripted peer for the browser portability probe.
use applecider::Event;
use applecider::relay::{ClientMessage, RelayMessage, decode_client_message};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;

mod event {
  pub use applecider::{Event, VerifiedEvent};
}

// Published signed fixtures; no signing authority or public relay traffic.
#[allow(dead_code)]
#[path = "../../src/fixtures.rs"]
mod fixtures;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  let listener = TcpListener::bind("127.0.0.1:18765").await?;
  println!("ws://127.0.0.1:18765");
  loop {
    let (tcp, _) = listener.accept().await?;
    tokio::spawn(async move {
      let Ok(mut socket) = tokio_tungstenite::accept_async(tcp).await else {
        return;
      };
      while let Some(Ok(message)) = socket.next().await {
        let Ok(raw) = message.into_text() else {
          continue;
        };
        let Ok(ClientMessage::Req { id, .. }) = decode_client_message(&raw) else {
          continue;
        };
        let json = if id == "browser-0" {
          fixtures::OLD_41
        } else {
          fixtures::LOW_42
        };
        let event: Event = serde_json::from_str(json).unwrap();
        let mut invalid = event.clone();
        invalid.content.push_str("tampered");
        // Wrong subscription and author, then invalid signature, precede valid
        // delivery. The browser must reject each before admitting the winner.
        let mut replies = vec![
          RelayMessage::Event {
            id: match id.as_str() {
              "browser-1" => "browser-0",
              "browser-3" => "browser-2",
              _ => "stale-generation",
            }
            .into(),
            event: serde_json::from_str(fixtures::BROKEN_43).unwrap(),
          },
          RelayMessage::Event {
            id: id.clone(),
            event: serde_json::from_str(fixtures::BOB_50).unwrap(),
          },
          RelayMessage::Event {
            id: id.clone(),
            event: invalid,
          },
          RelayMessage::Event {
            id: id.clone(),
            event,
          },
          RelayMessage::Eose { id: id.clone() },
        ];
        if id == "browser-0" {
          replies.push(RelayMessage::Event {
            id: id.clone(),
            event: serde_json::from_str(fixtures::HIGH_42).unwrap(),
          });
        }
        for reply in replies {
          if socket.send(reply.to_json().unwrap().into()).await.is_err() {
            return;
          }
        }
        if id == "browser-2" {
          let _ = socket.close(None).await;
          return;
        }
      }
    });
  }
}
