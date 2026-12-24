use applecider::{
  Event,
  relay::{PoolConfig, RelayConfig, RelayIdentity},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

pub(super) fn destination(peer: &TcpListener) -> RelayIdentity {
  RelayIdentity::try_new(format!("ws://{}", peer.local_addr().unwrap())).unwrap()
}

pub(super) fn policy() -> PoolConfig {
  PoolConfig::default()
    .with_retry_attempts(0)
    .with_relay_config(RelayConfig {
      publish_timeout: Duration::from_millis(750),
      ..RelayConfig::default()
    })
}

// A peer checks the exact EVENT and rejects any second EVENT on this connection.
pub(super) async fn peer(listener: &TcpListener, expected: &Event, accepted: Option<bool>) {
  let (io, _) = listener.accept().await.unwrap();
  let mut ws = accept_async(io).await.unwrap();
  let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
  assert_eq!(
    serde_json::from_str::<Value>(&frame).unwrap(),
    json!(["EVENT", expected])
  );
  if let Some(accepted) = accepted {
    ws.send(Message::text(
      json!(["OK", expected.id, accepted, "loopback reply"]).to_string(),
    ))
    .await
    .unwrap();
  }
  assert!(matches!(
    ws.next().await,
    None | Some(Ok(Message::Close(_)))
  ));
}
