use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
  let listener = TcpListener::bind("127.0.0.1:0").await?;
  println!("ws://{}/", listener.local_addr()?);
  tokio::time::timeout(Duration::from_secs(60), serve(listener)).await?
}

async fn serve(listener: TcpListener) -> Result<()> {
  let mut socket = accept_async(listener.accept().await?.0).await?;
  let request = socket.next().await.ok_or("missing REQ")??;
  let req: Value = serde_json::from_str(request.to_text()?)?;
  if req != json!(["REQ", req[1], {"kinds":[1],"limit":3}]) || !req[1].is_string() {
    return Err("expected a three-note REQ".into());
  }
  let notes: Vec<Value> = serde_json::from_str(include_str!("history.json"))?;
  if std::env::args().nth(1).as_deref() == Some("forged") {
    let mut changed = notes[0].clone();
    changed["content"] = json!("edited");
    socket
      .send(Message::text(json!(["EVENT", req[1], changed]).to_string()))
      .await?;
  }
  for i in [2, 0, 1] {
    socket
      .send(Message::text(
        json!(["EVENT", req[1], notes[i]]).to_string(),
      ))
      .await?;
  }
  socket
    .send(Message::text(json!(["EOSE", req[1]]).to_string()))
    .await?;
  socket.next().await.transpose()?;
  Ok(())
}
