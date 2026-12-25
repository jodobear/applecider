use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::time::{Instant, timeout_at};
use tokio_tungstenite::{accept_async, tungstenite::Message};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
  let notes: Vec<Value> = serde_json::from_str(include_str!("history.json"))?;
  let author: Value = serde_json::from_str(include_str!("events.json"))?;
  let mode = std::env::args().nth(1);
  if mode.as_deref() == Some("cache") {
    println!("{}", notes[2]);
    return Ok(());
  }
  let listener = TcpListener::bind("127.0.0.1:0").await?;
  println!("ws://{}/", listener.local_addr()?);
  tokio::time::timeout(
    Duration::from_secs(60),
    serve(listener, &notes, &author, mode.as_deref()),
  )
  .await?
}

async fn serve(
  listener: TcpListener,
  notes: &[Value],
  author: &Value,
  mode: Option<&str>,
) -> Result<()> {
  let mut socket = accept_async(listener.accept().await?.0).await?;
  let request = socket.next().await.ok_or("missing REQ")??;
  let req: Value = serde_json::from_str(request.to_text()?)?;
  if req != json!(["REQ", req[1], {"kinds":[1],"limit":3}]) || !req[1].is_string() {
    return Err("expected a three-note REQ".into());
  }
  if mode == Some("partial") {
    socket
      .send(Message::text(
        json!(["EVENT", req[1], notes[1]]).to_string(),
      ))
      .await?;
  }
  if mode == Some("refused") {
    socket
      .send(Message::text(
        json!(["CLOSED", req[1], "blocked: fixture"]).to_string(),
      ))
      .await?;
  }
  if matches!(mode, Some("silent" | "partial" | "refused")) {
    let frame = socket.next().await.transpose()?;
    if mode == Some("refused") && frame.as_ref().is_none_or(Message::is_close) {
      return Ok(());
    }
    let frame = frame.ok_or("missing notes CLOSE")?;
    let close: Value = serde_json::from_str(frame.to_text()?)?;
    if close != json!(["CLOSE", req[1]]) {
      return Err("expected only the notes CLOSE before EOSE".into());
    }
    if let Some(frame) = socket.next().await
      && !frame?.is_close()
    {
      return Err("unexpected request after notes CLOSE".into());
    }
    return Ok(());
  }
  if matches!(
    mode,
    Some("live" | "initial" | "immediate" | "profile" | "closed" | "broken")
  ) {
    if matches!(mode, Some("initial" | "immediate")) {
      socket
        .send(Message::text(
          json!(["EVENT", req[1], notes[1]]).to_string(),
        ))
        .await?;
    }
    let update = Message::text(json!(["EVENT", req[1], notes[0]]).to_string());
    socket
      .feed(Message::text(json!(["EOSE", req[1]]).to_string()))
      .await?;
    if mode == Some("immediate") {
      socket.feed(update.clone()).await?;
    }
    // The reader can't start its one-second refresh before EOSE.
    let eose = Instant::now();
    socket.flush().await?;
    let request = socket.next().await.ok_or("missing profile REQ")??;
    let profile: Value = serde_json::from_str(request.to_text()?)?;
    let cached = if matches!(mode, Some("profile" | "broken")) {
      &author["NOTE_60"]
    } else {
      &notes[2]
    };
    let expected = json!({"kinds":[0],"authors":[cached["pubkey"]],"limit":1});
    if profile != json!(["REQ", profile[1], expected])
      || !profile[1].is_string()
      || profile[1] == req[1]
    {
      return Err("expected a separate profile REQ".into());
    }
    if mode != Some("immediate") {
      socket.send(update).await?;
    }
    if mode == Some("broken") {
      socket
        .send(Message::text(
          json!(["EVENT", profile[1], author["BROKEN_43"]]).to_string(),
        ))
        .await?;
    }
    // Don't add time spent delivering the REQ to the reader's deadline.
    let pending_until = match mode {
      Some("profile" | "closed") => Instant::now() + Duration::from_millis(250),
      _ => eose + Duration::from_millis(900),
    };
    if timeout_at(pending_until, socket.next()).await.is_ok() {
      return Err("connection or request ended during pending profile refresh".into());
    }
    if mode == Some("profile") {
      socket
        .send(Message::text(
          json!(["EVENT", profile[1], author["LOW_42"]]).to_string(),
        ))
        .await?;
      socket
        .send(Message::text(json!(["EOSE", profile[1]]).to_string()))
        .await?;
    } else if mode == Some("closed") {
      socket
        .send(Message::text(
          json!(["CLOSED", req[1], "blocked: fixture"]).to_string(),
        ))
        .await?;
    }
    // Shutdown can deliver the two CLOSEs in either order.
    while let Some(frame) = socket.next().await {
      let frame = frame?;
      if frame.is_close() {
        socket.flush().await?;
        break;
      }
      let close: Value = serde_json::from_str(frame.to_text()?)?;
      if close != json!(["CLOSE", profile[1]]) && close != json!(["CLOSE", req[1]]) {
        return Err("unexpected request after profile refresh".into());
      }
    }
    return Ok(());
  }
  if mode == Some("forged") {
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
