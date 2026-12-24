//! Run with `cargo run --locked --example recovery`. Only loopback traffic.
//! A bounded store can recover its current page after losing insert records.

use applecider::{
  Filter,
  client::FetchLimits,
  relay::ReadRelayFactory,
  sdk::ReadSession,
  store::EventStore,
  streams::{Capacity, StreamError},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::io::Write;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

// One finite reply using the signed notes from the public history trace.
async fn reply(listener: TcpListener) -> Result<()> {
  let mut socket = accept_async(listener.accept().await?.0).await?;
  let request = socket.next().await.ok_or("missing REQ")??;
  let req: Value = serde_json::from_str(request.to_text()?)?;
  let notes: Vec<Value> =
    serde_json::from_str(include_str!("../tests/profile_trace/sdk/history.json"))?;
  for note in notes.iter().take(3) {
    socket
      .send(Message::text(json!(["EVENT", req[1], note]).to_string()))
      .await?;
  }
  socket
    .send(Message::text(json!(["EOSE", req[1]]).to_string()))
    .await?;
  // Keep the connection alive until the client finishes its request.
  socket.next().await.transpose()?;
  Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
  demo(&mut std::io::stdout()).await
}

async fn demo(output: &mut impl Write) -> Result<()> {
  let listener = TcpListener::bind("127.0.0.1:0").await?;
  let url = format!("ws://{}/", listener.local_addr()?);
  let mut store = EventStore::new().with_event_capacity(Capacity::new(2)?);
  store.set_change_capacity(2)?;
  let (session, relay) = ReadSession::open(
    ReadRelayFactory::loopback(),
    &url,
    store,
    Capacity::new(1)?,
    || 1000,
  )?;
  let client = session.client();
  let read = async {
    let size = Capacity::new(2)?;
    let filter = Filter::default();
    let mut inserts = client.watch_inserts().await?;
    let mut page = client.timeline(&filter, size).await?;
    let mut unresolved = false;

    // Wait for the whole batch before polling a reader with two slots.
    let limits = FetchLimits {
      candidates_per_relay: 3,
      total_candidates: 3,
      total_event_bytes: 4096,
    };
    let batch = client
      .history(&relay, filter.clone(), Capacity::new(3)?)
      .next_page_bounded(Duration::from_secs(5), limits)
      .await?
      .ok_or("missing history page")?;
    if !batch.fetch.report.is_clean() || batch.fetch.report.accepted != 3 {
      return Err(format!("unexpected batch: {batch:?}").into());
    }

    // The fixture sends exactly three inserts. A live reader would keep polling.
    while let Some(item) = inserts.next().await {
      match item {
        Err(StreamError::Lagged { missed }) => {
          unresolved = true;
          writeln!(output, "overwritten store changes {missed}")?;
          page = client.timeline_when_ready(&filter, size).await?;
        }
        Ok(change) => {
          // Emit ordered evidence even when the page already includes this commit.
          writeln!(output, "insert {} {}", change.revision, change.id)?;
          if change.revision > page.revision {
            page = client.timeline_when_ready(&filter, size).await?;
          }
          if change.revision == 3 {
            break;
          }
        }
      }
    }
    drop(inserts);
    writeln!(
      output,
      "view {} rows at {}, history unresolved {unresolved}",
      page.events.len(),
      page.revision
    )?;
    Ok::<_, Box<dyn std::error::Error>>(())
  };
  let run = async { tokio::try_join!(read, reply(listener)) };
  let result = tokio::time::timeout(Duration::from_secs(10), run).await;
  let end = session.shutdown().await;
  let stopped = end.shutdown.inspect_err(|e| eprintln!("{e}"));
  result??;
  stopped?;
  Ok(())
}

#[tokio::test]
async fn rebuilt_view_keeps_gap_and_queued_inserts() {
  let notes: Vec<Value> =
    serde_json::from_str(include_str!("../tests/profile_trace/sdk/history.json")).unwrap();
  let mut output = Vec::new();
  demo(&mut output).await.unwrap();
  assert_eq!(
    String::from_utf8(output).unwrap(),
    format!(
      "overwritten store changes 1\ninsert 2 {}\ninsert 3 {}\nview 2 rows at 3, history unresolved true\n",
      notes[1]["id"].as_str().unwrap(),
      notes[2]["id"].as_str().unwrap()
    )
  );
}

#[tokio::test]
async fn busy_rebuild_preserves_the_page_until_a_snapshot_succeeds() {
  use applecider::{
    Event, VerifiedEvent,
    sdk::{ReadError, WebSocketClient},
  };
  use futures_util::FutureExt;

  let size = Capacity::new(2).unwrap();
  // Exclude the newest note and leave three matches for a two-row page.
  let filter = Filter {
    until: Some(103),
    ..Filter::default()
  };
  let notes: Vec<Event> =
    serde_json::from_str(include_str!("../tests/profile_trace/sdk/history.json")).unwrap();
  for stop in [false, true] {
    let mut store = EventStore::new();
    let mut page = store.timeline(&filter, size);
    for event in &notes[..4] {
      let note = VerifiedEvent::try_from(event.clone()).unwrap();
      store.insert(note, None, 1000);
    }
    let (client, driver) = WebSocketClient::open(store, size, || 1000);

    // Keep the driver unpolled until the command queue is full.
    for _ in 0..32 {
      assert!(client.timeline(&filter, size).now_or_never().is_none());
    }
    assert!(matches!(
      client.timeline(&filter, size).now_or_never(),
      Some(Err(ReadError::Busy))
    ));
    let mut pending = Box::pin(client.timeline_when_ready(&filter, size));
    assert!(pending.as_mut().now_or_never().is_none());
    assert_eq!(page.revision, 0);
    if stop {
      client.shutdown();
    }
    let owner = tokio::spawn(driver);
    let result = tokio::time::timeout(Duration::from_secs(1), pending)
      .await
      .unwrap();
    client.shutdown();
    let store = owner.await.unwrap();
    assert_eq!(store.revision(), 4);
    if stop {
      assert!(matches!(result, Err(ReadError::Ended)));
    } else {
      page = result.unwrap();
      assert_eq!(page.events.len(), 2);
      assert_eq!(page.events[0].as_event().id, notes[1].id);
      assert_eq!(page.events[1].as_event().id, notes[2].id);
    }
    assert_eq!(page.revision, if stop { 0 } else { 4 });
  }
}
