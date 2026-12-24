//! Run with `cargo run --locked --example recovery`. Only loopback traffic.
//! A bounded store can recover its current page after losing insert records.

use applecider::{
  Filter,
  relay::{WebSocketPool, WebSocketRelayFactory},
  sdk::{ReadError, WebSocketClient},
  store::{EventStore, Timeline},
  streams::{Capacity, StreamError},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::io::Write;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

async fn snapshot(
  client: &WebSocketClient,
  filter: &Filter,
  size: Capacity,
) -> std::result::Result<Timeline, ReadError> {
  match client.timeline(filter, size).await {
    // Queue one local read within the demo deadline. Keep the ordered reader.
    Err(ReadError::Busy) => client
      .observe(filter.clone(), size)
      .next()
      .await
      .ok_or(ReadError::Ended)?,
    result => result,
  }
}

async fn read(
  client: &WebSocketClient,
  pool: &WebSocketPool,
  url: &str,
  output: &mut impl Write,
) -> Result<()> {
  let size = Capacity::new(2)?;
  let filter = Filter::default();
  let mut inserts = client.watch_inserts().await?;
  let mut page = client.timeline(&filter, size).await?;
  let mut unresolved = false;

  // Wait for the whole batch before polling a reader with two slots.
  let report = client
    .refresh(&pool.relay(url)?, filter.clone(), Duration::from_secs(5))
    .await?;
  if !report.is_complete() || report.accepted != 3 {
    return Err(format!("unexpected batch: {report:?}").into());
  }

  // The fixture sends exactly three inserts. A live reader would keep polling.
  while let Some(item) = inserts.next().await {
    match item {
      Err(StreamError::Lagged { missed }) => {
        unresolved = true;
        writeln!(output, "overwritten store changes {missed}")?;
        page = snapshot(client, &filter, size).await?;
      }
      Ok(change) => {
        // Emit ordered evidence even when the page already includes this commit.
        writeln!(output, "insert {} {}", change.revision, change.id)?;
        if change.revision > page.revision {
          page = snapshot(client, &filter, size).await?;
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
  Ok(())
}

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
  let (client, driver) = WebSocketClient::open(store, Capacity::new(1)?, || 1000);
  let (pool, network) = WebSocketPool::new(WebSocketRelayFactory, Default::default())?;
  let owner = tokio::spawn(driver);
  let transport = tokio::spawn(network);
  let run = async { tokio::try_join!(read(&client, &pool, &url, output), reply(listener)) };
  let result = tokio::time::timeout(Duration::from_secs(10), run).await;
  client.shutdown();
  pool.shutdown();
  let (stopped, drained) = tokio::join!(owner, transport);
  if stopped.is_err() {
    eprintln!("store driver failed during shutdown");
  }
  if !matches!(drained, Ok(Ok(_))) {
    eprintln!("relay driver failed during shutdown");
  }
  result??;
  stopped?;
  drained??;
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
  use applecider::{Event, VerifiedEvent};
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
    let mut pending = Box::pin(snapshot(&client, &filter, size));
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
