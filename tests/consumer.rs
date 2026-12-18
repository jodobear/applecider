//! Hidden checks for a public-docs-only consumer. Run with dev/consumer check.
use applecider::{Event, Filter};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::event::{Event, VerifiedEvent};
}
use fixtures::{CAROL_NOTE_2100, NOTE_60, event, id};

struct Probe(Child, mpsc::UnboundedReceiver<String>);

impl Drop for Probe {
  fn drop(&mut self) {
    let _ = self.0.kill();
    let _ = self.0.wait();
  }
}

impl Probe {
  fn start(listener: &TcpListener, cached: &Event) -> Self {
    let mut child = Command::new(std::env::var_os("FEED_PROBE").expect("use dev/consumer check"))
      .arg(format!("ws://{}/", listener.local_addr().unwrap()))
      .stdin(Stdio::piped())
      .stdout(Stdio::piped())
      .spawn()
      .unwrap();
    let stdout = BufReader::new(child.stdout.take().unwrap());
    let (tx, rx) = mpsc::unbounded_channel();
    std::thread::spawn(move || {
      for line in stdout.lines() {
        if tx.send(line.unwrap()).is_err() {
          break;
        }
      }
    });
    let mut probe = Self(child, rx);
    writeln!(probe.0.stdin.take().unwrap(), "{}", json!(cached)).unwrap();
    probe
  }

  async fn line(&mut self) -> String {
    self.1.recv().await.expect("consumer stopped early")
  }

  async fn finish(&mut self, success: bool) {
    while self.0.try_wait().unwrap().is_none() {
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(self.0.wait().unwrap().success(), success);
    assert_eq!(self.1.recv().await, None);
  }
}

type Socket = WebSocketStream<TcpStream>;
async fn request(socket: &mut Socket, live: Option<&str>) -> (String, Filter) {
  loop {
    let input = socket.next().await.unwrap().unwrap();
    if input.is_ping() {
      continue;
    }
    let wire: Value = serde_json::from_str(input.to_text().unwrap()).unwrap();
    let id = wire[1].as_str().unwrap();
    if wire[0] == "CLOSE" {
      assert_ne!(Some(id), live, "closed live feed during refresh");
      continue;
    }
    assert_eq!(wire[0], "REQ");
    assert_eq!(wire.as_array().unwrap().len(), 3);
    return (
      id.to_owned(),
      serde_json::from_value(wire[2].clone()).unwrap(),
    );
  }
}

async fn send(socket: &mut Socket, message: Value) {
  socket
    .send(Message::text(message.to_string()))
    .await
    .unwrap();
}

async fn exercise(first_cap: usize) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let mut probe = Probe::start(&listener, &event(NOTE_60));
  assert_eq!(probe.line().await, format!("cached {}", id(NOTE_60)));
  let mut socket = accept_async(listener.accept().await.unwrap().0)
    .await
    .unwrap();
  let (live, filter) = request(&mut socket, None).await;
  assert_eq!(json!(filter), json!({"kinds":[1]}));
  send(&mut socket, json!(["EOSE", live])).await;
  let (profile, filter) = request(&mut socket, Some(&live)).await;
  assert_ne!(profile, live);
  assert_eq!(
    json!(filter),
    json!({"kinds":[0],"authors":[event(NOTE_60).pubkey]})
  );
  let mut fake = event(CAROL_NOTE_2100);
  fake.content.clear();
  for row in [fake, event(CAROL_NOTE_2100)] {
    send(&mut socket, json!(["EVENT", live, row])).await;
  }
  assert_eq!(probe.line().await, format!("live {}", id(CAROL_NOTE_2100)));
  if first_cap == 5 {
    assert_eq!(probe.line().await, "timeout");
  } else {
    // Only settle the refresh after the app has printed a live update.
    send(&mut socket, json!(["EOSE", profile])).await;
  }
  if first_cap == 0 {
    let (sub, _) = request(&mut socket, Some(&live)).await;
    send(&mut socket, json!(["CLOSED", sub, "blocked"])).await;
    drop(socket);
    probe.finish(false).await;
    return;
  }
  let mut notes: Vec<Event> =
    serde_json::from_str(include_str!("profile_trace/sdk/history.json")).unwrap();
  notes.sort_by(applecider::compare_events_newest_first);
  let mut expected = vec![event(NOTE_60), event(CAROL_NOTE_2100)];
  // Expected inclusive bounds for this fixture. The small relay leaves one
  // tie behind. Both traversals conservatively flag the last second.
  let (bounds, gaps): (&[u64], &[u64]) = match first_cap {
    5 => (&[105, 100, 99, 99, 98], &[100, 99]),
    7 => (&[105, 99, 98], &[99]),
    _ => unreachable!(),
  };
  for (i, until) in bounds.iter().enumerate() {
    let (sub, filter) = request(&mut socket, Some(&live)).await;
    assert_ne!(sub, live);
    assert_eq!(
      json!(filter),
      json!({"kinds":[1],"since":98,"until":until,"limit":7})
    );
    let cap = if i == 0 { first_cap } else { 2 };
    for row in notes.iter().filter(|r| filter.matches(r)).take(cap) {
      send(&mut socket, json!(["EVENT", sub, row])).await;
      expected.push(row.clone());
    }
    send(&mut socket, json!(["EOSE", sub])).await;
  }
  for second in gaps {
    assert_eq!(probe.line().await, format!("gap {second}"));
  }
  expected.sort_by(applecider::compare_events_newest_first);
  expected.dedup_by_key(|e| e.id.clone());
  let ids: Vec<_> = expected.iter().map(|e| e.id.as_str()).collect();
  assert_eq!(probe.line().await, format!("feed {}", ids.join(" ")));
  drop(socket);
  probe.finish(true).await;
}

#[tokio::test]
#[ignore = "needs fresh consumer binary"]
async fn public_feed() {
  tokio::time::timeout(Duration::from_secs(25), async {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut forged = event(NOTE_60);
    forged.content.clear();
    let mut probe = Probe::start(&listener, &forged);
    tokio::select! {
      _ = listener.accept() => panic!("contacted relay with invalid input"),
      _ = probe.finish(false) => {}
    }
    exercise(5).await;
    exercise(7).await;
    exercise(0).await;
  })
  .await
  .expect("consumer stalled");
}
