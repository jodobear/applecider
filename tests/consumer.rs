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
    tokio::time::timeout(Duration::from_secs(4), self.1.recv())
      .await
      .expect("consumer output stalled")
      .expect("consumer stopped early")
  }

  async fn finish(&mut self, success: bool, case: impl std::fmt::Debug) {
    while self.0.try_wait().unwrap().is_none() {
      tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let status = self.0.wait().unwrap();
    let code = status.code().expect("consumer terminated by signal");
    assert_eq!(code == 0, success, "{case:?} unexpected exit ({code})");
    assert_eq!(self.1.recv().await, None, "{case:?} unexpected output");
  }
}

// A fast failing child can exit before accept wins. Connections remain queued.
async fn no_connection(listener: &TcpListener, reason: &str) {
  assert!(
    tokio::time::timeout(Duration::from_millis(50), listener.accept())
      .await
      .is_err(),
    "{reason}"
  );
}

type Socket = WebSocketStream<TcpStream>;
async fn request(socket: &mut Socket, live: Option<&str>) -> (String, Value) {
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
    return (id.to_owned(), wire[2].clone());
  }
}

async fn history_request(socket: &mut Socket, live: &str, until: u64) -> (String, Filter) {
  let (sub, filter) = request(socket, Some(live)).await;
  assert_ne!(sub, live);
  assert_eq!(
    filter,
    json!({"kinds":[1],"since":98,"until":until,"limit":7})
  );
  (sub, serde_json::from_value(filter).unwrap())
}

// A single-author metadata refresh may ask for only the latest event.
fn profile_request(filter: &Value, author: &str) -> bool {
  *filter == json!({"kinds":[0],"authors":[author]})
    || *filter == json!({"kinds":[0],"authors":[author],"limit":1})
}

#[test]
fn profile_refresh_accepts_only_the_optional_latest_event_hint() {
  let author = event(NOTE_60).pubkey;
  let exact = json!({"kinds":[0],"authors":[author]});
  assert!(profile_request(&exact, &author));
  let mut limited = exact.clone();
  limited["limit"] = json!(1);
  assert!(profile_request(&limited, &author));
  for (field, value) in [
    ("limit", json!(0)),
    ("limit", json!(2)),
    ("limit", Value::Null),
    ("kinds", json!([1])),
    ("authors", json!([event(CAROL_NOTE_2100).pubkey])),
    ("since", json!(0)),
    ("until", Value::Null),
  ] {
    let mut request = exact.clone();
    request[field] = value;
    assert!(!profile_request(&request, &author), "{request}");
  }
}

async fn send(socket: &mut Socket, message: Value) {
  socket
    .send(Message::text(message.to_string()))
    .await
    .unwrap();
}

#[derive(Debug)]
enum HistoryReply {
  Capped(usize),
  Closed,
  ForgedThenEose,
}

async fn exercise(history: HistoryReply) {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let mut probe = Probe::start(&listener, &event(NOTE_60));
  assert_eq!(probe.line().await, format!("cached {}", id(NOTE_60)));
  let mut socket = accept_async(listener.accept().await.unwrap().0)
    .await
    .unwrap();
  let (live, filter) = request(&mut socket, None).await;
  assert_eq!(filter, json!({"kinds":[1]}));
  send(&mut socket, json!(["EOSE", live])).await;
  let (profile, filter) = request(&mut socket, Some(&live)).await;
  let refresh_started = tokio::time::Instant::now();
  assert_ne!(profile, live);
  assert!(profile_request(&filter, &event(NOTE_60).pubkey), "{filter}");
  let mut fake = event(CAROL_NOTE_2100);
  fake.content.clear();
  send(&mut socket, json!(["EVENT", live, fake])).await;
  // Same ID as the valid duplicate. Observe rejection before sending it.
  assert!(
    tokio::time::timeout(Duration::from_millis(150), probe.1.recv())
      .await
      .is_err(),
    "consumer emitted output for forged live input"
  );
  send(&mut socket, json!(["EVENT", live, event(CAROL_NOTE_2100)])).await;
  assert_eq!(probe.line().await, format!("live {}", id(CAROL_NOTE_2100)));
  if matches!(history, HistoryReply::Capped(5)) {
    assert_eq!(probe.line().await, "timeout");
    // Allow local scheduling/transport delay between starting the request
    // and observing REQ, but reject an immediate fabricated timeout.
    assert!(
      refresh_started.elapsed() >= Duration::from_millis(1800),
      "consumer reported timeout before the request deadline"
    );
  } else {
    // Only settle the refresh after the app has printed a live update.
    send(&mut socket, json!(["EOSE", profile])).await;
  }
  let mut notes: Vec<Event> =
    serde_json::from_str(include_str!("profile_trace/sdk/history.json")).unwrap();
  let HistoryReply::Capped(first_cap) = history else {
    let (sub, _) = history_request(&mut socket, &live, 105).await;
    if matches!(history, HistoryReply::Closed) {
      send(&mut socket, json!(["CLOSED", sub, "blocked"])).await;
    } else {
      // A valid row can commit before a rejected copy interrupts the page.
      send(&mut socket, json!(["EVENT", sub, notes[0]])).await;
      notes[0].content.clear();
      send(&mut socket, json!(["EVENT", sub, notes[0]])).await;
      send(&mut socket, json!(["EOSE", sub])).await;
    }
    // Keep the relay available so a disconnect cannot mask an unwanted retry.
    while let Some(frame) = socket.next().await {
      let frame = frame.unwrap();
      if frame.is_close() {
        break;
      }
      if frame.is_text() || frame.is_binary() {
        let wire: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(wire[0], "CLOSE", "unexpected work after interrupted page");
      }
    }
    probe.finish(false, history).await;
    no_connection(&listener, "reconnected after interrupted page").await;
    return;
  };
  notes.sort_by_key(|row| (std::cmp::Reverse(row.created_at), row.id.clone()));
  let mut expected = vec![event(NOTE_60), event(CAROL_NOTE_2100)];
  // Expected inclusive bounds for this fixture. The small relay leaves one
  // tie behind. Both traversals conservatively flag the last second.
  let (bounds, gaps): (&[u64], &[u64]) = match first_cap {
    5 => (&[105, 100, 99, 99, 98], &[100, 99]),
    7 => (&[105, 99, 98], &[99]),
    _ => unreachable!(),
  };
  for (i, until) in bounds.iter().enumerate() {
    let (sub, filter) = history_request(&mut socket, &live, *until).await;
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
  expected.sort_by_key(|row| (std::cmp::Reverse(row.created_at), row.id.clone()));
  expected.dedup_by_key(|e| e.id.clone());
  let ids: Vec<_> = expected.iter().map(|e| e.id.as_str()).collect();
  assert_eq!(probe.line().await, format!("feed {}", ids.join(" ")));
  drop(socket);
  probe.finish(true, history).await;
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
      biased;
      _ = listener.accept() => panic!("contacted relay with invalid input"),
      _ = probe.finish(false, "invalid cache") => {}
    }
    no_connection(&listener, "contacted relay with invalid input").await;
    exercise(HistoryReply::Capped(5)).await;
    exercise(HistoryReply::Capped(7)).await;
    exercise(HistoryReply::Closed).await;
    exercise(HistoryReply::ForgedThenEose).await;
  })
  .await
  .expect("consumer stalled");
}

#[test]
fn check_rejects_another_checkout_before_building() {
  let project = std::env::temp_dir().join(format!("consumer-path-control-{}", std::process::id()));
  std::fs::create_dir_all(project.join("src")).unwrap();
  std::fs::write(
    project.join("Cargo.toml"),
    "[package]\nname = \"applecider\"\nversion = \"0.0.0\"\nedition = \"2024\"\n",
  )
  .unwrap();
  std::fs::write(project.join("src/lib.rs"), "").unwrap();
  let lock = Command::new("cargo")
    .args(["generate-lockfile", "--offline", "--manifest-path"])
    .arg(project.join("Cargo.toml"))
    .output()
    .unwrap();
  assert!(lock.status.success());
  let output = Command::new(concat!(env!("CARGO_MANIFEST_DIR"), "/dev/consumer"))
    .arg("check")
    .arg(&project)
    .output()
    .unwrap();
  std::fs::remove_dir_all(project).unwrap();
  assert!(!output.status.success());
  assert!(String::from_utf8_lossy(&output.stderr).contains("dependency differs"));
}

#[cfg(unix)]
#[test]
#[ignore = "needs a passing FEED_PROBE binary; runs rejection controls"]
fn evaluator_rejects_flawed_consumers() {
  use std::os::unix::fs::PermissionsExt;
  let baseline = std::env::var_os("FEED_PROBE").expect("use a passing consumer binary");
  let project = std::env::temp_dir().join(format!("consumer-controls-{}", std::process::id()));
  std::fs::create_dir_all(&project).unwrap();
  let wrapper = project.join("probe");
  std::fs::write(
    &wrapper,
    r#"#!/usr/bin/env python3
import json, os, pathlib, socket, subprocess, sys
from urllib.parse import urlparse
mode = os.environ['CONSUMER_FLAW']
data = sys.stdin.buffer.read()
invalid = not json.loads(data)['content']
if mode in ('premature-timeout', 'forged-eose-success') and not invalid:
    counter = pathlib.Path(os.environ['CONSUMER_COUNTER'])
    count = int(counter.read_text()) if counter.exists() else 0
    counter.write_text(str(count + 1))
    # Valid inputs run capped pages twice, then CLOSED, then forgery + EOSE.
    if mode == 'forged-eose-success' and count == 3:
        mode = 'interrupted-success'
    elif count:
        mode = 'positive'
if mode == 'invalid-network' and invalid:
    url = urlparse(sys.argv[1])
    socket.create_connection((url.hostname, url.port)).close()
p = subprocess.Popen([os.environ['CONSUMER_BASELINE'], sys.argv[1]],
                     stdin=subprocess.PIPE, stdout=subprocess.PIPE)
p.stdin.write(data)
p.stdin.close()
for line in p.stdout:
    if mode == 'missing-gap' and line.startswith(b'gap '):
        continue
    if mode in ('missing-timeout', 'premature-timeout') and line == b'timeout\n':
        continue
    if mode == 'forged-live' and line.startswith(b'live '):
        continue
    sys.stdout.buffer.write(line)
    sys.stdout.buffer.flush()
    if mode == 'premature-timeout' and line.startswith(b'live '):
        print('timeout', flush=True)
    if mode == 'forged-live' and line.startswith(b'cached '):
        print('live ' + os.environ['CONSUMER_LIVE_ID'], flush=True)
code = p.wait()
sys.exit(0 if mode == 'interrupted-success' and not invalid else code)
"#,
  )
  .unwrap();
  std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o700)).unwrap();
  let positive = Command::new(std::env::current_exe().unwrap())
    .args(["--ignored", "--exact", "public_feed", "--nocapture"])
    .output()
    .unwrap();
  std::fs::write(project.join("positive.log"), &positive.stdout).unwrap();
  assert!(
    positive.status.success(),
    "baseline consumer must pass first"
  );
  for flaw in [
    "invalid-network",
    "forged-live",
    "missing-gap",
    "missing-timeout",
    "premature-timeout",
    "interrupted-success",
    "forged-eose-success",
  ] {
    let output = Command::new(std::env::current_exe().unwrap())
      .args(["--ignored", "--exact", "public_feed", "--nocapture"])
      .env("FEED_PROBE", &wrapper)
      .env("CONSUMER_BASELINE", &baseline)
      .env("CONSUMER_FLAW", flaw)
      .env("CONSUMER_LIVE_ID", id(CAROL_NOTE_2100))
      .env("CONSUMER_COUNTER", project.join(format!("{flaw}.count")))
      .output()
      .unwrap();
    let mut log = output.stdout.clone();
    log.extend_from_slice(&output.stderr);
    std::fs::write(project.join(format!("{flaw}.log")), log).unwrap();
    assert!(!output.status.success(), "evaluator accepted {flaw}");
    assert!(String::from_utf8_lossy(&output.stdout).contains("public_feed ... FAILED"));
    if flaw == "forged-eose-success" {
      assert!(String::from_utf8_lossy(&output.stderr).contains("ForgedThenEose unexpected exit"));
    }
  }
}

#[cfg(unix)]
#[test]
fn cargo_paths_override_is_checked_before_build() {
  use std::os::unix::fs::PermissionsExt;
  let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
  let scratch = std::env::temp_dir().join(format!("consumer-cargo-config-{}", std::process::id()));
  let project = scratch.join("project");
  let foreign = scratch.join("other-applecider");
  let bin = scratch.join("bin");
  for directory in [
    project.join("src"),
    project.join(".cargo"),
    foreign.join("src"),
    bin.clone(),
  ] {
    std::fs::create_dir_all(directory).unwrap();
  }
  std::fs::copy(root.join("Cargo.toml"), foreign.join("Cargo.toml")).unwrap();
  std::fs::write(foreign.join("src/lib.rs"), "").unwrap();
  std::fs::write(project.join("src/main.rs"), "fn main() {}\n").unwrap();
  std::fs::write(project.join("Cargo.toml"), format!(
    "[package]\nname = \"feed-probe\"\nversion = \"0.0.0\"\nedition = \"2024\"\n[dependencies]\napplecider = {{ path = {} }}\n",
    json!(root.to_str().unwrap())
  )).unwrap();
  let lock = Command::new(env!("CARGO"))
    .current_dir(&project)
    .args(["generate-lockfile", "--offline"])
    .output()
    .unwrap();
  assert!(
    lock.status.success(),
    "{}",
    String::from_utf8_lossy(&lock.stderr)
  );
  // Run real offline metadata. Intercept only build to prove whether the
  // guard permitted compilation, without rebuilding every dependency.
  let cargo = bin.join("cargo");
  std::fs::write(
    &cargo,
    r#"#!/bin/sh
if [ "$1" = build ]; then
  pwd > "$CONSUMER_BUILD_MARKER"
  printf '%s\n' "$@" > "$CONSUMER_BUILD_MARKER.args"
  exit 1
fi
exec "$CONSUMER_REAL_CARGO" "$@"
"#,
  )
  .unwrap();
  std::fs::set_permissions(&cargo, std::fs::Permissions::from_mode(0o700)).unwrap();
  let marker = scratch.join("build-cwd");
  let path = std::env::join_paths(
    std::iter::once(bin).chain(std::env::split_paths(&std::env::var_os("PATH").unwrap())),
  )
  .unwrap();
  for (dependency, rejected) in [(foreign.as_path(), true), (root, false)] {
    std::fs::write(
      project.join(".cargo/config.toml"),
      format!(
        "paths = {}\n[build]\ntarget = \"wasm32-unknown-unknown\"\n",
        json!([dependency])
      ),
    )
    .unwrap();
    let output = Command::new(root.join("dev/consumer"))
      .current_dir(root)
      .arg("check")
      .arg(&project)
      .env("PATH", &path)
      .env("CONSUMER_REAL_CARGO", env!("CARGO"))
      .env("CONSUMER_BUILD_MARKER", &marker)
      .output()
      .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let evidence = std::path::PathBuf::from(
      stdout
        .lines()
        .find_map(|line| line.strip_prefix("Evidence "))
        .unwrap(),
    );
    assert!(!output.status.success());
    assert_eq!(
      marker.exists(),
      !rejected,
      "{}",
      String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value =
      serde_json::from_slice(&std::fs::read(evidence.join("metadata.json")).unwrap())
        .unwrap_or_else(|error| panic!("{error}: {}", String::from_utf8_lossy(&output.stderr)));
    let actual = metadata["packages"]
      .as_array()
      .unwrap()
      .iter()
      .find(|p| p["name"] == "applecider")
      .unwrap();
    let expected = dependency.join("Cargo.toml").canonicalize().unwrap();
    assert_eq!(actual["manifest_path"], json!(expected));
    assert_eq!(
      std::fs::read_to_string(evidence.join("dependency"))
        .unwrap()
        .trim(),
      expected.to_str().unwrap()
    );
    assert_eq!(evidence.join("build-attempts").exists(), !rejected);
    assert_eq!(
      std::fs::read_to_string(evidence.join("evaluator")).unwrap(),
      "not run\n"
    );
    if rejected {
      assert!(String::from_utf8_lossy(&output.stderr).contains("dependency differs"));
    } else {
      let target = std::fs::read_to_string(evidence.join("target")).unwrap();
      let args = std::fs::read_to_string(marker.with_extension("args")).unwrap();
      assert!(args.contains(&format!("--target\n{}\n", target.trim())));
      assert!(!target.trim().starts_with("wasm32"));
      assert_eq!(
        std::fs::read_to_string(&marker).unwrap().trim(),
        project.to_str().unwrap()
      );
    }
  }
  std::fs::remove_file(&marker).unwrap();
  std::fs::write(project.join(".cargo/config.toml"), "paths = [").unwrap();
  let output = Command::new(root.join("dev/consumer"))
    .current_dir(root)
    .arg("check")
    .arg(&project)
    .env("PATH", &path)
    .env("CONSUMER_REAL_CARGO", env!("CARGO"))
    .env("CONSUMER_BUILD_MARKER", &marker)
    .output()
    .unwrap();
  assert!(!output.status.success());
  assert!(!marker.exists());
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(
    stderr.contains("Offline consumer metadata failed"),
    "{stderr}"
  );
  assert!(stderr.contains("config.toml"), "{stderr}");
  std::fs::remove_dir_all(scratch).unwrap();
}
