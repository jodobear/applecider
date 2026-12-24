//! Actual profile example processes against owned loopback peers.
//! Build the example first and pass PROFILE_EXAMPLE; see docs/TESTING.md.

use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::{Value, json};
use std::cell::Cell;
use std::io::{self, BufRead, BufReader, Read};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, MutexGuard, mpsc, oneshot};
use tokio_tungstenite::{
  WebSocketStream, accept_async,
  tungstenite::{Error, Message, error::ProtocolError},
};

#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::event::{Event, VerifiedEvent};
}
use fixtures::{ALICE, LOW_42, OLD_41, id};

const LIMIT: Duration = Duration::from_secs(20);

type Phase = Cell<&'static str>;

async fn bounded(work: impl AsyncFnOnce(&Phase)) {
  let phase = Phase::new("waiting for profile process");
  if tokio::time::timeout(LIMIT, work(&phase)).await.is_err() {
    panic!(
      "profile process case exceeded watchdog ({LIMIT:?}) while {}",
      phase.get()
    );
  }
}

#[tokio::test(start_paused = true)]
#[should_panic(
  expected = "profile process case exceeded watchdog (20s) while sending update EVENT"
)]
async fn watchdog_reports_pending_phase_at_shared_deadline() {
  bounded(async |phase| {
    // Each wait fits on its own. The case has one deadline.
    phase.set("waiting for first profile");
    tokio::time::sleep(Duration::from_secs(11)).await;
    phase.set("sending update EVENT");
    tokio::time::sleep(Duration::from_secs(11)).await;
  })
  .await;
}

// A sibling fork can keep a pipe reader alive until exec, even with CLOEXEC.
// One successful update write would leave the follower waiting for another event.
static SPAWN: Mutex<()> = Mutex::const_new(());

enum Stdout {
  Capture,
  CloseAfterFirstLine,
}

struct ProfileProcess {
  child: Child,
  lines: mpsc::UnboundedReceiver<String>,
  stdout: Option<oneshot::Receiver<io::Result<String>>>,
  stdout_text: Option<String>,
  stderr: oneshot::Receiver<io::Result<String>>,
  readers: Vec<JoinHandle<()>>,
}

struct Output {
  status: ExitStatus,
  lines: Vec<Value>,
  stderr: String,
}

impl ProfileProcess {
  async fn capture(args: &[String]) -> Self {
    Self::spawn(args, Stdout::Capture, &SPAWN.lock().await)
  }

  fn spawn(args: &[String], mode: Stdout, _guard: &MutexGuard<'_, ()>) -> Self {
    let executable = std::env::var_os("PROFILE_EXAMPLE")
      .expect("PROFILE_EXAMPLE must name the built profile example");
    assert!(
      PathBuf::from(&executable).is_file(),
      "PROFILE_EXAMPLE is not a file"
    );
    let mut child = Command::new(executable)
      .args(args)
      .stdin(Stdio::null())
      .stdout(Stdio::piped())
      .stderr(Stdio::piped())
      .spawn()
      .expect("start built profile example");
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let (send_line, lines) = mpsc::unbounded_channel();
    let (send_stdout, stdout_done) = oneshot::channel();
    let stdout_reader = std::thread::spawn(move || {
      let result = (|| {
        let mut reader = BufReader::new(stdout);
        let mut captured = String::new();
        loop {
          let mut line = String::new();
          if reader.read_line(&mut line)? == 0 {
            break;
          }
          captured.push_str(&line);
          if matches!(mode, Stdout::CloseAfterFirstLine) {
            // Closing the actual pipe precedes the test's update barrier.
            drop(reader);
            let _ = send_line.send(line);
            return Ok(captured);
          }
          let _ = send_line.send(line);
        }
        Ok(captured)
      })();
      let _ = send_stdout.send(result);
    });
    let (send_stderr, stderr_done) = oneshot::channel();
    let stderr_reader = std::thread::spawn(move || {
      let mut text = String::new();
      let result = BufReader::new(stderr)
        .read_to_string(&mut text)
        .map(|_| text);
      let _ = send_stderr.send(result);
    });
    Self {
      child,
      lines,
      stdout: Some(stdout_done),
      stdout_text: None,
      stderr: stderr_done,
      readers: vec![stdout_reader, stderr_reader],
    }
  }

  async fn profile(&mut self, expected: Option<&str>) {
    loop {
      let line = self
        .lines
        .recv()
        .await
        .expect("stdout ended before expected profile");
      let value: Value = serde_json::from_str(&line).expect("stdout must contain JSON lines only");
      if value["type"] == "profile" && value["id"].as_str() == expected {
        return;
      }
    }
  }

  async fn stdout_finished(&mut self) {
    self.stdout_text = Some(
      self
        .stdout
        .take()
        .expect("stdout completion consumed once")
        .await
        .expect("stdout reader completion")
        .unwrap(),
    );
  }

  async fn finish(mut self) -> Output {
    let status = loop {
      if let Some(status) = self.child.try_wait().unwrap() {
        break status;
      }
      // Poll process completion only; startup uses socket/output barriers.
      tokio::time::sleep(Duration::from_millis(10)).await;
    };
    if self.stdout.is_some() {
      self.stdout_finished().await;
    }
    let stdout = self.stdout_text.take().unwrap();
    let stderr = (&mut self.stderr)
      .await
      .expect("stderr reader completion")
      .unwrap();
    for reader in self.readers.drain(..) {
      reader.join().unwrap();
    }
    let lines = stdout
      .lines()
      .map(|line| {
        let value: Value = serde_json::from_str(line).expect("stdout must contain JSON lines only");
        assert!(
          matches!(value["type"].as_str(), Some("profile" | "relay")),
          "unexpected stdout data: {value}"
        );
        if value["type"] == "profile" {
          assert_eq!(value["pubkey"], ALICE);
        }
        value
      })
      .collect();
    Output {
      status,
      lines,
      stderr,
    }
  }
}

impl Drop for ProfileProcess {
  fn drop(&mut self) {
    // Also runs when a case panics or its watchdog cancels the future.
    let _ = self.child.kill();
    let _ = self.child.wait();
    for reader in self.readers.drain(..) {
      let _ = reader.join();
    }
  }
}

struct ImportFile(PathBuf);
impl ImportFile {
  fn new() -> Self {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let directory = std::env::temp_dir().join(format!(
      "applecider-profile-cli-{}-{}",
      std::process::id(),
      NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&directory).unwrap();
    let file = Self(directory);
    std::fs::write(
      file.0.join("events.jsonl"),
      format!("{OLD_41}\nnot json\n{LOW_42}\n"),
    )
    .unwrap();
    file
  }
  fn argument(&self) -> String {
    format!("--import={}", self.0.join("events.jsonl").display())
  }
}
impl Drop for ImportFile {
  fn drop(&mut self) {
    let _ = std::fs::remove_dir_all(&self.0);
  }
}

async fn listener() -> TcpListener {
  TcpListener::bind("127.0.0.1:0").await.unwrap()
}
fn relay_argument(listener: &TcpListener) -> String {
  format!("--relay=ws://{}/", listener.local_addr().unwrap())
}
fn args(command: &str, options: &[String]) -> Vec<String> {
  [vec![command.into(), ALICE.into()], options.to_vec()].concat()
}

struct Peer {
  listener: TcpListener,
  socket: WebSocketStream<TcpStream>,
  subscription: String,
}
impl Peer {
  async fn accept(listener: TcpListener, phase: &Phase) -> Self {
    phase.set("waiting for relay connection");
    let (stream, _) = listener.accept().await.unwrap();
    phase.set("waiting for WebSocket handshake");
    let mut socket = accept_async(stream).await.unwrap();
    phase.set("waiting for relay REQ");
    let frame = socket.next().await.unwrap().unwrap();
    phase.set("exchanging relay messages");
    let request: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(request[0], "REQ");
    assert_eq!(request.as_array().unwrap().len(), 3);
    assert_eq!(request[2]["authors"], json!([ALICE]));
    assert_eq!(request[2]["kinds"], json!([0]));
    Self {
      listener,
      socket,
      subscription: request[1].as_str().unwrap().into(),
    }
  }
  async fn event(&mut self, event: &str) {
    let event: Value = serde_json::from_str(event).unwrap();
    self
      .socket
      .send(Message::Text(
        json!(["EVENT", self.subscription, event])
          .to_string()
          .into(),
      ))
      .await
      .unwrap();
  }
  async fn eose(&mut self) {
    self
      .socket
      .send(Message::Text(
        json!(["EOSE", self.subscription]).to_string().into(),
      ))
      .await
      .unwrap();
  }
  async fn drain(mut self) -> TcpListener {
    let mut closes = 0;
    loop {
      let frame = tokio::select! {
        extra = self.listener.accept() => panic!("unexpected additional connection: {extra:?}"),
        frame = self.socket.next() => frame,
      };
      match frame {
        Some(Ok(Message::Text(text))) => {
          let command: Value = serde_json::from_str(&text).unwrap();
          assert_eq!(
            command,
            json!(["CLOSE", self.subscription]),
            "unexpected late application write"
          );
          closes += 1;
          assert!(closes <= 1, "duplicate CLOSE");
        }
        Some(Ok(Message::Close(_))) => {
          // Acknowledge the close; continue to actual socket termination.
          let _ = self.socket.flush().await;
        }
        Some(Ok(Message::Ping(_))) => {
          self.socket.flush().await.unwrap();
        }
        Some(Ok(other)) => panic!("unexpected frame: {other:?}"),
        None | Some(Err(Error::ConnectionClosed | Error::AlreadyClosed)) => break,
        Some(Err(Error::Protocol(ProtocolError::ResetWithoutClosingHandshake))) => break,
        Some(Err(Error::Io(error))) if error.kind() == io::ErrorKind::ConnectionReset => break,
        Some(Err(error)) => panic!("peer read failed: {error}"),
      }
    }
    assert!(
      self.listener.accept().now_or_never().is_none(),
      "unexpected additional connection queued at EOF"
    );
    self.listener
  }
}

async fn finish(process: ProfileProcess, peer: Peer, phase: &Phase) -> Output {
  phase.set("waiting for process completion and peer EOF");
  let (output, listener) = tokio::join!(
    process
      .finish()
      .inspect(|_| phase.set("waiting for peer EOF")),
    peer
      .drain()
      .inspect(|_| phase.set("waiting for process completion")),
  );
  // Retain the listener after socket EOF until the child has exited, so a
  // late reconnect cannot disappear behind a refused connection.
  assert!(
    listener.accept().now_or_never().is_none(),
    "unexpected additional connection queued before process exit"
  );
  output
}
fn check(output: &Output, code: i32) {
  assert_eq!(
    output.status.code(),
    Some(code),
    "stderr: {}",
    output.stderr
  );
}
fn profile(output: &Output) -> &Value {
  output
    .lines
    .iter()
    .rev()
    .find(|line| line["type"] == "profile")
    .unwrap()
}
fn report(output: &Output) -> &Value {
  let reports: Vec<_> = output
    .lines
    .iter()
    .filter(|line| line["type"] == "relay")
    .collect();
  assert_eq!(reports.len(), 1);
  reports[0]
}

#[tokio::test]
#[ignore = "requires built profile example"]
async fn read_import() {
  bounded(async |_| {
    let file = ImportFile::new();
    let output = ProfileProcess::capture(&args("read", &[file.argument()]))
      .await
      .finish()
      .await;
    check(&output, 0);
    assert_eq!(output.lines.len(), 1);
    assert_eq!(profile(&output)["id"], id(LOW_42));
    assert_eq!(profile(&output)["content"]["name"], "alice-x");
    assert_eq!(profile(&output)["seen_on"], json!([]));
    assert!(output.stderr.contains("line 2: not an event"));
    assert!(
      output
        .stderr
        .contains("2 stored, 0 repeated, 0 refused by the store, 1 rejected")
    );
    let missing = format!("--import={}", file.0.join("missing").display());
    let output = ProfileProcess::capture(&args("read", &[missing]))
      .await
      .finish()
      .await;
    check(&output, 1);
    assert!(output.lines.is_empty());
    assert!(output.stderr.contains("cannot open"));
  })
  .await;
}

#[tokio::test]
#[ignore = "requires built profile example"]
async fn fetch_success() {
  bounded(async |phase| {
    let listener = listener().await;
    let process = ProfileProcess::capture(&args("fetch", &[relay_argument(&listener)])).await;
    let mut peer = Peer::accept(listener, phase).await;
    peer.event(OLD_41).await;
    peer.eose().await;
    let output = finish(process, peer, phase).await;
    check(&output, 0);
    assert_eq!(output.lines.len(), 2);
    assert_eq!(profile(&output)["id"], id(OLD_41));
    assert_eq!(report(&output)["accepted"], 1);
    assert_eq!(report(&output)["end"], "eose");
    assert_eq!(report(&output)["complete"], true);
    assert_eq!(
      profile(&output)["seen_on"],
      json!([report(&output)["relay"]])
    );
    assert!(output.stderr.is_empty(), "{}", output.stderr);
  })
  .await;
}

#[tokio::test]
#[ignore = "requires built profile example"]
async fn partial_timeout() {
  bounded(async |phase| {
    let listener = listener().await;
    let process = ProfileProcess::capture(&args(
      "fetch",
      &[relay_argument(&listener), "--timeout=1".into()],
    ))
    .await;
    let mut peer = Peer::accept(listener, phase).await;
    peer.event(OLD_41).await;
    let output = finish(process, peer, phase).await;
    check(&output, 2);
    assert_eq!(output.lines.len(), 2);
    assert_eq!(profile(&output)["id"], id(OLD_41));
    assert_eq!(report(&output)["accepted"], 1);
    assert_eq!(report(&output)["complete"], false);
    assert_eq!(report(&output)["end"], "failed");
    assert!(
      report(&output)["reason"]
        .as_str()
        .unwrap()
        .contains("timed out")
    );
    assert!(output.stderr.is_empty(), "{}", output.stderr);
  })
  .await;
}

#[tokio::test]
#[ignore = "requires built profile example"]
async fn follow_update_after_eose() {
  bounded(async |phase| {
    let listener = listener().await;
    let mut process = ProfileProcess::capture(&args(
      "follow",
      &[relay_argument(&listener), "--seconds=5".into()],
    ))
    .await;
    let mut peer = Peer::accept(listener, phase).await;
    peer.event(OLD_41).await;
    peer.eose().await;
    phase.set("waiting for profile after EOSE");
    process.profile(Some(&id(OLD_41))).await;
    phase.set("sending update EVENT");
    peer.event(LOW_42).await;
    phase.set("waiting for updated profile");
    process.profile(Some(&id(LOW_42))).await;
    let output = finish(process, peer, phase).await;
    check(&output, 0);
    assert_eq!(profile(&output)["id"], id(LOW_42));
    assert_eq!(
      profile(&output)["seen_on"],
      json!([report(&output)["relay"]])
    );
    assert_eq!(report(&output)["accepted"], 2);
    assert_eq!(report(&output)["end"], "eose");
    assert_eq!(report(&output)["complete"], true);
    assert!(output.stderr.is_empty(), "{}", output.stderr);
  })
  .await;
}

#[tokio::test]
#[ignore = "requires built profile example"]
async fn repeated_canonical_url() {
  bounded(async |phase| {
    let listener = listener().await;
    let first = relay_argument(&listener);
    let second = first.replacen("ws://", "WS://", 1) + "/";
    let process = ProfileProcess::capture(&args("fetch", &[first, second])).await;
    let mut peer = Peer::accept(listener, phase).await;
    peer.eose().await;
    let output = finish(process, peer, phase).await;
    check(&output, 0);
    assert_eq!(output.lines.len(), 2);
    assert_eq!(report(&output)["end"], "eose");
    assert_eq!(report(&output)["accepted"], 0);
    assert_eq!(
      output.stderr,
      "relay argument 2: same relay as argument 1, asking it once\n"
    );
  })
  .await;
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "requires built profile example"]
async fn ctrl_c() {
  bounded(async |phase| {
    let listener = listener().await;
    // Reserve both launches before the fetch deadline starts.
    let launches = SPAWN.lock().await;
    let process = ProfileProcess::spawn(
      &args("fetch", &[relay_argument(&listener)]),
      Stdout::Capture,
      &launches,
    );
    // Withholding replies after REQ also keeps the stop listener active.
    let peer = Peer::accept(listener, phase).await;
    let status = Command::new("kill")
      .args(["-s", "INT", &process.child.id().to_string()])
      .status()
      .unwrap();
    drop(launches);
    assert!(status.success());
    let output = finish(process, peer, phase).await;
    check(&output, 2);
    assert_eq!(output.lines.len(), 2);
    assert_eq!(profile(&output)["id"], Value::Null);
    assert_eq!(report(&output)["end"], Value::Null);
    assert_eq!(report(&output)["complete"], false);
    assert_eq!(report(&output)["accepted"], 0);
    assert_eq!(output.stderr, "interrupted\n");
  })
  .await;
}

#[tokio::test]
#[ignore = "requires built profile example"]
async fn credentials_rejected_without_connection() {
  bounded(async |_| {
    let listener = listener().await;
    let bad = format!("--relay=ws://user:SECRET@{}/", listener.local_addr().unwrap());
    let process = ProfileProcess::capture(&args("fetch", &[relay_argument(&listener), bad])).await;
    let output = tokio::select! {
      output = process.finish() => output,
      connection = listener.accept() => panic!("rejected input acquired network demand: {connection:?}"),
    };
    assert!(listener.accept().now_or_never().is_none(), "rejected input left a queued connection");
    check(&output, 1);
    assert!(output.lines.is_empty());
    assert_eq!(output.stderr, "relay argument 2: invalid relay identity: relay URL must not include credentials\n");
    assert!(!output.stderr.contains("SECRET"));
  }).await;
}

#[tokio::test]
#[ignore = "requires built profile example"]
async fn closed_stdout() {
  bounded(async |phase| {
    let listener = listener().await;
    phase.set("waiting to isolate the stdout pipe");
    let pipe = SPAWN.lock().await;
    let mut process = ProfileProcess::spawn(
      &args("follow", &[relay_argument(&listener)]),
      Stdout::CloseAfterFirstLine,
      &pipe,
    );
    assert!(
      ProfileProcess::capture(&[]).now_or_never().is_none(),
      "sibling launch could inherit the reader"
    );
    let mut peer = Peer::accept(listener, phase).await;
    phase.set("waiting for first profile");
    process.profile(None).await;
    phase.set("waiting for stdout reader to confirm pipe closure");
    process.stdout_finished().await; // Explicit completion follows actual pipe drop.
    drop(pipe);
    phase.set("sending update EVENT");
    peer.event(OLD_41).await;
    let output = finish(process, peer, phase).await;
    check(&output, 0);
    assert_eq!(output.lines.len(), 1);
    assert_eq!(profile(&output)["id"], Value::Null);
    assert!(output.stderr.is_empty(), "{}", output.stderr);
  })
  .await;
}
