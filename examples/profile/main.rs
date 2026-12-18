//! Reads one author's current profile from a file of signed events, fetches
//! it from relays, or follows it live.
//!
//! Data goes to stdout, one JSON object per line. Diagnostics go to stderr.

use futures_util::StreamExt;
use rustic_applesauce::client::{
  FetchEnd, FetchError, Reconnect, RelayFetch, fetch_into, follow_into,
};
use rustic_applesauce::event::VerifiedEvent;
use rustic_applesauce::profile::ProfileContent;
use rustic_applesauce::relay::{
  PoolConfig, PooledRelay, RelayFactory, RelayIdentity, RelayPool, TypedRelaySocket,
  WebSocketRelayFactory,
};
use rustic_applesauce::store::{EventStore, ProfileView};
use rustic_applesauce::streams::BoxStream;
use rustic_applesauce::{Event, Filter};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fmt::Display;
use std::fs::File;
use std::future::Future;
use std::io::{self, BufRead, BufReader, Write};
use std::pin::pin;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const USAGE: &str = "\
usage: cargo run --example profile -- <command> <pubkey> [options]

commands:
  read     print the current profile from imported events
  fetch    fetch from relays until each answers, its --timeout passes or
           Ctrl-C, then print the profile and one report per relay
  follow   print the profile whenever it changes until Ctrl-C or --seconds,
           then the profile with its relays and one report per relay; a burst
           of updates prints only the latest

options:
  --import=FILE    import signed events first, one JSON object per line
  --relay=URL      a relay to ask; repeat for more (fetch and follow)
  --timeout=SECS   how long each relay has to answer (fetch; default 10)
  --seconds=SECS   stop after this long (follow)
  --reconnect=N    reconnect a failed relay up to N times in a row, waiting
                   1s, then 2s, 4s and so on up to 60s; a relay that comes
                   back and sends its stored events starts over (follow;
                   default 0)

pubkey is lowercase hex. Exits with 1 for bad arguments, a bad relay URL or
an unreadable file, a signal-handler failure or a pool driver failure.
fetch and follow exit with 2 unless every relay finished:
for fetch, the relay sent all its stored events; for follow, it did that and
its subscription was still open at the end. If the reader of stdout goes
away, for example with | head, the command stops quietly at its next write
and exits with 0 after clean shutdown; follow writes only when the profile changes.";

#[derive(Debug, PartialEq, Eq)]
enum Command {
  Read,
  Fetch,
  Follow,
}

#[derive(Debug, PartialEq, Eq)]
struct Args {
  command: Command,
  pubkey: String,
  import: Option<String>,
  relays: Vec<String>,
  timeout: Duration,
  seconds: Option<u64>,
  reconnect: usize,
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Args, String> {
  let command = match args.next().as_deref() {
    Some("read") => Command::Read,
    Some("fetch") => Command::Fetch,
    Some("follow") => Command::Follow,
    Some(other) => return Err(format!("unknown command {other:?}")),
    None => return Err("missing command".into()),
  };
  let pubkey = args.next().ok_or("missing pubkey")?;
  if pubkey.starts_with("--") {
    return Err("the pubkey comes before the options".into());
  }
  let mut parsed = Args {
    command,
    pubkey,
    import: None,
    relays: Vec::new(),
    timeout: Duration::from_secs(10),
    seconds: None,
    reconnect: 0,
  };
  let mut given = std::collections::HashSet::new();
  for arg in args {
    let (name, value) = arg
      .split_once('=')
      .ok_or_else(|| format!("expected --name=value, got {arg:?}"))?;
    let seconds = || {
      value
        .parse::<u64>()
        .ok()
        .filter(|&seconds| seconds > 0)
        .ok_or_else(|| format!("{name} needs a positive whole number of seconds"))
    };
    if name != "--relay" && !given.insert(name.to_owned()) {
      return Err(format!("{name} given twice"));
    }
    let command = &parsed.command;
    match name {
      "--import" => parsed.import = Some(value.to_owned()),
      "--relay" if *command != Command::Read => parsed.relays.push(value.to_owned()),
      "--timeout" if *command == Command::Fetch => parsed.timeout = Duration::from_secs(seconds()?),
      "--seconds" if *command == Command::Follow => parsed.seconds = Some(seconds()?),
      "--reconnect" if *command == Command::Follow => {
        parsed.reconnect = value
          .parse()
          .map_err(|_| format!("{name} needs a whole number"))?;
      }
      "--relay" | "--timeout" | "--seconds" | "--reconnect" => {
        return Err(format!("{name} does not apply to this command"));
      }
      _ => return Err(format!("unknown option {name}")),
    }
  }
  if parsed.command != Command::Read && parsed.relays.is_empty() {
    return Err("fetch and follow need at least one --relay".into());
  }
  Ok(parsed)
}

#[tokio::main]
async fn main() -> ExitCode {
  // Select explicitly so dependency feature unification cannot make the
  // process-level provider ambiguous before the first TLS handshake.
  rustls::crypto::aws_lc_rs::default_provider()
    .install_default()
    .expect("install rustls aws-lc-rs crypto provider");

  let args = match parse_args(std::env::args().skip(1)) {
    Ok(args) => args,
    Err(error) => {
      eprintln!("{error}\n\n{USAGE}");
      return ExitCode::from(1);
    }
  };
  let mut store = EventStore::new();
  // Opening the watch first also checks the key.
  let Ok(watch) = store.watch_profile(&args.pubkey) else {
    eprintln!("pubkey must be 64 lowercase hex characters\n\n{USAGE}");
    return ExitCode::from(1);
  };
  if let Some(path) = &args.import {
    let file = match File::open(path) {
      Ok(file) => file,
      Err(error) => {
        eprintln!("cannot open {path}: {error}");
        return ExitCode::from(1);
      }
    };
    match import(&mut store, BufReader::new(file), now(), |line| {
      eprintln!("{path}: {line}")
    }) {
      Ok(counts) => eprintln!("{path}: {counts}"),
      Err(error) => {
        eprintln!("cannot read {path}: {error}");
        return ExitCode::from(1);
      }
    }
  }
  match args.command {
    Command::Read => exit_code(print_profile(&store, &args.pubkey).map(|()| true)),
    Command::Fetch | Command::Follow => {
      online(
        &args,
        store,
        watch,
        tokio::signal::ctrl_c(),
        tokio::signal::ctrl_c(),
      )
      .await
    }
  }
}

/// Runs a fetch or follow. The host owns the pool driver: it spawns it, stops
/// the pool when the work ends and waits for the driver to finish.
async fn online(
  args: &Args,
  mut store: EventStore,
  watch: BoxStream<ProfileView>,
  interrupt: impl Future<Output = io::Result<()>>,
  closing_interrupt: impl Future<Output = io::Result<()>>,
) -> ExitCode {
  let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default())
    .expect("the default pool config is valid");
  let driver = tokio::spawn(driver);
  let code = if let Some(relays) = pooled_relays(&pool, &args.relays, |line| eprintln!("{line}")) {
    let filters = [Filter {
      authors: Some(vec![args.pubkey.clone()]),
      kinds: Some(vec![0]),
      ..Filter::default()
    }];
    let mut signal_error = None;
    // Client stop futures carry no result. Keep a handler failure in the host
    // while completing stop so accepted data and request cleanup are retained.
    let stop = async {
      match interrupt.await {
        Ok(()) => eprintln!("interrupted"),
        Err(error) => signal_error = Some(error),
      }
    };
    let reports = if args.command == Command::Fetch {
      Ok(fetch_into(&mut store, &relays, &filters, args.timeout, now(), stop).await)
    } else {
      follow(&mut store, &relays, &filters, args, watch, stop).await
    };
    let written = reports.and_then(|reports| {
      print_profile(&store, &args.pubkey)?;
      for report in &reports {
        emit(&relay_json(report))?;
      }
      Ok(reports.iter().all(RelayFetch::is_complete))
    });
    let code = exit_code(written);
    if let Some(error) = signal_error {
      eprintln!("cannot listen for Ctrl-C: {error}");
      ExitCode::from(1)
    } else {
      code
    }
  } else {
    ExitCode::from(1)
  };

  shutdown(&pool, driver, code, closing_interrupt).await
}

/// Stops the pool and joins its driver even after another interrupt.
/// Signal or driver failure overrides a successful or incomplete work result.
async fn shutdown<F: RelayFactory>(
  pool: &RelayPool<F>,
  mut driver: tokio::task::JoinHandle<Result<(), rustic_applesauce::relay::PoolDriverError>>,
  mut code: ExitCode,
  interrupt: impl Future<Output = io::Result<()>>,
) -> ExitCode {
  pool.shutdown();
  let joined = tokio::select! {
    joined = &mut driver => joined,
    signal = interrupt => {
      match signal {
        Ok(()) => eprintln!("interrupted while closing relays"),
        Err(error) => {
          eprintln!("cannot listen for Ctrl-C while closing relays: {error}");
          code = ExitCode::from(1);
        }
      }
      driver.await
    },
  };
  match joined {
    Ok(Ok(())) => code,
    Ok(Err(error)) => {
      eprintln!("pool driver: {error}");
      ExitCode::from(1)
    }
    Err(error) => {
      eprintln!("pool driver task: {error}");
      ExitCode::from(1)
    }
  }
}

/// Looks up each `--relay` argument in `pool`, asking a repeated relay once.
/// `warn` receives one message per repeated or unusable argument, naming it by
/// position because a URL can carry credentials or an access token. Returns
/// `None`, before any request starts, if any argument is unusable.
fn pooled_relays<F: RelayFactory>(
  pool: &RelayPool<F>,
  urls: &[String],
  mut warn: impl FnMut(String),
) -> Option<Vec<PooledRelay<F::Socket>>> {
  let (mut relays, mut bad_relay) = (Vec::<(usize, PooledRelay<_>)>::new(), false);
  for (number, url) in (1..).zip(urls) {
    match pool.relay(url) {
      // The pool keeps one entry per identity, so a repeat is the same relay.
      Ok(relay) => match relays
        .iter()
        .find(|(_, known)| known.identity() == relay.identity())
      {
        Some((first, _)) => warn(format!(
          "relay argument {number}: same relay as argument {first}, asking it once"
        )),
        None => relays.push((number, relay)),
      },
      Err(error) => {
        warn(format!("relay argument {number}: {error}"));
        bad_relay = true;
      }
    }
  }
  (!bad_relay).then(|| relays.into_iter().map(|(_, relay)| relay).collect())
}

/// Follows `relays` until Ctrl-C or `--seconds`, printing the profile each
/// time it changes, starting with the current one. Stops early if stdout
/// cannot be written.
async fn follow<S: TypedRelaySocket>(
  store: &mut EventStore,
  relays: &[PooledRelay<S>],
  filters: &[Filter],
  args: &Args,
  mut watch: BoxStream<ProfileView>,
  stop: impl Future<Output = ()>,
) -> io::Result<Vec<RelayFetch<FetchError<S>>>> {
  let seconds = args.seconds;
  let stop = async move {
    let deadline = async {
      match seconds {
        Some(seconds) => tokio::time::sleep(Duration::from_secs(seconds)).await,
        None => std::future::pending().await,
      }
    };
    tokio::select! {
      () = stop => {}
      () = deadline => {}
    }
  };
  let reconnect = match args.reconnect {
    0 => Reconnect::NEVER,
    attempts => Reconnect::with_backoff(attempts, Duration::from_secs(1), Duration::from_secs(60)),
  };
  let following = follow_into(store, relays, filters, reconnect, now, stop);
  let mut following = pin!(following);
  loop {
    tokio::select! {
      reports = &mut following => return Ok(reports),
      Some(view) = watch.next() => {
        emit(&profile_json(&args.pubkey, view.current.as_ref(), None))?;
      }
    }
  }
}

/// What [`import`] did with a file.
#[derive(Debug, Default, PartialEq, Eq)]
struct Imported {
  stored: usize,
  repeated: usize,
  refused: usize,
  rejected: usize,
}

impl Display for Imported {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    write!(
      f,
      "{} stored, {} repeated, {} refused by the store, {} rejected",
      self.stored, self.repeated, self.refused, self.rejected
    )
  }
}

/// Verifies and inserts each line of `reader` as a local import, which
/// credits no relay. Blank lines are skipped. `warn` receives one message per
/// rejected or refused line.
fn import(
  store: &mut EventStore,
  reader: impl BufRead,
  now: u64,
  mut warn: impl FnMut(String),
) -> std::io::Result<Imported> {
  let mut counts = Imported::default();
  for (index, line) in reader.split(b'\n').enumerate() {
    let number = index + 1;
    let line = match String::from_utf8(line?) {
      Ok(line) => line,
      Err(_) => {
        counts.rejected += 1;
        warn(format!("line {number}: not UTF-8"));
        continue;
      }
    };
    if line.trim().is_empty() {
      continue;
    }
    let event = match serde_json::from_str::<Event>(&line) {
      Ok(event) => event,
      Err(error) => {
        counts.rejected += 1;
        warn(format!("line {number}: not an event: {error}"));
        continue;
      }
    };
    let event = match VerifiedEvent::try_from(event) {
      Ok(event) => event,
      Err(error) => {
        counts.rejected += 1;
        warn(format!("line {number}: {error}"));
        continue;
      }
    };
    let outcome = store.insert(event, None, now);
    if outcome.stored {
      counts.stored += 1;
    } else if outcome.future_dated {
      counts.refused += 1;
      warn(format!("line {number}: profile dated in the future"));
    } else if outcome.dropped {
      counts.refused += 1;
      warn(format!("line {number}: store full"));
    } else {
      counts.repeated += 1;
    }
  }
  Ok(counts)
}

fn print_profile(store: &EventStore, pubkey: &str) -> io::Result<()> {
  let current = store.profile(pubkey).and_then(|slot| slot.current());
  let seen_on = current.and_then(|event| store.seen_on(&event.as_event().id));
  emit(&profile_json(pubkey, current, seen_on))
}

/// Writes one JSON line to stdout. Stdout flushes at each newline, so a
/// reader that has gone away shows up here as an error.
fn emit(line: &Value) -> io::Result<()> {
  writeln!(io::stdout().lock(), "{line}")
}

/// The exit code once the output is written: 0 when every relay finished, 2
/// when one did not. A reader that went away is not an error; any other
/// write failure is.
fn exit_code(written: io::Result<bool>) -> ExitCode {
  match written {
    Ok(true) => ExitCode::SUCCESS,
    Ok(false) => ExitCode::from(2),
    Err(error) if error.kind() == io::ErrorKind::BrokenPipe => ExitCode::SUCCESS,
    Err(error) => {
      eprintln!("cannot write output: {error}");
      ExitCode::from(1)
    }
  }
}

/// One `profile` line. `content` holds the readable profile fields, or
/// `error` says why the current profile's content is unreadable.
fn profile_json(
  pubkey: &str,
  current: Option<&VerifiedEvent>,
  seen_on: Option<&BTreeSet<RelayIdentity>>,
) -> Value {
  let mut line = json!({ "type": "profile", "pubkey": pubkey, "id": null });
  let Some(event) = current.map(VerifiedEvent::as_event) else {
    return line;
  };
  line["id"] = json!(event.id);
  line["created_at"] = json!(event.created_at);
  match ProfileContent::parse(&event.content) {
    Ok(content) => line["content"] = Value::Object(content.fields().clone()),
    Err(error) => line["error"] = json!(error.to_string()),
  }
  if let Some(relays) = seen_on {
    let relays: Vec<_> = relays.iter().map(RelayIdentity::as_str).collect();
    line["seen_on"] = json!(relays);
  }
  line
}

/// One `relay` line with how the relay's request ended and its counts.
fn relay_json<E: Display>(report: &RelayFetch<E>) -> Value {
  let (end, reason) = match &report.end {
    None => (Value::Null, None),
    Some(FetchEnd::Eose) => (json!("eose"), None),
    Some(FetchEnd::Closed { message }) => (json!("closed"), Some(message.clone())),
    Some(FetchEnd::Failed(error)) => (json!("failed"), Some(error.to_string())),
  };
  let mut line = json!({
    "type": "relay",
    "relay": report.relay.as_str(),
    "complete": report.is_complete(),
    "end": end,
    "accepted": report.accepted,
    "dropped": report.dropped,
    "future_dated": report.future_dated,
    "unmatched": report.unmatched,
    "invalid": report.invalid,
    "id_mismatch": report.id_mismatch,
    "id_mismatch_control": report.id_mismatch_control,
    "undecodable": report.undecodable,
    "reconnects": report.reconnects,
    "last_reconnect_error": report.last_reconnect_error.as_ref().map(ToString::to_string),
  });
  if let Some(reason) = reason {
    line["reason"] = json!(reason);
  }
  line
}

/// The current Unix time in seconds.
fn now() -> u64 {
  let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
  elapsed.expect("the clock is after 1970").as_secs()
}

#[cfg(test)]
#[allow(dead_code)]
#[path = "../../src/fixtures.rs"]
mod fixtures;
#[cfg(test)]
mod event {
  pub use rustic_applesauce::event::{Event, VerifiedEvent};
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::fixtures::{ALICE, BOB_50, BROKEN_43, HIGH_42, LOW_42, NOW, OLD_41, id, verified};
  use rustic_applesauce::relay::Relay;
  use rustic_applesauce::streams::Driver;
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};

  use futures_util::FutureExt;
  use std::sync::{Mutex, atomic::AtomicBool};
  use tokio::sync::oneshot;

  struct GatedFactory {
    gate: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    fail: bool,
  }

  impl RelayFactory for GatedFactory {
    type Socket = <WebSocketRelayFactory as RelayFactory>::Socket;
    type Error = <WebSocketRelayFactory as RelayFactory>::Error;

    fn create(
      &self,
      identity: &RelayIdentity,
      config: &PoolConfig,
    ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
      let (relay, driver) = WebSocketRelayFactory.create(identity, config)?;
      let (reached, release) = self.gate.lock().unwrap().take().expect("one idle relay");
      let fail = self.fail;
      Ok((
        relay,
        Box::pin(async move {
          let result = driver.await;
          reached.send(()).unwrap();
          release.await.unwrap();
          if fail {
            Err(rustic_applesauce::streams::DriverError(
              "gated driver failed".into(),
            ))
          } else {
            result
          }
        }),
      ))
    }
  }

  async fn gated_shutdown(code: ExitCode, fail: bool, signal_result: io::Result<()>) -> ExitCode {
    let (reached, observed) = oneshot::channel();
    let (release, gate) = oneshot::channel();
    let (pool, driver) = RelayPool::new(
      GatedFactory {
        gate: Mutex::new(Some((reached, gate))),
        fail,
      },
      PoolConfig::default(),
    )
    .unwrap();
    pool.relay("ws://127.0.0.1:1/").unwrap();
    let driver = tokio::spawn(driver);
    let (second, interrupted) = oneshot::channel();
    let consumed = Arc::new(AtomicBool::new(false));
    let signal = async {
      interrupted.await.unwrap();
      consumed.store(true, Ordering::SeqCst);
      signal_result
    };
    tokio::time::timeout(Duration::from_secs(5), async {
      let mut closing = pin!(shutdown(&pool, driver, code, signal));
      assert!(closing.as_mut().now_or_never().is_none());
      observed.await.unwrap();
      second.send(()).unwrap();
      let after_interrupt = closing.as_mut().now_or_never();
      assert!(consumed.load(Ordering::SeqCst));
      assert!(
        after_interrupt.is_none(),
        "second interrupt returned before driver joined"
      );
      release.send(()).unwrap();
      closing.await
    })
    .await
    .expect("shutdown test must finish")
  }

  #[tokio::test]
  async fn shutdown_waits_through_second_interrupt() {
    assert_eq!(
      gated_shutdown(ExitCode::SUCCESS, false, Ok(())).await,
      ExitCode::SUCCESS
    );
  }

  #[tokio::test]
  async fn clean_shutdown_preserves_work_status_and_driver_failure_overrides_it() {
    for code in [ExitCode::SUCCESS, ExitCode::from(2)] {
      assert_eq!(gated_shutdown(code, false, Ok(())).await, code);
      assert_eq!(gated_shutdown(code, true, Ok(())).await, ExitCode::from(1));
    }
    let broken_pipe = exit_code(Err(io::ErrorKind::BrokenPipe.into()));
    assert_eq!(
      gated_shutdown(broken_pipe, false, Ok(())).await,
      ExitCode::SUCCESS
    );
    assert_eq!(
      gated_shutdown(broken_pipe, true, Ok(())).await,
      ExitCode::from(1)
    );
  }

  #[tokio::test]
  async fn closing_signal_failure_still_joins_and_overrides_work_status() {
    for code in [ExitCode::SUCCESS, ExitCode::from(2)] {
      assert_eq!(
        gated_shutdown(
          code,
          false,
          Err(io::Error::other("injected closing signal failure"))
        )
        .await,
        ExitCode::from(1)
      );
    }
  }

  #[tokio::test]
  async fn driver_task_panic_overrides_work_status() {
    for code in [ExitCode::SUCCESS, ExitCode::from(2)] {
      let (pool, driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
      let driver = tokio::spawn(async move {
        driver.await.unwrap();
        panic!("injected driver task panic");
      });
      let code = tokio::time::timeout(
        Duration::from_secs(5),
        shutdown(&pool, driver, code, std::future::pending()),
      )
      .await
      .expect("panicked driver must be joined");
      assert_eq!(code, ExitCode::from(1));
    }
  }

  #[tokio::test]
  async fn initial_signal_failure_stops_fetch_and_follow_then_joins() {
    for command in ["fetch", "follow"] {
      let args = args(&format!("{command} {ALICE} --relay=ws://127.0.0.1:1/")).unwrap();
      let mut store = EventStore::new();
      let watch = store.watch_profile(ALICE).unwrap();
      // Both library paths poll stop first. A ready handler failure ends the
      // operation before the idle relay can acquire any connection demand.
      let code = tokio::time::timeout(
        Duration::from_secs(5),
        online(
          &args,
          store,
          watch,
          std::future::ready(Err(io::Error::other("injected initial signal failure"))),
          std::future::pending(),
        ),
      )
      .await
      .expect("failed signal installation must stop online work and join");
      assert_eq!(code, ExitCode::from(1));
    }
  }

  #[tokio::test]
  async fn invalid_relay_online_path_still_shuts_down() {
    let args = args(&format!(
      "fetch {ALICE} --relay=wss://user:dummy@relay.example/"
    ))
    .unwrap();
    let mut store = EventStore::new();
    let watch = store.watch_profile(ALICE).unwrap();
    let code = tokio::time::timeout(
      Duration::from_secs(5),
      online(
        &args,
        store,
        watch,
        std::future::pending(),
        std::future::pending(),
      ),
    )
    .await
    .expect("invalid relay must stop online work and join");
    assert_eq!(code, ExitCode::from(1));
  }

  fn args(line: &str) -> Result<Args, String> {
    parse_args(line.split_whitespace().map(str::to_owned))
  }

  #[test]
  fn options_parse_and_network_commands_need_a_relay() {
    let parsed = args("fetch abc --relay=wss://a --relay=wss://b --timeout=3").unwrap();
    assert_eq!(parsed.relays, ["wss://a", "wss://b"]);
    assert_eq!(parsed.timeout, Duration::from_secs(3));
    assert_eq!(
      args("read abc --import=f").unwrap().import.as_deref(),
      Some("f")
    );
    let follow = args("follow abc --relay=r --seconds=9 --reconnect=3").unwrap();
    assert_eq!((follow.seconds, follow.reconnect), (Some(9), 3));

    for bad in [
      "",
      "list abc",
      "read",
      "read abc --import",
      "read abc --relay=r",
      "read --import=f abc",
      "read abc --import=f --import=g",
      "fetch abc --relay=r --seconds=3",
      "follow abc --relay=r --timeout=3",
      "fetch abc --relay=r --reconnect=1",
      "follow abc --relay=r --reconnect=-1",
      "read abc --colour=red",
      "fetch abc",
      "fetch abc --relay=r --timeout=0",
      "follow abc --relay=r --seconds=-1",
    ] {
      assert!(args(bad).is_err(), "{bad:?}");
    }
  }

  /// Counts the relays the pool builds, so a test can see that a rejected
  /// argument never reaches a socket.
  struct CountingFactory(Arc<AtomicUsize>);

  impl RelayFactory for CountingFactory {
    type Socket = <WebSocketRelayFactory as RelayFactory>::Socket;
    type Error = <WebSocketRelayFactory as RelayFactory>::Error;

    fn create(
      &self,
      identity: &RelayIdentity,
      config: &PoolConfig,
    ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
      self.0.fetch_add(1, Ordering::SeqCst);
      WebSocketRelayFactory.create(identity, config)
    }
  }

  #[tokio::test]
  async fn rejected_relay_never_echoes_credentials() {
    let credentials = "invalid relay identity: relay URL must not include credentials";
    let hidden = "invalid relay identity: invalid relay URL: relay URL must not contain \
                  control, whitespace or bidi control characters";
    let cases: [(&[&str], usize, &[&str]); 4] = [
      (
        &["wss://test:dummy@relay.invalid"],
        0,
        &[&format!("relay argument 1: {credentials}")],
      ),
      (
        &[
          "wss://relay.invalid/?token=SECRET",
          "wss://relay.invalid/?token=SECRET",
          "wss://u:dummy@relay.invalid",
        ],
        1,
        &[
          "relay argument 2: same relay as argument 1, asking it once",
          &format!("relay argument 3: {credentials}"),
        ],
      ),
      (
        &["wss://relay.invalid/?token=SECRET x"],
        0,
        &[&format!("relay argument 1: {hidden}")],
      ),
      (
        &["wss://relay.invalid/?token=SECRET\"x"],
        1,
        &[
          "relay argument 1: relay factory failed: WebSocket relay setup failed: \
           invalid WebSocket URL: invalid WebSocket endpoint: HTTP format error: \
           invalid uri character",
        ],
      ),
    ];
    for (urls, built, expected) in cases {
      let calls = Arc::new(AtomicUsize::new(0));
      let factory = CountingFactory(Arc::clone(&calls));
      let (pool, _driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
      let urls: Vec<String> = urls.iter().map(|url| url.to_string()).collect();
      let mut warnings = Vec::new();
      // `None` makes the command exit with 1 before it starts any request.
      assert!(pooled_relays(&pool, &urls, |line| warnings.push(line)).is_none());
      assert_eq!(calls.load(Ordering::SeqCst), built, "{urls:?}");
      assert_eq!(warnings, expected);
      for secret in ["dummy", "SECRET"] {
        assert!(!warnings.concat().contains(secret), "{warnings:?}");
      }
    }
  }

  /// The offline half of the profile trace: Alice's events in a file, with a
  /// forged copy of H, Bob's profile and a broken line mixed in.
  fn trace_file(order: [&str; 2]) -> String {
    let mut forged: serde_json::Value = serde_json::from_str(HIGH_42).unwrap();
    forged["content"] = json!(r#"{"name":"mallory"}"#);
    let lines = [
      OLD_41.to_owned(),
      forged.to_string(),
      order[0].to_owned(),
      String::new(),
      order[1].to_owned(),
      OLD_41.to_owned(),
      BOB_50.to_owned(),
      "not json".to_owned(),
    ];
    lines.join("\n")
  }

  #[test]
  fn import_converges_in_either_order_and_reports_each_line() {
    for order in [[HIGH_42, LOW_42], [LOW_42, HIGH_42]] {
      let mut store = EventStore::new();
      let mut warnings = Vec::new();
      let file = trace_file(order);
      let counts = import(&mut store, file.as_bytes(), NOW, |line| warnings.push(line)).unwrap();

      let expected = Imported {
        stored: 4,
        repeated: 1,
        refused: 0,
        rejected: 2,
      };
      assert_eq!(counts, expected);
      assert_eq!(warnings.len(), 2);
      assert!(warnings[0].starts_with("line 2: "), "{warnings:?}");
      assert!(
        warnings[1].starts_with("line 8: not an event"),
        "{warnings:?}"
      );
      let line = profile_json(ALICE, store.profile(ALICE).unwrap().current(), None);
      assert_eq!(line["id"], id(LOW_42));
      assert_eq!(store.seen_on(&id(LOW_42)).unwrap().len(), 0);
    }
  }

  #[test]
  fn import_rejects_event_arrays_and_duplicate_signed_fields() {
    let value: serde_json::Value = serde_json::from_str(OLD_41).unwrap();
    let fields = [
      "id",
      "pubkey",
      "created_at",
      "kind",
      "tags",
      "content",
      "sig",
    ];
    let mut lines = vec![
      serde_json::Value::Array(fields.iter().map(|key| value[key].clone()).collect()).to_string(),
    ];
    for key in fields {
      lines.push(format!("{{\"{key}\":{},{}", value[key], &OLD_41[1..]));
    }
    lines.push(OLD_41.into());
    let mut store = EventStore::new();
    let mut warnings = Vec::new();
    let file = lines.join("\n");
    let counts = import(&mut store, file.as_bytes(), NOW, |line| warnings.push(line)).unwrap();
    assert_eq!((counts.stored, counts.rejected, counts.repeated), (1, 8, 0));
    assert_eq!(warnings.len(), 8);
    assert_eq!(store.len(), 1);
    assert!(store.seen_on(&id(OLD_41)).unwrap().is_empty());
  }

  #[test]
  fn a_line_that_is_not_utf8_is_rejected_and_the_rest_imported() {
    let mut store = EventStore::new();
    let mut warnings = Vec::new();
    let file = [b"\xff{}\n".as_slice(), OLD_41.as_bytes()].concat();
    let counts = import(&mut store, file.as_slice(), NOW, |line| warnings.push(line)).unwrap();
    assert_eq!((counts.stored, counts.rejected), (1, 1));
    assert_eq!(warnings, ["line 1: not UTF-8"]);
  }

  #[test]
  fn a_closed_stdout_is_a_quiet_success_and_other_write_errors_fail() {
    let error = |kind| Err(io::Error::from(kind));
    assert_eq!(exit_code(Ok(true)), ExitCode::SUCCESS);
    assert_eq!(exit_code(Ok(false)), ExitCode::from(2));
    assert_eq!(
      exit_code(error(io::ErrorKind::BrokenPipe)),
      ExitCode::SUCCESS
    );
    assert_eq!(
      exit_code(error(io::ErrorKind::StorageFull)),
      ExitCode::from(1)
    );
  }

  #[test]
  fn profile_lines_show_content_or_why_it_is_unreadable() {
    let readable = profile_json(ALICE, Some(&verified(OLD_41)), Some(&BTreeSet::new()));
    assert_eq!(readable["content"]["name"], "alice-old");
    assert_eq!(readable["seen_on"], json!([]));

    let broken = profile_json(ALICE, Some(&verified(BROKEN_43)), None);
    assert!(broken["error"].is_string());
    assert!(broken.get("content").is_none());

    assert_eq!(profile_json(ALICE, None, None)["id"], Value::Null);
  }
}
