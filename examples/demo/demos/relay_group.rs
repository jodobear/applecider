use super::relay_common::{
  format_group_summary, print_group_request, printable, relay_host, url_host,
};
use futures_util::StreamExt;
use rustic_applesauce::event::VerifiedEvent;
use rustic_applesauce::relay::{
  GroupConfig, PoolConfig, RelayFactory, RelayGroup, RelayIdentity, RelayPool, RequestEvent,
  TypedRelaySocket, WebSocketRelayFactory,
};
use rustic_applesauce::{Event, Filter};
use std::collections::BTreeSet;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The default NIP-66 monitor queried for relay discovery events.
const DEFAULT_MONITOR: &str = "wss://relay.nostr.watch";
/// Kind 30166: NIP-66 relay discovery.
const RELAY_DISCOVERY_KIND: u64 = 30166;

/// Explicit monitor permission and exact discovered destinations for this run.
#[derive(Debug)]
pub struct Options {
  monitor: RelayIdentity,
  count: usize,
  allowed: BTreeSet<RelayIdentity>,
}

impl Options {
  pub fn parse(args: &[String]) -> Result<Self, String> {
    let mut monitor = None;
    let mut count = None;
    let mut allowed = BTreeSet::new();
    let max = GroupConfig::default().membership_capacity().get();
    for arg in args {
      if let Some(url) = arg.strip_prefix("--allow-relay=") {
        allowed.insert(RelayIdentity::try_new(url).map_err(|_| "invalid --allow-relay URL")?);
      } else if let Some(value) = arg.strip_prefix("--count=") {
        if count.is_some() {
          return Err("--count may appear only once".into());
        }
        count = Some(
          value
            .parse::<usize>()
            .ok()
            .filter(|n| (1..=max).contains(n))
            .ok_or_else(|| format!("--count must be an integer in 1..={max}"))?,
        );
      } else if arg == "--allow-relay" {
        return Err("expected --allow-relay=URL".into());
      } else if arg == "--count" {
        return Err("expected --count=N".into());
      } else if arg.starts_with('-') {
        return Err("unknown relay-group option".into());
      } else {
        if monitor.is_some() {
          return Err("relay-group accepts only one monitor URL".into());
        }
        monitor = Some(RelayIdentity::try_new(arg).map_err(|_| "invalid monitor URL")?);
      }
    }
    Ok(Self {
      monitor: monitor
        .unwrap_or_else(|| RelayIdentity::try_new(DEFAULT_MONITOR).expect("valid default monitor")),
      count: count.unwrap_or(5),
      allowed,
    })
  }
}

pub async fn run(options: Options) {
  let count = options.count;
  println!("=== one request across {count} random NIP-66 relays ===");
  println!(
    "[demo] default policy waits for first eligible EOSE plus grace; source end or deadline can stop earlier"
  );

  // One pool serves both stages; its single driver must be spawned before any
  // relay can connect, and adopts child drivers as identities are admitted.
  let (pool, driver) = match RelayPool::new(WebSocketRelayFactory, PoolConfig::default()) {
    Ok(stack) => stack,
    Err(error) => {
      eprintln!("[demo] pool setup failed: {error}");
      return;
    }
  };
  let driver = tokio::spawn(driver);

  run_with_pool(&pool, options.monitor.as_str(), count, &options.allowed).await;
  shutdown(&pool, driver).await;
}

async fn run_with_pool<F: RelayFactory>(
  pool: &RelayPool<F>,
  monitor: &str,
  count: usize,
  allowed: &BTreeSet<RelayIdentity>,
) where
  <F::Socket as TypedRelaySocket>::ParentEvent: std::fmt::Debug,
{
  let discovered = discover_relays(pool, monitor, allowed).await;
  let chosen = choose(discovered, count);
  if chosen.is_empty() {
    println!("[discovery] no verified permitted relays");
    return;
  }
  println!("[discovery] requesting from {} relays:", chosen.len());
  for relay in &chosen {
    println!("[discovery]   {}", relay_host(relay));
  }

  let group = match RelayGroup::new(pool.clone(), chosen.clone()) {
    Ok(group) => group,
    Err(error) => {
      eprintln!("[demo] group setup failed: {error}");
      return;
    }
  };
  let config = group.config();
  println!(
    "[demo] eose grace {:?}, hard timeout {:?}",
    config.request_eose_grace(),
    config.request_timeout()
  );

  let filter = Filter {
    kinds: Some(vec![1]),
    limit: Some(10),
    ..Filter::default()
  };
  let request = group.request(vec![filter]).activate();
  let started = Instant::now();
  let summary = print_group_request(request, started).await;

  print!("{}", format_group_summary(&summary, &chosen));
}

/// Drains one finite request for NIP-66 discovery events from a single monitor.
async fn discover_relays<F: RelayFactory>(
  pool: &RelayPool<F>,
  monitor: &str,
  allowed: &BTreeSet<RelayIdentity>,
) -> BTreeSet<RelayIdentity>
where
  <F::Socket as TypedRelaySocket>::ParentEvent: std::fmt::Debug,
{
  println!(
    "[discovery] querying {} for kind {RELAY_DISCOVERY_KIND} events",
    url_host(monitor)
  );
  let monitor_relay = match pool.relay(monitor) {
    Ok(relay) => relay,
    Err(error) => {
      eprintln!("[discovery] monitor lookup failed: {error}");
      return BTreeSet::new();
    }
  };
  let filter = Filter {
    kinds: Some(vec![RELAY_DISCOVERY_KIND]),
    limit: Some(500),
    ..Filter::default()
  };
  let mut events = Box::pin(
    monitor_relay
      .request_with_timeout(vec![filter.clone()], Duration::from_secs(10))
      .activate(),
  );

  let mut seen = 0usize;
  let mut relays = BTreeSet::new();
  while let Some(item) = events.next().await {
    match item {
      Ok(RequestEvent::Event(event)) => {
        seen += 1;
        if !filter.matches(&event) {
          println!("[discovery] rejected EVENT outside original filter");
          continue;
        }
        let event = match VerifiedEvent::try_from(event) {
          Ok(event) => event,
          Err(_) => {
            println!("[discovery] rejected unverifiable EVENT");
            continue;
          }
        };
        // Verification authenticates the hint, never its destination permission.
        // Only exact canonical permissions may reach group admission/pool lookup.
        if let Some(url) = discovery_url(event.as_event())
          && let Ok(identity) = RelayIdentity::try_new(url)
          && allowed.contains(&identity)
        {
          relays.insert(identity);
        }
      }
      Ok(RequestEvent::Eose) => break,
      Ok(RequestEvent::Closed { message }) => {
        println!("[discovery] CLOSED: {}", printable(message))
      }
      Ok(RequestEvent::UndecodableEvent(error)) => {
        println!("[discovery] undecodable EVENT: {}", printable(error.error))
      }
      Ok(other) => println!("[discovery] unhandled: {other:?}"),
      Err(error) => println!("[discovery] error: {error:?}"),
    }
  }
  println!(
    "[discovery] {seen} discovery events yielded {} verified permitted relays",
    relays.len()
  );
  relays
}

/// Reads the `d` tag of an addressable event, which NIP-66 defines as the
/// normalized relay URL.
fn discovery_url(event: &Event) -> Option<&str> {
  event
    .tags
    .iter()
    .find(|tag| tag.first().is_some_and(|name| name == "d"))
    .and_then(|tag| tag.get(1))
    .map(String::as_str)
}

/// Shuffles the discovered set and keeps at most `count` relays.
fn choose(relays: BTreeSet<RelayIdentity>, count: usize) -> Vec<RelayIdentity> {
  let mut relays: Vec<_> = relays.into_iter().collect();
  let mut rng = seeded_rng();
  // Fisher-Yates. A tiny local generator keeps the crate's dependency list
  // unchanged; nothing here needs cryptographic randomness.
  for index in (1..relays.len()).rev() {
    relays.swap(index, (rng() % (index as u64 + 1)) as usize);
  }
  relays.truncate(count);
  relays
}

/// Returns a xorshift64* generator seeded from the wall clock.
fn seeded_rng() -> impl FnMut() -> u64 {
  let mut state = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|since| since.as_nanos() as u64)
    .unwrap_or(0x9e37_79b9_7f4a_7c15)
    | 1;
  move || {
    state ^= state >> 12;
    state ^= state << 25;
    state ^= state >> 27;
    state.wrapping_mul(0x2545_f491_4f6c_dd1d)
  }
}

/// Closes every pooled connection and reports how the aggregate driver ended.
async fn shutdown(
  pool: &RelayPool<WebSocketRelayFactory>,
  driver: tokio::task::JoinHandle<Result<(), rustic_applesauce::relay::PoolDriverError>>,
) {
  pool.shutdown();
  match driver.await {
    Ok(Ok(())) => println!("[driver] stopped cleanly"),
    Ok(Err(error)) => println!("[driver] {error}"),
    Err(error) => println!("[driver] task failed: {error}"),
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::future::BoxFuture;
  use nostr::event::{EventBuilder, FinalizeUnsignedEvent, Kind, Tag};
  use nostr::key::Keys;
  use nostr::types::Timestamp;
  use rustic_applesauce::event::VerifiedEvent;
  use rustic_applesauce::relay::{
    Relay, RelayCapabilities, RelayEvent, RelayMessage, ReqAdmissionError, ReqMode,
    TypedRelaySocket,
  };
  use rustic_applesauce::streams::{BoxStream, Driver, SendCleanup, SendError};
  use std::convert::Infallible;
  use std::sync::{Arc, Mutex};
  use tokio::sync::{Notify, broadcast, watch};
  use tokio_stream::wrappers::BroadcastStream;

  fn signed(kind: u16, tags: Vec<Vec<&str>>) -> Event {
    let keys = Keys::parse(&format!("{:064x}", 3)).unwrap();
    let unsigned = EventBuilder::new(Kind::from_u16(kind), "")
      .tags(tags.into_iter().map(|tag| Tag::parse(tag).unwrap()))
      .custom_created_at(Timestamp::from_secs(60))
      .finalize_unsigned(keys.public_key());
    let signature = keys.sign_schnorr_with_aux_rand(
      &Default::default(),
      unsigned.compute_id().as_bytes(),
      &[0; 32],
    );
    let event = unsigned.add_signature(signature).unwrap();
    let event: Event = serde_json::from_value(serde_json::to_value(event).unwrap()).unwrap();
    VerifiedEvent::try_from(event).unwrap().into_event()
  }

  fn discovery(url: &str) -> Event {
    signed(RELAY_DISCOVERY_KIND as u16, vec![vec!["d", url]])
  }

  #[derive(Clone, Debug)]
  struct Parent;
  impl rustic_applesauce::relay::ParentSignal for Parent {}

  #[derive(Default)]
  struct Attempts {
    created: Mutex<Vec<RelayIdentity>>,
    driven: Mutex<Vec<RelayIdentity>>,
    requested: Mutex<Vec<RelayIdentity>>,
  }

  #[derive(Clone, Default)]
  enum Reply {
    #[default]
    Eose,
    Closed(Duration),
    Error,
    Silent,
  }

  #[derive(Clone)]
  struct ScriptedSocket {
    identity: RelayIdentity,
    reply: Reply,
    script: Vec<Event>,
    attempts: Arc<Attempts>,
    replies: broadcast::Sender<RelayEvent<Parent>>,
    started: watch::Receiver<bool>,
    stopped: Arc<Notify>,
  }

  impl TypedRelaySocket for ScriptedSocket {
    type ParentEvent = Parent;

    fn relay_events(&self) -> BoxStream<RelayEvent<Parent>> {
      Box::pin(BroadcastStream::new(self.replies.subscribe()).map(|item| item.unwrap()))
    }

    fn send_req(
      &self,
      id: String,
      filters: Vec<Filter>,
      _: ReqMode,
      mut cleanup: SendCleanup,
    ) -> BoxFuture<'static, Result<SendCleanup, ReqAdmissionError>> {
      let mut socket = self.clone();
      Box::pin(async move {
        // Requests cannot complete unless the real pool driver polls this child.
        socket.started.wait_for(|started| *started).await.unwrap();
        if matches!(socket.reply, Reply::Error) {
          return Err(ReqAdmissionError::Transport(SendError::NotOpen));
        }
        cleanup.arm();
        socket
          .attempts
          .requested
          .lock()
          .unwrap()
          .push(socket.identity);
        if filters[0].kinds == Some(vec![RELAY_DISCOVERY_KIND]) {
          assert_eq!(filters.len(), 1);
          assert_eq!(filters[0].limit, Some(500));
          for event in socket.script {
            socket
              .replies
              .send(RelayEvent::Message(RelayMessage::Event {
                id: id.clone(),
                event,
              }))
              .unwrap();
          }
        } else {
          assert_eq!(filters[0].kinds, Some(vec![1]));
        }
        let reply = match socket.reply {
          Reply::Eose => Some(RelayMessage::Eose { id }),
          Reply::Closed(delay) => {
            tokio::time::sleep(delay).await;
            Some(RelayMessage::Closed {
              id,
              message: "blocked: policy".into(),
            })
          }
          Reply::Silent => None,
          Reply::Error => unreachable!("error returned before admission"),
        };
        if let Some(reply) = reply {
          socket.replies.send(RelayEvent::Message(reply)).unwrap();
        }
        Ok(cleanup)
      })
    }

    fn close_req(&self, _: String) -> Result<(), SendError> {
      Ok(())
    }
    fn send_event(
      &self,
      _: Event,
    ) -> BoxFuture<'static, Result<(), rustic_applesauce::relay::RelaySendError<Parent>>> {
      Box::pin(async { Ok(()) })
    }
    fn capabilities(&self) -> RelayCapabilities {
      RelayCapabilities::WIRE
    }
    fn shutdown(&self) {
      self.stopped.notify_one();
    }
  }

  struct ScriptedFactory {
    replies: std::collections::BTreeMap<RelayIdentity, Reply>,
    script: Vec<Event>,
    attempts: Arc<Attempts>,
  }

  impl RelayFactory for ScriptedFactory {
    type Socket = ScriptedSocket;
    type Error = Infallible;

    fn create(
      &self,
      identity: &RelayIdentity,
      config: &PoolConfig,
    ) -> Result<(Relay<Self::Socket>, Driver), Infallible> {
      self.attempts.created.lock().unwrap().push(identity.clone());
      let (started, observed) = watch::channel(false);
      let stopped = Arc::new(Notify::new());
      let socket = ScriptedSocket {
        identity: identity.clone(),
        reply: self.replies.get(identity).cloned().unwrap_or_default(),
        script: self.script.clone(),
        attempts: self.attempts.clone(),
        replies: broadcast::channel(64).0,
        started: observed,
        stopped: stopped.clone(),
      };
      let attempts = self.attempts.clone();
      let identity = identity.clone();
      let driver = Box::pin(async move {
        attempts.driven.lock().unwrap().push(identity);
        started.send(true).unwrap();
        stopped.notified().await;
        Ok(())
      });
      Ok((Relay::with_config(socket, config.relay_config()), driver))
    }
  }

  async fn run_script(
    script: Vec<Event>,
    count: usize,
    allowed: BTreeSet<RelayIdentity>,
  ) -> Arc<Attempts> {
    let attempts = Arc::new(Attempts::default());
    let (pool, driver) = RelayPool::new(
      ScriptedFactory {
        replies: Default::default(),
        script,
        attempts: attempts.clone(),
      },
      PoolConfig::default(),
    )
    .unwrap();
    let driver = tokio::spawn(driver);
    tokio::time::timeout(Duration::from_secs(60), async {
      run_with_pool(&pool, "wss://monitor.example/", count, &allowed).await;
      pool.shutdown();
      driver.await.unwrap().unwrap();
    })
    .await
    .expect("discovery, group request and joined shutdown must finish");
    attempts
  }

  async fn group_summary(
    replies: [Reply; 2],
    child_timeout: Duration,
  ) -> (super::super::relay_common::GroupRequestSummary, String) {
    use rustic_applesauce::relay::RelayConfig;
    let members =
      ["wss://a.example/", "wss://b.example/"].map(|url| RelayIdentity::try_new(url).unwrap());
    let attempts = Arc::new(Attempts::default());
    let (pool, driver) = RelayPool::new(
      ScriptedFactory {
        replies: members.clone().into_iter().zip(replies).collect(),
        script: vec![],
        attempts: attempts.clone(),
      },
      PoolConfig::default()
        .with_relay_config(RelayConfig::default().with_request_timeout(child_timeout)),
    )
    .unwrap();
    let driver = tokio::spawn(driver);
    let group = RelayGroup::try_new(
      pool.clone(),
      members.clone(),
      GroupConfig::try_new(64, 4096, Duration::from_secs(5), Duration::from_secs(2)).unwrap(),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
      let summary = print_group_request(
        group
          .request(vec![Filter {
            kinds: Some(vec![1]),
            ..Filter::default()
          }])
          .activate(),
        Instant::now(),
      )
      .await;
      let text = format_group_summary(&summary, &members);
      pool.shutdown();
      driver.await.unwrap().unwrap();
      assert_eq!(attempts.created.lock().unwrap().len(), 2);
      assert_eq!(attempts.driven.lock().unwrap().len(), 2);
      (summary, text)
    })
    .await
    .expect("group request and joined shutdown must finish")
  }

  #[tokio::test(start_paused = true)]
  async fn closed_group_without_eose_does_not_claim_timeout() {
    let (summary, text) = group_summary(
      [Reply::Closed(Duration::ZERO), Reply::Closed(Duration::ZERO)],
      Duration::from_secs(10),
    )
    .await;
    assert!(summary.first_eose.is_none());
    assert!(summary.eosed.is_empty());
    assert_eq!(summary.closed.len(), 2);
    assert!(summary.errored.is_empty());
    assert_eq!(summary.group_errors, 0);
    assert_eq!(summary.timeout, None);
    assert!(text.contains("no EOSE observed"), "{text}");
    assert!(
      text.contains("EOSE 0/2, CLOSED 2/2, member errors 0/2"),
      "{text}"
    );
    assert!(!text.contains("timeout"), "{text}");
    assert!(!text.contains("settled"), "{text}");
  }

  #[tokio::test(start_paused = true)]
  async fn failed_group_without_eose_does_not_claim_timeout() {
    let (summary, text) =
      group_summary([Reply::Error, Reply::Error], Duration::from_secs(10)).await;
    assert!(summary.first_eose.is_none());
    assert!(summary.eosed.is_empty());
    assert!(summary.closed.is_empty());
    assert_eq!(summary.errored.len(), 2);
    assert_eq!(summary.group_errors, 0);
    assert_eq!(summary.timeout, None);
    assert!(text.contains("no EOSE observed"), "{text}");
    assert!(
      text.contains("EOSE 0/2, CLOSED 0/2, member errors 2/2"),
      "{text}"
    );
    assert!(!text.contains("timeout"), "{text}");
  }

  #[tokio::test(start_paused = true)]
  async fn silent_group_reports_observed_deadline() {
    let (summary, text) =
      group_summary([Reply::Silent, Reply::Silent], Duration::from_secs(10)).await;
    assert!(summary.first_eose.is_none());
    assert!(summary.eosed.is_empty());
    assert!(summary.closed.is_empty());
    assert!(summary.errored.is_empty());
    assert_eq!(summary.group_errors, 1);
    assert_eq!(summary.timeout, Some(Duration::from_secs(2)));
    assert!(text.contains("no EOSE observed"), "{text}");
    assert!(text.contains("1 group errors observed"), "{text}");
    assert!(
      text.contains("group timeout observed, configured deadline 2s"),
      "{text}"
    );
  }

  #[tokio::test(start_paused = true)]
  async fn closed_sibling_after_eose_is_retained() {
    let (summary, text) = group_summary(
      [Reply::Eose, Reply::Closed(Duration::from_secs(1))],
      Duration::from_secs(10),
    )
    .await;
    assert!(summary.first_eose.is_some());
    assert_eq!(
      summary.eosed,
      BTreeSet::from([RelayIdentity::try_new("wss://a.example/").unwrap()])
    );
    assert_eq!(
      summary.closed,
      BTreeSet::from([RelayIdentity::try_new("wss://b.example/").unwrap()])
    );
    assert!(summary.errored.is_empty());
    assert_eq!(summary.group_errors, 0);
    assert_eq!(summary.timeout, None);
    assert!(text.contains("first EOSE observed at"), "{text}");
    assert!(
      text.contains("EOSE 1/2, CLOSED 1/2, member errors 0/2"),
      "{text}"
    );
    assert!(
      text.contains("b.example 0 first-seen, EOSE=false, CLOSED=true, error=false"),
      "{text}"
    );
    assert!(!text.contains("grace"), "{text}");
    assert!(!text.contains("ending the source early"), "{text}");
  }

  #[tokio::test(start_paused = true)]
  async fn group_deadline_after_eose_is_retained() {
    let (summary, text) =
      group_summary([Reply::Eose, Reply::Silent], Duration::from_secs(10)).await;
    assert!(summary.first_eose.is_some());
    assert_eq!(summary.eosed.len(), 1);
    assert!(summary.closed.is_empty());
    assert!(summary.errored.is_empty());
    assert_eq!(summary.group_errors, 1);
    assert_eq!(summary.timeout, Some(Duration::from_secs(2)));
    assert!(text.contains("first EOSE observed at"), "{text}");
    assert!(
      text.contains("group timeout observed, configured deadline 2s"),
      "{text}"
    );
    assert!(!text.contains("grace"), "{text}");
  }

  #[tokio::test(start_paused = true)]
  async fn child_timeouts_do_not_claim_group_timeout() {
    // Actual child deadlines fire before the group's two-second deadline.
    let (summary, text) =
      group_summary([Reply::Silent, Reply::Silent], Duration::from_secs(1)).await;
    assert!(summary.first_eose.is_none());
    assert!(summary.eosed.is_empty());
    assert!(summary.closed.is_empty());
    assert_eq!(summary.errored.len(), 2);
    assert_eq!(summary.group_errors, 0);
    assert_eq!(summary.timeout, None);
    assert!(
      text.contains("EOSE 0/2, CLOSED 0/2, member errors 2/2"),
      "{text}"
    );
    assert!(!text.contains("group timeout"), "{text}");
  }

  #[tokio::test(start_paused = true)]
  async fn discovery_requires_verified_permitted_destination() {
    let monitor = "wss://monitor.example/";
    let good = "wss://relay.example/feed?token=one";
    let other = "wss://other.example/";
    let wrong_kind = "wss://wrong-kind.example/";
    let invalid = "wss://invalid.example/";
    let mut forged = discovery(good);
    forged.sig = "0".repeat(128);
    let mut invalid_only = discovery(invalid);
    invalid_only.sig = "0".repeat(128);
    let script = vec![
      signed(1, vec![vec!["d", wrong_kind]]),
      invalid_only,
      forged,
      signed(30166, vec![]),
      signed(30166, vec![vec!["d"]]),
      discovery("not a URL"),
      discovery("ws://127.0.0.1:7777/"),
      discovery("wss://relay.example/feed?token=two"),
      discovery("wss://relay.example/other?token=one"),
      discovery("ws://relay.example/feed?token=one"),
      discovery("wss://relay.example:444/feed?token=one"),
      discovery(monitor),
      discovery(good),
      discovery("WSS://RELAY.EXAMPLE:443//feed?token=one"),
      discovery(other),
    ];
    let allowed: BTreeSet<_> = [good, other, wrong_kind, invalid]
      .map(|url| RelayIdentity::try_new(url).unwrap())
      .into_iter()
      .collect();
    for (count, allowed, expected) in [
      (64, allowed, vec![monitor, good, other]),
      (64, BTreeSet::new(), vec![monitor]),
    ] {
      let attempts = run_script(script.clone(), count, allowed).await;
      let mut expected: Vec<_> = expected
        .into_iter()
        .map(|url| RelayIdentity::try_new(url).unwrap())
        .collect();
      expected.sort();
      for observed in [&attempts.created, &attempts.driven, &attempts.requested] {
        let mut observed = observed.lock().unwrap().clone();
        observed.sort();
        assert_eq!(observed, expected);
      }
    }
  }

  #[tokio::test(start_paused = true)]
  async fn count_limits_permitted_destinations_and_monitor_permission_is_separate() {
    let monitor = RelayIdentity::try_new("wss://monitor.example/").unwrap();
    let permitted: BTreeSet<_> = ["wss://one.example/", "wss://two.example/"]
      .map(|url| RelayIdentity::try_new(url).unwrap())
      .into_iter()
      .collect();
    let script = vec![
      discovery("ws://127.0.0.1/"),
      discovery("wss://one.example/"),
      discovery("wss://two.example/"),
    ];
    let attempts = run_script(script, 1, permitted.clone()).await;
    let created = attempts.created.lock().unwrap().clone();
    assert_eq!(created.len(), 2);
    assert_eq!(created[0], monitor);
    assert!(permitted.contains(&created[1]));
    assert_eq!(*attempts.driven.lock().unwrap(), created);
    assert_eq!(*attempts.requested.lock().unwrap(), created);

    for (allowed, requests) in [(BTreeSet::new(), 1), (BTreeSet::from([monitor.clone()]), 2)] {
      let attempts = run_script(vec![discovery(monitor.as_str())], 5, allowed).await;
      assert_eq!(*attempts.created.lock().unwrap(), vec![monitor.clone()]);
      assert_eq!(*attempts.driven.lock().unwrap(), vec![monitor.clone()]);
      assert_eq!(
        *attempts.requested.lock().unwrap(),
        vec![monitor.clone(); requests]
      );
    }
  }

  #[test]
  fn group_options_validate_before_network_and_canonicalize_permissions() {
    let parse =
      |args: &[&str]| Options::parse(&args.iter().map(|arg| (*arg).into()).collect::<Vec<_>>());
    let defaults = parse(&[]).unwrap();
    assert_eq!(defaults.monitor.as_str(), DEFAULT_MONITOR.to_owned() + "/");
    assert_eq!(defaults.count, 5);
    assert!(defaults.allowed.is_empty());
    let options = parse(&[
      "--count=1",
      "wss://monitor.example/",
      "--allow-relay=WSS://RELAY.EXAMPLE:443//feed?token=one",
      "--allow-relay=wss://relay.example/feed?token=one",
      "--allow-relay=wss://relay.example/feed?token=two",
    ])
    .unwrap();
    assert_eq!(options.count, 1);
    assert_eq!(options.monitor.as_str(), "wss://monitor.example/");
    assert_eq!(
      options.allowed,
      [
        "wss://relay.example/feed?token=one",
        "wss://relay.example/feed?token=two"
      ]
      .map(|url| RelayIdentity::try_new(url).unwrap())
      .into_iter()
      .collect()
    );
    let max = GroupConfig::default().membership_capacity().get();
    assert_eq!(parse(&[&format!("--count={max}")]).unwrap().count, max);
    let range_error = format!("--count must be an integer in 1..={max}");
    for args in [
      vec!["--count=0".into()],
      vec!["--count=SECRET".into()],
      vec!["--count=-1".into()],
      vec!["--count=".into()],
      vec![format!("--count={}", max + 1)],
      vec![format!("--count={}0", usize::MAX)],
    ] {
      assert_eq!(Options::parse(&args).unwrap_err(), range_error);
    }
    for (args, expected) in [
      (vec!["--allow-relay"], "expected --allow-relay=URL"),
      (vec!["--allow-relay="], "invalid --allow-relay URL"),
      (
        vec!["--allow-relay=wss://user:SECRET@relay.example/feed"],
        "invalid --allow-relay URL",
      ),
      (
        vec!["--allow-relay=https://relay.example/SECRET"],
        "invalid --allow-relay URL",
      ),
      (
        vec!["--allow-relay=wss://relay.example/#SECRET"],
        "invalid --allow-relay URL",
      ),
      (vec!["--count"], "expected --count=N"),
      (
        vec!["--count=1", "--count=2"],
        "--count may appear only once",
      ),
      (vec!["--allow-relays=SECRET"], "unknown relay-group option"),
      (vec!["--seconds=SECRET"], "unknown relay-group option"),
      (
        vec!["wss://monitor.example/", "wss://extra.example/SECRET"],
        "relay-group accepts only one monitor URL",
      ),
      (
        vec!["wss://user:SECRET@monitor.example/"],
        "invalid monitor URL",
      ),
    ] {
      assert_eq!(parse(&args).unwrap_err(), expected);
    }
  }
}
