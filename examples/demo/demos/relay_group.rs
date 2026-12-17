use super::relay_common::{print_group_request, printable, relay_host, stamp, url_host};
use futures_util::StreamExt;
use rustic_applesauce::relay::{
  PoolConfig, RelayGroup, RelayIdentity, RelayPool, RequestEvent, WebSocketRelayFactory,
};
use rustic_applesauce::{Event, Filter};
use std::collections::BTreeSet;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The default NIP-66 monitor queried for relay discovery events.
const DEFAULT_MONITOR: &str = "wss://relay.nostr.watch";
/// Kind 30166: NIP-66 relay discovery.
const RELAY_DISCOVERY_KIND: u64 = 30166;

pub async fn run(monitor: Option<String>, count: usize) {
  let monitor = monitor.unwrap_or_else(|| DEFAULT_MONITOR.into());
  println!("=== one request across {count} random NIP-66 relays ===");
  println!("[demo] group requests complete on the first EOSE plus a 5 second grace");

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

  let discovered = discover_relays(&pool, &monitor).await;
  let chosen = choose(discovered, count);
  if chosen.is_empty() {
    println!("[discovery] no usable relays");
    shutdown(&pool, driver).await;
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
      shutdown(&pool, driver).await;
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

  println!("[summary] completed at {}", stamp(summary.completed));
  match summary.first_eose {
    // Every member settling exhausts the merged source, which ends the request
    // before the grace interval it started can elapse.
    Some(first) if summary.eosed.len() == chosen.len() => println!(
      "[summary] first EOSE at {}, then every relay settled {} later, ending the source early",
      stamp(first),
      stamp(summary.completed.saturating_sub(first))
    ),
    Some(first) => println!(
      "[summary] first EOSE at {}, grace held the request open a further {} for the slower relays",
      stamp(first),
      stamp(summary.completed.saturating_sub(first))
    ),
    None => println!("[summary] no relay reached EOSE; the hard timeout ended the request"),
  }
  println!(
    "[summary] {} deduplicated events, {}/{} relays settled",
    summary.events,
    summary.eosed.len(),
    chosen.len()
  );
  for relay in &chosen {
    let events = summary.per_relay.get(relay).copied().unwrap_or(0);
    let settled = if summary.eosed.contains(relay) {
      "eose"
    } else {
      "unsettled"
    };
    println!(
      "[summary]   {} {events} first-seen, {settled}",
      relay_host(relay)
    );
  }

  shutdown(&pool, driver).await;
}

/// Drains one finite request for NIP-66 discovery events from a single monitor.
async fn discover_relays(
  pool: &RelayPool<WebSocketRelayFactory>,
  monitor: &str,
) -> BTreeSet<RelayIdentity> {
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
      .request_with_timeout(vec![filter], Duration::from_secs(10))
      .activate(),
  );

  let mut seen = 0usize;
  let mut relays = BTreeSet::new();
  while let Some(item) = events.next().await {
    match item {
      Ok(RequestEvent::Event(event)) => {
        seen += 1;
        // RelayIdentity canonicalizes and rejects anything that is not a ws or
        // wss URL, which drops the tor, i2p, and malformed `d` values monitors
        // publish alongside clearnet relays.
        if let Some(url) = discovery_url(&event)
          && let Ok(identity) = RelayIdentity::try_new(url)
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
    "[discovery] {seen} discovery events yielded {} usable relays",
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
