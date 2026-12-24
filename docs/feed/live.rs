use applecider::{
  Event, Filter, VerifiedEvent,
  relay::{ReadRelayFactory, RelayPool},
  sdk::WebSocketClient,
  store::EventStore,
  streams::Capacity,
};
use futures_util::StreamExt;
use std::io::{BufRead, Read, Write};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn now() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_secs()
}

fn show(line: &str) -> Result<()> {
  let mut out = std::io::stdout().lock();
  writeln!(out, "{line}")?;
  Ok(out.flush()?)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
  let url = std::env::args().nth(1).ok_or("supply the fixture URL")?;
  let mut input = Vec::new();
  std::io::stdin()
    .lock()
    .take(65537)
    .read_until(b'\n', &mut input)?;
  if input.len() > 65536 {
    return Err("cache line exceeds 64 KiB, supply one smaller signed note".into());
  }
  let event: Event = serde_json::from_slice(&input)
    .map_err(|_| "cache decode failed, supply one signed note as JSON")?;
  let note = VerifiedEvent::try_from(event)
    .map_err(|e| format!("cache verification failed ({e}), restore the original signed note"))?;
  let size = Capacity::new(3)?;
  let notes = Filter {
    kinds: Some(vec![1]),
    limit: Some(3),
    ..Default::default()
  };
  let mut store = EventStore::new();
  if !store.insert(note, None, now()).stored {
    return Err("cached note refused".into());
  }
  let page = store.timeline(&notes, size);
  let cached = page
    .events
    .first()
    .ok_or("expected cached note")?
    .as_event();
  show(&format!("cached {}", cached.id))?;
  let (pool, network) = RelayPool::new(ReadRelayFactory::loopback(), Default::default())?;
  let relay = pool.relay(&url)?;
  let (client, driver) = WebSocketClient::open(store, size, now);
  let owner = tokio::spawn(driver);
  let transport = tokio::spawn(network);
  let read = async {
    let mut live = client.follow(&relay, notes.clone()).await?;
    while live.report().end.is_none() {
      live.changed().await?;
    }
    if !live.report().is_complete() {
      return Err("live read stopped before EOSE, keep the cached note".into());
    }
    // Read the initial batch before starting the refresh. Its newest note
    // may already differ from the cached one.
    let mut latest = client.observe(notes, size);
    let initial = latest.next().await.ok_or("observation ended")??;
    let previous = initial
      .events
      .first()
      .ok_or("missing initial note")?
      .as_event();
    let profile = Filter {
      kinds: Some(vec![0]),
      authors: Some(vec![cached.pubkey.clone()]),
      limit: Some(1),
      ..Default::default()
    };
    let refresh = client.refresh(&relay, profile, Duration::from_secs(1));
    tokio::pin!(refresh);
    let mut shown = false;
    let report = loop {
      tokio::select! {
        page = latest.next(), if !shown => {
          let page = page.ok_or("observation ended")??;
          if let Some(first) = page.events.first()
            && first.as_event().id != previous.id
          {
            show(&format!("live {}", first.as_event().id))?;
            shown = true;
          }
        }
        result = &mut refresh => break result?,
      }
    };
    show("history unresolved")?;
    if report.is_timeout() {
      return Err("profile refresh timed out, keep the current feed".into());
    }
    for r in [live.report(), report] {
      if !r.is_complete()
        || r.invalid + r.undecodable + r.unmatched + r.dropped + r.future_dated > 0
      {
        return Err("incomplete response, keep the current feed".into());
      }
    }
    Ok::<(), Box<dyn std::error::Error>>(())
  };
  let result = tokio::time::timeout(Duration::from_secs(3), read).await;
  client.shutdown();
  pool.shutdown();
  let (stopped, drained) = tokio::join!(owner, transport);
  if stopped.is_err() {
    eprintln!("store driver failed during shutdown");
  }
  if !matches!(drained, Ok(Ok(_))) {
    eprintln!("relay driver failed during shutdown");
  }
  result
    .map_err(|_| "feed deadline expired, history unresolved, keep the last verified view")??;
  stopped?;
  drained??;
  Ok(())
}
