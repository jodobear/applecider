use applecider::{
  Event, Filter, VerifiedEvent, relay::ReadRelayFactory, sdk::ReadSession, store::EventStore,
  streams::Capacity,
};
use futures_util::StreamExt;
use std::io::{self, BufRead, Read, Write};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn now() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .unwrap_or_default()
    .as_secs()
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
  let url = std::env::args().nth(1).ok_or("supply the fixture URL")?;
  let mut input = Vec::new();
  let mut stdin = io::stdin().lock().take(65537);
  if stdin.read_until(b'\n', &mut input)? > 65536 {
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
  if !notes.matches(note.as_event()) {
    return Err("expected cached note".into());
  }
  if !store.insert(note.clone(), None, now()).stored {
    return Err("cached note refused".into());
  }
  let author = &note.as_event().pubkey;
  let mut out = io::stdout().lock();
  writeln!(out, "cached {}", note.as_event().id)?;
  out.flush()?;
  let factory = ReadRelayFactory::loopback();
  let (session, relay) = ReadSession::open(factory, &url, store, size, now)?;
  let client = session.client();
  let read = async {
    let mut live = client.follow(&relay, notes.clone()).await?;
    if !live.initial().await?.is_complete() {
      return Err("live read stopped before EOSE, keep the cached note".into());
    }
    let mut latest = client.observe(notes.clone(), size);
    let initial = latest.next().await.ok_or("observation ended")??;
    let previous = initial.events.first().ok_or("missing initial note")?;
    let mut show_change = |page: &applecider::store::Timeline| -> io::Result<bool> {
      let Some(head) = page.events.first() else {
        return Ok(false);
      };
      if head.as_event().id == previous.as_event().id {
        return Ok(false);
      }
      writeln!(out, "live {}", head.as_event().id)?;
      out.flush()?;
      Ok(true)
    };
    let refresh = client.refresh_profile(&relay, author, Duration::from_secs(1));
    tokio::pin!(refresh);
    let report = loop {
      tokio::select! {
        result = &mut refresh => {
          // A fast refresh can win before the next snapshot reaches this task.
          show_change(&client.timeline(&notes, size).await?)?;
          break result;
        }
        page = latest.next() => {
          if show_change(&page.ok_or("observation ended")??)? { break refresh.await; }
        }
      }
    };
    Ok::<_, Box<dyn std::error::Error>>((live.report().is_clean(), report))
  };
  let result = tokio::time::timeout(Duration::from_secs(3), read).await;
  let end = session.shutdown().await;
  let stopped = end.shutdown.inspect_err(|e| eprintln!("{e}"));
  let (clean, report) = result
    .map_err(|_| "feed deadline expired, history unresolved, keep the last verified view")??;
  if !clean {
    eprintln!("live read incomplete, keep the current feed");
  }
  let report = report?;
  let profile = end
    .store
    .and_then(|store| store.profile(author)?.content())
    .transpose()
    .inspect_err(|_| eprintln!("unreadable profile"));
  if let Ok(Some(content)) = &profile
    && let Some(name) = content.name()
  {
    writeln!(out, "profile {name:?}")?;
  }
  writeln!(out, "history unresolved")?;
  if report.is_timeout() {
    return Err("profile refresh timed out, keep the current feed".into());
  }
  if !clean || !report.is_clean() || profile.is_err() {
    return Err("incomplete response, keep the current feed".into());
  }
  stopped.map_err(Into::into)
}
