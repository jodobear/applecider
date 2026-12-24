use applecider::{Filter, relay::ReadRelayFactory, sdk::ReadSession, streams::Capacity};
use std::{io::Write, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  let url = std::env::args().nth(1).ok_or("supply the fixture URL")?;
  let size = Capacity::new(3)?;
  let notes = Filter {
    kinds: Some(vec![1]),
    limit: Some(3),
    ..Filter::default()
  };
  let factory = ReadRelayFactory::loopback();
  let (session, relay) = ReadSession::open(factory, &url, Default::default(), size, || 1000)?;
  let timeout = Duration::from_secs(1);
  let client = session.client();
  let read = client.refresh(&relay, notes.clone(), timeout).await;
  let end = session.shutdown().await;
  let stopped = end.shutdown.inspect_err(|e| eprintln!("{e}"));
  if let Some(store) = end.store {
    for event in store.timeline(&notes, size).events {
      writeln!(std::io::stdout().lock(), "{}", event.as_event().id)?;
    }
  }
  let r = read?;
  if !r.is_complete() || r.invalid + r.unmatched + r.undecodable + r.dropped > 0 {
    return Err("incomplete feed, keep verified rows and check relay response".into());
  }
  stopped.map_err(Into::into)
}
