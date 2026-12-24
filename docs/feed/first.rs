use applecider::{
  Filter,
  relay::{ReadRelayFactory, RelayPool},
  sdk::WebSocketClient,
  store::EventStore,
  streams::Capacity,
};
use std::{io::Write, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
  let url = std::env::args().nth(1).ok_or("supply the fixture URL")?;
  let (pool, network) = RelayPool::new(ReadRelayFactory::loopback(), Default::default())?;
  let relay = pool.relay(&url)?;
  let size = Capacity::new(3)?;
  let notes = Filter {
    kinds: Some(vec![1]),
    limit: Some(3),
    ..Filter::default()
  };
  let (client, driver) = WebSocketClient::open(EventStore::new(), size, || 1000);
  let owner = tokio::spawn(driver);
  let transport = tokio::spawn(network);
  let result = client
    .refresh(&relay, notes.clone(), Duration::from_secs(1))
    .await;
  client.shutdown();
  pool.shutdown();
  let (store, drained) = tokio::join!(owner, transport);
  if !matches!(drained, Ok(Ok(_))) {
    eprintln!("relay driver failed during shutdown");
  }
  if let Ok(store) = &store {
    let mut out = std::io::stdout().lock();
    for event in store.timeline(&notes, size).events {
      writeln!(out, "{}", event.as_event().id)?;
    }
  } else {
    eprintln!("store driver failed during shutdown");
  }
  let r = result?;
  if !r.is_complete() || r.invalid + r.unmatched + r.undecodable + r.dropped > 0 {
    return Err("incomplete feed, keep verified rows and check relay response".into());
  }
  store?;
  drained??;
  Ok(())
}
