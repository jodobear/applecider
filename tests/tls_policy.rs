//! Destination policy applies to each new connection, including discovered hints.
use applecider::{
  Filter,
  relay::{RelayPool, WebSocketRelayFactory},
  sdk::WebSocketClient,
  store::EventStore,
  streams::Capacity,
};
use std::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  time::Duration,
};

#[tokio::test]
async fn denied_and_cleartext_destinations_get_no_connection() {
  let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
  listener.set_nonblocking(true).unwrap();
  let addr = listener.local_addr().unwrap();
  let checks = Arc::new(AtomicUsize::new(0));
  let observed = checks.clone();
  let tls = rustls::ClientConfig::builder_with_provider(
    rustls::crypto::aws_lc_rs::default_provider().into(),
  )
  .with_safe_default_protocol_versions()
  .unwrap()
  .with_root_certificates(rustls::RootCertStore::empty())
  .with_no_client_auth();
  let factory = WebSocketRelayFactory::with_tls(Arc::new(tls), move |url| {
    observed.fetch_add(1, Ordering::SeqCst);
    url == format!("ws://{addr}/")
  });
  let (pool, network) = RelayPool::new(factory, Default::default()).unwrap();
  let (client, driver) = WebSocketClient::open(EventStore::new(), Capacity::new(2).unwrap(), || 60);
  let network = tokio::spawn(network);
  let owner = tokio::spawn(driver);
  let denied = pool.relay(format!("wss://{addr}/hint")).unwrap();
  let clear = pool.relay(format!("ws://{addr}/")).unwrap();
  assert_eq!(checks.load(Ordering::SeqCst), 0);
  for relay in [&denied, &clear] {
    let outcome = client
      .refresh(relay, Filter::default(), Duration::from_secs(1))
      .await
      .unwrap();
    assert!(!outcome.is_complete());
  }
  assert!(checks.load(Ordering::SeqCst) > 0);
  client.shutdown();
  assert!(owner.await.unwrap().is_empty());
  pool.shutdown();
  network.await.unwrap().unwrap();
  assert_eq!(
    listener.accept().unwrap_err().kind(),
    std::io::ErrorKind::WouldBlock
  );
}
