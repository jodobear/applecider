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

#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::event::{Event, VerifiedEvent};
}

#[path = "support/tls.rs"]
mod tls;
use serde_json::{Value, json};
use std::{
  io::{BufRead, BufReader, Write},
  sync::{Mutex, atomic::AtomicBool},
};
use tls::{WAIT, loopback_tls, serve};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::{Message, accept};

#[tokio::test]
async fn approved_wss_delivers_but_redirect_and_revoked_reconnect_never_dial() {
  let (tls, server) = loopback_tls();
  let feed = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let redirect = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = |l: &TcpListener| format!("wss://{}/feed?q=1", l.local_addr().unwrap());
  let approved = [url(&feed), url(&redirect)];
  let revoked = Arc::new(AtomicBool::new(false));
  let calls = Arc::new(Mutex::new(Vec::new()));
  let log = calls.clone();
  let stopped = revoked.clone();
  let factory = WebSocketRelayFactory::with_tls(Arc::new(tls), move |url| {
    let allow = !stopped.load(Ordering::SeqCst) && approved.iter().any(|u| u == url);
    log.lock().unwrap().push((url.to_owned(), allow));
    allow
  });
  let (pool, network) = RelayPool::new(factory, Default::default()).unwrap();
  let (client, driver) = WebSocketClient::open(EventStore::new(), Capacity::new(2).unwrap(), || 60);
  let network = tokio::spawn(network);
  let owner = tokio::spawn(driver);
  let relay = pool.relay(url(&feed)).unwrap();
  let notes = Filter {
    kinds: Some(vec![1]),
    ..Default::default()
  };
  let (read, ()) = tokio::join!(
    client.refresh(&relay, notes, WAIT),
    serve(&feed, server.clone(), |stream| {
      let mut ws = accept(stream).unwrap();
      let req: Value = serde_json::from_str(ws.read().unwrap().to_text().unwrap()).unwrap();
      assert_eq!(req, json!(["REQ",req[1],{"kinds":[1]}]));
      let note = fixtures::event(fixtures::NOTE_60);
      for frame in [json!(["EVENT", req[1], note]), json!(["EOSE", req[1]])] {
        ws.send(Message::Text(frame.to_string().into())).unwrap();
      }
      let close: Value = serde_json::from_str(ws.read().unwrap().to_text().unwrap()).unwrap();
      assert_eq!(close, json!(["CLOSE", req[1]]));
    }),
  );
  let read = read.unwrap();
  assert!(read.is_complete());
  assert_eq!(read.accepted, 1);

  let other = pool.relay(url(&redirect)).unwrap();
  let destination = url(&target);
  let (reply, ()) = tokio::join!(
    client.refresh(&other, Filter::default(), WAIT),
    serve(&redirect, server, move |stream| {
      let mut http = BufReader::new(stream);
      let mut line = String::new();
      http.read_line(&mut line).unwrap();
      assert_eq!(line, "GET /feed?q=1 HTTP/1.1\r\n");
      while line != "\r\n" {
        line.clear();
        assert_ne!(http.read_line(&mut line).unwrap(), 0);
      }
      write!(
        http.get_mut(),
        "HTTP/1.1 302 Found\r\nLocation: {destination}\r\nContent-Length: 0\r\n\r\n"
      )
      .unwrap();
      http.get_mut().flush().unwrap();
    }),
  );
  assert!(!reply.unwrap().is_complete());

  revoked.store(true, Ordering::SeqCst);
  pool.remove(url(&feed)).unwrap();
  let again = pool.relay(url(&feed)).unwrap();
  let refused = client
    .refresh(&again, Filter::default(), WAIT)
    .await
    .unwrap();
  assert!(!refused.is_complete());
  client.shutdown();
  let store = owner.await.unwrap();
  pool.shutdown();
  network.await.unwrap().unwrap();
  assert_eq!(store.len(), 1);
  let seen = store.seen_on(&fixtures::id(fixtures::NOTE_60)).unwrap();
  assert!(seen.iter().eq([relay.identity()]));
  assert_eq!(
    *calls.lock().unwrap(),
    [
      (url(&feed), true),
      (url(&redirect), true),
      (url(&feed), false)
    ]
  );
  for listener in [feed, redirect, target] {
    assert_eq!(
      listener.into_std().unwrap().accept().unwrap_err().kind(),
      std::io::ErrorKind::WouldBlock
    );
  }
}

#[tokio::test]
async fn public_read_grant_rejects_other_destinations_and_publication_before_demand() {
  use applecider::relay::{PooledRelayError, PublishError, ReadRelayFactory, RelayCapability};
  use futures_util::StreamExt;
  let url = "wss://relay.example.org/";
  let allowed = [url.to_owned()];
  for bad in [
    "ws://relay.example.org/",
    "wss://127.0.0.1/",
    "wss://[::1]/",
    "wss://0177.0.0.1/",
    "wss://127.1/",
    "wss://localhost/",
    "wss://@relay.example.org/",
    "wss://user@relay.example.org/",
    "wss://relay.example.org:443/",
    "wss://relay.example.org/path",
    "wss://relay.example.org/?secret",
    "wss://relay.example.org/#x",
    "wss://relay.example.org./",
    "wss://a..org/",
    "wss://-bad.org/",
    "wss://a_b.org/",
    "wss://relay.example.org\n/",
    "wss://relay%2eexample.org/",
  ] {
    assert!(
      ReadRelayFactory::public(&[url.to_owned(), bad.to_owned()]).is_err(),
      "{bad:?}"
    );
  }
  assert!(ReadRelayFactory::public(&[]).is_err());
  assert!(ReadRelayFactory::public(&[url.into(), url.into()]).is_err());
  let (pool, driver) = RelayPool::new(
    ReadRelayFactory::public(&allowed).unwrap(),
    Default::default(),
  )
  .unwrap();
  for other in [
    "ws://127.0.0.1:7777/",
    "wss://hint.example.org/",
    "wss://relay.example.org/other",
  ] {
    assert!(pool.relay(other).is_err());
  }
  let relay = pool.relay(url).unwrap().with_retry_attempts(2);
  let mut write = relay.publish(fixtures::event(fixtures::NOTE_60)).activate();
  assert!(matches!(
    tokio::time::timeout(WAIT, write.next()).await.unwrap(),
    Some(Err(PooledRelayError::Relay(
      PublishError::CapabilityMissing(RelayCapability::PublishAck)
    )))
  ));
  pool.shutdown();
  driver.await.unwrap();
  assert!(pool.relay(url).is_err());
  assert!(
    relay
      .request(vec![Filter::default()])
      .activate()
      .next()
      .await
      .unwrap()
      .is_err()
  );
}

#[tokio::test]
async fn read_pool_reuses_one_socket_until_revocation_and_forbids_writes_on_it() {
  use applecider::relay::{PooledRelayError, PublishError, ReadRelayFactory, RelayCapability};
  use futures_util::{SinkExt, StreamExt};
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let url = format!("ws://{}/", listener.local_addr().unwrap());
  let (pool, driver) = RelayPool::new(ReadRelayFactory::loopback(), Default::default()).unwrap();
  for denied in [
    "wss://127.0.0.1/",
    "ws://relay.example.org/",
    "ws://10.0.0.1/",
  ] {
    assert!(pool.relay(denied).is_err());
  }
  assert!(pool.relay("ws://[::1]:7777/").is_ok());
  let driver = tokio::spawn(driver);
  let first = pool.relay(&url).unwrap();
  let second = pool.relay(&url).unwrap();
  assert_eq!(first.generation(), second.generation());
  let filter = Filter {
    kinds: Some(vec![1]),
    limit: Some(2),
    ..Default::default()
  };
  let mut live = first.subscribe(vec![filter.clone()]).activate();
  let peer = async {
    let (tcp, _) = listener.accept().await.unwrap();
    let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
    let mut ids = Vec::new();
    for _ in 0..2 {
      let frame = ws.next().await.unwrap().unwrap();
      let req: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
      assert_eq!(req, json!(["REQ",req[1],{"kinds":[1],"limit":2}]));
      ids.push(req[1].clone());
      ws.send(Message::text(json!(["EOSE", req[1]]).to_string()))
        .await
        .unwrap();
    }
    assert_ne!(ids[0], ids[1]);
    for id in ids.iter().rev() {
      let frame = ws.next().await.unwrap().unwrap();
      let close: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
      assert_eq!(close, json!(["CLOSE", id]));
    }
    pool.shutdown();
    assert!(matches!(
      ws.next().await,
      None | Some(Ok(Message::Close(_)))
    ));
  };
  let client = async {
    live.next().await.unwrap().unwrap();
    assert!(matches!(
      second
        .publish(fixtures::event(fixtures::NOTE_60))
        .activate()
        .next()
        .await,
      Some(Err(PooledRelayError::Relay(
        PublishError::CapabilityMissing(RelayCapability::PublishAck)
      )))
    ));
    let mut read = second.request(vec![filter]).activate();
    read.next().await.unwrap().unwrap();
    assert!(read.next().await.is_none());
    drop(live);
    driver.await.unwrap().unwrap();
  };
  tokio::time::timeout(WAIT, async {
    tokio::join!(peer, client);
  })
  .await
  .unwrap();
  assert!(matches!(
    second
      .request(vec![Filter::default()])
      .activate()
      .next()
      .await,
    Some(Err(PooledRelayError::PoolShutdown))
  ));
  assert_eq!(
    listener.into_std().unwrap().accept().unwrap_err().kind(),
    std::io::ErrorKind::WouldBlock
  );
}

#[tokio::test]
async fn forbidden_raw_send_closes_without_driver_panic_or_peer_delivery() {
  use applecider::relay::{ReadRelayFactory, RelayFactory, RelayIdentity, TypedRelaySocket};
  use applecider::transport::SocketFrame;
  use futures_util::StreamExt;
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let id = RelayIdentity::try_new(format!("ws://{}/", listener.local_addr().unwrap())).unwrap();
  let (relay, driver) = ReadRelayFactory::loopback()
    .create(&id, &Default::default())
    .unwrap();
  let driver = tokio::spawn(driver);
  let socket = relay.socket().operation_socket();
  assert!(!socket.capabilities().publish_ack);
  assert!(
    socket
      .send_event(fixtures::event(fixtures::NOTE_60))
      .await
      .is_err()
  );
  let peer = async {
    let (tcp, _) = listener.accept().await.unwrap();
    let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
    assert!(matches!(ws.next().await, Some(Ok(Message::Close(_)))));
  };
  let client = async {
    let lease = socket.inner().lease();
    lease.wait_open().await.unwrap();
    let denied = SocketFrame::Text(r#"["AUTH","forbidden"]"#.into());
    assert!(lease.send(denied).await.is_err());
    relay.shutdown();
    driver.await.unwrap().unwrap();
  };
  tokio::time::timeout(WAIT, async {
    tokio::join!(peer, client);
  })
  .await
  .unwrap();
}
