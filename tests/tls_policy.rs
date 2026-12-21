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

use rustls::{
  ClientConfig, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
  pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use serde_json::{Value, json};
use std::{
  io::{BufRead, BufReader, Write},
  net::TcpStream,
  sync::{Mutex, atomic::AtomicBool},
};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::{Message, accept};

const WAIT: Duration = Duration::from_secs(5);

fn loopback_tls() -> (ClientConfig, Arc<ServerConfig>) {
  // One short-lived certificate. Key and cert stay in the child pipe and test memory.
  let pem = std::process::Command::new("openssl")
    .args([
      "req",
      "-x509",
      "-newkey",
      "ec",
      "-pkeyopt",
      "ec_paramgen_curve:prime256v1",
      "-nodes",
      "-keyout",
      "-",
      "-days",
      "1",
      "-subj",
      "/CN=localhost",
      "-addext",
      "subjectAltName=IP:127.0.0.1",
      "-addext",
      "basicConstraints=critical,CA:FALSE",
    ])
    .output()
    .expect("openssl req for the loopback WSS fixture");
  assert!(
    pem.status.success(),
    "{}",
    String::from_utf8_lossy(&pem.stderr)
  );
  let cert = CertificateDer::from_pem_slice(&pem.stdout).unwrap();
  let key = PrivateKeyDer::from_pem_slice(&pem.stdout).unwrap();
  let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
  let server = ServerConfig::builder_with_provider(provider.clone())
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert.clone()], key)
    .unwrap();
  let mut roots = RootCertStore::empty();
  roots.add(cert).unwrap();
  let client = ClientConfig::builder_with_provider(provider)
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
  (client, Arc::new(server))
}

async fn serve(
  listener: &TcpListener,
  config: Arc<ServerConfig>,
  handle: impl FnOnce(StreamOwned<ServerConnection, TcpStream>) + Send + 'static,
) {
  let (socket, _) = tokio::time::timeout(WAIT, listener.accept())
    .await
    .unwrap()
    .unwrap();
  let socket = socket.into_std().unwrap();
  tokio::task::spawn_blocking(move || {
    socket.set_nonblocking(false).unwrap();
    socket.set_read_timeout(Some(WAIT)).unwrap();
    socket.set_write_timeout(Some(WAIT)).unwrap();
    handle(StreamOwned::new(
      ServerConnection::new(config).unwrap(),
      socket,
    ));
  })
  .await
  .unwrap();
}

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
