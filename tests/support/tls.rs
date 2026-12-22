use rustls::{
  ClientConfig, RootCertStore, ServerConfig, ServerConnection, StreamOwned,
  pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{net::TcpStream, sync::Arc, time::Duration};
use tokio::net::TcpListener;

pub const WAIT: Duration = Duration::from_secs(5);

pub fn loopback_tls() -> (ClientConfig, Arc<ServerConfig>) {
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

pub async fn serve(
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
