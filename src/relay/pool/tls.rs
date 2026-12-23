use super::{
  PoolConfig, RelayFactory, RelayIdentity, WebSocketRelayFactory, WebSocketRelayFactoryError,
  websocket_relay,
};
use crate::relay::{Nip01Codec, Relay};
use crate::streams::Driver;
use crate::transport::{
  BoxTransport, ConnectionError, ManagedSocket, TransportConnector, WebSocketConfig,
  connection::connect_websocket,
};
use futures_util::future::BoxFuture;
use std::sync::Arc;

impl WebSocketRelayFactory {
  /// Creates a WSS-only pool factory with host-supplied TLS configuration.
  ///
  /// Pass the result to [`RelayPool::new`](super::RelayPool::new). Before each
  /// connection attempt, including retries, `allowed` receives the canonical
  /// relay URL with path and query. Denial fails the attempt before DNS or TCP.
  /// Redirects fail the handshake. Use a nonblocking policy check.
  ///
  /// The host must also stop existing work on revocation. This check cannot
  /// cancel a handshake already started, retire an open connection, authorize
  /// individual requests, or restrict access to cached events.
  pub fn with_tls(
    config: Arc<rustls::ClientConfig>,
    allowed: impl Fn(&str) -> bool + Send + Sync + 'static,
  ) -> impl RelayFactory<Socket = Nip01Codec<ManagedSocket>, Error = WebSocketRelayFactoryError> {
    TlsFactory {
      config,
      allowed: Arc::new(allowed),
    }
  }
}

#[derive(Clone)]
struct TlsFactory {
  config: Arc<rustls::ClientConfig>,
  allowed: Arc<dyn Fn(&str) -> bool + Send + Sync>,
}

impl RelayFactory for TlsFactory {
  type Socket = Nip01Codec<ManagedSocket>;
  type Error = WebSocketRelayFactoryError;

  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
    websocket_relay(identity, config, Arc::new(self.clone()), Nip01Codec::new)
  }
}

impl TransportConnector for TlsFactory {
  fn connect(&self, url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.connect_with_config(url, WebSocketConfig::default())
  }

  fn connect_with_config(
    &self,
    url: Arc<str>,
    config: WebSocketConfig,
  ) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    let factory = self.clone();
    Box::pin(async move {
      if !url.starts_with("wss://") || !(factory.allowed)(&url) {
        return Err(ConnectionError::Connect("WSS destination denied".into()));
      }
      connect_websocket(url, config, Some(factory.config), None).await
    })
  }
}
