//! Inert grants. Each public connection resolves again and dials one checked address.
use super::{PoolConfig, RelayFactory, RelayIdentity, WebSocketRelayFactoryError, websocket_relay};
use crate::relay::{ClientMessage, Nip01Codec, Relay, decode_client_message};
use crate::streams::Driver;
use crate::transport::{
  BoxTransport, ConnectionError, ManagedSocket, SocketFrame, TransportConnector, WebSocketConfig,
  websocket::adapt_native,
};
use futures_util::{SinkExt, StreamExt, future::BoxFuture};
use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio::net::{TcpStream, lookup_host};
use tokio_tungstenite::client_async_tls_with_config;
use url::{Host, Url};

/// Restricts a pool to local WS reads or one immutable set of public WSS destinations.
///
/// Use a fresh pool and store per permission set. On revocation stop reads, shut down
/// and join both drivers, and discard the store. Removing one entry permits a new
/// connection to the same authorized destination. Keep automatic retries disabled
/// when the caller must distinguish policy denials from transient failures.
#[derive(Clone)]
pub struct ReadRelayFactory {
  public: Option<Arc<HashSet<RelayIdentity>>>,
}

/// Invalid read grant, denied destination or managed socket setup failure.
#[derive(Debug)]
#[non_exhaustive]
pub enum ReadRelayError {
  /// Expected a canonical DNS name over WSS on port 443 at the root path.
  InvalidUrl,
  /// A public grant must list distinct destinations.
  EmptyOrDuplicate,
  /// This destination is outside the pool's permission set.
  Denied,
  /// The managed socket rejected its configuration.
  Setup(WebSocketRelayFactoryError),
}

impl std::fmt::Display for ReadRelayError {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    match self {
      Self::InvalidUrl => f.write_str(
        "expected wss://lowercase.dns.name/ without port, credentials, query or fragment",
      ),
      Self::EmptyOrDuplicate => f.write_str("expected one or more distinct public relays"),
      Self::Denied => f.write_str("read destination denied"),
      Self::Setup(error) => error.fmt(f),
    }
  }
}
impl std::error::Error for ReadRelayError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Setup(error) => Some(error),
      _ => None,
    }
  }
}

impl ReadRelayFactory {
  /// Accept only WS identities with numeric loopback addresses.
  pub fn loopback() -> Self {
    Self { public: None }
  }

  /// Check grant syntax without DNS or I/O. Only canonical ASCII DNS roots are accepted.
  pub fn validate_public(input: &str) -> Result<RelayIdentity, ReadRelayError> {
    let host = input
      .strip_prefix("wss://")
      .and_then(|s| s.strip_suffix('/'))
      .ok_or(ReadRelayError::InvalidUrl)?;
    if host.len() > 253
      || !host.contains('.')
      || host.split('.').any(|label| {
        label.is_empty()
          || label.len() > 63
          || label.starts_with('-')
          || label.ends_with('-')
          || !label
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
      })
    {
      return Err(ReadRelayError::InvalidUrl);
    }
    let identity = RelayIdentity::try_new(input).map_err(|_| ReadRelayError::InvalidUrl)?;
    if identity.as_str() != input || !matches!(Host::parse(host), Ok(Host::Domain(_))) {
      return Err(ReadRelayError::InvalidUrl);
    }
    Ok(identity)
  }

  /// Approve exactly these public roots. Every dial checks all resolved addresses.
  /// Only REQ and CLOSE can reach the wire. An AUTH challenge ends the session.
  pub fn public(urls: &[String]) -> Result<Self, ReadRelayError> {
    let grants = urls
      .iter()
      .map(|s| Self::validate_public(s))
      .collect::<Result<HashSet<_>, _>>()?;
    if grants.is_empty() || grants.len() != urls.len() {
      return Err(ReadRelayError::EmptyOrDuplicate);
    }
    Ok(Self {
      public: Some(Arc::new(grants)),
    })
  }
}

impl RelayFactory for ReadRelayFactory {
  type Socket = Nip01Codec<ManagedSocket>;
  type Error = ReadRelayError;

  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
    let url = Url::parse(identity.as_str()).map_err(|_| ReadRelayError::Denied)?;
    let destination = match &self.public {
      Some(grants) if grants.contains(identity) => {
        Destination::Public(url.domain().ok_or(ReadRelayError::Denied)?.to_owned())
      }
      None if url.scheme() == "ws" => {
        let ip = match url.host() {
          Some(Host::Ipv4(ip)) => IpAddr::V4(ip),
          Some(Host::Ipv6(ip)) => IpAddr::V6(ip),
          _ => return Err(ReadRelayError::Denied),
        };
        if !ip.is_loopback() {
          return Err(ReadRelayError::Denied);
        }
        Destination::Local(SocketAddr::new(ip, url.port().unwrap_or(80)))
      }
      _ => return Err(ReadRelayError::Denied),
    };
    websocket_relay(
      identity,
      config,
      Arc::new(destination),
      Nip01Codec::read_only,
    )
    .map_err(ReadRelayError::Setup)
  }
}

// The factory binds this private connector to one immutable managed socket.
#[derive(Clone)]
enum Destination {
  Local(SocketAddr),
  Public(String),
}

impl TransportConnector for Destination {
  fn connect(&self, url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.connect_with_config(url, WebSocketConfig::default())
  }

  fn connect_with_config(
    &self,
    url: Arc<str>,
    config: WebSocketConfig,
  ) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    let destination = self.clone();
    Box::pin(async move {
      let addr = match &destination {
        Self::Local(addr) => *addr,
        Self::Public(host) => {
          // Absolute lookup avoids resolver search suffixes. Keep original host for TLS and HTTP.
          let name = format!("{host}.");
          let answers = lookup_host((name.as_str(), 443))
            .await
            .map_err(connect_error)?;
          public_address(answers)?
        }
      };
      let tcp = TcpStream::connect(addr).await.map_err(connect_error)?;
      let (socket, _) =
        client_async_tls_with_config(url.as_ref(), tcp, Some(config.tungstenite()), None)
          .await
          .map_err(connect_error)?;
      let transport = adapt_native(socket).with(|frame| std::future::ready(read_frame(frame)));
      if matches!(destination, Self::Public(_)) {
        return Ok(Box::pin(transport.map(reject_auth)) as BoxTransport);
      }
      Ok(Box::pin(transport) as BoxTransport)
    })
  }
}

fn connect_error(error: impl std::fmt::Display) -> ConnectionError {
  ConnectionError::Connect(error.to_string())
}

// Raw socket access through RelayFactory::create must obey the same wire restriction.
fn read_frame(frame: SocketFrame) -> Result<SocketFrame, ConnectionError> {
  if let SocketFrame::Text(raw) = &frame
    && matches!(
      decode_client_message(raw),
      Ok(ClientMessage::Req { .. } | ClientMessage::Close { .. })
    )
  {
    return Ok(frame);
  }
  Err(ConnectionError::Write("read-only relay".into()))
}

fn reject_auth(
  frame: Result<SocketFrame, ConnectionError>,
) -> Result<SocketFrame, ConnectionError> {
  let frame = frame?;
  let data = match &frame {
    SocketFrame::Text(s) => s.as_bytes(),
    SocketFrame::Binary(b) => b.as_slice(),
  };
  if serde_json::from_slice::<(String, serde::de::IgnoredAny)>(data)
    .is_ok_and(|(label, _)| label == "AUTH")
  {
    return Err(ConnectionError::Read(
      "relay requested authentication".into(),
    ));
  }
  Ok(frame)
}

fn public_address(
  answers: impl Iterator<Item = SocketAddr>,
) -> Result<SocketAddr, ConnectionError> {
  let mut first = None;
  for addr in answers {
    if !public_ip(addr.ip()) {
      return Err(connect_error("nonpublic relay address"));
    }
    first.get_or_insert(addr);
  }
  first.ok_or_else(|| connect_error("no relay addresses"))
}

// Conservative subset of unicast. Exclude IANA special-purpose blocks including
// shared, documentation, benchmark, translation and transition addresses.
fn public_ip(ip: IpAddr) -> bool {
  match ip {
    IpAddr::V4(ip) => !matches!(
      ip.octets(),
      [0 | 10 | 127 | 224..=255, ..]
        | [100, 64..=127, ..]
        | [169, 254, ..]
        | [172, 16..=31, ..]
        | [192, 0, 0 | 2, _]
        | [192, 31, 196, _]
        | [192, 52, 193, _]
        | [192, 175, 48, _]
        | [192, 88, 99, _]
        | [192, 168, ..]
        | [198, 18 | 19, ..]
        | [198, 51, 100, _]
        | [203, 0, 113, _]
    ),
    IpAddr::V6(ip) => {
      let [a, b, c, ..] = ip.segments();
      (0x2000..=0x3fff).contains(&a)
        && [a, b, c] != [0x2620, 0x4f, 0x8000]
        && !matches!(
          (a, b),
          (0x2001, 0..=0x1ff | 0xdb8) | (0x2002, _) | (0x3fff, 0..=0xfff)
        )
    }
  }
}

#[cfg(test)]
#[path = "../../../tests/support/tls.rs"]
mod tls;

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn validate_whole_answer_before_selecting_first_address() {
    let v4 = "104.21.61.55:443".parse().unwrap();
    let v6 = "[2606:4700:3037::ac43:ce80]:443".parse().unwrap();
    assert_eq!(public_address([v4, v6].into_iter()).unwrap(), v4);
    assert_eq!(public_address([v6, v4].into_iter()).unwrap(), v6);
    assert!(public_address(std::iter::empty()).is_err());
    for ip in [
      "0.1.2.3",
      "10.1.2.3",
      "100.64.0.1",
      "100.127.0.1",
      "127.0.0.2",
      "169.254.1.1",
      "172.16.0.1",
      "172.31.0.1",
      "192.0.0.1",
      "192.0.2.1",
      "192.31.196.1",
      "192.52.193.1",
      "192.88.99.1",
      "192.168.0.1",
      "192.175.48.1",
      "198.18.0.1",
      "198.19.0.1",
      "198.51.100.1",
      "203.0.113.1",
      "224.1.2.3",
      "240.1.2.3",
      "255.255.255.255",
      "::",
      "::1",
      "::ffff:104.21.61.55",
      "64:ff9b::1",
      "100::1",
      "2001:1ff::1",
      "2001:db8::1",
      "2002::1",
      "2620:4f:8000::1",
      "3fff:fff::1",
      "fc00::1",
      "fe80::1",
      "ff02::1",
    ] {
      let bad = SocketAddr::new(ip.parse().unwrap(), 443);
      assert!(public_address([v4, bad].into_iter()).is_err(), "{ip}");
      assert!(public_address([bad, v6].into_iter()).is_err(), "{ip}");
    }
  }

  #[test]
  fn raw_socket_guard_rejects_publication_binary_and_authentication() {
    for raw in [r#"["REQ","a",{}]"#, r#"["CLOSE","a"]"#] {
      assert!(read_frame(SocketFrame::Text(raw.into())).is_ok());
    }
    let event = format!(r#"["EVENT",{}]"#, crate::fixtures::NOTE_60);
    assert!(read_frame(SocketFrame::Text(event)).is_err());
    let auth = r#"["AUTH","challenge"]"#;
    assert!(read_frame(SocketFrame::Text(auth.into())).is_err());
    assert!(read_frame(SocketFrame::Binary(vec![])).is_err());
    assert!(reject_auth(Ok(SocketFrame::Text(auth.into()))).is_err());
    assert!(reject_auth(Ok(SocketFrame::Binary(auth.as_bytes().into()))).is_err());
    assert!(reject_auth(Ok(SocketFrame::Text(r#"["EOSE","a"]"#.into()))).is_ok());
  }

  #[tokio::test]
  async fn pinned_tcp_uses_original_sni_and_rejects_untrusted_cert() {
    use std::io::Read;
    let (_, server) = tls::loopback_tls();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dial = Destination::Local(listener.local_addr().unwrap());
    let (result, ()) = tokio::join!(
      dial.connect("wss://relay.example.org/".into()),
      tls::serve(&listener, server, |mut stream| {
        assert!(stream.read(&mut [0; 1]).is_err());
        assert_eq!(stream.conn.server_name(), Some("relay.example.org"));
      })
    );
    assert!(matches!(result,Err(ConnectionError::Connect(msg)) if msg.contains("certificate")));
  }
}
