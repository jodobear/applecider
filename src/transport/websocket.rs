//! Cold, finite WebSocket session specifications.

use crate::streams::BoxStream;
use crate::transport::connection::{BoxTransport, ConnectionError, ReadLimit, SocketFrame};
use futures_util::{Sink, Stream, StreamExt};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig as TungsteniteConfig;
use tokio_tungstenite::tungstenite::{Error, Message, error::CapacityError};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

/// Application data emitted by one cold WebSocket session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebSocketFrame {
  /// UTF-8 text data.
  Text(String),
  /// Binary data.
  Binary(Vec<u8>),
}

/// Validation, handshake, or I/O failure from one WebSocket session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WebSocketError {
  /// The complete-message bound is zero.
  ZeroMaxMessageSize,
  /// The individual-frame bound is zero.
  ZeroMaxFrameSize,
  /// The write buffer is zero.
  ZeroWriteBufferSize,
  /// The maximum write buffer is less than or equal to the write buffer.
  MaxWriteBufferBelowWriteBuffer,
  /// The bounded local close deadline is zero.
  ZeroCloseTimeout,
  /// The endpoint is malformed or does not use `ws`/`wss`.
  InvalidEndpoint(String),
  /// The WebSocket handshake failed.
  Connect(String),
  /// The established session failed.
  Transport(String),
  /// The peer ended the session without a normal close handshake.
  RemoteClose {
    /// Received RFC 6455 close code, when the peer supplied one.
    code: Option<u16>,
    /// Peer reason or a factual description of the missing close frame.
    reason: String,
  },
}

impl fmt::Display for WebSocketError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::ZeroMaxMessageSize => f.write_str("maximum WebSocket message size must be non-zero"),
      Self::ZeroMaxFrameSize => f.write_str("maximum WebSocket frame size must be non-zero"),
      Self::ZeroWriteBufferSize => f.write_str("WebSocket write buffer size must be non-zero"),
      Self::MaxWriteBufferBelowWriteBuffer => {
        f.write_str("maximum WebSocket write buffer must be greater than the write buffer")
      }
      Self::ZeroCloseTimeout => f.write_str("WebSocket close timeout must be non-zero"),
      Self::InvalidEndpoint(error) => write!(f, "invalid WebSocket endpoint: {error}"),
      Self::Connect(error) => write!(f, "WebSocket connection failed: {error}"),
      Self::Transport(error) => write!(f, "WebSocket transport failed: {error}"),
      Self::RemoteClose { code, reason } => {
        write!(f, "WebSocket closed abnormally ({code:?}): {reason}")
      }
    }
  }
}

impl std::error::Error for WebSocketError {}

/// Validated resource and shutdown bounds for a WebSocket session.
#[derive(Clone, Debug)]
pub struct WebSocketConfig {
  /// Maximum complete application message size.
  pub max_message_size: usize,
  /// Maximum individual frame size.
  pub max_frame_size: usize,
  /// Bytes buffered before tungstenite starts writing.
  pub write_buffer_size: usize,
  /// Maximum queued write bytes. Must be greater than [`Self::write_buffer_size`].
  pub max_write_buffer_size: usize,
  /// Maximum time allowed for a peer close response during local teardown.
  pub close_timeout: Duration,
}

impl Default for WebSocketConfig {
  fn default() -> Self {
    Self {
      max_message_size: 16 * 1024 * 1024,
      max_frame_size: 4 * 1024 * 1024,
      write_buffer_size: 128 * 1024,
      max_write_buffer_size: 1024 * 1024,
      close_timeout: Duration::from_secs(5),
    }
  }
}

impl WebSocketConfig {
  /// Rejects zero and internally inconsistent resource limits.
  ///
  /// `max_write_buffer_size` must be strictly greater than `write_buffer_size`.
  pub fn validate(&self) -> Result<(), WebSocketError> {
    if self.max_message_size == 0 {
      return Err(WebSocketError::ZeroMaxMessageSize);
    }
    if self.max_frame_size == 0 {
      return Err(WebSocketError::ZeroMaxFrameSize);
    }
    if self.write_buffer_size == 0 {
      return Err(WebSocketError::ZeroWriteBufferSize);
    }
    if self.max_write_buffer_size <= self.write_buffer_size {
      return Err(WebSocketError::MaxWriteBufferBelowWriteBuffer);
    }
    if self.close_timeout.is_zero() {
      return Err(WebSocketError::ZeroCloseTimeout);
    }
    Ok(())
  }

  pub(crate) fn tungstenite(&self) -> TungsteniteConfig {
    TungsteniteConfig::default()
      .max_message_size(Some(self.max_message_size))
      .max_frame_size(Some(self.max_frame_size))
      .write_buffer_size(self.write_buffer_size)
      .max_write_buffer_size(self.max_write_buffer_size)
  }
}

/// Normal terminal outcome from a remote WebSocket close frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WebSocketClose {
  /// RFC 6455 normal closure (1000).
  Normal,
}

fn classify_close(close: Option<(u16, &str)>) -> Result<WebSocketClose, WebSocketError> {
  match close {
    Some((1000, _)) => Ok(WebSocketClose::Normal),
    Some((code, reason)) => Err(WebSocketError::RemoteClose {
      code: Some(code),
      reason: reason.to_owned(),
    }),
    None => Err(WebSocketError::RemoteClose {
      code: None,
      reason: "transport ended before a normal close frame".into(),
    }),
  }
}

/// Drives a local close future until the peer completes it or the configured
/// deadline forces the transport to be released.
pub(crate) async fn bounded_close<F, T>(close_timeout: Duration, close: F) -> bool
where
  F: Future<Output = T>,
{
  tokio::time::timeout(close_timeout, close).await.is_ok()
}

/// Adapts the native tungstenite socket at the sole frame/control/terminal
/// boundary used by both cold and managed construction.
pub(crate) fn adapt_native(
  socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
  read_limit: Option<Arc<OnceLock<ReadLimit>>>,
) -> BoxTransport {
  adapt_with_guard(socket, Ok, read_limit)
}

#[cfg(test)]
pub(crate) fn adapt_stream<S>(socket: WebSocketStream<S>) -> BoxTransport
where
  S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
  adapt_with_guard(socket, Ok, None)
}

pub(crate) fn adapt_with_guard<S>(
  socket: WebSocketStream<S>,
  outbound: fn(SocketFrame) -> Result<SocketFrame, ConnectionError>,
  read_limit: Option<Arc<OnceLock<ReadLimit>>>,
) -> BoxTransport
where
  S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
  Box::pin(NativeTransport {
    socket,
    outbound,
    read_limit,
    observed_normal_close: false,
  })
}

struct NativeTransport<S> {
  outbound: fn(SocketFrame) -> Result<SocketFrame, ConnectionError>,
  read_limit: Option<Arc<OnceLock<ReadLimit>>>,
  socket: WebSocketStream<S>,
  observed_normal_close: bool,
}

impl<S> Stream for NativeTransport<S>
where
  S: AsyncRead + AsyncWrite + Unpin,
{
  type Item = Result<SocketFrame, ConnectionError>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    loop {
      match Pin::new(&mut self.socket).poll_next(cx) {
        Poll::Ready(Some(Ok(Message::Text(text)))) => {
          return Poll::Ready(Some(Ok(SocketFrame::Text(text.to_string()))));
        }
        Poll::Ready(Some(Ok(Message::Binary(bytes)))) => {
          return Poll::Ready(Some(Ok(SocketFrame::Binary(bytes.to_vec()))));
        }
        Poll::Ready(Some(Ok(Message::Close(Some(frame))))) => {
          match classify_close(Some((u16::from(frame.code), frame.reason.as_ref()))) {
            Ok(WebSocketClose::Normal) => {
              self.observed_normal_close = true;
              return Poll::Ready(None);
            }
            Err(WebSocketError::RemoteClose {
              code: Some(code),
              reason,
            }) => {
              return Poll::Ready(Some(Err(ConnectionError::RemoteClose { code, reason })));
            }
            _ => unreachable!("close classifier only returns close outcomes"),
          }
        }
        Poll::Ready(Some(Ok(Message::Close(None)))) => {
          let Err(WebSocketError::RemoteClose { reason, .. }) = classify_close(None) else {
            unreachable!("missing close data is abnormal")
          };
          return Poll::Ready(Some(Err(ConnectionError::RemoteClosed(Some(reason)))));
        }
        Poll::Ready(Some(Ok(Message::Ping(_)))) | Poll::Ready(Some(Ok(Message::Pong(_)))) => {
          if let Poll::Ready(Err(error)) = Pin::new(&mut self.socket).poll_flush(cx) {
            return Poll::Ready(Some(Err(ConnectionError::Write(error.to_string()))));
          }
        }
        Poll::Ready(Some(Ok(Message::Frame(_)))) => {}
        Poll::Ready(Some(Err(error))) => {
          if let (Some(limit), Error::Capacity(CapacityError::MessageTooLong { size, max_size })) =
            (&self.read_limit, &error)
          {
            limit.get_or_init(|| ReadLimit {
              size: *size,
              max_size: *max_size,
            });
          }
          return Poll::Ready(Some(Err(ConnectionError::Read(error.to_string()))));
        }
        Poll::Ready(None) if self.observed_normal_close => return Poll::Ready(None),
        Poll::Ready(None) => {
          return Poll::Ready(Some(Err(ConnectionError::RemoteClosed(Some(
            "transport ended before a normal close frame".into(),
          )))));
        }
        Poll::Pending => return Poll::Pending,
      }
    }
  }
}

impl<S> Sink<SocketFrame> for NativeTransport<S>
where
  S: AsyncRead + AsyncWrite + Unpin,
{
  type Error = ConnectionError;

  fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Pin::new(&mut self.socket)
      .poll_ready(cx)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }

  fn start_send(mut self: Pin<&mut Self>, item: SocketFrame) -> Result<(), Self::Error> {
    let message = match (self.outbound)(item)? {
      SocketFrame::Text(text) => Message::Text(text.into()),
      SocketFrame::Binary(bytes) => Message::Binary(bytes.into()),
    };
    Pin::new(&mut self.socket)
      .start_send(message)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }

  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Pin::new(&mut self.socket)
      .poll_flush(cx)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }

  fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Pin::new(&mut self.socket)
      .poll_close(cx)
      .map_err(|error| ConnectionError::Write(error.to_string()))
  }
}

#[derive(Clone)]
enum Connector {
  Native,
  #[cfg(test)]
  Counter(Arc<std::sync::atomic::AtomicUsize>),
}

/// An inert, validated specification for one finite physical WebSocket.
#[derive(Clone)]
pub struct ColdWebSocket {
  endpoint: Arc<str>,
  connector: Connector,
  config: WebSocketConfig,
}

impl ColdWebSocket {
  /// Validates a WebSocket endpoint without opening a connection.
  pub fn new(endpoint: impl Into<Arc<str>>) -> Result<Self, WebSocketError> {
    Self::with_config(endpoint, WebSocketConfig::default())
  }

  /// Builds an inert session specification with validated protocol bounds.
  pub fn with_config(
    endpoint: impl Into<Arc<str>>,
    config: WebSocketConfig,
  ) -> Result<Self, WebSocketError> {
    config.validate()?;
    Self::build(endpoint.into(), Connector::Native, config)
  }

  fn build(
    endpoint: Arc<str>,
    connector: Connector,
    config: WebSocketConfig,
  ) -> Result<Self, WebSocketError> {
    let request = endpoint
      .as_ref()
      .into_client_request()
      .map_err(|error| WebSocketError::InvalidEndpoint(error.to_string()))?;
    match request.uri().scheme_str() {
      Some("ws" | "wss") => Ok(Self {
        endpoint,
        connector,
        config,
      }),
      _ => Err(WebSocketError::InvalidEndpoint(
        "endpoint scheme must be ws or wss".into(),
      )),
    }
  }

  /// Creates a cold session stream; the handshake starts on first poll.
  pub fn session(&self) -> BoxStream<Result<WebSocketFrame, WebSocketError>> {
    let endpoint = Arc::clone(&self.endpoint);
    let connector = self.connector.clone();
    let config = self.config.clone();
    Box::pin(async_stream::stream! {
      #[cfg(test)]
      if let Connector::Counter(calls) = &connector {
        use std::sync::atomic::Ordering;
        calls.fetch_add(1, Ordering::SeqCst);
        std::future::pending::<()>().await;
      }
      if matches!(connector, Connector::Native) {
        let request = endpoint.as_ref().into_client_request().expect("endpoint was validated");
        let (socket, _) = match connect_async_with_config(request, Some(config.tungstenite()), false).await {
          Ok(value) => value,
          Err(error) => {
            yield Err(WebSocketError::Connect(error.to_string()));
            return;
          }
        };
        let mut transport = adapt_native(socket, None);
        while let Some(frame) = transport.next().await {
          match frame {
            Ok(SocketFrame::Text(text)) => yield Ok(WebSocketFrame::Text(text)),
            Ok(SocketFrame::Binary(bytes)) => yield Ok(WebSocketFrame::Binary(bytes)),
            Err(ConnectionError::RemoteClose { code, reason }) => {
              yield Err(WebSocketError::RemoteClose { code: Some(code), reason });
              return;
            }
            Err(ConnectionError::RemoteClosed(reason)) => {
              yield Err(WebSocketError::RemoteClose {
                code: None,
                reason: reason.unwrap_or_else(|| "peer omitted close details".into()),
              });
              return;
            }
            Err(error) => {
              yield Err(WebSocketError::Transport(error.to_string()));
              return;
            }
          }
        }
      }
    })
  }

  #[cfg(test)]
  fn new_for_test(
    endpoint: impl Into<Arc<str>>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
  ) -> Result<Self, WebSocketError> {
    Self::build(
      endpoint.into(),
      Connector::Counter(calls),
      WebSocketConfig::default(),
    )
  }
}

#[cfg(test)]
mod tests {
  use super::{
    ColdWebSocket, WebSocketClose, WebSocketConfig, WebSocketError, bounded_close, classify_close,
  };
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use std::time::Duration;

  // Preserve real duplex reads/writes while withholding flush completion.
  struct PendingFlush(tokio::io::DuplexStream);

  impl tokio::io::AsyncRead for PendingFlush {
    fn poll_read(
      mut self: std::pin::Pin<&mut Self>,
      cx: &mut std::task::Context<'_>,
      buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
      std::pin::Pin::new(&mut self.0).poll_read(cx, buf)
    }
  }

  impl tokio::io::AsyncWrite for PendingFlush {
    fn poll_write(
      mut self: std::pin::Pin<&mut Self>,
      cx: &mut std::task::Context<'_>,
      buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
      std::pin::Pin::new(&mut self.0).poll_write(cx, buf)
    }
    fn poll_flush(
      self: std::pin::Pin<&mut Self>,
      _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
      std::task::Poll::Pending
    }
    fn poll_shutdown(
      mut self: std::pin::Pin<&mut Self>,
      cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
      std::pin::Pin::new(&mut self.0).poll_shutdown(cx)
    }
  }

  struct DuplexConnector(std::sync::Mutex<Option<super::BoxTransport>>);

  impl crate::transport::TransportConnector for DuplexConnector {
    fn connect(
      &self,
      _: Arc<str>,
    ) -> futures_util::future::BoxFuture<'static, Result<super::BoxTransport, super::ConnectionError>>
    {
      let transport = self.0.lock().unwrap().take().unwrap();
      Box::pin(async move { Ok(transport) })
    }
  }

  #[tokio::test(start_paused = true)]
  async fn managed_native_duplex_reads_during_pending_flush() {
    use crate::transport::{
      ConnectionConfig, ConnectionEvent, SocketFrame, managed_socket_with_connector,
    };
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{
      WebSocketStream,
      tungstenite::{Message, protocol::Role},
    };

    let (client, server) = tokio::io::duplex(1024);
    let client = WebSocketStream::from_raw_socket(PendingFlush(client), Role::Client, None).await;
    let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
    let connector = Arc::new(DuplexConnector(std::sync::Mutex::new(Some(
      super::adapt_stream(client),
    ))));
    let (socket, driver) =
      managed_socket_with_connector("ws://example.test", ConnectionConfig::default(), connector)
        .unwrap();
    let driver = tokio::spawn(driver);
    let mut events = socket.subscribe();
    events.wait_open().await.unwrap();
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Opened))
    ));
    socket
      .try_send(SocketFrame::Text("outbound".into()))
      .unwrap();
    assert_eq!(
      server.next().await.unwrap().unwrap(),
      Message::Text("outbound".into())
    );
    server.send(Message::Text("inbound".into())).await.unwrap();
    assert!(matches!(
      tokio::time::timeout(Duration::from_secs(1), events.next()).await.unwrap(),
      Some(Ok(ConnectionEvent::Frame { frame })) if *frame == SocketFrame::Text("inbound".into())
    ));
    socket.shutdown();
    tokio::time::advance(Duration::from_secs(5)).await;
    driver.await.unwrap().unwrap();
  }

  #[test]
  fn invalid_endpoints_fail_before_connector_or_transport_allocation() {
    let calls = Arc::new(AtomicUsize::new(0));
    for endpoint in ["not a url", "http://example.test", "ftp://example.test"] {
      assert!(matches!(
        ColdWebSocket::new_for_test(endpoint, Arc::clone(&calls)),
        Err(WebSocketError::InvalidEndpoint(_))
      ));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
  }

  #[test]
  fn websocket_limits_and_close_timeout_are_validated() {
    let config = WebSocketConfig::default();
    assert!(config.max_message_size > 0);
    assert!(config.max_frame_size > 0);
    assert!(config.write_buffer_size > 0);
    assert!(!config.close_timeout.is_zero());

    let mut invalid = config;
    invalid.max_message_size = 0;
    assert!(invalid.validate().is_err());
  }

  #[test]
  fn equal_websocket_write_limits_must_fail_preflight() {
    let config = WebSocketConfig {
      write_buffer_size: 1024,
      max_write_buffer_size: 1024,
      ..WebSocketConfig::default()
    };
    assert_eq!(
      config.validate(),
      Err(WebSocketError::MaxWriteBufferBelowWriteBuffer)
    );
    assert!(matches!(
      ColdWebSocket::with_config("wss://example.test", config),
      Err(WebSocketError::MaxWriteBufferBelowWriteBuffer)
    ));
  }

  #[test]
  fn websocket_write_buffer_boundaries() {
    for (maximum, expected) in [
      (1023, Err(WebSocketError::MaxWriteBufferBelowWriteBuffer)),
      (1025, Ok(())),
    ] {
      let config = WebSocketConfig {
        write_buffer_size: 1024,
        max_write_buffer_size: maximum,
        ..WebSocketConfig::default()
      };
      assert_eq!(config.validate(), expected);
    }
  }

  #[test]
  fn only_normal_close_completes_without_error() {
    assert_eq!(
      classify_close(Some((1000, "done"))),
      Ok(WebSocketClose::Normal)
    );
    for code in [1001, 1002, 1003, 1007, 1008, 1009, 1011, 1006] {
      assert!(matches!(
        classify_close(Some((code, "peer reason"))),
        Err(WebSocketError::RemoteClose { code: Some(actual), reason })
          if actual == code && reason == "peer reason"
      ));
    }
    assert!(matches!(
      classify_close(None),
      Err(WebSocketError::RemoteClose { code: None, .. })
    ));
  }

  #[tokio::test(start_paused = true)]
  async fn managed_peer_control_and_close_handshake() {
    assert_eq!(
      classify_close(Some((1000, "done"))),
      Ok(WebSocketClose::Normal)
    );
    assert!(matches!(
      classify_close(Some((1008, "policy"))),
      Err(WebSocketError::RemoteClose { code: Some(1008), reason }) if reason == "policy"
    ));
    assert!(bounded_close(Duration::from_secs(5), async { true }).await);
  }

  #[tokio::test(start_paused = true)]
  async fn silent_peer_is_released_at_close_timeout() {
    let close = tokio::spawn(bounded_close(
      Duration::from_secs(5),
      std::future::pending::<()>(),
    ));
    tokio::time::advance(Duration::from_secs(4)).await;
    assert!(!close.is_finished());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(!close.await.unwrap());
  }
}
