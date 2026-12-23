//! Demand-driven client connection transport.

pub mod connection;
pub mod websocket;

pub use connection::{
  BackoffConfig, BackoffState, BoxTransport, ConnectionConfig, ConnectionConfigError,
  ConnectionDriverError, ConnectionError, ConnectionEvent, ConnectionFailure, ConnectionLease,
  ConnectionState, ConstructionBackoff, FrameTransport, LeaseSendError, ManagedSocket,
  ManagedSocketEvent, ManagedSocketSetupError, ReadLimit, SocketDriver, SocketEvents, SocketFrame,
  StreamError, TokioWebSocketConnector, TransportConnector, managed_socket,
  managed_socket_with_connector,
};
pub use websocket::{
  ColdWebSocket, WebSocketClose, WebSocketConfig, WebSocketError, WebSocketFrame,
};
