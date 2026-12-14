//! Demand-driven, protocol-neutral connection primitives.
//!
//! [`managed_socket`] creates a cheap, cloneable [`ManagedSocket`] and an
//! explicit [`SocketDriver`]. Construction performs no I/O. The caller spawns
//! or awaits the driver; see its documentation for current execution limits.

use crate::streams::share::{ShareConfig, Shared as StreamShared, SharedView};
use crate::streams::{
  BoxStream, DriverError, Duplex, Latest, Multicast, SendError, Sender, Source,
};
use crate::transport::websocket::{
  ColdWebSocket, WebSocketConfig, WebSocketError, adapt_native, bounded_close,
};
use futures_util::future::BoxFuture;
use futures_util::{Future, Sink, SinkExt, Stream, StreamExt};
use std::collections::HashSet;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::{Instant, timeout};
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

pub use crate::streams::StreamError;

/// Application data carried by the WebSocket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SocketFrame {
  Text(String),
  Binary(Vec<u8>),
}

/// A recoverable transport or connection failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionError {
  Connect(String),
  ConnectTimeout,
  Read(String),
  Write(String),
  RemoteClosed(Option<String>),
  /// Peer close retaining the received RFC 6455 code and reason.
  RemoteClose {
    code: u16,
    reason: String,
  },
}

impl fmt::Display for ConnectionError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Connect(error) => write!(f, "connection failed: {error}"),
      Self::ConnectTimeout => f.write_str("connection attempt timed out"),
      Self::Read(error) => write!(f, "socket read failed: {error}"),
      Self::Write(error) => write!(f, "socket write failed: {error}"),
      Self::RemoteClosed(Some(reason)) => write!(f, "remote closed the socket: {reason}"),
      Self::RemoteClosed(None) => f.write_str("remote closed the socket"),
      Self::RemoteClose { code, reason } => {
        write!(f, "remote closed the socket ({code}): {reason}")
      }
    }
  }
}

impl std::error::Error for ConnectionError {}

/// Invalid user-supplied connection configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConnectionConfigError {
  ZeroCommandCapacity,
  ZeroEventCapacity,
  ZeroConnectTimeout,
  InvalidBackoffMultiplier,
  MaxBackoffBelowInitial,
  /// Invalid native WebSocket resource or teardown configuration.
  InvalidWebSocketConfig(WebSocketError),
}

impl fmt::Display for ConnectionConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::ZeroCommandCapacity => f.write_str("command capacity must be non-zero"),
      Self::ZeroEventCapacity => f.write_str("event capacity must be non-zero"),
      Self::ZeroConnectTimeout => f.write_str("connect timeout must be non-zero"),
      Self::InvalidBackoffMultiplier => {
        f.write_str("backoff multiplier must be finite and at least 1.0")
      }
      Self::MaxBackoffBelowInitial => {
        f.write_str("maximum backoff must not be below initial backoff")
      }
      Self::InvalidWebSocketConfig(error) => write!(f, "invalid WebSocket configuration: {error}"),
    }
  }
}

impl std::error::Error for ConnectionConfigError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::InvalidWebSocketConfig(error) => Some(error),
      _ => None,
    }
  }
}

/// Failure to construct a managed socket from public setup input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ManagedSocketSetupError {
  InvalidUrl(String),
  InvalidConfig(ConnectionConfigError),
}

impl fmt::Display for ManagedSocketSetupError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidUrl(error) => write!(f, "invalid WebSocket URL: {error}"),
      Self::InvalidConfig(error) => error.fmt(f),
    }
  }
}

impl std::error::Error for ManagedSocketSetupError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::InvalidConfig(error) => Some(error),
      Self::InvalidUrl(_) => None,
    }
  }
}

/// Latest lifecycle state. This is delivered through a `watch` channel.
#[derive(Clone, Debug)]
pub enum ConnectionState {
  Dormant,
  Connecting {
    attempt: u32,
  },
  Open,
  KeepingAlive {
    until: Instant,
  },
  BackingOff {
    attempt: u32,
    retry_at: Instant,
    error: Arc<ConnectionError>,
  },
  ShuttingDown,
  Stopped,
}

/// Focused socket construction cooldown state.
#[derive(Clone, Debug)]
pub enum BackoffState {
  /// A requested construction may proceed immediately.
  Ready,
  /// Requested construction waits until this bounded deadline.
  CoolingDown {
    /// Number of consecutive classified failures.
    failed_attempts: u32,
    /// Earliest time another requested construction may start.
    retry_at: Instant,
    /// Failure responsible for the current cooldown.
    cause: Arc<ConnectionError>,
  },
}

impl ConnectionState {
  /// Returns whether application frames may currently be sent.
  pub fn is_open(&self) -> bool {
    matches!(self, Self::Open | Self::KeepingAlive { .. })
  }
}

/// Loss-detecting event stream emitted by the driver.
#[derive(Clone, Debug)]
pub enum ConnectionEvent {
  Opened,
  Frame {
    frame: Arc<SocketFrame>,
  },
  Disconnected {
    cause: Arc<ConnectionError>,
    will_retry: bool,
  },
  /// Driver shutdown cancelled observation while the receiver was live.
  Cancelled,
}

/// Values exposed by the generic stream view of a managed connection.
#[derive(Clone, Debug)]
pub enum ManagedSocketEvent {
  /// A lifecycle transition or received frame from the connection driver.
  Connection(ConnectionEvent),
  /// Bounded fan-out loss observed by this subscriber.
  Delivery(StreamError),
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failure to send through a managed connection lease.
pub enum LeaseSendError {
  NotOpen,
  Saturated,
  DriverStopped,
  Write(ConnectionError),
}

impl fmt::Display for LeaseSendError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NotOpen => f.write_str("socket is not open"),
      Self::Saturated => f.write_str("connection command queue is saturated"),
      Self::DriverStopped => f.write_str("connection driver stopped"),
      Self::Write(error) => error.fmt(f),
    }
  }
}

impl std::error::Error for LeaseSendError {}

impl From<LeaseSendError> for SendError {
  fn from(error: LeaseSendError) -> Self {
    match error {
      LeaseSendError::NotOpen => Self::NotOpen,
      LeaseSendError::Saturated => Self::Failed("connection command queue is saturated".into()),
      LeaseSendError::DriverStopped => Self::Stopped,
      LeaseSendError::Write(error) => Self::Failed(error.to_string()),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Fatal invariant failure returned by the connection driver.
pub enum ConnectionDriverError {
  Internal(String),
}

impl fmt::Display for ConnectionDriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Internal(error) => write!(f, "connection driver failed: {error}"),
    }
  }
}

impl std::error::Error for ConnectionDriverError {}

impl From<ConnectionDriverError> for DriverError {
  fn from(error: ConnectionDriverError) -> Self {
    Self(error.to_string())
  }
}

/// Exponential cooldown between socket constructions after failures.
///
/// The connection layer does not retry on its own. Each new construction needs
/// fresh demand, such as an explicitly retried operation, and first waits out
/// the cooldown.
#[derive(Clone, Debug)]
pub struct BackoffConfig {
  /// Cooldown after the first failed construction.
  pub initial_delay: Duration,
  /// Multiplier applied after each failed attempt.
  pub multiplier: f64,
  /// Upper bound for a cooldown.
  pub max_delay: Duration,
}

impl Default for BackoffConfig {
  fn default() -> Self {
    Self {
      initial_delay: Duration::from_secs(1),
      multiplier: 1.5,
      max_delay: Duration::from_secs(5 * 60),
    }
  }
}

impl BackoffConfig {
  fn delay(&self, failed_attempt: u32) -> Duration {
    let exponent = failed_attempt.saturating_sub(1) as i32;
    let seconds = self.initial_delay.as_secs_f64() * self.multiplier.powi(exponent);
    Duration::from_secs_f64(seconds.min(self.max_delay.as_secs_f64()))
  }
}

/// A terminal outcome that contributes to socket-construction backoff.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionFailure {
  /// Validation, DNS, TCP, TLS, or WebSocket setup failed.
  Setup,
  /// An established transport failed while reading or writing.
  Transport,
  /// The peer ended the session without a clean WebSocket close.
  AbnormalClose,
}

#[derive(Debug)]
struct BackoffMemory {
  failed_attempts: u32,
  retry_at: Option<Instant>,
  opened_at: Option<Instant>,
}

/// Passive, cloneable gate that delays requested construction after failures.
///
/// The gate owns no renew loop: [`ConstructionBackoff::wait`] only waits
/// while its caller remains alive, and dropping that future cancels the timer.
#[derive(Clone, Debug)]
pub struct ConstructionBackoff {
  config: BackoffConfig,
  stable_interval: Duration,
  memory: Arc<Mutex<BackoffMemory>>,
}

impl ConstructionBackoff {
  /// Creates an inert gate with no accumulated failure history.
  pub fn new(config: BackoffConfig, stable_interval: Duration) -> Self {
    Self {
      config,
      stable_interval,
      memory: Arc::new(Mutex::new(BackoffMemory {
        failed_attempts: 0,
        retry_at: None,
        opened_at: None,
      })),
    }
  }

  /// Waits until construction is allowed, rechecking authoritative state.
  pub async fn wait(&self) {
    loop {
      let deadline = self.memory.lock().unwrap().retry_at;
      match deadline {
        Some(deadline) if deadline > Instant::now() => tokio::time::sleep_until(deadline).await,
        _ => return,
      }
    }
  }

  /// Records a classified failure and advances the deterministic bounded delay.
  pub fn record_failure(&self, _failure: ConnectionFailure) {
    let mut memory = self.memory.lock().unwrap();
    memory.failed_attempts = memory.failed_attempts.saturating_add(1);
    memory.retry_at = Some(Instant::now() + self.config.delay(memory.failed_attempts));
    memory.opened_at = None;
  }

  /// Starts stability accounting without erasing prior failure history.
  pub fn record_open(&self) {
    self.memory.lock().unwrap().opened_at = Some(Instant::now());
  }

  /// Applies the stable-session reset if the same open interval survived.
  pub fn refresh_stability(&self) {
    let mut memory = self.memory.lock().unwrap();
    if memory
      .opened_at
      .is_some_and(|opened| Instant::now().duration_since(opened) >= self.stable_interval)
    {
      memory.failed_attempts = 0;
      memory.retry_at = None;
    }
  }

  /// Returns the accumulated classified failure count.
  pub fn failed_attempts(&self) -> u32 {
    self.memory.lock().unwrap().failed_attempts
  }

  /// Returns the time remaining before requested construction may proceed.
  pub fn remaining_cooldown(&self) -> Duration {
    self
      .memory
      .lock()
      .unwrap()
      .retry_at
      .map(|deadline| deadline.saturating_duration_since(Instant::now()))
      .unwrap_or_default()
  }
}

#[derive(Clone, Debug)]
/// Demand, buffering, timeout, and cooldown settings for a managed connection.
pub struct ConnectionConfig {
  /// Time the last released demand keeps an open connection alive.
  pub idle_timeout: Duration,
  /// Maximum duration of one connector attempt.
  pub connect_timeout: Duration,
  /// Number of outbound commands buffered by the driver.
  pub command_capacity: usize,
  /// Number of multicast events retained for slow subscribers.
  pub event_capacity: usize,
  /// Cooldown applied before a demanded construction after failures.
  pub backoff: BackoffConfig,
  /// Bounds and close-handshake deadline for the native WebSocket adapter.
  pub websocket: WebSocketConfig,
  /// Healthy duration required before construction-failure history resets.
  pub stable_interval: Duration,
}

impl Default for ConnectionConfig {
  fn default() -> Self {
    Self {
      idle_timeout: Duration::from_secs(60),
      connect_timeout: Duration::from_secs(10),
      command_capacity: 64,
      event_capacity: 256,
      backoff: BackoffConfig::default(),
      websocket: WebSocketConfig::default(),
      stable_interval: Duration::from_secs(60),
    }
  }
}

impl ConnectionConfig {
  /// Constructs and validates all public connection settings.
  pub fn try_new(
    idle_timeout: Duration,
    connect_timeout: Duration,
    command_capacity: usize,
    event_capacity: usize,
    backoff: BackoffConfig,
  ) -> Result<Self, ConnectionConfigError> {
    let config = Self {
      idle_timeout,
      connect_timeout,
      command_capacity,
      event_capacity,
      backoff,
      websocket: WebSocketConfig::default(),
      stable_interval: Duration::from_secs(60),
    };
    config.validate()?;
    Ok(config)
  }

  /// Validates configuration before allocating channels or starting I/O.
  pub fn validate(&self) -> Result<(), ConnectionConfigError> {
    if self.command_capacity == 0 {
      return Err(ConnectionConfigError::ZeroCommandCapacity);
    }
    if self.event_capacity == 0 {
      return Err(ConnectionConfigError::ZeroEventCapacity);
    }
    if self.connect_timeout.is_zero() {
      return Err(ConnectionConfigError::ZeroConnectTimeout);
    }
    if !self.backoff.multiplier.is_finite() || self.backoff.multiplier < 1.0 {
      return Err(ConnectionConfigError::InvalidBackoffMultiplier);
    }
    if self.backoff.max_delay < self.backoff.initial_delay {
      return Err(ConnectionConfigError::MaxBackoffBelowInitial);
    }
    self
      .websocket
      .validate()
      .map_err(ConnectionConfigError::InvalidWebSocketConfig)?;
    Ok(())
  }
}

/// A boxed full-duplex data transport used by the connection driver.
pub trait FrameTransport:
  Stream<Item = Result<SocketFrame, ConnectionError>>
  + Sink<SocketFrame, Error = ConnectionError>
  + Send
  + Unpin
{
}

impl<T> FrameTransport for T where
  T: Stream<Item = Result<SocketFrame, ConnectionError>>
    + Sink<SocketFrame, Error = ConnectionError>
    + Send
    + Unpin
{
}

/// Type-erased full-duplex transport returned by a connector.
pub type BoxTransport = Pin<Box<dyn FrameTransport>>;

/// Creates a fresh transport for every connection attempt.
pub trait TransportConnector: Send + Sync + 'static {
  /// Opens one fresh transport for the supplied endpoint.
  fn connect(&self, url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>>;

  /// Opens a transport with the validated native WebSocket resource bounds.
  fn connect_with_config(
    &self,
    url: Arc<str>,
    _config: WebSocketConfig,
  ) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.connect(url)
  }
}

/// Native Tokio connector backed by `tokio-tungstenite` and rustls.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioWebSocketConnector;

impl TransportConnector for TokioWebSocketConnector {
  fn connect(&self, url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.connect_with_config(url, WebSocketConfig::default())
  }

  fn connect_with_config(
    &self,
    url: Arc<str>,
    config: WebSocketConfig,
  ) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    Box::pin(async move {
      let request = url
        .as_ref()
        .into_client_request()
        .map_err(|error| ConnectionError::Connect(error.to_string()))?;
      let (socket, _) = connect_async_with_config(request, Some(config.tungstenite()), false)
        .await
        .map_err(|error| ConnectionError::Connect(error.to_string()))?;
      Ok(adapt_native(socket))
    })
  }
}

enum Command {
  Send {
    frame: SocketFrame,
    result: oneshot::Sender<Result<(), LeaseSendError>>,
  },
}

#[derive(Clone)]
struct SessionSender {
  commands: mpsc::Sender<Command>,
  terminal: Arc<Mutex<Option<LeaseSendError>>>,
}

#[derive(Clone)]
struct SessionSnapshot {
  state: ConnectionState,
  commands: Option<SessionSender>,
}

impl SessionSender {
  fn terminal_error(&self) -> LeaseSendError {
    self
      .terminal
      .lock()
      .unwrap()
      .clone()
      .unwrap_or(LeaseSendError::DriverStopped)
  }
}

struct ManagerState {
  session: Mutex<SessionSnapshot>,
  finite_sessions: StreamShared<(), ConnectionError>,
  events: Multicast<ConnectionEvent>,
  state: Latest<ConnectionState>,
  backoff: Latest<BackoffState>,
  demand: AtomicUsize,
  demand_sequence: AtomicU64,
  active_demands: Mutex<HashSet<u64>>,
  handles: AtomicUsize,
  shutdown: AtomicBool,
  changed: Notify,
}

impl ManagerState {
  fn has_demand(&self) -> bool {
    self.demand.load(Ordering::Acquire) > 0
  }

  #[cfg(test)]
  fn has_demand_after(&self, id: u64) -> bool {
    self
      .active_demands
      .lock()
      .unwrap()
      .iter()
      .any(|active| *active > id)
  }

  fn should_stop(&self) -> bool {
    self.shutdown.load(Ordering::Acquire)
      || (self.handles.load(Ordering::Acquire) == 0 && !self.has_demand())
  }

  fn set_state(&self, state: ConnectionState) {
    match &state {
      ConnectionState::BackingOff {
        attempt,
        retry_at,
        error,
      } => {
        self.backoff.set(BackoffState::CoolingDown {
          failed_attempts: *attempt,
          retry_at: *retry_at,
          cause: error.clone(),
        });
      }
      ConnectionState::Open | ConnectionState::Stopped => {
        self.backoff.set(BackoffState::Ready);
      }
      _ => {}
    }
    self.session.lock().unwrap().state = state.clone();
    self.state.set(state);
  }

  fn publish_open(&self, commands: SessionSender) {
    *self.session.lock().unwrap() = SessionSnapshot {
      state: ConnectionState::Open,
      commands: Some(commands),
    };
    self.state.set(ConnectionState::Open);
  }

  fn clear_session(&self, commands: &SessionSender, error: LeaseSendError) {
    *commands.terminal.lock().unwrap() = Some(error);
    let mut snapshot = self.session.lock().unwrap();
    if snapshot
      .commands
      .as_ref()
      .is_some_and(|current| Arc::ptr_eq(&current.terminal, &commands.terminal))
    {
      snapshot.commands = None;
      snapshot.state = ConnectionState::Dormant;
      drop(snapshot);
      self.state.set(ConnectionState::Dormant);
    }
  }
}

/// Cloneable command and observation handle. Cloning never opens a socket.
pub struct ManagedSocket {
  shared: Arc<ManagerState>,
}

impl Clone for ManagedSocket {
  fn clone(&self) -> Self {
    self.shared.handles.fetch_add(1, Ordering::AcqRel);
    Self {
      shared: self.shared.clone(),
    }
  }
}

impl Drop for ManagedSocket {
  fn drop(&mut self) {
    self.shared.handles.fetch_sub(1, Ordering::AcqRel);
    self.shared.changed.notify_one();
  }
}

impl ManagedSocket {
  /// Acquires connection demand without subscribing to incoming events.
  pub fn lease(&self) -> ConnectionLease {
    ConnectionLease::new(self.shared.clone())
  }

  /// Subscribes to connection events and holds demand until the stream drops.
  pub fn subscribe(&self) -> SocketEvents {
    SocketEvents {
      inner: self.shared.events.subscribe(),
      lease: self.lease(),
    }
  }

  /// Watches only the latest lifecycle state and does not create demand.
  pub fn state(&self) -> BoxStream<ConnectionState> {
    self.shared.state.subscribe()
  }

  /// Watches socket-construction cooldown without creating connection demand.
  pub fn backoff_state(&self) -> BoxStream<BackoffState> {
    self.shared.backoff.subscribe()
  }

  /// Returns the latest lifecycle state without creating connection demand.
  pub fn current_state(&self) -> ConnectionState {
    self.shared.state.get()
  }

  /// Enqueues a frame for the currently open transport without waiting for its
  /// write acknowledgement. This is intended for best-effort cleanup from a
  /// stream's `Drop` implementation.
  pub fn try_send(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    let (result, _response) = oneshot::channel();
    let snapshot = self.shared.session.lock().unwrap().clone();
    if !snapshot.state.is_open() {
      return Err(LeaseSendError::NotOpen);
    }
    let commands = snapshot.commands.ok_or(LeaseSendError::NotOpen)?;
    commands
      .commands
      .try_send(Command::Send { frame, result })
      .map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => LeaseSendError::Saturated,
        mpsc::error::TrySendError::Closed(_) => commands.terminal_error(),
      })
  }

  /// Permanently stops this driver. A stopped socket cannot be restarted.
  pub fn shutdown(&self) {
    self.shared.shutdown.store(true, Ordering::Release);
    self.shared.changed.notify_waiters();
  }
}

impl Source for ManagedSocket {
  type Event = ManagedSocketEvent;

  /// Registers a bounded receiver now, acquiring connection demand on first poll.
  fn events(&self) -> BoxStream<Self::Event> {
    // Outbound admission may finish before this view is polled. Register first
    // so an immediate reply has a receiver, without starting connection demand.
    let mut events = self.shared.events.subscribe();
    let socket = self.clone();
    Box::pin(async_stream::stream! {
      let _lease = socket.lease();
      while let Some(event) = events.next().await {
        yield match event {
          Ok(event) => ManagedSocketEvent::Connection(event),
          Err(error) => ManagedSocketEvent::Delivery(error),
        };
      }
    })
  }
}

impl Sender for ManagedSocket {
  type Outbound = SocketFrame;

  fn send(&self, frame: Self::Outbound) -> BoxFuture<'static, Result<(), SendError>> {
    let socket = self.clone();
    Box::pin(async move {
      let lease = socket.lease();
      lease.wait_open().await.map_err(map_send_error)?;
      lease.send(frame).await.map_err(map_send_error)
    })
  }

  fn try_send(&self, frame: Self::Outbound) -> Result<(), SendError> {
    ManagedSocket::try_send(self, frame).map_err(map_send_error)
  }
}

impl Duplex for ManagedSocket {
  fn shutdown(&self) {
    ManagedSocket::shutdown(self);
  }
}

fn map_send_error(error: LeaseSendError) -> SendError {
  match error {
    LeaseSendError::NotOpen => SendError::NotOpen,
    LeaseSendError::Saturated => SendError::Failed("connection command queue is saturated".into()),
    LeaseSendError::DriverStopped => SendError::Stopped,
    LeaseSendError::Write(error) => SendError::Failed(error.to_string()),
  }
}

/// RAII demand token used by higher-level operations.
pub struct ConnectionLease {
  shared: Arc<ManagerState>,
  id: u64,
  finite_session: Mutex<SharedView<(), ConnectionError>>,
  commands: Mutex<Option<SessionSender>>,
}

impl ConnectionLease {
  fn new(shared: Arc<ManagerState>) -> Self {
    let id = shared.demand_sequence.fetch_add(1, Ordering::AcqRel) + 1;
    shared.active_demands.lock().unwrap().insert(id);
    shared.demand.fetch_add(1, Ordering::AcqRel);
    shared.changed.notify_one();
    let mut finite_session = shared.finite_sessions.events();
    finite_session.activate();
    Self {
      shared,
      id,
      finite_session: Mutex::new(finite_session),
      commands: Mutex::new(None),
    }
  }

  fn activate(&self) {
    self.finite_session.lock().unwrap().activate();
  }

  /// Waits until the driver has an open transport.
  pub async fn wait_open(&self) -> Result<(), LeaseSendError> {
    self.activate();
    loop {
      let snapshot = self.shared.session.lock().unwrap().clone();
      if snapshot.state.is_open() {
        let commands = snapshot.commands.ok_or(LeaseSendError::NotOpen)?;
        *self.commands.lock().unwrap() = Some(commands);
        return Ok(());
      }
      if matches!(snapshot.state, ConnectionState::Stopped) {
        return Err(LeaseSendError::DriverStopped);
      }
      self
        .shared
        .state
        .wait_for(|state| state.is_open() || matches!(state, ConnectionState::Stopped))
        .await;
    }
  }

  /// Writes through this lease's finite connection tree.
  pub async fn send(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    if !self.shared.state.get().is_open() {
      return Err(LeaseSendError::NotOpen);
    }

    let (result, response) = oneshot::channel();
    let commands = self
      .commands
      .lock()
      .unwrap()
      .clone()
      .ok_or(LeaseSendError::NotOpen)?;
    commands
      .commands
      .send(Command::Send { frame, result })
      .await
      .map_err(|_| commands.terminal_error())?;
    response.await.map_err(|_| commands.terminal_error())?
  }
}

impl Drop for ConnectionLease {
  fn drop(&mut self) {
    self.shared.active_demands.lock().unwrap().remove(&self.id);
    self.shared.demand.fetch_sub(1, Ordering::AcqRel);
    self.shared.changed.notify_one();
  }
}

/// A multicast event receiver which also owns a connection lease.
pub struct SocketEvents {
  inner: BoxStream<Result<ConnectionEvent, StreamError>>,
  lease: ConnectionLease,
}

impl SocketEvents {
  /// Waits until the shared transport opens.
  pub async fn wait_open(&self) -> Result<(), LeaseSendError> {
    self.lease.wait_open().await
  }

  /// Sends a frame through this finite event tree.
  pub async fn send(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    self.lease.send(frame).await
  }
}

impl Stream for SocketEvents {
  type Item = Result<ConnectionEvent, StreamError>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    self.lease.activate();
    self.inner.as_mut().poll_next(cx)
  }
}

/// Explicit future that supervises the socket lifecycle and completes shutdown.
///
/// Session construction and I/O currently run in a task spawned when demand
/// first activates a session, which can happen before this future is polled.
#[must_use = "spawn or await SocketDriver to supervise the connection and complete shutdown"]
pub struct SocketDriver {
  future: Pin<Box<dyn Future<Output = Result<(), ConnectionDriverError>> + Send>>,
}

impl Future for SocketDriver {
  type Output = Result<(), ConnectionDriverError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.future.as_mut().poll(cx)
  }
}

/// Creates a demand-driven WebSocket using the native Tokio connector.
pub fn managed_socket(
  url: impl Into<Arc<str>>,
  config: ConnectionConfig,
) -> Result<(ManagedSocket, SocketDriver), ManagedSocketSetupError> {
  managed_socket_with_connector(url, config, Arc::new(TokioWebSocketConnector))
}

/// Creates a demand-driven socket using a caller-supplied transport connector.
pub fn managed_socket_with_connector(
  url: impl Into<Arc<str>>,
  config: ConnectionConfig,
  connector: Arc<dyn TransportConnector>,
) -> Result<(ManagedSocket, SocketDriver), ManagedSocketSetupError> {
  config
    .validate()
    .map_err(ManagedSocketSetupError::InvalidConfig)?;
  let url = url.into();
  ColdWebSocket::with_config(url.clone(), config.websocket.clone())
    .map_err(|error| ManagedSocketSetupError::InvalidUrl(error.to_string()))?;

  let event_tx = Multicast::try_new(config.event_capacity).map_err(|_| {
    ManagedSocketSetupError::InvalidConfig(ConnectionConfigError::ZeroEventCapacity)
  })?;
  let state_tx = Latest::new(ConnectionState::Dormant);
  let backoff_tx = Latest::new(BackoffState::Ready);
  let share_config = ShareConfig::new(config.event_capacity)
    .with_error_reset(crate::streams::share::ResetPolicy::Immediate)
    .with_complete_reset(crate::streams::share::ResetPolicy::Immediate)
    .with_ref_count_reset(crate::streams::share::ResetPolicy::Never);
  let construction_backoff =
    ConstructionBackoff::new(config.backoff.clone(), config.stable_interval);
  let shared = Arc::new_cyclic(|weak: &std::sync::Weak<ManagerState>| {
    let factory_weak = weak.clone();
    let factory_url = url.clone();
    let factory_config = config.clone();
    let factory_connector = connector.clone();
    let factory_backoff = construction_backoff.clone();
    let demand_weak = weak.clone();
    let idle_weak = weak.clone();
    let finite_sessions = StreamShared::new_with_lifecycle(
      move || {
        managed_session_stream(
          factory_weak.clone(),
          factory_url.clone(),
          factory_config.clone(),
          factory_connector.clone(),
          factory_backoff.clone(),
        )
      },
      share_config,
      move || {
        if let Some(shared) = demand_weak.upgrade() {
          if shared.session.lock().unwrap().commands.is_some() {
            shared.set_state(ConnectionState::Open);
          }
          shared.changed.notify_one();
        }
      },
      move |policy| {
        if let Some(shared) = idle_weak.upgrade()
          && shared.session.lock().unwrap().commands.is_some()
        {
          let _ = policy;
          let until = Instant::now() + config.idle_timeout;
          shared.set_state(ConnectionState::KeepingAlive { until });
        }
      },
    )
    .expect("validated event capacity");
    ManagerState {
      session: Mutex::new(SessionSnapshot {
        state: ConnectionState::Dormant,
        commands: None,
      }),
      finite_sessions,
      events: event_tx,
      state: state_tx,
      backoff: backoff_tx,
      demand: AtomicUsize::new(0),
      demand_sequence: AtomicU64::new(0),
      active_demands: Mutex::new(HashSet::new()),
      handles: AtomicUsize::new(1),
      shutdown: AtomicBool::new(false),
      changed: Notify::new(),
    }
  });
  let socket = ManagedSocket {
    shared: shared.clone(),
  };
  let runner = DriverRunner { shared };
  let driver = SocketDriver {
    future: Box::pin(runner.run()),
  };
  Ok((socket, driver))
}

struct DriverRunner {
  shared: Arc<ManagerState>,
}

impl DriverRunner {
  async fn run(self) -> Result<(), ConnectionDriverError> {
    while !self.shared.should_stop() {
      self.shared.changed.notified().await;
    }
    self.shared.set_state(ConnectionState::ShuttingDown);
    self.shared.changed.notify_waiters();
    while self.shared.session.lock().unwrap().commands.is_some() {
      tokio::task::yield_now().await;
    }
    self.shared.finite_sessions.cancel_current();
    self.shared.events.send(ConnectionEvent::Cancelled);
    self.shared.set_state(ConnectionState::Stopped);
    Ok(())
  }
}

fn managed_session_stream(
  weak: std::sync::Weak<ManagerState>,
  url: Arc<str>,
  config: ConnectionConfig,
  connector: Arc<dyn TransportConnector>,
  backoff: ConstructionBackoff,
) -> BoxStream<Result<(), ConnectionError>> {
  Box::pin(async_stream::stream! {
    backoff.wait().await;
    let Some(shared) = weak.upgrade() else { return };
    shared.set_state(ConnectionState::Connecting { attempt: backoff.failed_attempts() + 1 });
    let connection = timeout(
      config.connect_timeout,
      connector.connect_with_config(url, config.websocket.clone()),
    );
    tokio::pin!(connection);
    let connected = loop {
      let changed = shared.changed.notified();
      tokio::pin!(changed);
      if shared.should_stop() || !shared.has_demand() {
        return;
      }
      tokio::select! {
        result = &mut connection => break result,
        _ = &mut changed => {}
      }
    };
    let mut transport = match connected {
      Ok(Ok(transport)) => transport,
      Ok(Err(error)) => {
        backoff.record_failure(ConnectionFailure::Setup);
        let cause = Arc::new(error.clone());
        shared.events.send(ConnectionEvent::Disconnected { cause: cause.clone(), will_retry: false });
        shared.set_state(ConnectionState::BackingOff {
          attempt: backoff.failed_attempts(),
          retry_at: Instant::now() + backoff.remaining_cooldown(),
          error: cause,
        });
        shared.set_state(ConnectionState::Dormant);
        yield Err(error);
        return;
      }
      Err(_) => {
        let error = ConnectionError::ConnectTimeout;
        backoff.record_failure(ConnectionFailure::Setup);
        let cause = Arc::new(error.clone());
        shared.events.send(ConnectionEvent::Disconnected { cause: cause.clone(), will_retry: false });
        shared.set_state(ConnectionState::BackingOff {
          attempt: backoff.failed_attempts(),
          retry_at: Instant::now() + backoff.remaining_cooldown(),
          error: cause,
        });
        shared.set_state(ConnectionState::Dormant);
        yield Err(error);
        return;
      }
    };

    let (command_tx, mut command_rx) = mpsc::channel(config.command_capacity);
    let commands = SessionSender {
      commands: command_tx,
      terminal: Arc::new(Mutex::new(None)),
    };
    shared.publish_open(commands.clone());
    backoff.record_open();
    shared.events.send(ConnectionEvent::Opened);
    let stable_at = Instant::now() + config.stable_interval;
    let mut stability_recorded = false;
    let mut idle_until = None;
    let terminal = loop {
      if shared.should_stop() {
        break LeaseSendError::DriverStopped;
      }
      match (shared.has_demand(), idle_until) {
        (true, Some(_)) => {
          idle_until = None;
          shared.set_state(ConnectionState::Open);
        }
        (false, None) => {
          let until = match shared.state.get() {
            ConnectionState::KeepingAlive { until } => until,
            _ => Instant::now() + config.idle_timeout,
          };
          idle_until = Some(until);
          shared.set_state(ConnectionState::KeepingAlive { until });
        }
        _ => {}
      }
      tokio::select! {
        incoming = transport.next() => match incoming {
          Some(Ok(frame)) => { shared.events.send(ConnectionEvent::Frame { frame: Arc::new(frame) }); }
          Some(Err(error)) => break LeaseSendError::Write(error),
          None => break LeaseSendError::NotOpen,
        },
        command = command_rx.recv() => match command {
          Some(Command::Send { frame, result }) => match transport.send(frame).await {
            Ok(()) => { let _ = result.send(Ok(())); }
            Err(error) => {
              let _ = result.send(Err(LeaseSendError::Write(error.clone())));
              break LeaseSendError::Write(error);
            }
          },
          None => break LeaseSendError::DriverStopped,
        },
        _ = shared.changed.notified() => {}
        _ = wait_for_session_idle(idle_until) => break LeaseSendError::NotOpen,
        _ = tokio::time::sleep_until(stable_at), if !stability_recorded => {
          backoff.refresh_stability();
          stability_recorded = true;
        }
      }
    };
    command_rx.close();
    while let Ok(command) = command_rx.try_recv() {
      let Command::Send { result, .. } = command;
      let _ = result.send(Err(terminal.clone()));
    }
    let _ = bounded_close(config.websocket.close_timeout, transport.close()).await;
    shared.clear_session(&commands, terminal.clone());
    if let LeaseSendError::Write(error) = terminal {
      backoff.record_failure(ConnectionFailure::Transport);
      let cause = Arc::new(error.clone());
      shared.events.send(ConnectionEvent::Disconnected { cause: cause.clone(), will_retry: false });
      shared.set_state(ConnectionState::BackingOff {
        attempt: backoff.failed_attempts(),
        retry_at: Instant::now() + backoff.remaining_cooldown(),
        error: cause,
      });
      shared.set_state(ConnectionState::Dormant);
      yield Err(error);
    }
  })
}

async fn wait_for_session_idle(deadline: Option<Instant>) {
  match deadline {
    Some(deadline) => tokio::time::sleep_until(deadline).await,
    None => std::future::pending().await,
  }
}

#[cfg(test)]
mod runtime_tests {
  use super::fixtures::{FakeConnector, fake_transport, wait_for_state};
  use super::*;

  #[tokio::test(start_paused = true)]
  async fn dying_session_command_cannot_cross_into_replacement() {
    let (first, first_peer) = fake_transport();
    let (second, mut second_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
    let mut config = ConnectionConfig::default();
    config.backoff.initial_delay = Duration::ZERO;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let old = socket.lease();
    old.wait_open().await.unwrap();

    first_peer
      .incoming
      .send(Err(ConnectionError::Read("terminal".into())))
      .unwrap();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    let fresh = socket.lease();
    fresh.wait_open().await.unwrap();

    assert!(matches!(
      old.send(SocketFrame::Text("stale".into())).await,
      Err(LeaseSendError::Write(ConnectionError::Read(error))) if error == "terminal"
    ));
    assert!(second_peer.outgoing.try_recv().is_err());
    fresh.send(SocketFrame::Text("fresh".into())).await.unwrap();
    assert_eq!(
      second_peer.outgoing.recv().await,
      Some(SocketFrame::Text("fresh".into()))
    );

    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn managed_peer_drop_without_close_is_abnormal() {
    use tokio_tungstenite::tungstenite::protocol::Role;

    let (client_io, server_io) = tokio::io::duplex(1024);
    let client =
      tokio_tungstenite::WebSocketStream::from_raw_socket(client_io, Role::Client, None).await;
    let server =
      tokio_tungstenite::WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;
    let connector = FakeConnector::new(vec![Ok(crate::transport::websocket::adapt_stream(client))]);
    let mut config = ConnectionConfig::default();
    config.backoff.initial_delay = Duration::from_millis(1);
    let (socket, driver) =
      managed_socket_with_connector("ws://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let mut events = socket.subscribe();
    events.wait_open().await.unwrap();
    drop(server);

    let cause = loop {
      if let Some(Ok(ConnectionEvent::Disconnected { cause, .. })) = events.next().await {
        break cause;
      }
    };
    assert!(matches!(
      cause.as_ref(),
      ConnectionError::RemoteClosed(Some(_)) | ConnectionError::Read(_)
    ));
    assert!(matches!(
      socket.backoff_state().next().await,
      Some(BackoffState::CoolingDown {
        failed_attempts: 1,
        ..
      })
    ));

    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[test]
  fn websocket_validation_preserves_causal_error() {
    type InvalidCase = (fn(&mut WebSocketConfig), WebSocketError);
    let cases: [InvalidCase; 5] = [
      (
        |config: &mut WebSocketConfig| config.max_message_size = 0,
        WebSocketError::ZeroMaxMessageSize,
      ),
      (
        |config: &mut WebSocketConfig| config.max_frame_size = 0,
        WebSocketError::ZeroMaxFrameSize,
      ),
      (
        |config: &mut WebSocketConfig| config.write_buffer_size = 0,
        WebSocketError::ZeroWriteBufferSize,
      ),
      (
        |config: &mut WebSocketConfig| config.max_write_buffer_size = 1,
        WebSocketError::MaxWriteBufferBelowWriteBuffer,
      ),
      (
        |config: &mut WebSocketConfig| config.close_timeout = Duration::ZERO,
        WebSocketError::ZeroCloseTimeout,
      ),
    ];

    for (invalidate, expected) in cases {
      let mut config = ConnectionConfig::default();
      invalidate(&mut config.websocket);
      assert_eq!(
        config.validate(),
        Err(ConnectionConfigError::InvalidWebSocketConfig(
          expected.clone()
        ))
      );
      let connector = FakeConnector::new(Vec::new());
      assert!(matches!(
        managed_socket_with_connector("wss://example.test", config, connector.clone()),
        Err(ManagedSocketSetupError::InvalidConfig(
          ConnectionConfigError::InvalidWebSocketConfig(actual)
        )) if actual == expected
      ));
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    }
  }
}

#[cfg(test)]
mod fixtures {
  use super::*;
  use std::collections::VecDeque;

  struct FakeTransport {
    incoming: mpsc::UnboundedReceiver<Result<SocketFrame, ConnectionError>>,
    outgoing: mpsc::UnboundedSender<SocketFrame>,
    pub(super) closed: Arc<AtomicBool>,
  }

  impl Stream for FakeTransport {
    type Item = Result<SocketFrame, ConnectionError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
      self.incoming.poll_recv(cx)
    }
  }

  impl Sink<SocketFrame> for FakeTransport {
    type Error = ConnectionError;

    fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
      Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, item: SocketFrame) -> Result<(), Self::Error> {
      self
        .outgoing
        .send(item)
        .map_err(|_| ConnectionError::Write("fake peer dropped".into()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
      Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
      self.closed.store(true, Ordering::Release);
      Poll::Ready(Ok(()))
    }
  }

  pub(super) struct FakePeer {
    pub(super) incoming: mpsc::UnboundedSender<Result<SocketFrame, ConnectionError>>,
    pub(super) outgoing: mpsc::UnboundedReceiver<SocketFrame>,
    pub(super) closed: Arc<AtomicBool>,
  }

  pub(super) fn fake_transport() -> (BoxTransport, FakePeer) {
    let (incoming_tx, incoming_rx) = mpsc::unbounded_channel();
    let (outgoing_tx, outgoing_rx) = mpsc::unbounded_channel();
    let closed = Arc::new(AtomicBool::new(false));
    (
      Box::pin(FakeTransport {
        incoming: incoming_rx,
        outgoing: outgoing_tx,
        closed: closed.clone(),
      }),
      FakePeer {
        incoming: incoming_tx,
        outgoing: outgoing_rx,
        closed,
      },
    )
  }

  pub(super) struct FakeConnector {
    pub(super) attempts: AtomicUsize,
    transports: Mutex<VecDeque<Result<BoxTransport, ConnectionError>>>,
  }

  impl FakeConnector {
    pub(super) fn new(transports: Vec<Result<BoxTransport, ConnectionError>>) -> Arc<Self> {
      Arc::new(Self {
        attempts: AtomicUsize::new(0),
        transports: Mutex::new(transports.into()),
      })
    }
  }

  impl TransportConnector for FakeConnector {
    fn connect(&self, _url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
      self.attempts.fetch_add(1, Ordering::SeqCst);
      let result = self
        .transports
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or_else(|| Err(ConnectionError::Connect("no scripted transport".into())));
      Box::pin(async move { result })
    }
  }

  pub(super) async fn wait_for_state(
    socket: &ManagedSocket,
    predicate: impl Fn(&ConnectionState) -> bool,
  ) -> ConnectionState {
    socket.shared.state.wait_for(predicate).await
  }
}

#[cfg(test)]
mod tests {
  use super::fixtures::{FakeConnector, fake_transport, wait_for_state};
  use super::*;

  struct PendingConnector {
    attempts: AtomicUsize,
  }

  impl TransportConnector for PendingConnector {
    fn connect(&self, _url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
      self.attempts.fetch_add(1, Ordering::SeqCst);
      Box::pin(std::future::pending())
    }
  }

  fn config() -> ConnectionConfig {
    ConnectionConfig {
      idle_timeout: Duration::from_secs(5),
      connect_timeout: Duration::from_secs(2),
      command_capacity: 8,
      event_capacity: 8,
      backoff: BackoffConfig {
        initial_delay: Duration::from_secs(1),
        multiplier: 1.5,
        max_delay: Duration::from_secs(10),
      },
      websocket: WebSocketConfig::default(),
      stable_interval: Duration::from_secs(60),
    }
  }

  #[tokio::test(start_paused = true)]
  async fn cooldown_wait_is_cancelled_when_all_demand_drops() {
    let gate = ConstructionBackoff::new(BackoffConfig::default(), Duration::from_secs(60));
    gate.record_failure(ConnectionFailure::Setup);
    let calls = Arc::new(AtomicUsize::new(0));
    let waiter = {
      let gate = gate.clone();
      let calls = calls.clone();
      tokio::spawn(async move {
        gate.wait().await;
        calls.fetch_add(1, Ordering::SeqCst);
      })
    };
    tokio::task::yield_now().await;
    waiter.abort();
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(gate.failed_attempts(), 1);
  }

  #[tokio::test(start_paused = true)]
  async fn stable_session_resets_bounded_backoff() {
    let gate = ConstructionBackoff::new(
      BackoffConfig {
        initial_delay: Duration::from_secs(1),
        multiplier: 2.0,
        max_delay: Duration::from_secs(3),
      },
      Duration::from_secs(60),
    );
    gate.record_failure(ConnectionFailure::Transport);
    gate.record_failure(ConnectionFailure::AbnormalClose);
    assert_eq!(gate.remaining_cooldown(), Duration::from_secs(2));
    gate.record_open();
    tokio::time::advance(Duration::from_secs(59)).await;
    gate.refresh_stability();
    assert_eq!(gate.failed_attempts(), 2);
    tokio::time::advance(Duration::from_secs(1)).await;
    gate.refresh_stability();
    assert_eq!(gate.failed_attempts(), 0);
  }

  #[tokio::test(start_paused = true)]
  async fn state_observation_is_passive_during_idle_and_cooldown() {
    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let mut first = socket.state();
    let mut second = socket.state();
    assert!(matches!(first.next().await, Some(ConnectionState::Dormant)));
    assert!(matches!(
      second.next().await,
      Some(ConnectionState::Dormant)
    ));
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn pending_handshake_shutdown_releases_resources_without_late_effects() {
    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::Connecting { .. })
    })
    .await;
    let mut backoff = socket.backoff_state();
    assert!(matches!(backoff.next().await, Some(BackoffState::Ready)));
    socket.shutdown();
    task.await.unwrap().unwrap();
    drop(lease);
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
  }

  #[test]
  fn connection_config_rejects_each_invalid_field() {
    let mut invalid = config();
    invalid.command_capacity = 0;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::ZeroCommandCapacity)
    );

    let mut invalid = config();
    invalid.event_capacity = 0;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::ZeroEventCapacity)
    );

    let mut invalid = config();
    invalid.connect_timeout = Duration::ZERO;
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::ZeroConnectTimeout)
    );

    for multiplier in [0.0, 0.5, f64::NAN, f64::INFINITY] {
      let mut invalid = config();
      invalid.backoff.multiplier = multiplier;
      assert_eq!(
        invalid.validate(),
        Err(ConnectionConfigError::InvalidBackoffMultiplier)
      );
    }

    let mut invalid = config();
    invalid.backoff.max_delay = invalid.backoff.initial_delay - Duration::from_millis(1);
    assert_eq!(
      invalid.validate(),
      Err(ConnectionConfigError::MaxBackoffBelowInitial)
    );
  }

  #[test]
  fn public_constructor_inventory_is_fallible() {
    assert!(crate::streams::Multicast::<u8>::try_new(0).is_err());
    assert!(crate::streams::Replay::<u8>::try_new(0, 1).is_err());
    assert!(
      ConnectionConfig::try_new(
        Duration::ZERO,
        Duration::from_secs(1),
        1,
        1,
        BackoffConfig::default(),
      )
      .is_ok()
    );
    assert!(managed_socket("not a websocket url", config()).is_err());
    assert!(
      managed_socket_with_connector(
        "not a websocket url",
        config(),
        FakeConnector::new(Vec::new()),
      )
      .is_err()
    );
  }

  async fn yield_driver() {
    for _ in 0..4 {
      tokio::task::yield_now().await;
    }
  }

  #[tokio::test(start_paused = true)]
  async fn exported_managed_shared_factory_owns_finite_session() {
    let (transport, _peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) = managed_socket_with_connector(
      "wss://example.test",
      ConnectionConfig::default(),
      connector.clone(),
    )
    .unwrap();
    let task = tokio::spawn(driver);

    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    let demand = socket.lease();
    demand.wait_open().await.unwrap();
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    drop(demand);
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::KeepingAlive { .. })
    })
    .await;
    tokio::time::advance(Duration::from_secs(59)).await;
    assert!(
      socket.current_state().is_open()
        || matches!(socket.current_state(), ConnectionState::KeepingAlive { .. })
    );
    tokio::time::advance(Duration::from_secs(1)).await;
    yield_driver().await;
    assert!(matches!(socket.current_state(), ConnectionState::Dormant));

    socket.shutdown();
    task.await.unwrap().unwrap();

    let rejected = FakeConnector::new(Vec::new());
    assert!(
      managed_socket_with_connector("https://example.test", config(), rejected.clone()).is_err()
    );
    assert_eq!(rejected.attempts.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn wait_open_captures_sender_from_same_live_session() {
    let (transport, peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let driver = tokio::spawn(driver);
    let first = socket.lease();
    first.wait_open().await.unwrap();

    peer
      .incoming
      .send(Err(ConnectionError::Read("terminal race".into())))
      .unwrap();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    let waiting = {
      let socket = socket.clone();
      tokio::spawn(async move {
        let lease = socket.lease();
        lease.wait_open().await
      })
    };
    tokio::task::yield_now().await;
    socket.shutdown();
    assert!(matches!(
      waiting.await.unwrap(),
      Err(LeaseSendError::DriverStopped)
    ));
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn finite_session_schedule_backstop_never_reaches_replacement() {
    enum Schedule {
      TerminalBeforeSend,
      SendBeforeTerminal,
      ShutdownDuringSend,
      DemandDropDuringConnect,
      RenewedDemandAfterTerminal,
    }

    for schedule in [
      Schedule::TerminalBeforeSend,
      Schedule::SendBeforeTerminal,
      Schedule::ShutdownDuringSend,
      Schedule::DemandDropDuringConnect,
      Schedule::RenewedDemandAfterTerminal,
    ] {
      if matches!(schedule, Schedule::DemandDropDuringConnect) {
        let connector = Arc::new(PendingConnector {
          attempts: AtomicUsize::new(0),
        });
        let (socket, driver) =
          managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
        let driver = tokio::spawn(driver);
        let demand = socket.lease();
        wait_for_state(&socket, |state| {
          matches!(state, ConnectionState::Connecting { .. })
        })
        .await;
        drop(demand);
        wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
        socket.shutdown();
        driver.await.unwrap().unwrap();
        continue;
      }

      let (first, first_peer) = fake_transport();
      let (second, mut second_peer) = fake_transport();
      let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
      let mut cfg = config();
      cfg.backoff.initial_delay = Duration::ZERO;
      let (socket, driver) =
        managed_socket_with_connector("wss://example.test", cfg, connector.clone()).unwrap();
      let driver = tokio::spawn(driver);
      let old = socket.lease();
      old.wait_open().await.unwrap();

      if matches!(
        schedule,
        Schedule::SendBeforeTerminal | Schedule::ShutdownDuringSend
      ) {
        old
          .send(SocketFrame::Text("old-before-terminal".into()))
          .await
          .unwrap();
      }
      if matches!(schedule, Schedule::ShutdownDuringSend) {
        socket.shutdown();
        driver.await.unwrap().unwrap();
        assert!(matches!(
          old
            .send(SocketFrame::Text("old-after-shutdown".into()))
            .await,
          Err(LeaseSendError::DriverStopped | LeaseSendError::NotOpen)
        ));
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
        continue;
      }

      first_peer
        .incoming
        .send(Err(ConnectionError::Read("old terminal".into())))
        .unwrap();
      wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
      let fresh = socket.lease();
      fresh.wait_open().await.unwrap();
      assert!(matches!(
        old.send(SocketFrame::Text("stale".into())).await,
        Err(LeaseSendError::Write(ConnectionError::Read(reason))) if reason == "old terminal"
      ));
      assert!(second_peer.outgoing.try_recv().is_err());
      fresh.send(SocketFrame::Text("fresh".into())).await.unwrap();
      assert_eq!(
        second_peer.outgoing.recv().await,
        Some(SocketFrame::Text("fresh".into()))
      );
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
      drop((old, fresh));
      socket.shutdown();
      driver.await.unwrap().unwrap();
    }
  }

  #[tokio::test(start_paused = true)]
  async fn terminal_session_requires_retry_resubscription() {
    let (first, first_peer) = fake_transport();
    let (second, _second_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(first), Ok(second)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let demand = socket.lease();
    demand.wait_open().await.unwrap();
    first_peer
      .incoming
      .send(Err(ConnectionError::Read("reset".into())))
      .unwrap();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    tokio::time::advance(Duration::from_secs(20)).await;
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

    let retry = socket.lease();
    tokio::time::advance(Duration::from_secs(1)).await;
    retry.wait_open().await.unwrap();
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
    drop((retry, demand));
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn cancelled_cooldown_never_constructs() {
    let connector = FakeConnector::new(vec![
      Err(ConnectionError::Connect("offline".into())),
      Err(ConnectionError::Connect("must not run".into())),
    ]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let initial = socket.lease();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    let retry = socket.lease();
    assert!(socket.shared.has_demand_after(1));
    yield_driver().await;
    drop(retry);
    assert!(!socket.shared.has_demand_after(1));
    tokio::time::advance(Duration::from_secs(20)).await;
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    drop(initial);
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn typed_outcome_categories_are_distinct() {
    #[derive(Debug)]
    enum ScopedOutcome {
      Lifecycle(ConnectionState),
      Protocol(crate::relay::protocol::Nip01DecodeError),
      Timeout(ConnectionError),
      Cancellation(ConnectionEvent),
      Lag(StreamError),
      Saturation(LeaseSendError),
    }

    let outcomes = [
      ScopedOutcome::Lifecycle(ConnectionState::Dormant),
      ScopedOutcome::Protocol(
        crate::relay::protocol::decode_relay_message("not-json").unwrap_err(),
      ),
      ScopedOutcome::Timeout(ConnectionError::ConnectTimeout),
      ScopedOutcome::Cancellation(ConnectionEvent::Cancelled),
      ScopedOutcome::Lag(StreamError::Lagged { missed: 1 }),
      ScopedOutcome::Saturation(LeaseSendError::Saturated),
    ];
    let discriminants: std::collections::HashSet<_> =
      outcomes.iter().map(std::mem::discriminant).collect();
    assert_eq!(discriminants.len(), outcomes.len());
    assert!(matches!(
      &outcomes[0],
      ScopedOutcome::Lifecycle(ConnectionState::Dormant)
    ));
    assert!(matches!(
      &outcomes[1],
      ScopedOutcome::Protocol(error) if error.raw == "not-json"
    ));
    assert!(matches!(
      &outcomes[2],
      ScopedOutcome::Timeout(ConnectionError::ConnectTimeout)
    ));
    assert!(matches!(
      &outcomes[3],
      ScopedOutcome::Cancellation(ConnectionEvent::Cancelled)
    ));
    assert!(matches!(
      &outcomes[4],
      ScopedOutcome::Lag(StreamError::Lagged { missed: 1 })
    ));
    assert!(matches!(
      &outcomes[5],
      ScopedOutcome::Saturation(LeaseSendError::Saturated)
    ));

    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let mut events = socket.subscribe();
    let task = tokio::spawn(driver);
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::Connecting { .. })
    })
    .await;
    socket.shutdown();
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Cancelled))
    ));
    assert!(
      tokio::time::timeout(Duration::from_millis(10), events.next())
        .await
        .is_err(),
      "cancellation is emitted exactly once"
    );
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn remains_dormant_until_demand_exists() {
    let (transport, _peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);

    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    assert!(matches!(socket.current_state(), ConnectionState::Dormant));

    let _lease = socket.lease();
    wait_for_state(&socket, ConnectionState::is_open).await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn subscribers_share_transport_and_send_receive_in_parallel() {
    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let mut first = socket.subscribe();
    let mut second = socket.subscribe();
    first.wait_open().await.unwrap();

    first
      .send(SocketFrame::Text("outbound".into()))
      .await
      .unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("outbound".into()))
    );

    peer
      .incoming
      .send(Ok(SocketFrame::Text("inbound".into())))
      .unwrap();
    let matches_frame = |event: &ConnectionEvent| matches!(event, ConnectionEvent::Frame { frame, .. } if **frame == SocketFrame::Text("inbound".into()));
    while !matches_frame(&first.next().await.unwrap().unwrap()) {}
    while !matches_frame(&second.next().await.unwrap().unwrap()) {}
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn reports_lag_only_to_the_slow_subscriber() {
    let (transport, peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let mut cfg = config();
    cfg.event_capacity = 2;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", cfg, connector).unwrap();
    let task = tokio::spawn(driver);
    let mut slow = socket.subscribe();
    slow.wait_open().await.unwrap();

    for number in 0..6 {
      peer
        .incoming
        .send(Ok(SocketFrame::Text(number.to_string())))
        .unwrap();
    }
    yield_driver().await;
    assert!(matches!(
      slow.next().await,
      Some(Err(StreamError::Lagged { missed })) if missed >= 4
    ));

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn last_demand_starts_keepalive_and_new_demand_cancels_it() {
    let (transport, _peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    drop(lease);
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::KeepingAlive { .. })
    })
    .await;

    tokio::time::advance(Duration::from_secs(4)).await;
    let replacement = socket.lease();
    replacement.wait_open().await.unwrap();
    assert!(matches!(socket.current_state(), ConnectionState::Open));

    drop(replacement);
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::KeepingAlive { .. })
    })
    .await;
    tokio::time::advance(Duration::from_secs(5)).await;
    yield_driver().await;
    assert!(matches!(socket.current_state(), ConnectionState::Dormant));

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn dropping_demand_cancels_backoff() {
    let connector = FakeConnector::new(vec![Err(ConnectionError::Connect("offline".into()))]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    while connector.attempts.load(Ordering::SeqCst) == 0 {
      tokio::task::yield_now().await;
    }
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    drop(lease);
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    tokio::time::advance(Duration::from_secs(20)).await;
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn dropping_demand_cancels_an_in_progress_connect() {
    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    wait_for_state(&socket, |state| {
      matches!(state, ConnectionState::Connecting { .. })
    })
    .await;
    let attempts_before_drop = connector.attempts.load(Ordering::SeqCst);
    drop(lease);
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    yield_driver().await;
    assert_eq!(
      connector.attempts.load(Ordering::SeqCst),
      attempts_before_drop
    );

    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn shutdown_closes_transport_and_stops_driver() {
    let (transport, peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();

    socket.shutdown();
    task.await.unwrap().unwrap();
    assert!(peer.closed.load(Ordering::Acquire));
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
    assert!(matches!(
      lease.wait_open().await,
      Err(LeaseSendError::DriverStopped)
    ));
  }

  #[tokio::test]
  async fn dropping_all_handles_and_demand_stops_driver() {
    let (transport, peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();

    drop(lease);
    drop(socket);
    task.await.unwrap().unwrap();
    assert!(peer.closed.load(Ordering::Acquire));
  }

  #[tokio::test]
  async fn clean_remote_close_requires_fresh_demand() {
    let (first_transport, first_peer) = fake_transport();
    let (second_transport, _second_peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(first_transport), Ok(second_transport)]);
    let mut cfg = config();
    cfg.backoff.initial_delay = Duration::ZERO;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", cfg, connector.clone()).unwrap();
    let task = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    drop(first_peer.incoming);
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    yield_driver().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    let retry = socket.lease();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Open)).await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);

    drop(retry);
    socket.shutdown();
    task.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn event_view_registers_before_poll_and_releases_its_demand_on_drop() {
    use futures_util::FutureExt;

    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let driver = tokio::spawn(driver);
    let mut events = socket.events();
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    assert_eq!(socket.shared.events.send(ConnectionEvent::Opened), 1);
    assert!(matches!(
      events.next().now_or_never(),
      Some(Some(ManagedSocketEvent::Connection(
        ConnectionEvent::Opened
      )))
    ));
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
    drop(events);
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
    assert_eq!(socket.shared.events.send(ConnectionEvent::Opened), 0);
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn relay_operations_stay_inert_and_drop_demand_during_admission() {
    use crate::relay::{Nip01Codec, Relay};
    use futures_util::FutureExt;

    for operation_kind in 0..3 {
      let connector = Arc::new(PendingConnector {
        attempts: AtomicUsize::new(0),
      });
      let (socket, driver) =
        managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
      let driver = tokio::spawn(driver);
      let relay = Relay::new(Nip01Codec::new(socket.clone()));
      let operation = || -> BoxStream<()> {
        match operation_kind {
          0 => Box::pin(
            relay
              .subscribe(vec![crate::Filter::default()])
              .activate()
              .map(|_| ()),
          ),
          1 => Box::pin(
            relay
              .request(vec![crate::Filter::default()])
              .activate()
              .map(|_| ()),
          ),
          _ => Box::pin(
            relay
              .publish(crate::Event {
                id: "fixture".into(),
                pubkey: "author".into(),
                created_at: 1,
                kind: 1,
                tags: vec![],
                content: String::new(),
                sig: "unverified".into(),
              })
              .activate()
              .map(|_| ()),
          ),
        }
      };
      drop(operation());
      assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
      assert_eq!(socket.shared.events.send(ConnectionEvent::Opened), 0);
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);

      let mut operation = operation();
      assert!(operation.next().now_or_never().is_none());
      wait_for_state(&socket, |state| {
        matches!(state, ConnectionState::Connecting { .. })
      })
      .await;
      assert!(socket.shared.demand.load(Ordering::Acquire) > 0);
      drop(operation);
      assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
      assert_eq!(socket.shared.events.send(ConnectionEvent::Opened), 0);
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
      socket.shutdown();
      driver.await.unwrap().unwrap();
    }
  }
}

#[cfg(test)]
mod epoch_free_tests {
  use super::*;
  use futures_util::StreamExt;

  #[test]
  fn public_state_and_send_contract_is_identifier_free() {
    fn observe(socket: &ManagedSocket) {
      let _: BoxStream<ConnectionState> = socket.state();
      let _: BoxStream<BackoffState> = socket.backoff_state();
      let _: Result<(), LeaseSendError> = socket.try_send(SocketFrame::Text(String::new()));
    }
    let _ = observe;
    assert!(ConnectionState::Open.is_open());
    assert!(
      ConnectionState::KeepingAlive {
        until: Instant::now()
      }
      .is_open()
    );
  }

  #[tokio::test]
  async fn passive_observation_does_not_create_demand() {
    let (socket, _driver) =
      managed_socket("wss://example.test", ConnectionConfig::default()).unwrap();
    let mut states = socket.state();
    assert!(matches!(
      states.next().await,
      Some(ConnectionState::Dormant)
    ));
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
  }
}
