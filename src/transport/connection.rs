//! Demand-driven, protocol-neutral connection primitives.
//!
//! [`managed_socket`] creates a cheap, cloneable [`ManagedSocket`] and an
//! explicit [`SocketDriver`]. Construction performs no I/O. The caller spawns
//! or awaits the driver to run connection I/O and complete shutdown.

use crate::streams::{
  BoxStream, Capacity, CapacityError, DriverError, Duplex, Latest, Multicast, SendCleanup,
  SendError, Sender, Source, deadline_after,
};
use crate::transport::websocket::{
  ColdWebSocket, WebSocketConfig, WebSocketError, adapt_native, bounded_close,
};
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use futures_util::{Future, FutureExt, Sink, SinkExt, Stream, StreamExt};
use std::fmt;
use std::pin::Pin;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::{Instant, timeout};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::{Connector, connect_async_tls_with_config};

pub use crate::streams::StreamError;

/// Application data carried by the WebSocket.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SocketFrame {
  Text(String),
  Binary(Vec<u8>),
}

/// A native WebSocket read exceeded a configured byte limit.
///
/// The transport reports the same error for individual frames and assembled
/// messages. These counts alone cannot establish which bound was exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReadLimit {
  /// Byte count reported by the transport. On 32-bit targets a declared
  /// frame length beyond `usize::MAX` can be truncated in that report.
  /// Use the presence of this error to classify a refusal.
  pub size: usize,
  /// Maximum permitted bytes reported by the transport.
  pub max_size: usize,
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
#[non_exhaustive]
pub enum ConnectionConfigError {
  /// Broadcast buffer exceeds the supported eager-allocation bound.
  TooLarge {
    max: usize,
  },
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
      Self::TooLarge { max } => write!(f, "connection event capacity must not exceed {max}"),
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
/// the cooldown. Growth saturates at `max_delay`; cooldowns beyond about 30
/// years, including `Duration::MAX`, never elapse.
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
    // Out-of-range or NaN products saturate at the configured ceiling.
    Duration::try_from_secs_f64(seconds).map_or(self.max_delay, |delay| delay.min(self.max_delay))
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
    memory.retry_at = Some(deadline_after(self.config.delay(memory.failed_attempts)));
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

/// Tokio's bounded mpsc limit (`Semaphore::MAX_PERMITS` in tokio 1.54.2);
/// `mpsc::channel` panics above it. The channel reserves nothing up front.
const MAX_COMMAND_CAPACITY: usize = usize::MAX >> 3;

#[derive(Clone, Debug)]
/// Demand, buffering, timeout, and cooldown settings for a managed connection.
///
/// Durations beyond about 30 years, including `Duration::MAX`, never elapse.
/// Each dequeued write has a separate private 30-second deadline covering
/// readiness through flush. Expiry retires the session without replay. Request
/// and publication deadlines belong to their callers; close has its own bound.
pub struct ConnectionConfig {
  /// Time the last released demand keeps an open connection alive.
  pub idle_timeout: Duration,
  /// Maximum duration of one connector attempt.
  pub connect_timeout: Duration,
  /// Number of outbound commands buffered by the driver.
  ///
  /// Values above `usize::MAX >> 3`, Tokio's bounded-channel limit, are
  /// capped at that limit. No process can hold that many frames.
  pub command_capacity: usize,
  /// Number of multicast events retained for slow subscribers.
  /// Must be in 1..=[`Capacity::MAX_CHANNEL`]; rounded up to a power of two.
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
    Capacity::for_channel(self.event_capacity).map_err(|error| match error {
      CapacityError::Zero => ConnectionConfigError::ZeroEventCapacity,
      CapacityError::TooLarge { max } => ConnectionConfigError::TooLarge { max },
    })?;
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
    Box::pin(connect_websocket(url, config, None, None))
  }
}

pub(crate) async fn connect_websocket(
  url: Arc<str>,
  config: WebSocketConfig,
  tls: Option<Arc<rustls::ClientConfig>>,
  read_limit: Option<Arc<OnceLock<ReadLimit>>>,
) -> Result<BoxTransport, ConnectionError> {
  let request = url
    .as_ref()
    .into_client_request()
    .map_err(|error| ConnectionError::Connect(error.to_string()))?;
  let (socket, _) = connect_async_tls_with_config(
    request,
    Some(config.tungstenite()),
    false,
    tls.map(Connector::Rustls),
  )
  .await
  .map_err(|error| ConnectionError::Connect(error.to_string()))?;
  Ok(adapt_native(socket, read_limit))
}

#[derive(Debug)]
pub(crate) enum WriteFailure {
  Unsent(LeaseSendError),
  Indeterminate(LeaseSendError),
}

impl WriteFailure {
  fn into_cause(self) -> LeaseSendError {
    match self {
      Self::Unsent(error) | Self::Indeterminate(error) => error,
    }
  }
}

type WriteReceipt = oneshot::Sender<Result<Option<SendCleanup>, WriteFailure>>;

enum Command {
  Cleanup(SocketFrame),
  Send {
    frame: SocketFrame,
    result: WriteReceipt,
    cleanup: Option<SendCleanup>,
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
  scope: Arc<Session>,
}

#[derive(Clone)]
enum SessionState {
  Pending,
  Open(SessionSender),
  Ended(LeaseSendError),
}

struct Session {
  read_limit: Arc<OnceLock<ReadLimit>>,
  state: watch::Sender<SessionState>,
  events: Multicast<ConnectionEvent>,
  demand: AtomicUsize,
  idle_timeout: Duration,
  started: AtomicBool,
}

impl Session {
  fn new(config: &ConnectionConfig) -> Arc<Self> {
    Arc::new(Self {
      read_limit: Arc::default(),
      state: watch::channel(SessionState::Pending).0,
      events: Multicast::new(config.event_capacity),
      demand: AtomicUsize::new(0),
      idle_timeout: config.idle_timeout,
      started: AtomicBool::new(false),
    })
  }

  fn ended(&self) -> bool {
    matches!(*self.state.borrow(), SessionState::Ended(_))
  }

  fn finish(&self, error: LeaseSendError) -> bool {
    let changed = self.state.send_if_modified(|state| {
      if matches!(state, SessionState::Ended(_)) {
        return false;
      }
      if let SessionState::Open(commands) = state {
        *commands.terminal.lock().unwrap() = Some(error.clone());
      }
      *state = SessionState::Ended(error.clone());
      true
    });
    if changed {
      self.events.send(terminal_event(error));
    }
    changed
  }
}

pub(crate) fn terminal_event(error: LeaseSendError) -> ConnectionEvent {
  match error {
    LeaseSendError::DriverStopped => ConnectionEvent::Cancelled,
    error => ConnectionEvent::Disconnected {
      cause: Arc::new(match error {
        LeaseSendError::Write(error) => error,
        _ => ConnectionError::RemoteClosed(None),
      }),
      will_retry: false,
    },
  }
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
  url: Arc<str>,
  config: ConnectionConfig,
  connector: Option<Arc<dyn TransportConnector>>,
  construction_backoff: ConstructionBackoff,
  state: Latest<ConnectionState>,
  backoff: Latest<BackoffState>,
  demand: AtomicUsize,
  handles: AtomicUsize,
  shutdown: AtomicBool,
  changed: Notify,
}

impl ManagerState {
  fn scope(self: &Arc<Self>) -> Arc<Session> {
    let mut snapshot = self.session.lock().unwrap();
    if snapshot.scope.ended() && !self.should_stop() {
      snapshot.scope = Session::new(&self.config);
    }
    snapshot.scope.clone()
  }

  fn refresh_demand(&self, scope: &Arc<Session>) {
    let mut snapshot = self.session.lock().unwrap();
    if !self.should_stop()
      && Arc::ptr_eq(&snapshot.scope, scope)
      && matches!(*scope.state.borrow(), SessionState::Open(_))
    {
      let state = if scope.demand.load(Ordering::Acquire) == 0 {
        ConnectionState::KeepingAlive {
          until: deadline_after(scope.idle_timeout),
        }
      } else {
        ConnectionState::Open
      };
      snapshot.state = state.clone();
      self.state.set(state);
    }
  }

  fn has_demand(&self) -> bool {
    self.demand.load(Ordering::Acquire) > 0
  }

  fn demand_error(&self, scope: &Session) -> Option<LeaseSendError> {
    if self.should_stop() {
      Some(LeaseSendError::DriverStopped)
    } else if scope.demand.load(Ordering::Acquire) == 0 {
      Some(LeaseSendError::NotOpen)
    } else {
      None
    }
  }

  fn should_stop(&self) -> bool {
    self.shutdown.load(Ordering::Acquire)
      || (self.handles.load(Ordering::Acquire) == 0 && !self.has_demand())
  }

  fn set_state(&self, state: ConnectionState) {
    let mut snapshot = self.session.lock().unwrap();
    if matches!(snapshot.state, ConnectionState::Stopped) {
      return;
    }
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
    snapshot.state = state.clone();
    self.state.set(state);
  }

  fn publish_open(
    &self,
    scope: &Arc<Session>,
    commands: SessionSender,
  ) -> Result<(), LeaseSendError> {
    let mut snapshot = self.session.lock().unwrap();
    if !Arc::ptr_eq(&snapshot.scope, scope) || scope.ended() {
      return Err(LeaseSendError::DriverStopped);
    }
    if let Some(error) = self.demand_error(scope) {
      return Err(error);
    }
    snapshot.state = ConnectionState::Open;
    snapshot.commands = Some(commands.clone());
    self.backoff.set(BackoffState::Ready);
    scope.state.send_replace(SessionState::Open(commands));
    self.state.set(ConnectionState::Open);
    Ok(())
  }

  fn finish(&self, scope: &Arc<Session>, error: LeaseSendError) {
    let mut snapshot = self.session.lock().unwrap();
    let error = if self.should_stop() {
      LeaseSendError::DriverStopped
    } else {
      error
    };
    let first = scope.finish(error);
    if first && Arc::ptr_eq(&snapshot.scope, scope) {
      snapshot.commands = None;
      snapshot.state = ConnectionState::Dormant;
      self.state.set(ConnectionState::Dormant);
    }
    self.changed.notify_waiters();
  }
}

/// Cloneable command and observation handle. Cloning never opens a socket.
pub struct ManagedSocket {
  shared: Arc<ManagerState>,
  scope: Option<Arc<Session>>,
}

impl Clone for ManagedSocket {
  fn clone(&self) -> Self {
    self.shared.handles.fetch_add(1, Ordering::AcqRel);
    Self {
      shared: self.shared.clone(),
      scope: self.scope.clone(),
    }
  }
}

impl Drop for ManagedSocket {
  fn drop(&mut self) {
    self.shared.handles.fetch_sub(1, Ordering::AcqRel);
    self.shared.changed.notify_waiters();
  }
}

impl ManagedSocket {
  fn scope(&self) -> Arc<Session> {
    self.scope.clone().unwrap_or_else(|| self.shared.scope())
  }

  pub(crate) fn for_operation(&self) -> Self {
    let mut socket = self.clone();
    socket.scope = Some(self.scope());
    socket
  }

  /// Acquires connection demand without subscribing to incoming events.
  pub fn lease(&self) -> ConnectionLease {
    ConnectionLease::new(self.shared.clone(), self.scope())
  }

  /// Subscribes to one finite session and holds demand until the stream drops.
  /// Reports one terminal event, then ends. A retry needs a fresh subscription.
  pub fn subscribe(&self) -> SocketEvents {
    let scope = self.scope();
    SocketEvents {
      inner: scope.events.subscribe(),
      lease: ConnectionLease::new(self.shared.clone(), scope),
      done: false,
    }
  }

  /// Watches only the latest lifecycle state and does not create demand.
  pub fn state(&self) -> BoxStream<ConnectionState> {
    self.shared.state.subscribe()
  }

  /// Watches socket-construction cooldown without creating connection demand.
  /// An open session reports Ready; failure history resets only after stability.
  pub fn backoff_state(&self) -> BoxStream<BackoffState> {
    self.shared.backoff.subscribe()
  }

  /// Returns the latest lifecycle state without creating connection demand.
  pub fn current_state(&self) -> ConnectionState {
    self.shared.state.get()
  }

  pub(crate) async fn send_tracked(&self, frame: SocketFrame) -> Result<(), WriteFailure> {
    let lease = self.lease();
    lease.wait_open().await.map_err(WriteFailure::Unsent)?;
    lease.send_inner(frame, None).await.map(|_| ())
  }

  /// Enqueues a frame for the currently open transport without waiting for its
  /// write acknowledgement. This is intended for best-effort cleanup from a
  /// stream's `Drop` implementation.
  ///
  /// `socket.try_send(frame)` returns [`LeaseSendError`] on failure. When
  /// forwarding through a [`Sender`] adapter, call [`Sender::try_send`]
  /// explicitly to get [`SendError`]. Both methods report queue admission only.
  ///
  /// ```
  /// use applecider::streams::{SendError, Sender};
  /// use applecider::transport::{ManagedSocket, SocketFrame};
  ///
  /// fn forward(socket: &ManagedSocket, frame: SocketFrame) -> Result<(), SendError> {
  ///   Sender::try_send(socket, frame)
  /// }
  /// ```
  pub fn try_send(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    let (result, _response) = oneshot::channel();
    self.try_enqueue(Command::Send {
      frame,
      result,
      cleanup: None,
    })
  }

  /// Only for protocol cleanup that may still run during local shutdown.
  pub(crate) fn try_cleanup(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    self.try_enqueue(Command::Cleanup(frame))
  }

  fn try_enqueue(&self, command: Command) -> Result<(), LeaseSendError> {
    let scope = self.scope();
    let commands = match scope.state.borrow().clone() {
      SessionState::Open(commands) => commands,
      SessionState::Ended(error) => return Err(error),
      SessionState::Pending => return Err(LeaseSendError::NotOpen),
    };
    commands
      .commands
      .try_send(command)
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
  /// The view ends with its selected session and never joins a replacement.
  fn events(&self) -> BoxStream<Self::Event> {
    // Outbound admission may finish before this view is polled. Register first
    // so an immediate reply has a receiver, without starting connection demand.
    let scope = self.scope();
    let receiver = scope.events.subscribe();
    let shared = self.shared.clone();
    let socket = self.clone();
    Box::pin(async_stream::stream! {
      let _socket = socket;
      let mut events = SocketEvents {
        inner: receiver, lease: ConnectionLease::new(shared, scope), done: false,
      };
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
      lease.wait_open().await.map_err(SendError::from)?;
      lease.send(frame).await.map_err(SendError::from)
    })
  }

  fn send_scoped(
    &self,
    frame: Self::Outbound,
    cleanup: SendCleanup,
  ) -> BoxFuture<'static, Result<SendCleanup, SendError>> {
    let socket = self.clone();
    Box::pin(async move {
      let lease = socket.lease();
      lease.wait_open().await.map_err(SendError::from)?;
      lease
        .send_inner(frame, Some(cleanup))
        .await
        .map_err(|error| SendError::from(error.into_cause()))
        .map(|cleanup| cleanup.expect("scoped acknowledgement"))
    })
  }

  fn try_send(&self, frame: Self::Outbound) -> Result<(), SendError> {
    ManagedSocket::try_send(self, frame).map_err(SendError::from)
  }
}

impl Duplex for ManagedSocket {
  fn shutdown(&self) {
    ManagedSocket::shutdown(self);
  }
}

/// RAII demand token used by higher-level operations.
pub struct ConnectionLease {
  shared: Arc<ManagerState>,
  scope: Arc<Session>,
  commands: Mutex<Option<SessionSender>>,
}

impl ConnectionLease {
  fn new(shared: Arc<ManagerState>, scope: Arc<Session>) -> Self {
    shared.demand.fetch_add(1, Ordering::AcqRel);
    scope.demand.fetch_add(1, Ordering::AcqRel);
    shared.refresh_demand(&scope);
    shared.changed.notify_waiters();
    Self {
      shared,
      scope,
      commands: Mutex::new(None),
    }
  }

  /// Waits until this lease's session opens or returns its retained terminal error.
  /// Repeated calls never bind the lease to a replacement session.
  pub async fn wait_open(&self) -> Result<(), LeaseSendError> {
    let mut state = self.scope.state.subscribe();
    loop {
      match state.borrow_and_update().clone() {
        SessionState::Ended(error) => return Err(error),
        _ if self.shared.should_stop() => return Err(LeaseSendError::DriverStopped),
        SessionState::Open(commands) => {
          *self.commands.lock().unwrap() = Some(commands);
          return Ok(());
        }
        SessionState::Pending => {}
      }
      state
        .changed()
        .await
        .map_err(|_| LeaseSendError::DriverStopped)?;
    }
  }

  /// Writes through this lease's finite connection tree.
  pub async fn send(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    self
      .send_inner(frame, None)
      .await
      .map(|_| ())
      .map_err(WriteFailure::into_cause)
  }

  async fn send_inner(
    &self,
    frame: SocketFrame,
    cleanup: Option<SendCleanup>,
  ) -> Result<Option<SendCleanup>, WriteFailure> {
    if let SessionState::Ended(error) = self.scope.state.borrow().clone() {
      return Err(WriteFailure::Unsent(error));
    }

    let (result, response) = oneshot::channel();
    let commands = self
      .commands
      .lock()
      .unwrap()
      .clone()
      .ok_or(WriteFailure::Unsent(LeaseSendError::NotOpen))?;
    commands
      .commands
      .send(Command::Send {
        frame,
        result,
        cleanup,
      })
      .await
      .map_err(|_| WriteFailure::Unsent(commands.terminal_error()))?;
    response
      .await
      .map_err(|_| WriteFailure::Indeterminate(commands.terminal_error()))?
  }
}

impl Drop for ConnectionLease {
  fn drop(&mut self) {
    self.shared.demand.fetch_sub(1, Ordering::AcqRel);
    self.scope.demand.fetch_sub(1, Ordering::AcqRel);
    self.shared.refresh_demand(&self.scope);
    self.shared.changed.notify_waiters();
  }
}

/// A finite multicast event receiver which also owns a connection lease.
pub struct SocketEvents {
  inner: BoxStream<Result<ConnectionEvent, StreamError>>,
  lease: ConnectionLease,
  done: bool,
}

impl SocketEvents {
  /// Returns the size violation after this stream reports a read disconnect.
  ///
  /// Available for [`managed_socket`]. Returns `None` for unrelated failures,
  /// cancellation, and sockets created with a custom connector. Evidence stays
  /// with this subscription even if the socket opens a replacement session.
  pub fn read_limit(&self) -> Option<ReadLimit> {
    let scope = &self.lease.scope;
    if self.done
      && matches!(
        *scope.state.borrow(),
        SessionState::Ended(LeaseSendError::Write(ConnectionError::Read(_)))
      )
    {
      scope.read_limit.get().copied()
    } else {
      None
    }
  }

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
    if self.done {
      return Poll::Ready(None);
    }
    let result = self.inner.as_mut().poll_next(cx);
    match &result {
      Poll::Ready(Some(Ok(ConnectionEvent::Disconnected { .. } | ConnectionEvent::Cancelled)))
      | Poll::Ready(None) => self.done = true,
      Poll::Pending => {
        let state = self.lease.scope.state.borrow().clone();
        if let SessionState::Ended(error) = state {
          self.done = true;
          return Poll::Ready(Some(Ok(terminal_event(error))));
        }
      }
      _ => {}
    }
    result
  }
}

/// Owns session execution, socket I/O and bounded shutdown.
///
/// Demand wakes this future but performs no I/O until the host polls it.
/// Request shutdown and await the driver for graceful teardown. Dropping the
/// driver cancels its work immediately without awaiting a close handshake.
#[must_use = "spawn or await SocketDriver to run connections and complete shutdown"]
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
  build_socket(url.into(), config, None)
}

/// Creates a demand-driven socket using a caller-supplied transport connector.
pub fn managed_socket_with_connector(
  url: impl Into<Arc<str>>,
  config: ConnectionConfig,
  connector: Arc<dyn TransportConnector>,
) -> Result<(ManagedSocket, SocketDriver), ManagedSocketSetupError> {
  build_socket(url.into(), config, Some(connector))
}

fn build_socket(
  url: Arc<str>,
  config: ConnectionConfig,
  connector: Option<Arc<dyn TransportConnector>>,
) -> Result<(ManagedSocket, SocketDriver), ManagedSocketSetupError> {
  config
    .validate()
    .map_err(ManagedSocketSetupError::InvalidConfig)?;
  ColdWebSocket::with_config(url.clone(), config.websocket.clone())
    .map_err(|error| ManagedSocketSetupError::InvalidUrl(error.to_string()))?;

  let construction_backoff =
    ConstructionBackoff::new(config.backoff.clone(), config.stable_interval);
  let shared = Arc::new(ManagerState {
    session: Mutex::new(SessionSnapshot {
      state: ConnectionState::Dormant,
      commands: None,
      scope: Session::new(&config),
    }),
    url,
    config,
    connector,
    construction_backoff,
    state: Latest::new(ConnectionState::Dormant),
    backoff: Latest::new(BackoffState::Ready),
    demand: AtomicUsize::new(0),
    handles: AtomicUsize::new(1),
    shutdown: AtomicBool::new(false),
    changed: Notify::new(),
  });
  let socket = ManagedSocket {
    shared: shared.clone(),
    scope: None,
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
    let mut sessions: FuturesUnordered<BoxFuture<'static, ()>> = FuturesUnordered::new();
    let mut stopping = false;
    loop {
      let changed = self.shared.changed.notified();
      let scope = self.shared.session.lock().unwrap().scope.clone();
      if self.shared.should_stop() {
        if !stopping {
          stopping = true;
          self.shared.shutdown.store(true, Ordering::Release);
          self.shared.set_state(ConnectionState::ShuttingDown);
          self.shared.changed.notify_waiters();
        }
        if sessions.is_empty() {
          return Ok(());
        }
      } else if scope.demand.load(Ordering::Acquire) > 0
        && !scope.ended()
        && !scope.started.swap(true, Ordering::AcqRel)
      {
        sessions.push(run_session(self.shared.clone(), scope).boxed());
      }
      tokio::select! {
        _ = changed => {},
        _ = sessions.next(), if !sessions.is_empty() => {},
      }
    }
  }
}

impl Drop for DriverRunner {
  fn drop(&mut self) {
    self.shared.shutdown.store(true, Ordering::Release);
    let scope = self.shared.session.lock().unwrap().scope.clone();
    self.shared.finish(&scope, LeaseSendError::DriverStopped);
    self.shared.set_state(ConnectionState::Stopped);
    self.shared.changed.notify_waiters();
  }
}

// Active writes have their own bound, independent of caller and idle timeouts.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

enum SocketProgress {
  Incoming(Option<Result<SocketFrame, ConnectionError>>),
  Written(Result<(), LeaseSendError>),
}

struct InFlightWrite {
  frame: Option<SocketFrame>,
  // Only protocol cleanup has no acknowledgement channel.
  result: Option<WriteReceipt>,
  cleanup: Option<SendCleanup>,
  deadline: Instant,
}

impl InFlightWrite {
  fn poll(
    &mut self,
    transport: &mut BoxTransport,
    shared: &ManagerState,
    cx: &mut Context<'_>,
  ) -> Poll<Result<(), LeaseSendError>> {
    if self.frame.is_some() {
      std::task::ready!(transport.as_mut().poll_ready(cx)).map_err(LeaseSendError::Write)?;
      // Readiness can race shutdown while this write waits inside select.
      if shared.should_stop() {
        return Poll::Ready(Err(LeaseSendError::DriverStopped));
      }
      if let Some(cleanup) = self.cleanup.as_mut() {
        cleanup.arm();
      }
      transport
        .as_mut()
        .start_send(self.frame.take().expect("ready frame"))
        .map_err(LeaseSendError::Write)?;
    }
    transport
      .as_mut()
      .poll_flush(cx)
      .map_err(LeaseSendError::Write)
  }
}

async fn run_session(shared: Arc<ManagerState>, scope: Arc<Session>) {
  let config = shared.config.clone();
  let backoff = shared.construction_backoff.clone();
  let url = shared.url.clone();
  let ready = backoff.wait();
  tokio::pin!(ready);
  loop {
    let changed = shared.changed.notified();
    tokio::pin!(changed);
    if let Some(error) = shared.demand_error(&scope) {
      shared.finish(&scope, error);
      return;
    }
    tokio::select! {
      () = &mut ready => break,
      _ = &mut changed => {}
    }
  }
  // Readiness can win against an already signalled demand change. Recheck
  // before constructing a connector future, which may start work eagerly.
  if let Some(error) = shared.demand_error(&scope) {
    shared.finish(&scope, error);
    return;
  }
  shared.set_state(ConnectionState::Connecting {
    attempt: backoff.failed_attempts() + 1,
  });
  let connect = match &shared.connector {
    Some(connector) => connector.connect_with_config(url, config.websocket.clone()),
    None => Box::pin(connect_websocket(
      url,
      config.websocket.clone(),
      None,
      Some(scope.read_limit.clone()),
    )),
  };
  let connection = timeout(config.connect_timeout, connect);
  tokio::pin!(connection);
  let connected = loop {
    let changed = shared.changed.notified();
    tokio::pin!(changed);
    if let Some(error) = shared.demand_error(&scope) {
      shared.finish(&scope, error);
      return;
    }
    tokio::select! {
      result = &mut connection => break result,
      _ = &mut changed => {}
    }
  };
  if let Some(error) = shared.demand_error(&scope) {
    shared.finish(&scope, error);
    if let Ok(Ok(mut transport)) = connected {
      let _ = bounded_close(config.websocket.close_timeout, transport.close()).await;
    }
    return;
  }
  let mut transport = match connected.unwrap_or(Err(ConnectionError::ConnectTimeout)) {
    Ok(transport) => transport,
    Err(error) => {
      backoff.record_failure(ConnectionFailure::Setup);
      shared.set_state(ConnectionState::BackingOff {
        attempt: backoff.failed_attempts(),
        retry_at: deadline_after(backoff.remaining_cooldown()),
        error: Arc::new(error.clone()),
      });
      shared.finish(&scope, LeaseSendError::Write(error));
      return;
    }
  };

  let (command_tx, mut command_rx) =
    mpsc::channel(config.command_capacity.min(MAX_COMMAND_CAPACITY));
  let commands = SessionSender {
    commands: command_tx,
    terminal: Arc::new(Mutex::new(None)),
  };
  if let Err(error) = shared.publish_open(&scope, commands.clone()) {
    shared.finish(&scope, error);
    let _ = bounded_close(config.websocket.close_timeout, transport.close()).await;
    return;
  }
  backoff.record_open();
  scope.events.send(ConnectionEvent::Opened);
  let stable_at = deadline_after(config.stable_interval);
  let mut stability_recorded = false;
  let mut idle_until = None;
  let mut in_flight: Option<InFlightWrite> = None;
  // Alternate ready reads and completed writes under sustained traffic.
  let mut read_first = false;
  let terminal = loop {
    let changed = shared.changed.notified();
    if shared.should_stop() {
      break LeaseSendError::DriverStopped;
    }
    match (scope.demand.load(Ordering::Acquire) > 0, idle_until) {
      (true, Some(_)) => {
        idle_until = None;
        shared.set_state(ConnectionState::Open);
      }
      (false, previous) => {
        let until = match shared.state.get() {
          ConnectionState::KeepingAlive { until } => until,
          _ => deadline_after(config.idle_timeout),
        };
        idle_until = Some(until);
        if previous != idle_until {
          shared.set_state(ConnectionState::KeepingAlive { until });
        }
      }
      _ => {}
    }
    // One mutable transport borrow polls both directions. A pending write never
    // hides reads, demand changes or deadlines, and start_send runs only once.
    let write_deadline = in_flight.as_ref().map(|write| write.deadline);
    let accepting = in_flight.is_none();
    let io = futures_util::future::poll_fn(|cx| {
      if read_first && let Poll::Ready(incoming) = transport.as_mut().poll_next(cx) {
        return Poll::Ready(SocketProgress::Incoming(incoming));
      }
      if let Some(write) = in_flight.as_mut()
        && let Poll::Ready(outcome) = write.poll(&mut transport, &shared, cx)
      {
        return Poll::Ready(SocketProgress::Written(outcome));
      }
      transport
        .as_mut()
        .poll_next(cx)
        .map(SocketProgress::Incoming)
    });
    tokio::select! {
      biased;
      _ = wait_for_deadline(idle_until) => break LeaseSendError::NotOpen,
      _ = wait_for_deadline(write_deadline) => {
        break LeaseSendError::Write(ConnectionError::Write("active write timed out".into()));
      }
      _ = tokio::time::sleep_until(stable_at), if !stability_recorded => {
        backoff.refresh_stability();
        stability_recorded = true;
      }
      command = command_rx.recv(), if accepting => match command {
        Some(command) => {
          let (frame, result, cleanup) = match command {
            Command::Send { frame, result, cleanup } => (frame, Some(result), cleanup),
            Command::Cleanup(frame) => (frame, None, None),
          };
          in_flight = Some(InFlightWrite {
            frame: Some(frame), result, cleanup, deadline: deadline_after(WRITE_TIMEOUT),
          });
        }
        None => break LeaseSendError::DriverStopped,
      },
      progress = io => match progress {
        SocketProgress::Incoming(incoming) => {
          read_first = false;
          match incoming {
            Some(Ok(frame)) => { scope.events.send(ConnectionEvent::Frame { frame: Arc::new(frame) }); }
            Some(Err(error)) => break LeaseSendError::Write(error),
            None => break LeaseSendError::NotOpen,
          }
        }
        SocketProgress::Written(outcome) => {
          read_first = true;
          match outcome {
            Ok(()) => {
              let write = in_flight.take().expect("completed write");
              if let Some(result) = write.result {
                let _ = result.send(Ok(write.cleanup));
              }
            }
            Err(error) => break error,
          }
        }
      },
      _ = changed => {}
    }
  };
  // Publish the retained outcome before teardown can block on peer I/O.
  // The driver retains this future through teardown after session replacement.
  if let LeaseSendError::Write(error) = &terminal {
    backoff.record_failure(ConnectionFailure::Transport);
    shared.set_state(ConnectionState::BackingOff {
      attempt: backoff.failed_attempts(),
      retry_at: deadline_after(backoff.remaining_cooldown()),
      error: Arc::new(error.clone()),
    });
  }
  shared.finish(&scope, terminal.clone());
  // Resolve ordinary writes before waiting for any peer I/O. Only explicit
  // cleanup may start during local shutdown, on the original session.
  let mut pending = Vec::new();
  if let Some(write) = in_flight {
    if let Some(result) = write.result {
      let failure = if write.frame.is_some() {
        WriteFailure::Unsent(terminal.clone())
      } else {
        WriteFailure::Indeterminate(terminal.clone())
      };
      let _ = result.send(Err(failure));
    } else if let Some(frame) = write.frame {
      pending.push(frame);
    }
  }
  command_rx.close();
  while let Ok(command) = command_rx.try_recv() {
    match command {
      Command::Send { result, .. } => {
        let _ = result.send(Err(WriteFailure::Unsent(terminal.clone())));
      }
      Command::Cleanup(frame) => pending.push(frame),
    }
  }
  let deadline = deadline_after(config.websocket.close_timeout);
  let _ = tokio::time::timeout_at(deadline, async {
    if matches!(terminal, LeaseSendError::DriverStopped)
      && !pending.is_empty()
      && transport.flush().await.is_ok()
    {
      for frame in pending {
        // A ready sink can win the same poll as the timeout. Check the
        // absolute limit at admission, including after stalled readiness.
        let ready = std::future::poll_fn(|cx| transport.as_mut().poll_ready(cx)).await;
        if ready.is_err()
          || Instant::now() >= deadline
          || transport.as_mut().start_send(frame).is_err()
          || transport.flush().await.is_err()
        {
          break;
        }
      }
    }
    transport.close().await
  })
  .await;
}

async fn wait_for_deadline(deadline: Option<Instant>) {
  match deadline {
    Some(deadline) => tokio::time::sleep_until(deadline).await,
    None => std::future::pending().await,
  }
}

#[cfg(test)]
mod runtime_tests;

#[cfg(test)]
mod fixtures;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod epoch_free_tests;
