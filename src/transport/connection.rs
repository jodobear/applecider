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
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{Notify, mpsc, oneshot, watch};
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

enum Command {
  Send {
    frame: SocketFrame,
    result: oneshot::Sender<Result<Option<SendCleanup>, WriteFailure>>,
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
  state: watch::Sender<SessionState>,
  events: Multicast<ConnectionEvent>,
  demand: AtomicUsize,
  idle_timeout: Duration,
  started: AtomicBool,
}

impl Session {
  fn new(config: &ConnectionConfig) -> Arc<Self> {
    Arc::new(Self {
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
  connector: Arc<dyn TransportConnector>,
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
  pub fn try_send(&self, frame: SocketFrame) -> Result<(), LeaseSendError> {
    let (result, _response) = oneshot::channel();
    let scope = self.scope();
    let commands = match scope.state.borrow().clone() {
      SessionState::Open(commands) => commands,
      SessionState::Ended(error) => return Err(error),
      SessionState::Pending => return Err(LeaseSendError::NotOpen),
    };
    commands
      .commands
      .try_send(Command::Send {
        frame,
        result,
        cleanup: None,
      })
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
  Written(Result<(), ConnectionError>),
}

struct InFlightWrite {
  frame: Option<SocketFrame>,
  result: oneshot::Sender<Result<Option<SendCleanup>, WriteFailure>>,
  cleanup: Option<SendCleanup>,
  deadline: Instant,
}

impl InFlightWrite {
  fn poll(
    &mut self,
    transport: &mut BoxTransport,
    cx: &mut Context<'_>,
  ) -> Poll<Result<(), ConnectionError>> {
    if self.frame.is_some() {
      std::task::ready!(transport.as_mut().poll_ready(cx))?;
      if let Some(cleanup) = self.cleanup.as_mut() {
        cleanup.arm();
      }
      transport
        .as_mut()
        .start_send(self.frame.take().expect("ready frame"))?;
    }
    transport.as_mut().poll_flush(cx)
  }
}

async fn run_session(shared: Arc<ManagerState>, scope: Arc<Session>) {
  let config = shared.config.clone();
  let backoff = shared.construction_backoff.clone();
  let url = shared.url.clone();
  let connector = shared.connector.clone();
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
  let connection = timeout(
    config.connect_timeout,
    connector.connect_with_config(url, config.websocket.clone()),
  );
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
  let mut transport = match connected {
    Ok(Ok(transport)) => transport,
    Ok(Err(error)) => {
      backoff.record_failure(ConnectionFailure::Setup);
      let cause = Arc::new(error.clone());
      shared.set_state(ConnectionState::BackingOff {
        attempt: backoff.failed_attempts(),
        retry_at: deadline_after(backoff.remaining_cooldown()),
        error: cause,
      });
      shared.finish(&scope, LeaseSendError::Write(error.clone()));
      return;
    }
    Err(_) => {
      let error = ConnectionError::ConnectTimeout;
      backoff.record_failure(ConnectionFailure::Setup);
      let cause = Arc::new(error.clone());
      shared.set_state(ConnectionState::BackingOff {
        attempt: backoff.failed_attempts(),
        retry_at: deadline_after(backoff.remaining_cooldown()),
        error: cause,
      });
      shared.finish(&scope, LeaseSendError::Write(error.clone()));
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
        && let Poll::Ready(outcome) = write.poll(&mut transport, cx)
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
        Some(Command::Send { frame, result, cleanup }) => {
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
              let _ = write.result.send(Ok(write.cleanup));
            }
            Err(error) => break LeaseSendError::Write(error),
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
  if let Some(write) = in_flight {
    let failure = if write.frame.is_some() {
      WriteFailure::Unsent(terminal.clone())
    } else {
      WriteFailure::Indeterminate(terminal.clone())
    };
    let _ = write.result.send(Err(failure));
  }
  command_rx.close();
  while let Ok(command) = command_rx.try_recv() {
    let Command::Send { result, .. } = command;
    let _ = result.send(Err(WriteFailure::Unsent(terminal.clone())));
  }
  let _ = bounded_close(config.websocket.close_timeout, transport.close()).await;
}

async fn wait_for_deadline(deadline: Option<Instant>) {
  match deadline {
    Some(deadline) => tokio::time::sleep_until(deadline).await,
    None => std::future::pending().await,
  }
}

#[cfg(test)]
mod runtime_tests {
  use super::fixtures::{FakeConnector, fake_transport, wait_for_state};
  use super::*;

  enum Block {
    Flush,
    Ready(Arc<AtomicBool>),
    FlushAndClose,
    FlushUntil(Arc<AtomicBool>),
    FailFlushAfter(Arc<AtomicBool>),
    Busy(Arc<(AtomicUsize, AtomicUsize)>),
    Close,
  }

  struct BlockedTransport {
    inner: BoxTransport,
    at: Block,
  }

  struct ShutdownOnConnect {
    socket: Mutex<Option<ManagedSocket>>,
    transport: Mutex<Option<BoxTransport>>,
  }

  impl TransportConnector for ShutdownOnConnect {
    fn connect(&self, _: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
      let socket = self.socket.lock().unwrap().take().unwrap();
      let transport = self.transport.lock().unwrap().take().unwrap();
      Box::pin(async move {
        socket.shutdown();
        Ok(transport)
      })
    }
  }

  #[tokio::test(start_paused = true)]
  async fn redial_publishes_ready() {
    let (transport, mut peer) = fake_transport();
    let (replacement, replacement_peer) = fake_transport();
    let failure = ConnectionError::Connect("scripted refusal".into());
    let connector = FakeConnector::new(vec![Err(failure.clone()), Ok(transport), Ok(replacement)]);
    let mut config = ConnectionConfig {
      stable_interval: Duration::from_secs(5),
      ..ConnectionConfig::default()
    };
    config.backoff.initial_delay = Duration::from_secs(1);
    config.backoff.multiplier = 2.0;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector.clone()).unwrap();
    let driver = tokio::spawn(driver);
    let mut lifecycle = socket.state();
    let mut backoff = socket.backoff_state();
    assert!(matches!(
      lifecycle.next().await,
      Some(ConnectionState::Dormant)
    ));
    assert!(matches!(backoff.next().await, Some(BackoffState::Ready)));
    tokio::task::yield_now().await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
    let first = socket.lease();
    assert_eq!(
      first.wait_open().await,
      Err(LeaseSendError::Write(failure.clone()))
    );
    assert!(
      matches!(backoff.next().await, Some(BackoffState::CoolingDown { failed_attempts: 1, cause, .. }) if *cause == failure)
    );
    drop(first);
    // Passive observers do not redial, even after cooldown has elapsed.
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(matches!(
      lifecycle.next().await,
      Some(ConnectionState::Dormant)
    ));
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    let fresh = socket.lease();
    fresh.wait_open().await.unwrap();
    assert!(matches!(socket.current_state(), ConnectionState::Open));
    assert!(
      matches!(
        backoff.next().now_or_never(),
        Some(Some(BackoffState::Ready))
      ),
      "open redial retained stale cooldown"
    );
    fresh
      .send(SocketFrame::Text("redial".into()))
      .await
      .unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("redial".into()))
    );
    assert_eq!(socket.shared.construction_backoff.failed_attempts(), 1);
    // Fail before stability. Opening made construction Ready without forgetting
    // the first failure, so the next cooldown must double.
    let early_failure = ConnectionError::Read("early failure".into());
    let failed_at = Instant::now();
    peer.incoming.send(Err(early_failure.clone())).unwrap();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    assert!(
      matches!(backoff.next().await, Some(BackoffState::CoolingDown { failed_attempts: 2, retry_at, cause }) if retry_at == failed_at + Duration::from_secs(2) && *cause == early_failure)
    );
    drop(fresh);
    // Retain both passive observers beyond cooldown, without acquiring demand.
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(matches!(
      lifecycle.next().await,
      Some(ConnectionState::Dormant)
    ));
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
    let stable = socket.lease();
    stable.wait_open().await.unwrap();
    assert!(matches!(
      backoff.next().now_or_never(),
      Some(Some(BackoffState::Ready))
    ));
    tokio::time::advance(Duration::from_secs(5) - Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(socket.shared.construction_backoff.failed_attempts(), 2);
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(socket.shared.construction_backoff.failed_attempts(), 0);
    let failed_at = Instant::now();
    replacement_peer
      .incoming
      .send(Err(ConnectionError::Read("stable failure".into())))
      .unwrap();
    wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
    assert!(
      matches!(backoff.next().await, Some(BackoffState::CoolingDown { failed_attempts: 1, retry_at, .. }) if retry_at == failed_at + Duration::from_secs(1))
    );
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn shutdown_owns_transport_returned_by_a_concurrent_connect() {
    use futures_util::FutureExt;

    let (transport, _peer) = fake_transport();
    let connector = Arc::new(ShutdownOnConnect {
      socket: Mutex::new(None),
      transport: Mutex::new(Some(Box::pin(BlockedTransport {
        inner: transport,
        at: Block::Close,
      }))),
    });
    let config = ConnectionConfig::default();
    let close_timeout = config.websocket.close_timeout;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector.clone()).unwrap();
    *connector.socket.lock().unwrap() = Some(socket.clone());
    let mut driver = tokio::spawn(driver);
    let lease = socket.lease();
    assert_eq!(lease.wait_open().await, Err(LeaseSendError::DriverStopped));
    // The rejected-open close must stay owned for its full deadline.
    assert!((&mut driver).now_or_never().is_none());
    tokio::time::advance(close_timeout).await;
    driver.await.unwrap().unwrap();
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
  }

  impl Stream for BlockedTransport {
    type Item = Result<SocketFrame, ConnectionError>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
      let incoming = self.inner.as_mut().poll_next(cx);
      if matches!(incoming, Poll::Ready(Some(Ok(_))))
        && let Block::Busy(counts) = &self.at
        && counts.0.fetch_add(1, Ordering::SeqCst) == 0
      {
        assert!(
          counts.1.load(Ordering::SeqCst) < 32,
          "reads starved behind writes"
        );
      }
      incoming
    }
  }

  impl Sink<SocketFrame> for BlockedTransport {
    type Error = ConnectionError;
    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
      if let Block::Ready(polled) = &self.at {
        polled.store(true, Ordering::Release);
        return Poll::Pending;
      }
      self.inner.as_mut().poll_ready(cx)
    }
    fn start_send(mut self: Pin<&mut Self>, frame: SocketFrame) -> Result<(), Self::Error> {
      if let Block::Busy(counts) = &self.at
        && counts.1.fetch_add(1, Ordering::SeqCst) == 0
      {
        assert!(
          counts.0.load(Ordering::SeqCst) < 128,
          "write admission starved behind reads"
        );
      }
      self.inner.as_mut().start_send(frame)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
      match &self.at {
        Block::Flush | Block::FlushAndClose => Poll::Pending,
        Block::FlushUntil(open) if !open.load(Ordering::Acquire) => Poll::Pending,
        Block::FailFlushAfter(open) => {
          if open.load(Ordering::Acquire) {
            Poll::Ready(Err(ConnectionError::Write("released flush failure".into())))
          } else {
            Poll::Pending
          }
        }
        _ => self.inner.as_mut().poll_flush(cx),
      }
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
      match &self.at {
        Block::Close | Block::FlushAndClose | Block::Ready(_) => Poll::Pending,
        _ => self.inner.as_mut().poll_close(cx),
      }
    }
  }

  #[tokio::test(start_paused = true)]
  async fn blocked_flush_preserves_reads_and_expires() {
    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::Flush,
    }))]);
    let config = ConnectionConfig {
      idle_timeout: Duration::from_secs(5),
      ..ConnectionConfig::default()
    };
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let mut sibling = socket.subscribe();
    sibling.wait_open().await.unwrap();
    assert!(matches!(
      sibling.next().await,
      Some(Ok(ConnectionEvent::Opened))
    ));
    socket
      .try_send(SocketFrame::Text("blocked".into()))
      .unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("blocked".into()))
    );
    peer
      .incoming
      .send(Ok(SocketFrame::Text("inbound".into())))
      .unwrap();
    assert!(matches!(
      timeout(Duration::from_secs(1), sibling.next()).await.expect("read blocked behind flush"),
      Some(Ok(ConnectionEvent::Frame { frame })) if *frame == SocketFrame::Text("inbound".into())
    ));
    drop(sibling);
    tokio::time::advance(Duration::from_secs(5) - Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert!(!peer.closed.load(Ordering::Acquire));
    assert!(matches!(
      socket.current_state(),
      ConnectionState::KeepingAlive { .. }
    ));
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert!(
      peer.closed.load(Ordering::Acquire),
      "idle expiry blocked behind flush"
    );
    assert!(peer.outgoing.try_recv().is_err());
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn blocked_write_deadline_resolves_active_and_queued_senders() {
    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::FlushAndClose,
    }))]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
        .unwrap();
    let mut driver = tokio::spawn(driver);
    let mut events = socket.subscribe();
    events.wait_open().await.unwrap();
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Opened))
    ));
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    let first = lease.send(SocketFrame::Text("first".into()));
    tokio::pin!(first);
    assert!(first.as_mut().now_or_never().is_none());
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("first".into()))
    );
    let second = lease.send(SocketFrame::Text("queued".into()));
    tokio::pin!(second);
    assert!(second.as_mut().now_or_never().is_none());
    tokio::time::advance(WRITE_TIMEOUT - Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert!(first.as_mut().now_or_never().is_none());
    assert!(second.as_mut().now_or_never().is_none());
    assert!(events.next().now_or_never().is_none());
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    let expected = Err(LeaseSendError::Write(ConnectionError::Write(
      "active write timed out".into(),
    )));
    assert_eq!(first.as_mut().now_or_never(), Some(expected.clone()));
    assert_eq!(second.as_mut().now_or_never(), Some(expected.clone()));
    assert_eq!(
      lease.send(SocketFrame::Text("stale".into())).await,
      expected
    );
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Disconnected { .. }))
    ));
    assert!(events.next().await.is_none());
    assert!(peer.outgoing.try_recv().is_err());
    socket.shutdown();
    assert!((&mut driver).now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(5) - Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert!((&mut driver).now_or_never().is_none());
    tokio::time::advance(Duration::from_millis(1)).await;
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn pending_readiness_has_write_deadline_and_bounded_shutdown() {
    for shutdown in [false, true] {
      let (transport, mut peer) = fake_transport();
      let polled = Arc::new(AtomicBool::new(false));
      let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
        inner: transport,
        at: Block::Ready(polled.clone()),
      }))]);
      let (socket, driver) =
        managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
          .unwrap();
      let mut driver = tokio::spawn(driver);
      let lease = socket.lease();
      lease.wait_open().await.unwrap();
      let sending = lease.send(SocketFrame::Text("never started".into()));
      tokio::pin!(sending);
      assert!(sending.as_mut().now_or_never().is_none());
      tokio::task::yield_now().await;
      assert!(polled.load(Ordering::Acquire));
      if shutdown {
        socket.shutdown();
      } else {
        tokio::time::advance(WRITE_TIMEOUT - Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(sending.as_mut().now_or_never().is_none());
        tokio::time::advance(Duration::from_millis(1)).await;
      }
      tokio::task::yield_now().await;
      let expected = if shutdown {
        LeaseSendError::DriverStopped
      } else {
        LeaseSendError::Write(ConnectionError::Write("active write timed out".into()))
      };
      assert_eq!(sending.as_mut().now_or_never(), Some(Err(expected)));
      assert!(peer.outgoing.try_recv().is_err());
      socket.shutdown();
      assert!((&mut driver).now_or_never().is_none());
      tokio::time::advance(Duration::from_secs(5)).await;
      driver.await.unwrap().unwrap();
    }
  }

  #[tokio::test(start_paused = true)]
  async fn dropped_driver_loses_ack_with_indeterminate_started_write() {
    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::Flush,
    }))]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
        .unwrap();
    let driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    let mut sending = Box::pin(socket.send_tracked(SocketFrame::Text("started".into())));
    assert!(sending.as_mut().now_or_never().is_none());
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("started".into()))
    );
    driver.abort();
    assert!(driver.await.unwrap_err().is_cancelled());
    assert!(matches!(
      sending.await,
      Err(WriteFailure::Indeterminate(LeaseSendError::DriverStopped))
    ));
    assert!(peer.outgoing.try_recv().is_err());
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
  }

  #[tokio::test(start_paused = true)]
  async fn failed_active_write_is_indeterminate_but_queued_write_is_unsent() {
    let (transport, mut peer) = fake_transport();
    let release = Arc::new(AtomicBool::new(false));
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::FailFlushAfter(release.clone()),
    }))]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
        .unwrap();
    let driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    let mut first = Box::pin(socket.send_tracked(SocketFrame::Text("first".into())));
    assert!(first.as_mut().now_or_never().is_none());
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("first".into()))
    );
    let mut queued = Box::pin(socket.send_tracked(SocketFrame::Text("queued".into())));
    assert!(queued.as_mut().now_or_never().is_none());
    release.store(true, Ordering::Release);
    peer
      .incoming
      .send(Ok(SocketFrame::Text("wake".into())))
      .unwrap();
    assert!(
      matches!(first.await, Err(WriteFailure::Indeterminate(LeaseSendError::Write(ConnectionError::Write(cause)))) if cause == "released flush failure")
    );
    assert!(
      matches!(queued.await, Err(WriteFailure::Unsent(LeaseSendError::Write(ConnectionError::Write(cause)))) if cause == "released flush failure")
    );
    assert!(peer.outgoing.try_recv().is_err());
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn scoped_cleanup_arms_at_start_send_and_survives_active_cancellation() {
    for started in [false, true] {
      let (transport, mut peer) = fake_transport();
      let ready_polled = Arc::new(AtomicBool::new(false));
      let calls = Arc::new(AtomicUsize::new(0));
      let at = if started {
        Block::Flush
      } else {
        Block::Ready(ready_polled.clone())
      };
      let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
        inner: transport,
        at,
      }))]);
      let (socket, driver) =
        managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
          .unwrap();
      let driver = tokio::spawn(driver);
      let lease = socket.lease();
      lease.wait_open().await.unwrap();
      let count = calls.clone();
      let mut send = socket.send_scoped(
        SocketFrame::Text("scoped".into()),
        SendCleanup::new(move || {
          count.fetch_add(1, Ordering::SeqCst);
        }),
      );
      assert!(send.as_mut().now_or_never().is_none());
      if started {
        assert_eq!(
          peer.outgoing.recv().await,
          Some(SocketFrame::Text("scoped".into()))
        );
      } else {
        tokio::task::yield_now().await;
        assert!(ready_polled.load(Ordering::Acquire));
        assert!(peer.outgoing.try_recv().is_err());
      }
      drop(send);
      assert_eq!(calls.load(Ordering::SeqCst), 0);
      socket.shutdown();
      tokio::time::advance(Duration::from_secs(5)).await;
      driver.await.unwrap().unwrap();
      assert_eq!(calls.load(Ordering::SeqCst), usize::from(started));
    }
  }

  #[tokio::test(start_paused = true)]
  async fn scoped_cleanup_survives_queued_cancellation_but_not_prequeue_drop() {
    let (transport, mut peer) = fake_transport();
    let open = Arc::new(AtomicBool::new(false));
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::FlushUntil(open.clone()),
    }))]);
    let config = ConnectionConfig {
      command_capacity: 1,
      ..ConnectionConfig::default()
    };
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    socket
      .try_send(SocketFrame::Text("blocker".into()))
      .unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("blocker".into()))
    );
    let queued = Arc::new(AtomicUsize::new(0));
    let prequeue = Arc::new(AtomicUsize::new(0));
    for (text, count) in [("queued", queued.clone()), ("prequeue", prequeue.clone())] {
      let cleanup = SendCleanup::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
      });
      let mut send = socket.send_scoped(SocketFrame::Text(text.into()), cleanup);
      assert!(send.as_mut().now_or_never().is_none());
      drop(send);
    }
    assert_eq!(queued.load(Ordering::SeqCst), 0);
    assert_eq!(prequeue.load(Ordering::SeqCst), 0);
    open.store(true, Ordering::Release);
    peer
      .incoming
      .send(Ok(SocketFrame::Text("wake".into())))
      .unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("queued".into()))
    );
    lease
      .send(SocketFrame::Text("barrier".into()))
      .await
      .unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("barrier".into()))
    );
    assert_eq!(queued.load(Ordering::SeqCst), 1);
    assert_eq!(prequeue.load(Ordering::SeqCst), 0);
    assert!(peer.outgoing.try_recv().is_err());
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn blocked_flush_release_preserves_fifo_and_queue_bound() {
    let (transport, mut peer) = fake_transport();
    let open = Arc::new(AtomicBool::new(false));
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::FlushUntil(open.clone()),
    }))]);
    let config = ConnectionConfig {
      command_capacity: 1,
      ..ConnectionConfig::default()
    };
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let mut events = socket.subscribe();
    events.wait_open().await.unwrap();
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Opened))
    ));
    socket.try_send(SocketFrame::Text("first".into())).unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("first".into()))
    );
    socket.try_send(SocketFrame::Text("second".into())).unwrap();
    assert_eq!(
      socket.try_send(SocketFrame::Text("overflow".into())),
      Err(LeaseSendError::Saturated)
    );
    open.store(true, Ordering::Release);
    peer
      .incoming
      .send(Ok(SocketFrame::Text("wake".into())))
      .unwrap();
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Frame { .. }))
    ));
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("second".into()))
    );
    assert!(peer.outgoing.try_recv().is_err());
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn busy_reads_and_queued_writes_both_progress() {
    let (transport, mut peer) = fake_transport();
    let counts = Arc::new((AtomicUsize::new(0), AtomicUsize::new(0)));
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::Busy(counts.clone()),
    }))]);
    let config = ConnectionConfig {
      command_capacity: 32,
      event_capacity: 256,
      ..ConnectionConfig::default()
    };
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let mut events = socket.subscribe();
    events.wait_open().await.unwrap();
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Opened))
    ));
    for i in 0..128 {
      peer
        .incoming
        .send(Ok(SocketFrame::Text(i.to_string())))
        .unwrap();
    }
    for i in 0..32 {
      socket.try_send(SocketFrame::Text(i.to_string())).unwrap();
    }
    for i in 0..32 {
      assert_eq!(
        peer.outgoing.recv().await,
        Some(SocketFrame::Text(i.to_string()))
      );
    }
    for i in 0..128 {
      assert!(
        matches!(events.next().await, Some(Ok(ConnectionEvent::Frame { frame })) if *frame == SocketFrame::Text(i.to_string()))
      );
    }
    assert_eq!(counts.0.load(Ordering::SeqCst), 128);
    assert_eq!(counts.1.load(Ordering::SeqCst), 32);
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn shutdown_interrupts_a_pending_write_and_ends_its_view_once() {
    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(Box::pin(BlockedTransport {
      inner: transport,
      at: Block::Flush,
    }))]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", ConnectionConfig::default(), connector)
        .unwrap();
    let driver = tokio::spawn(driver);
    let mut events = socket.subscribe();
    events.wait_open().await.unwrap();
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Opened))
    ));
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    let sending =
      tokio::spawn(async move { lease.send(SocketFrame::Text("pending".into())).await });
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("pending".into()))
    );
    socket.shutdown();
    timeout(Duration::from_secs(1), driver)
      .await
      .expect("shutdown hung behind write")
      .unwrap()
      .unwrap();
    assert_eq!(sending.await.unwrap(), Err(LeaseSendError::DriverStopped));
    assert!(peer.closed.load(Ordering::Acquire));
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Cancelled))
    ));
    assert!(events.next().await.is_none());
  }

  #[tokio::test(start_paused = true)]
  async fn terminal_result_precedes_close_and_shutdown_waits_for_replaced_session_close() {
    use futures_util::FutureExt;

    let (transport, peer) = fake_transport();
    let (replacement, _replacement_peer) = fake_transport();
    let connector = FakeConnector::new(vec![
      Ok(Box::pin(BlockedTransport {
        inner: transport,
        at: Block::Close,
      })),
      Ok(replacement),
    ]);
    let mut config = ConnectionConfig::default();
    config.backoff.initial_delay = Duration::ZERO;
    let close_timeout = config.websocket.close_timeout;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let mut driver = tokio::spawn(driver);
    let mut old = socket.subscribe();
    old.wait_open().await.unwrap();
    assert!(matches!(
      old.next().await,
      Some(Ok(ConnectionEvent::Opened))
    ));
    peer
      .incoming
      .send(Err(ConnectionError::Read(
        "terminal before teardown".into(),
      )))
      .unwrap();
    assert!(matches!(
      timeout(Duration::from_secs(1), old.next()).await.unwrap(),
      Some(Ok(ConnectionEvent::Disconnected { .. }))
    ));
    assert!(old.next().await.is_none());
    let fresh = socket.lease();
    fresh.wait_open().await.unwrap();
    socket.shutdown();
    assert!((&mut driver).now_or_never().is_none());
    tokio::time::advance(close_timeout).await;
    driver.await.unwrap().unwrap();
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
  }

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

  #[tokio::test(start_paused = true)]
  async fn failed_session_waiters_and_views_cannot_join_a_replacement() {
    let failure = ConnectionError::Connect("scripted refusal".into());
    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Err(failure.clone()), Ok(transport)]);
    let mut config = ConnectionConfig::default();
    config.backoff.initial_delay = Duration::ZERO;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector.clone()).unwrap();
    let driver = tokio::spawn(driver);
    let old_socket = socket.for_operation();
    let mut deferred = old_socket.events();
    let mut old = socket.subscribe();
    let lease = socket.lease();
    let (first, second) = timeout(Duration::from_secs(1), async {
      tokio::join!(old.wait_open(), lease.wait_open())
    })
    .await
    .expect("setup failure left waiters pending");
    assert_eq!(first, Err(LeaseSendError::Write(failure.clone())));
    assert_eq!(second, first);
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);

    let mut fresh = socket.subscribe();
    fresh.wait_open().await.unwrap();
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
    assert_eq!(lease.wait_open().await, first);
    assert_eq!(old.send(SocketFrame::Text("stale".into())).await, first);
    assert_eq!(
      old_socket.try_send(SocketFrame::Text("stale".into())),
      first
    );
    assert!(
      matches!(deferred.next().await, Some(ManagedSocketEvent::Connection(ConnectionEvent::Disconnected { cause, .. })) if *cause == failure)
    );
    assert!(deferred.next().await.is_none());
    assert!(peer.outgoing.try_recv().is_err());
    assert!(
      matches!(old.next().await, Some(Ok(ConnectionEvent::Disconnected { cause, will_retry: false })) if *cause == failure)
    );
    assert!(old.next().await.is_none());
    assert!(matches!(
      fresh.next().await,
      Some(Ok(ConnectionEvent::Opened))
    ));
    fresh.send(SocketFrame::Text("fresh".into())).await.unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("fresh".into()))
    );
    socket.shutdown();
    driver.await.unwrap().unwrap();
    assert_eq!(lease.wait_open().await, first);
  }

  #[tokio::test(start_paused = true)]
  async fn terminal_session_outcomes_survive_lag_and_do_not_end_replacements() {
    for failure in [
      None,
      Some(ConnectionError::Read("scripted I/O failure".into())),
    ] {
      let (transport, peer) = fake_transport();
      let (replacement, replacement_peer) = fake_transport();
      let connector = FakeConnector::new(vec![Ok(transport), Ok(replacement)]);
      let mut config = ConnectionConfig {
        event_capacity: 1,
        ..ConnectionConfig::default()
      };
      config.backoff.initial_delay = Duration::ZERO;
      let (socket, driver) =
        managed_socket_with_connector("wss://example.test", config, connector.clone()).unwrap();
      let driver = tokio::spawn(driver);
      let mut old = socket.subscribe();
      old.wait_open().await.unwrap();
      for _ in 0..4 {
        peer
          .incoming
          .send(Ok(SocketFrame::Text("old".into())))
          .unwrap();
      }
      if let Some(error) = &failure {
        peer.incoming.send(Err(error.clone())).unwrap();
      }
      drop(peer.incoming);
      wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
      let mut fresh = socket.subscribe();
      fresh.wait_open().await.unwrap();
      let mut terminals = 0;
      while let Some(event) = old.next().await {
        if let Ok(ConnectionEvent::Disconnected {
          cause,
          will_retry: false,
        }) = event
        {
          assert_eq!(
            *cause,
            failure
              .clone()
              .unwrap_or(ConnectionError::RemoteClosed(None))
          );
          terminals += 1;
        }
      }
      assert_eq!(terminals, 1);
      assert!(matches!(
        fresh.next().await,
        Some(Ok(ConnectionEvent::Opened))
      ));
      replacement_peer
        .incoming
        .send(Ok(SocketFrame::Text("fresh".into())))
        .unwrap();
      assert!(
        matches!(fresh.next().await, Some(Ok(ConnectionEvent::Frame { frame })) if *frame == SocketFrame::Text("fresh".into()))
      );
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 2);
      socket.shutdown();
      driver.await.unwrap().unwrap();
      assert!(matches!(
        fresh.next().await,
        Some(Ok(ConnectionEvent::Cancelled))
      ));
      assert!(fresh.next().await.is_none());
    }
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
    let cases: [InvalidCase; 6] = [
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
        |config: &mut WebSocketConfig| config.max_write_buffer_size = config.write_buffer_size,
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

  struct ReadyConnector {
    result: Mutex<Option<oneshot::Receiver<BoxTransport>>>,
    delivered: Arc<AtomicBool>,
  }

  impl TransportConnector for ReadyConnector {
    fn connect(&self, _: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
      let result = self.result.lock().unwrap().take().unwrap();
      let delivered = self.delivered.clone();
      Box::pin(async move {
        let transport = result.await.unwrap();
        delivered.store(true, Ordering::Release);
        Ok(transport)
      })
    }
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

  #[tokio::test(flavor = "current_thread")]
  #[ignore = "release measurement of 10,000 lease cycles on one open loopback WebSocket"]
  async fn bench_open_socket_lease_cycles() {
    use std::hint::black_box;
    use std::time::Instant as WallClock;
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    timeout(Duration::from_secs(10), async {
      let setup = WallClock::now();
      let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
      let endpoint = format!("ws://{}", listener.local_addr().unwrap());
      let (seen, mut observed) = mpsc::channel(2);
      let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut wire = accept_async(stream).await.unwrap();
        for expected in ["before", "after"] {
          let frame = tokio::select! {
            extra = listener.accept() => panic!("extra connection: {extra:?}"),
            frame = wire.next() => frame.unwrap().unwrap(),
          };
          assert_eq!(frame, Message::Text(expected.into()));
          seen.send(()).await.unwrap();
        }
        let frame = tokio::select! {
          extra = listener.accept() => panic!("extra connection: {extra:?}"),
          frame = wire.next() => frame.unwrap().unwrap(),
        };
        assert!(matches!(frame, Message::Close(_)));
        wire.flush().await.unwrap();
        listener
      });
      let (socket, driver) = managed_socket(endpoint, ConnectionConfig::default()).unwrap();
      let driver = tokio::spawn(driver);
      let sibling = socket.lease();
      sibling.wait_open().await.unwrap();
      sibling
        .send(SocketFrame::Text("before".into()))
        .await
        .unwrap();
      observed.recv().await.unwrap();
      println!("lease_setup elapsed_ns={}", setup.elapsed().as_nanos());
      let extra = socket.lease();
      assert_eq!(socket.shared.demand.load(Ordering::Acquire), 2);
      assert_eq!(sibling.scope.demand.load(Ordering::Acquire), 2);
      drop(extra);
      assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
      assert_eq!(sibling.scope.demand.load(Ordering::Acquire), 1);

      // Current-thread batches do not poll the driver concurrently. Only lease
      // acquisition/drop is timed; real socket setup and peer probes stay out.
      for batch in 0..=9 {
        assert!(matches!(socket.current_state(), ConnectionState::Open));
        assert!(Arc::ptr_eq(&socket.scope(), &sibling.scope));
        assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
        assert_eq!(sibling.scope.demand.load(Ordering::Acquire), 1);
        let started = WallClock::now();
        for _ in 0..10_000 {
          drop(black_box(socket.lease()));
        }
        let elapsed_ns = started.elapsed().as_nanos();
        assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
        assert_eq!(sibling.scope.demand.load(Ordering::Acquire), 1);
        assert!(matches!(socket.current_state(), ConnectionState::Open));
        if batch == 0 {
          println!("lease_warmup cycles=10000 elapsed_ns={elapsed_ns}");
        } else {
          println!("lease_sample batch={batch} cycles=10000 elapsed_ns={elapsed_ns}");
        }
      }

      sibling
        .send(SocketFrame::Text("after".into()))
        .await
        .unwrap();
      observed.recv().await.unwrap();
      let teardown = WallClock::now();
      drop(sibling);
      socket.shutdown();
      let (driver, peer) = timeout(Duration::from_secs(2), async { tokio::join!(driver, peer) })
        .await
        .unwrap();
      driver.unwrap().unwrap();
      let listener = peer.unwrap();
      assert!(listener.accept().now_or_never().is_none());
      println!(
        "lease_teardown connections=1 elapsed_ns={}",
        teardown.elapsed().as_nanos()
      );
    })
    .await
    .unwrap();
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
  async fn backoff_of_duration_max_saturates_without_poisoning() {
    let never = BackoffConfig {
      initial_delay: Duration::MAX,
      multiplier: 1.0,
      max_delay: Duration::MAX,
    };
    let doubling = BackoffConfig {
      initial_delay: Duration::from_secs(1),
      multiplier: 2.0,
      max_delay: Duration::MAX,
    };
    // Doubling from one second first overflowed at the 64th failure.
    for (config, failures) in [(never, 1), (doubling, 200)] {
      let gate = ConstructionBackoff::new(config, Duration::from_secs(60));
      for _ in 0..failures {
        gate.record_failure(ConnectionFailure::Setup);
      }
      assert_eq!(gate.failed_attempts(), failures);
      assert!(gate.remaining_cooldown() > Duration::from_secs(86_400 * 365 * 29));
    }
  }

  #[tokio::test(start_paused = true)]
  async fn stable_interval_of_duration_max_keeps_the_session_open() {
    let (transport, mut peer) = fake_transport();
    let mut config = config();
    config.stable_interval = Duration::MAX;
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    lease.send(SocketFrame::Text("open".into())).await.unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("open".into()))
    );
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn zero_idle_releases_at_once_and_duration_max_never_does() {
    for idle_timeout in [Duration::ZERO, Duration::MAX] {
      let (transport, _peer) = fake_transport();
      let mut config = config();
      config.idle_timeout = idle_timeout;
      let connector = FakeConnector::new(vec![Ok(transport)]);
      let (socket, driver) =
        managed_socket_with_connector("wss://example.test", config, connector).unwrap();
      let driver = tokio::spawn(driver);
      let lease = socket.lease();
      lease.wait_open().await.unwrap();
      drop(lease);
      if idle_timeout.is_zero() {
        wait_for_state(&socket, |state| matches!(state, ConnectionState::Dormant)).await;
      } else {
        tokio::time::advance(Duration::from_secs(86_400 * 365)).await;
        assert!(matches!(
          socket.current_state(),
          ConnectionState::KeepingAlive { .. }
        ));
      }
      socket.shutdown();
      driver.await.unwrap().unwrap();
    }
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

  #[tokio::test(start_paused = true)]
  async fn connect_timeout_finishes_the_waiter_and_event_view() {
    let connector = Arc::new(PendingConnector {
      attempts: AtomicUsize::new(0),
    });
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let driver = tokio::spawn(driver);
    let mut events = socket.subscribe();
    assert_eq!(
      timeout(Duration::from_secs(3), events.wait_open())
        .await
        .unwrap(),
      Err(LeaseSendError::Write(ConnectionError::ConnectTimeout))
    );
    assert!(
      matches!(events.next().await, Some(Ok(ConnectionEvent::Disconnected { cause, will_retry: false })) if *cause == ConnectionError::ConnectTimeout)
    );
    assert!(events.next().await.is_none());
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    socket.shutdown();
    driver.await.unwrap().unwrap();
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
  async fn no_io_before_the_host_runs_socket_driver() {
    use futures_util::FutureExt;

    let (transport, _peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let lease = socket.lease();
    let subscription = socket.subscribe();
    let mut view = socket.events();
    assert!(view.next().now_or_never().is_none());
    yield_driver().await;
    let pre_driver_calls = connector.attempts.load(Ordering::SeqCst);
    let driver = tokio::spawn(driver);
    lease.wait_open().await.unwrap();
    subscription.wait_open().await.unwrap();
    assert!(matches!(
      view.next().await,
      Some(ManagedSocketEvent::Connection(ConnectionEvent::Opened))
    ));
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    socket.shutdown();
    driver.await.unwrap().unwrap();
    assert_eq!(
      pre_driver_calls, 0,
      "demand performed I/O without host polling driver"
    );
  }

  #[tokio::test(start_paused = true)]
  async fn late_demand_cannot_reopen_a_stopped_lifecycle() {
    use futures_util::FutureExt;

    let connector = FakeConnector::new(Vec::new());
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    socket.shutdown();
    driver.await.unwrap();
    let lease = socket.lease();
    assert_eq!(lease.wait_open().await, Err(LeaseSendError::DriverStopped));
    let mut late = socket.events();
    assert!(matches!(
      late.next().now_or_never(),
      Some(Some(ManagedSocketEvent::Connection(
        ConnectionEvent::Cancelled
      )))
    ));
    assert!(late.next().await.is_none());
    yield_driver().await;
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
  }

  async fn poll_driver_until<F: Future>(driver: &mut SocketDriver, waiting: F) -> F::Output {
    tokio::pin!(waiting);
    futures_util::future::poll_fn(|cx| {
      assert!(Pin::new(&mut *driver).poll(cx).is_pending());
      waiting.as_mut().poll(cx)
    })
    .await
  }

  #[tokio::test(start_paused = true)]
  async fn pausing_driver_polling_pauses_socket_reads_and_writes() {
    use futures_util::FutureExt;

    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, mut driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let lease = socket.lease();
    poll_driver_until(&mut driver, lease.wait_open())
      .await
      .unwrap();
    let sending = lease.send(SocketFrame::Text("outbound".into()));
    tokio::pin!(sending);
    assert!(sending.as_mut().now_or_never().is_none());
    yield_driver().await;
    assert!(
      peer.outgoing.try_recv().is_err(),
      "write progressed while driver was paused"
    );
    poll_driver_until(&mut driver, sending).await.unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("outbound".into()))
    );

    let mut events = socket.subscribe();
    peer
      .incoming
      .send(Ok(SocketFrame::Text("inbound".into())))
      .unwrap();
    yield_driver().await;
    assert!(
      events.next().now_or_never().is_none(),
      "read progressed while driver was paused"
    );
    let incoming = poll_driver_until(&mut driver, events.next()).await;
    assert!(
      matches!(incoming, Some(Ok(ConnectionEvent::Frame { frame })) if *frame == SocketFrame::Text("inbound".into()))
    );
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    socket.shutdown();
    driver.await.unwrap();
  }

  #[test]
  fn demand_before_driver_poll_does_not_require_a_tokio_runtime() {
    use futures_util::FutureExt;

    let connector = FakeConnector::new(Vec::new());
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
    let lease = socket.lease();
    let mut view = socket.events();
    assert!(view.next().now_or_never().is_none());
    assert!(lease.wait_open().now_or_never().is_none());
    drop(driver);
    assert_eq!(
      lease.wait_open().now_or_never(),
      Some(Err(LeaseSendError::DriverStopped))
    );
    assert!(matches!(
      view.next().now_or_never(),
      Some(Some(ManagedSocketEvent::Connection(
        ConnectionEvent::Cancelled
      )))
    ));
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
    assert_eq!(connector.attempts.load(Ordering::SeqCst), 0);
  }

  #[tokio::test(start_paused = true)]
  async fn dropping_a_polled_driver_releases_io_and_ends_active_views() {
    let (transport, peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let (socket, mut driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let lease = socket.lease();
    poll_driver_until(&mut driver, lease.wait_open())
      .await
      .unwrap();
    let mut events = socket.subscribe();
    drop(driver);
    assert!(
      peer.incoming.is_closed(),
      "driver left transport receiver alive"
    );
    assert!(matches!(socket.current_state(), ConnectionState::Stopped));
    assert_eq!(lease.wait_open().await, Err(LeaseSendError::DriverStopped));
    assert!(matches!(
      events.next().await,
      Some(Ok(ConnectionEvent::Cancelled))
    ));
    assert!(events.next().await.is_none());
  }

  #[tokio::test(start_paused = true)]
  async fn driver_owns_finite_session_and_keepalive() {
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

  #[tokio::test]
  async fn command_capacity_beyond_tokio_limit_still_opens() {
    let (transport, mut peer) = fake_transport();
    let connector = FakeConnector::new(vec![Ok(transport)]);
    let mut config = config();
    config.command_capacity = usize::MAX;
    let (socket, driver) =
      managed_socket_with_connector("wss://example.test", config, connector).unwrap();
    let driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    lease.send(SocketFrame::Text("sent".into())).await.unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("sent".into()))
    );
    socket.shutdown();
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
    for _ in 0..32 {
      let connector = FakeConnector::new(vec![
        Err(ConnectionError::Connect("offline".into())),
        Err(ConnectionError::Connect("must not run".into())),
      ]);
      let (socket, mut driver) =
        managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
      let initial = socket.lease();
      assert!(matches!(
        poll_driver_until(&mut driver, initial.wait_open()).await,
        Err(LeaseSendError::Write(ConnectionError::Connect(reason))) if reason == "offline"
      ));
      let retry = socket.lease();
      let retry_scope = retry.scope.clone();
      // Poll the real owner into cooldown before cancelling its fresh demand.
      poll_driver_until(&mut driver, async {
        assert!(retry.wait_open().now_or_never().is_none());
      })
      .await;
      drop(retry);
      assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
      assert_eq!(retry_scope.demand.load(Ordering::Acquire), 0);
      tokio::time::advance(Duration::from_secs(20)).await;
      poll_driver_until(&mut driver, std::future::ready(())).await;
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
      assert!(matches!(socket.current_state(), ConnectionState::Dormant));
      drop(initial);
      socket.shutdown();
      driver.await.unwrap();
    }
  }

  #[tokio::test(start_paused = true)]
  async fn shutdown_during_cooldown_never_constructs() {
    for _ in 0..32 {
      let connector = FakeConnector::new(vec![
        Err(ConnectionError::Connect("offline".into())),
        Err(ConnectionError::Connect("must not run".into())),
      ]);
      let (socket, mut driver) =
        managed_socket_with_connector("wss://example.test", config(), connector.clone()).unwrap();
      let initial = socket.lease();
      assert!(
        poll_driver_until(&mut driver, initial.wait_open())
          .await
          .is_err()
      );
      let retry = socket.lease();
      poll_driver_until(&mut driver, async {
        assert!(retry.wait_open().now_or_never().is_none());
      })
      .await;
      socket.shutdown();
      tokio::time::advance(Duration::from_secs(20)).await;
      driver.await.unwrap();
      assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
      assert_eq!(retry.wait_open().await, Err(LeaseSendError::DriverStopped));
      assert!(matches!(socket.current_state(), ConnectionState::Stopped));
    }
  }

  #[tokio::test(start_paused = true)]
  async fn cancelled_ready_connection_never_publishes_open() {
    for _ in 0..32 {
      let (transport, peer) = fake_transport();
      let (ready, result) = oneshot::channel();
      let delivered = Arc::new(AtomicBool::new(false));
      let connector = Arc::new(ReadyConnector {
        result: Mutex::new(Some(result)),
        delivered: delivered.clone(),
      });
      let (socket, mut driver) =
        managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
      let lease = socket.lease();
      let scope = lease.scope.clone();
      let mut events = scope.events.subscribe();
      poll_driver_until(&mut driver, async {
        assert!(lease.wait_open().now_or_never().is_none());
      })
      .await;
      drop(lease);
      assert!(ready.send(transport).is_ok());
      poll_driver_until(&mut driver, std::future::ready(())).await;
      while let Some(Some(event)) = events.next().now_or_never() {
        assert!(!matches!(event, Ok(ConnectionEvent::Opened)));
      }
      assert!(matches!(
        *scope.state.borrow(),
        SessionState::Ended(LeaseSendError::NotOpen)
      ));
      assert!(peer.incoming.is_closed());
      if delivered.load(Ordering::Acquire) {
        assert!(peer.closed.load(Ordering::Acquire));
      }
      socket.shutdown();
      driver.await.unwrap();
    }
  }

  #[tokio::test(start_paused = true)]
  async fn ready_connection_with_kept_demand_opens_and_sends() {
    let (transport, mut peer) = fake_transport();
    let (ready, result) = oneshot::channel();
    let delivered = Arc::new(AtomicBool::new(false));
    let connector = Arc::new(ReadyConnector {
      result: Mutex::new(Some(result)),
      delivered: delivered.clone(),
    });
    let (socket, mut driver) =
      managed_socket_with_connector("wss://example.test", config(), connector).unwrap();
    let lease = socket.lease();
    poll_driver_until(&mut driver, async {
      assert!(lease.wait_open().now_or_never().is_none());
    })
    .await;
    assert!(ready.send(transport).is_ok());
    poll_driver_until(&mut driver, lease.wait_open())
      .await
      .unwrap();
    assert!(delivered.load(Ordering::Acquire));
    poll_driver_until(&mut driver, lease.send(SocketFrame::Text("kept".into())))
      .await
      .unwrap();
    assert_eq!(
      peer.outgoing.recv().await,
      Some(SocketFrame::Text("kept".into()))
    );
    socket.shutdown();
    driver.await.unwrap();
    assert!(peer.closed.load(Ordering::Acquire));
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
    assert!(events.next().await.is_none(), "cancellation ends this view");
    assert!(events.next().await.is_none(), "terminal view stays ended");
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
    assert_eq!(socket.scope().events.send(ConnectionEvent::Opened), 1);
    assert!(matches!(
      events.next().now_or_never(),
      Some(Some(ManagedSocketEvent::Connection(
        ConnectionEvent::Opened
      )))
    ));
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 1);
    drop(events);
    assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
    assert_eq!(socket.scope().events.send(ConnectionEvent::Opened), 0);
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
      assert_eq!(socket.scope().events.send(ConnectionEvent::Opened), 0);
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
      assert_eq!(socket.scope().events.send(ConnectionEvent::Opened), 0);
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
