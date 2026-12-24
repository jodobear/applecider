//! Demand-driven ownership of homogeneous relay and driver pairs.

use crate::event::Filter;
use crate::relay::identity::{RelayIdentity, RelayIdentityError};
use crate::relay::protocol::{
  MeasuredReply, Nip01Codec, PublishAck, PublishError, Relay, RelayConfig, RelayOperationError,
  RequestEvent, SubscriptionEvent, TypedRelaySocket,
};
use crate::streams::{
  BoxStream, Capacity, CapacityError, Driver, DriverError, OperationSpec, ResetPolicy, ShareConfig,
  ShareError, Shared, Step,
};
use crate::transport::{
  ConnectionConfig, ConnectionConfigError, ManagedSocket, TokioWebSocketConnector,
  TransportConnector, managed_socket_with_connector,
};
use async_stream::stream;
use futures_util::StreamExt;
use futures_util::future::Future;
use futures_util::stream::{FuturesUnordered, Stream};
use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use tokio::sync::Notify;

/// Immutable defaults used to construct each relay admitted to a pool.
#[derive(Clone, Debug)]
pub struct PoolConfig {
  connection: ConnectionConfig,
  relay: RelayConfig,
  operation_capacity: usize,
  retry_attempts: usize,
}

/// A validation failure detected before a pool allocates an entry or starts I/O.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum PoolConfigError {
  /// Broadcast buffer exceeds the supported eager-allocation bound.
  TooLarge { max: usize },
  /// A nested managed-connection configuration is invalid.
  Connection(ConnectionConfigError),
  /// A finite request deadline is zero.
  ZeroRequestTimeout,
  /// A publish-acknowledgement deadline is zero.
  ZeroPublishTimeout,
  /// The bounded operation-delivery default is zero.
  ZeroOperationCapacity,
}

impl fmt::Display for PoolConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::TooLarge { max } => write!(f, "pool operation capacity must not exceed {max}"),
      Self::Connection(error) => write!(f, "invalid pool connection configuration: {error}"),
      Self::ZeroRequestTimeout => f.write_str("pool request timeout must be non-zero"),
      Self::ZeroPublishTimeout => f.write_str("pool publish timeout must be non-zero"),
      Self::ZeroOperationCapacity => f.write_str("pool operation capacity must be non-zero"),
    }
  }
}

impl std::error::Error for PoolConfigError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Connection(error) => Some(error),
      _ => None,
    }
  }
}

impl Default for PoolConfig {
  fn default() -> Self {
    Self {
      connection: ConnectionConfig::default(),
      relay: RelayConfig::default(),
      operation_capacity: 256,
      retry_attempts: 0,
    }
  }
}

impl PoolConfig {
  fn has_same_physical_settings(&self, other: &Self) -> bool {
    let left = &self.connection;
    let right = &other.connection;
    left.idle_timeout == right.idle_timeout
      && left.connect_timeout == right.connect_timeout
      && left.command_capacity == right.command_capacity
      && left.event_capacity == right.event_capacity
      && left.backoff.initial_delay == right.backoff.initial_delay
      && left.backoff.multiplier.to_bits() == right.backoff.multiplier.to_bits()
      && left.backoff.max_delay == right.backoff.max_delay
      && left.websocket.max_message_size == right.websocket.max_message_size
      && left.websocket.max_frame_size == right.websocket.max_frame_size
      && left.websocket.write_buffer_size == right.websocket.write_buffer_size
      && left.websocket.max_write_buffer_size == right.websocket.max_write_buffer_size
      && left.websocket.close_timeout == right.websocket.close_timeout
      && left.stable_interval == right.stable_interval
      && self.relay == other.relay
  }

  /// Builds and validates a configuration before pool construction.
  pub fn try_new(
    connection: ConnectionConfig,
    relay: RelayConfig,
    operation_capacity: usize,
    retry_attempts: usize,
  ) -> Result<Self, PoolConfigError> {
    let config = Self {
      connection,
      relay,
      operation_capacity,
      retry_attempts,
    };
    config.validate()?;
    Ok(config)
  }

  /// Returns a derived config with different physical connection defaults.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_connection_config(mut self, connection: ConnectionConfig) -> Self {
    self.connection = connection;
    self
  }

  /// Returns a derived config with different typed-relay defaults.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_relay_config(mut self, relay: RelayConfig) -> Self {
    self.relay = relay;
    self
  }

  /// Returns a derived config with a different bounded delivery default.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_operation_capacity(mut self, operation_capacity: usize) -> Self {
    self.operation_capacity = operation_capacity;
    self
  }

  /// Returns a derived config with a different opt-in retry count.
  ///
  /// Ignoring the returned configuration loses the override.
  ///
  /// ```compile_fail
  /// #![deny(unused_must_use)]
  /// use applecider::relay::PoolConfig;
  /// PoolConfig::default().with_retry_attempts(1);
  /// ```
  ///
  /// Intentional discard remains explicit:
  ///
  /// ```
  /// #![deny(unused_must_use)]
  /// use applecider::relay::PoolConfig;
  /// let _ = PoolConfig::default().with_retry_attempts(1);
  /// ```
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_retry_attempts(mut self, retry_attempts: usize) -> Self {
    self.retry_attempts = retry_attempts;
    self
  }

  /// Validates nested and pool-owned settings without allocating resources.
  pub fn validate(&self) -> Result<(), PoolConfigError> {
    self
      .connection
      .validate()
      .map_err(PoolConfigError::Connection)?;
    if self.relay.request_timeout.is_zero() {
      return Err(PoolConfigError::ZeroRequestTimeout);
    }
    if self.relay.publish_timeout.is_zero() {
      return Err(PoolConfigError::ZeroPublishTimeout);
    }
    Capacity::for_channel(self.operation_capacity).map_err(|error| match error {
      CapacityError::Zero => PoolConfigError::ZeroOperationCapacity,
      CapacityError::TooLarge { max } => PoolConfigError::TooLarge { max },
    })?;
    Ok(())
  }

  /// Returns the immutable managed-connection defaults.
  pub fn connection_config(&self) -> &ConnectionConfig {
    &self.connection
  }

  /// Returns the immutable typed-relay defaults.
  pub fn relay_config(&self) -> RelayConfig {
    self.relay
  }

  /// Returns the bounded delivery default, which is 256 by default.
  pub fn operation_capacity(&self) -> usize {
    self.operation_capacity
  }

  /// Returns the number of extra retry attempts requested by the caller.
  pub fn retry_attempts(&self) -> usize {
    self.retry_attempts
  }
}

/// Constructs inert, matched relay and driver pairs for one homogeneous pool.
///
/// Implementations must not re-enter the same pool from [`create`](Self::create).
/// The pool holds its linearization lock while calling this synchronous method so
/// one canonical identity can never create two pairs.
pub trait RelayFactory: Send + Sync + 'static {
  /// The typed relay socket carried by this homogeneous pool.
  type Socket: TypedRelaySocket;
  /// Factory setup error returned without installing an entry.
  type Error: std::error::Error + Send + Sync + 'static;

  /// Creates one inert relay plus the one explicit driver that owns it.
  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, Driver), Self::Error>;
}

/// Why a pool lookup could not return a reusable pooled relay.
#[derive(Debug)]
pub enum RelayPoolError<E> {
  /// Caller input was not a valid relay identity.
  Identity(RelayIdentityError),
  /// The factory could not construct an inert matched pair.
  Factory(E),
  /// A per-relay configuration was invalid before allocation.
  Config(PoolConfigError),
  /// A live identity cannot be rebuilt with different physical settings.
  ///
  /// `Display` omits the identity because its path or query can carry an
  /// access token. Read `identity` to show it deliberately.
  ConfigurationConflict {
    /// The existing canonical relay identity.
    identity: RelayIdentity,
  },
  /// The pool was permanently shut down.
  Shutdown,
}

impl<E: fmt::Display> fmt::Display for RelayPoolError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Identity(error) => write!(f, "invalid relay identity: {error}"),
      Self::Factory(error) => write!(f, "relay factory failed: {error}"),
      Self::Config(error) => write!(f, "invalid relay pool configuration: {error}"),
      Self::ConfigurationConflict { .. } => {
        f.write_str("relay already has incompatible physical settings")
      }
      Self::Shutdown => f.write_str("relay pool has been shut down"),
    }
  }
}

impl<E: std::error::Error + 'static> std::error::Error for RelayPoolError<E> {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Identity(error) => Some(error),
      Self::Factory(error) => Some(error),
      Self::Config(error) => Some(error),
      Self::ConfigurationConflict { .. } | Self::Shutdown => None,
    }
  }
}

/// A terminal reason selected by a pooled operation at activation or while live.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolTermination {
  /// The relay identity was explicitly removed from the pool.
  Removed,
  /// The entire pool was permanently shut down.
  PoolShutdown,
  /// The explicitly owned child driver stopped before the operation completed.
  DriverStopped,
}

/// Result of asking a pool to remove one canonical relay identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolRemoval {
  /// A live identity binding was removed and its relay was signalled to stop.
  Removed,
  /// The identity was not currently bound to an entry.
  NotPresent,
}

#[derive(Clone)]
struct EntryTermination {
  state: Arc<AtomicU8>,
  changed: Arc<Notify>,
}

impl EntryTermination {
  fn new() -> Self {
    Self {
      state: Arc::new(AtomicU8::new(0)),
      changed: Arc::new(Notify::new()),
    }
  }

  fn status(&self) -> Option<PoolTermination> {
    match self.state.load(Ordering::Acquire) {
      0 => None,
      1 => Some(PoolTermination::Removed),
      2 => Some(PoolTermination::PoolShutdown),
      _ => Some(PoolTermination::DriverStopped),
    }
  }

  fn mark(&self, reason: PoolTermination) -> bool {
    let encoded = match reason {
      PoolTermination::Removed => 1,
      PoolTermination::PoolShutdown => 2,
      PoolTermination::DriverStopped => 3,
    };
    self
      .state
      .compare_exchange(0, encoded, Ordering::AcqRel, Ordering::Acquire)
      .is_ok()
  }

  async fn cancelled(&self) -> PoolTermination {
    loop {
      if let Some(reason) = self.status() {
        return reason;
      }
      let changed = self.changed.notified();
      if let Some(reason) = self.status() {
        return reason;
      }
      changed.await;
    }
  }
}

struct Entry<S: TypedRelaySocket> {
  generation: u64,
  relay: Relay<S>,
  config: PoolConfig,
  termination: EntryTermination,
}

struct RegisteredDriver<S: TypedRelaySocket> {
  entry: Arc<Entry<S>>,
  driver: Option<Driver>,
}

struct PoolState<S: TypedRelaySocket> {
  entries: HashMap<RelayIdentity, Arc<Entry<S>>>,
  drivers: HashMap<u64, RegisteredDriver<S>>,
  shutdown: bool,
  next_generation: u64,
  driver_waker: Option<Waker>,
}

/// Cloneable lookup handle for a homogeneous set of canonical relays.
pub struct RelayPool<F: RelayFactory> {
  factory: Arc<F>,
  config: PoolConfig,
  state: Arc<Mutex<PoolState<F::Socket>>>,
}

impl<F: RelayFactory> Clone for RelayPool<F> {
  fn clone(&self) -> Self {
    Self {
      factory: Arc::clone(&self.factory),
      config: self.config.clone(),
      state: Arc::clone(&self.state),
    }
  }
}

impl<F: RelayFactory> RelayPool<F> {
  /// Creates an inert pool and its one aggregate driver.
  pub fn new(
    factory: F,
    config: PoolConfig,
  ) -> Result<(Self, PoolDriver<F::Socket>), PoolConfigError> {
    config.validate()?;
    let state = Arc::new(Mutex::new(PoolState {
      entries: HashMap::new(),
      drivers: HashMap::new(),
      shutdown: false,
      next_generation: 1,
      driver_waker: None,
    }));
    Ok((
      Self {
        factory: Arc::new(factory),
        config,
        state: Arc::clone(&state),
      },
      PoolDriver::new(state),
    ))
  }

  /// Returns the immutable defaults shared by newly admitted entries.
  pub fn config(&self) -> &PoolConfig {
    &self.config
  }

  /// Looks up a raw URL after validating and canonicalizing it.
  pub fn relay(
    &self,
    input: impl AsRef<str>,
  ) -> Result<PooledRelay<F::Socket>, RelayPoolError<F::Error>> {
    self.relay_with_config(input, self.config.clone())
  }

  /// Looks up a relay using a derived per-relay configuration.
  ///
  /// The pool itself remains immutable. If the identity already exists, its
  /// physical connection and typed-relay settings must match the first
  /// construction; retry and delivery defaults remain handle-local.
  pub fn relay_with_config(
    &self,
    input: impl AsRef<str>,
    config: PoolConfig,
  ) -> Result<PooledRelay<F::Socket>, RelayPoolError<F::Error>> {
    config.validate().map_err(RelayPoolError::Config)?;
    let identity = RelayIdentity::try_new(input).map_err(RelayPoolError::Identity)?;
    self.relay_identity_with_config(identity, config)
  }

  /// Looks up one already validated canonical identity.
  pub fn relay_identity(
    &self,
    identity: RelayIdentity,
  ) -> Result<PooledRelay<F::Socket>, RelayPoolError<F::Error>> {
    self.relay_identity_with_config(identity, self.config.clone())
  }

  /// Looks up a validated identity using a derived per-relay configuration.
  pub fn relay_identity_with_config(
    &self,
    identity: RelayIdentity,
    config: PoolConfig,
  ) -> Result<PooledRelay<F::Socket>, RelayPoolError<F::Error>> {
    config.validate().map_err(RelayPoolError::Config)?;
    let mut state = self.state.lock().unwrap();
    if state.shutdown {
      return Err(RelayPoolError::Shutdown);
    }
    if let Some(entry) = state.entries.get(&identity) {
      if !entry.config.has_same_physical_settings(&config) {
        return Err(RelayPoolError::ConfigurationConflict { identity });
      }
      return Ok(PooledRelay {
        identity,
        entry: Arc::clone(entry),
        operation_capacity: config.operation_capacity,
        retry_attempts: config.retry_attempts,
      });
    }

    // Factory construction is synchronous and contractually non-reentrant, so
    // the same critical section owns both entry and driver admission.
    let (relay, driver) = self
      .factory
      .create(&identity, &config)
      .map_err(RelayPoolError::Factory)?;
    let generation = state.next_generation;
    state.next_generation += 1;
    let entry = Arc::new(Entry {
      generation,
      relay,
      config: config.clone(),
      termination: EntryTermination::new(),
    });
    state.entries.insert(identity.clone(), Arc::clone(&entry));
    state.drivers.insert(
      generation,
      RegisteredDriver {
        entry: Arc::clone(&entry),
        driver: Some(driver),
      },
    );
    drop(state);
    self.wake_driver();
    Ok(PooledRelay {
      identity,
      entry,
      operation_capacity: config.operation_capacity,
      retry_attempts: config.retry_attempts,
    })
  }

  fn wake_driver(&self) {
    let waker = self.state.lock().unwrap().driver_waker.take();
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  /// Removes one identity and synchronously signals its relay to terminate.
  pub fn remove(&self, input: impl AsRef<str>) -> Result<PoolRemoval, RelayIdentityError> {
    let identity = RelayIdentity::try_new(input)?;
    Ok(self.remove_identity(&identity))
  }

  /// Removes one validated identity and returns whether an entry was present.
  pub fn remove_identity(&self, identity: &RelayIdentity) -> PoolRemoval {
    let entry = {
      let mut state = self.state.lock().unwrap();
      let entry = state.entries.remove(identity);
      if let Some(entry) = &entry {
        entry.termination.mark(PoolTermination::Removed);
      }
      entry
    };
    if let Some(entry) = entry {
      entry.termination.changed.notify_waiters();
      entry.relay.shutdown();
      self.wake_driver();
      PoolRemoval::Removed
    } else {
      PoolRemoval::NotPresent
    }
  }

  /// Permanently closes the pool and every currently admitted relay.
  ///
  /// Returns true only for the call that performed the permanent transition.
  pub fn shutdown(&self) -> bool {
    shutdown_pool(&self.state)
  }
}

fn shutdown_pool<S: TypedRelaySocket>(pool: &Mutex<PoolState<S>>) -> bool {
  let (entries, waker) = {
    // A factory can panic during admission. Cleanup must still release
    // existing children when the driver drops during unwinding.
    let mut state = pool
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner);
    if state.shutdown {
      return false;
    }
    state.shutdown = true;
    for entry in state.entries.values() {
      entry.termination.mark(PoolTermination::PoolShutdown);
    }
    (
      std::mem::take(&mut state.entries),
      state.driver_waker.take(),
    )
  };
  // Termination can wake callers that immediately try to use the pool again.
  for entry in entries.values() {
    entry.termination.changed.notify_waiters();
  }
  for entry in entries.into_values() {
    entry.relay.shutdown();
  }
  if let Some(waker) = waker {
    waker.wake();
  }
  true
}

/// An activation-safe handle to one concrete relay generation in a pool.
#[derive(Clone)]
pub struct PooledRelay<S: TypedRelaySocket> {
  identity: RelayIdentity,
  entry: Arc<Entry<S>>,
  operation_capacity: usize,
  retry_attempts: usize,
}

/// A pooled operation error preserving child failures and explicit lifecycle causes.
#[derive(Clone, Debug)]
pub enum PooledRelayError<E> {
  /// The identity was removed before or during this activation.
  Removed,
  /// The pool was permanently shut down before or during this activation.
  PoolShutdown,
  /// The entry's aggregate-owned child driver stopped unexpectedly.
  DriverStopped,
  /// This bounded operation view fell behind its child producer.
  Lagged {
    /// Number of values overwritten before this consumer observed them.
    missed: u64,
  },
  /// The underlying typed relay operation failed.
  Relay(E),
}

impl<E: fmt::Display> fmt::Display for PooledRelayError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Removed => f.write_str("pooled relay was removed"),
      Self::PoolShutdown => f.write_str("relay pool was shut down"),
      Self::DriverStopped => f.write_str("pooled relay driver stopped"),
      Self::Lagged { missed } => write!(f, "pooled operation lagged and missed {missed} values"),
      Self::Relay(error) => write!(f, "relay operation failed: {error}"),
    }
  }
}

impl<E: std::error::Error + 'static> std::error::Error for PooledRelayError<E> {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Relay(error) => Some(error),
      _ => None,
    }
  }
}

impl<S: TypedRelaySocket> PooledRelay<S> {
  /// Returns the immutable canonical identity of this pool entry.
  pub fn identity(&self) -> &RelayIdentity {
    &self.identity
  }

  /// Returns this entry's unique generation, useful for lifecycle diagnostics.
  pub fn generation(&self) -> u64 {
    self.entry.generation
  }

  /// Returns the additional retry attempts applied to this derived handle.
  pub fn retry_attempts(&self) -> usize {
    self.retry_attempts
  }

  /// Returns the bounded delivery capacity captured by this handle.
  pub fn operation_capacity(&self) -> usize {
    self.operation_capacity
  }

  /// Derives a handle with an operation-local bounded delivery override.
  pub fn with_operation_capacity(
    mut self,
    operation_capacity: usize,
  ) -> Result<Self, CapacityError> {
    self.operation_capacity = Capacity::for_channel(operation_capacity)?.get();
    Ok(self)
  }

  /// Derives a handle with an operation-local retry override.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_retry_attempts(mut self, retry_attempts: usize) -> Self {
    self.retry_attempts = retry_attempts;
    self
  }

  /// Creates a live-subscription operation that rejects stale activation.
  pub fn subscribe(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<SubscriptionEvent, PooledRelayError<RelayOperationError<S::ParentEvent>>, ()>
  {
    let operation = self.guard(self.entry.relay.subscribe(filters));
    self.with_configured_retry(operation)
  }

  /// Creates a finite request using this handle's immutable relay defaults.
  pub fn request(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<RequestEvent, PooledRelayError<RelayOperationError<S::ParentEvent>>, ()> {
    let operation = self.guard(self.entry.relay.request(filters));
    self.with_configured_retry(operation)
  }

  /// Creates a finite request with an activation-local deadline override.
  ///
  /// # Panics
  ///
  /// Panics when `timeout` is zero, as for [`Relay::request_with_timeout`].
  pub fn request_with_timeout(
    &self,
    filters: Vec<Filter>,
    timeout: std::time::Duration,
  ) -> OperationSpec<RequestEvent, PooledRelayError<RelayOperationError<S::ParentEvent>>, ()> {
    let operation = self.guard(self.entry.relay.request_with_timeout(filters, timeout));
    self.with_configured_retry(operation)
  }

  /// One guarded attempt. Replaying a prefix would consume the caller's budget.
  pub(crate) fn measured_request(
    &self,
    filters: Vec<Filter>,
    timeout: std::time::Duration,
  ) -> OperationSpec<MeasuredReply, PooledRelayError<RelayOperationError<S::ParentEvent>>, ()> {
    self.guard(self.entry.relay.finite_request(filters, timeout))
  }

  /// Creates a publish operation using this handle's immutable relay defaults.
  ///
  /// Retrying publication is opt-in because a post-admission retry can emit a
  /// duplicate EVENT when the previous attempt's outcome was indeterminate.
  pub fn publish(
    &self,
    event: crate::event::Event,
  ) -> OperationSpec<PublishAck, PooledRelayError<PublishError<S::ParentEvent>>, ()> {
    let operation = self.guard(self.entry.relay.publish(event));
    self.with_configured_retry(operation)
  }

  /// Creates a publish operation with an activation-local deadline override.
  ///
  /// # Panics
  ///
  /// Panics when `timeout` is zero, as for [`Relay::publish_with_timeout`].
  pub fn publish_with_timeout(
    &self,
    event: crate::event::Event,
    timeout: std::time::Duration,
  ) -> OperationSpec<PublishAck, PooledRelayError<PublishError<S::ParentEvent>>, ()> {
    let operation = self.guard(self.entry.relay.publish_with_timeout(event, timeout));
    self.with_configured_retry(operation)
  }

  fn with_configured_retry<T, E>(
    &self,
    operation: OperationSpec<T, PooledRelayError<E>, ()>,
  ) -> OperationSpec<T, PooledRelayError<E>, ()>
  where
    T: Clone + Send + 'static,
    E: Clone + Send + 'static,
  {
    if self.retry_attempts == 0 {
      operation
    } else {
      operation.retry(self.retry_attempts, |error| {
        matches!(error, PooledRelayError::Relay(_))
      })
    }
  }

  fn guard<T, E, L>(
    &self,
    operation: OperationSpec<T, E, L>,
  ) -> OperationSpec<T, PooledRelayError<E>, ()>
  where
    T: Clone + Send + 'static,
    E: Clone + Send + 'static,
    L: Send + 'static,
  {
    let entry = Arc::clone(&self.entry);
    let operation_capacity = self.operation_capacity;
    OperationSpec::from_steps(move || {
      if let Some(reason) = entry.termination.status() {
        return Err(PooledRelayError::from_termination(reason));
      }
      let mut child = Box::pin(operation.activate());
      let termination = entry.termination.clone();
      let guarded: BoxStream<Result<(T, bool), PooledRelayError<E>>> = Box::pin(stream! {
        loop {
          if let Some(reason) = termination.status() {
            yield Err(PooledRelayError::from_termination(reason));
            return;
          }
          let cancelled = termination.cancelled();
          tokio::pin!(cancelled);
          tokio::select! {
            biased;
            reason = &mut cancelled => {
              yield Err(PooledRelayError::from_termination(reason));
              return;
            }
            value = child.next() => match value {
              Some(Ok(value)) => {
                let last = child.has_final_item();
                yield Ok((value, last));
                if last { return; }
              }
              Some(Err(error)) => {
                yield Err(PooledRelayError::Relay(error));
                return;
              }
              None => return,
            },
          }
        }
      });
      let config = ShareConfig::new(operation_capacity)
        .with_error_reset(ResetPolicy::Immediate)
        .with_complete_reset(ResetPolicy::Immediate)
        .with_ref_count_reset(ResetPolicy::Immediate);
      // Shared cancels its producer on a later task poll. Keep access to
      // the suspended child so dropping this view can queue its CLOSE before
      // the caller shuts down the pool in the same turn.
      let active = Arc::new(Mutex::new(Some(guarded)));
      let cancel = Arc::downgrade(&active);
      let source = Mutex::new(Some(active));
      let shared = Shared::new(
        move || {
          let active = source
            .lock()
            .expect("pooled operation source poisoned")
            .take()
            .expect("pooled operation source activates once");
          Box::pin(futures_util::stream::poll_fn(move |cx| {
            let mut slot = active.lock().expect("pooled child poisoned");
            match slot.as_mut() {
              Some(child) => child.as_mut().poll_next(cx),
              None => Poll::Ready(None),
            }
          }))
        },
        config,
      )
      .expect("pooled operation capacity is validated for broadcast");
      let values = shared.events().map(|item| match item {
        Ok((value, true)) => Step::Last(Ok(value)),
        Ok((value, false)) => Step::More(Ok(value)),
        Err(ShareError::Source(error)) => Step::Last(Err(error)),
        Err(ShareError::Lagged { missed }) => Step::More(Err(PooledRelayError::Lagged { missed })),
      });
      let values = crate::streams::tap(
        values,
        |_| {},
        || {},
        move || {
          // Never wait for a concurrent or reentrant backend poll. In that
          // case normal source cancellation still owns cleanup.
          if let Some(active) = cancel.upgrade()
            && let Ok(mut slot) = active.try_lock()
          {
            let child = slot.take();
            drop(slot);
            drop(child);
          }
        },
      );
      Ok(((), Box::pin(values) as BoxStream<_>))
    })
  }
}

impl<E> PooledRelayError<E> {
  fn from_termination(termination: PoolTermination) -> Self {
    match termination {
      PoolTermination::Removed => Self::Removed,
      PoolTermination::PoolShutdown => Self::PoolShutdown,
      PoolTermination::DriverStopped => Self::DriverStopped,
    }
  }
}

type TaggedDriver<S> =
  Pin<Box<dyn Future<Output = (u64, Arc<Entry<S>>, Result<(), DriverError>)> + Send>>;

/// Error reported after the aggregate driver drains all admitted children.
#[derive(Clone, Debug)]
pub enum PoolDriverError {
  /// A child driver returned an unexpected fatal error.
  ChildDriver { generation: u64, error: DriverError },
}

impl fmt::Display for PoolDriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::ChildDriver { generation, error } => {
        write!(f, "pool child driver {generation} failed: {error}")
      }
    }
  }
}

impl std::error::Error for PoolDriverError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::ChildDriver { error, .. } => Some(error),
    }
  }
}

/// Explicit aggregate owner for every driver admitted to a [`RelayPool`].
///
/// Keeping the driver alive without polling suspends I/O. Dropping it, even
/// before its first poll, permanently shuts down the pool and cancels children.
/// For graceful cleanup, call [`RelayPool::shutdown`] and await this driver.
#[must_use = "the pool does not run child drivers until PoolDriver is spawned or awaited"]
pub struct PoolDriver<S: TypedRelaySocket> {
  state: Arc<Mutex<PoolState<S>>>,
  children: FuturesUnordered<TaggedDriver<S>>,
  first_error: Option<PoolDriverError>,
}

impl<S: TypedRelaySocket> PoolDriver<S> {
  fn new(state: Arc<Mutex<PoolState<S>>>) -> Self {
    Self {
      state,
      children: FuturesUnordered::new(),
      first_error: None,
    }
  }

  fn take_pending(&mut self) {
    let pending = {
      let mut state = self.state.lock().unwrap();
      state
        .drivers
        .iter_mut()
        .filter_map(|(&generation, registered)| {
          registered
            .driver
            .take()
            .map(|driver| (generation, Arc::clone(&registered.entry), driver))
        })
        .collect::<Vec<_>>()
    };
    for (generation, entry, driver) in pending {
      self.children.push(Box::pin(async move {
        let result = driver.await;
        (generation, entry, result)
      }));
    }
  }

  fn is_drained_after_shutdown(&self) -> bool {
    let state = self.state.lock().unwrap();
    state.shutdown && state.drivers.is_empty() && self.children.is_empty()
  }
}

impl<S: TypedRelaySocket> Drop for PoolDriver<S> {
  fn drop(&mut self) {
    shutdown_pool(&self.state);
    // Unpolled drivers still live in the registry. Drop them outside the lock.
    let mut state = self
      .state
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner);
    let pending = std::mem::take(&mut state.drivers);
    let waker = state.driver_waker.take();
    drop(state);
    drop((pending, waker));
  }
}

impl<S: TypedRelaySocket> Future for PoolDriver<S> {
  type Output = Result<(), PoolDriverError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    loop {
      self.take_pending();
      match Pin::new(&mut self.children).poll_next(cx) {
        Poll::Ready(Some((generation, entry, result))) => {
          let mut state = self.state.lock().unwrap();
          state.drivers.remove(&generation);
          let notify = !state.shutdown && entry.termination.mark(PoolTermination::DriverStopped);
          drop(state);
          if notify {
            entry.termination.changed.notify_waiters();
          }
          if let Err(error) = result {
            self
              .first_error
              .get_or_insert(PoolDriverError::ChildDriver { generation, error });
          }
        }
        Poll::Ready(None) | Poll::Pending => {
          if self.is_drained_after_shutdown() {
            return Poll::Ready(match self.first_error.take() {
              Some(error) => Err(error),
              None => Ok(()),
            });
          }
          // Register before rechecking. Child futures wake this driver
          // directly; map transitions wake this explicit aggregate waker.
          let waker = cx.waker().clone();
          let previous = self.state.lock().unwrap().driver_waker.replace(waker);
          drop(previous);
          let child_count = self.children.len();
          self.take_pending();
          if self.children.len() > child_count {
            continue;
          }
          if self.is_drained_after_shutdown() {
            return Poll::Ready(match self.first_error.take() {
              Some(error) => Err(error),
              None => Ok(()),
            });
          }
          return Poll::Pending;
        }
      }
    }
  }
}

/// Setup failure from the built-in WebSocket relay factory.
#[derive(Debug)]
pub enum WebSocketRelayFactoryError {
  /// The managed socket rejected the validated pool configuration or URL.
  Setup(crate::transport::ManagedSocketSetupError),
}

impl fmt::Display for WebSocketRelayFactoryError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Setup(error) => write!(f, "WebSocket relay setup failed: {error}"),
    }
  }
}

impl std::error::Error for WebSocketRelayFactoryError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Setup(error) => Some(error),
    }
  }
}

/// The built-in factory for demand-driven NIP-01 WebSocket relays.
#[derive(Clone, Copy, Debug, Default)]
pub struct WebSocketRelayFactory;

impl RelayFactory for WebSocketRelayFactory {
  type Socket = Nip01Codec<ManagedSocket>;
  type Error = WebSocketRelayFactoryError;

  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
    websocket_relay(
      identity,
      config,
      Arc::new(TokioWebSocketConnector),
      Nip01Codec::new,
    )
  }
}

fn websocket_relay(
  identity: &RelayIdentity,
  config: &PoolConfig,
  connector: Arc<dyn TransportConnector>,
  codec: fn(ManagedSocket) -> Nip01Codec<ManagedSocket>,
) -> Result<(Relay<Nip01Codec<ManagedSocket>>, Driver), WebSocketRelayFactoryError> {
  let (socket, driver) = managed_socket_with_connector(
    Arc::<str>::from(identity.as_str()),
    config.connection.clone(),
    connector,
  )
  .map_err(WebSocketRelayFactoryError::Setup)?;
  let relay = Relay::with_config(codec(socket), config.relay);
  let driver: Driver = Box::pin(async move { driver.await.map_err(DriverError::from) });
  Ok((relay, driver))
}

mod read;
mod tls;
pub use read::{ReadRelayError, ReadRelayFactory};

/// The standard homogeneous pool of demand-driven WebSocket relays.
pub type WebSocketPool = RelayPool<WebSocketRelayFactory>;

#[cfg(test)]
mod tests {
  use super::{PoolConfig, PoolRemoval, PooledRelayError, RelayFactory, RelayPool, RelayPoolError};
  use crate::event::{Event, Filter};
  use crate::relay::identity::RelayIdentity;
  use crate::relay::protocol::{
    ParentSignal, Relay, RelayCapabilities, RelayConfig, RelayEvent, ReqAdmissionError, ReqMode,
    TypedRelaySocket,
  };
  use crate::streams::{BoxStream, Driver, SendError};
  use futures_util::StreamExt;
  use futures_util::future::BoxFuture;
  use std::convert::Infallible;
  use std::sync::Arc;
  use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
  use tokio::sync::{Barrier, Notify};
  use tokio::time::{Duration, timeout};

  #[derive(Clone)]
  struct FakeSocket {
    shutdowns: Arc<AtomicUsize>,
    stopped: Arc<AtomicBool>,
    changed: Arc<Notify>,
  }

  #[derive(Clone)]
  struct FakeParent;

  impl ParentSignal for FakeParent {}

  impl TypedRelaySocket for FakeSocket {
    type ParentEvent = FakeParent;

    fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
      Box::pin(futures_util::stream::empty())
    }

    fn send_req(
      &self,
      _id: String,
      _filters: Vec<Filter>,
      _mode: ReqMode,
      mut cleanup: crate::streams::SendCleanup,
    ) -> BoxFuture<'static, Result<crate::streams::SendCleanup, ReqAdmissionError>> {
      Box::pin(async move {
        cleanup.arm();
        Ok(cleanup)
      })
    }

    fn close_req(&self, _id: String) -> Result<(), SendError> {
      Ok(())
    }

    fn send_event(
      &self,
      _event: Event,
    ) -> BoxFuture<'static, Result<(), crate::relay::RelaySendError<Self::ParentEvent>>> {
      Box::pin(async { Ok(()) })
    }

    fn capabilities(&self) -> RelayCapabilities {
      RelayCapabilities::WIRE
    }

    fn shutdown(&self) {
      if !self.stopped.swap(true, Ordering::AcqRel) {
        self.shutdowns.fetch_add(1, Ordering::SeqCst);
        self.changed.notify_waiters();
      }
    }
  }

  #[derive(Clone)]
  struct FakeFactory {
    calls: Arc<AtomicUsize>,
    drivers: Arc<AtomicUsize>,
    shutdowns: Arc<AtomicUsize>,
    cleanups: Arc<AtomicUsize>,
  }

  impl RelayFactory for FakeFactory {
    type Socket = FakeSocket;
    type Error = Infallible;

    fn create(
      &self,
      _identity: &RelayIdentity,
      _config: &PoolConfig,
    ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
      self.calls.fetch_add(1, Ordering::SeqCst);
      self.drivers.fetch_add(1, Ordering::SeqCst);
      let stopped = Arc::new(AtomicBool::new(false));
      let changed = Arc::new(Notify::new());
      let socket = FakeSocket {
        shutdowns: Arc::clone(&self.shutdowns),
        stopped: Arc::clone(&stopped),
        changed: Arc::clone(&changed),
      };
      let cleanups = Arc::clone(&self.cleanups);
      let driver: Driver = Box::pin(async move {
        loop {
          if stopped.load(Ordering::Acquire) {
            break;
          }
          let notified = changed.notified();
          if stopped.load(Ordering::Acquire) {
            break;
          }
          notified.await;
        }
        cleanups.fetch_add(1, Ordering::SeqCst);
        Ok(())
      });
      Ok((Relay::new(socket), driver))
    }
  }

  #[tokio::test]
  async fn concurrent_equivalent_lookups_share_one_pair() {
    let calls = Arc::new(AtomicUsize::new(0));
    let drivers = Arc::new(AtomicUsize::new(0));
    let factory = FakeFactory {
      calls: Arc::clone(&calls),
      drivers: Arc::clone(&drivers),
      shutdowns: Arc::new(AtomicUsize::new(0)),
      cleanups: Arc::new(AtomicUsize::new(0)),
    };
    let (pool, _driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let first_pool = pool.clone();
    let first_barrier = Arc::clone(&barrier);
    let first = tokio::spawn(async move {
      first_barrier.wait().await;
      first_pool.relay("WSS://RELAY.EXAMPLE:443/").unwrap()
    });
    let second_pool = pool.clone();
    let second_barrier = Arc::clone(&barrier);
    let second = tokio::spawn(async move {
      second_barrier.wait().await;
      second_pool.relay("wss://relay.example").unwrap()
    });
    let first = first.await.unwrap();
    let second = second.await.unwrap();
    assert_eq!(first.identity(), second.identity());
    assert_eq!(first.generation(), second.generation());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(drivers.load(Ordering::SeqCst), 1);
  }

  #[test]
  fn repeated_path_slashes_reuse_one_pool_entry() {
    let calls = Arc::new(AtomicUsize::new(0));
    let factory = FakeFactory {
      calls: Arc::clone(&calls),
      drivers: Arc::new(AtomicUsize::new(0)),
      shutdowns: Arc::new(AtomicUsize::new(0)),
      cleanups: Arc::new(AtomicUsize::new(0)),
    };
    let (pool, _driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
    let first = pool.relay("wss://relay.example/a/feed").unwrap();
    let second = pool.relay("wss://relay.example/a//feed").unwrap();
    assert_eq!(first.identity(), second.identity());
    assert_eq!(first.generation(), second.generation());
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    assert_eq!(
      pool.remove("wss://relay.example/a//feed").unwrap(),
      PoolRemoval::Removed
    );
    assert_eq!(
      pool.remove("wss://relay.example/a/feed").unwrap(),
      PoolRemoval::NotPresent
    );
    let replacement = pool.relay("wss://relay.example/a/feed").unwrap();
    assert_ne!(replacement.generation(), first.generation());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn operation_capacity_bounds_delivery_and_reports_lag() {
    let factory = FakeFactory {
      calls: Arc::new(AtomicUsize::new(0)),
      drivers: Arc::new(AtomicUsize::new(0)),
      shutdowns: Arc::new(AtomicUsize::new(0)),
      cleanups: Arc::new(AtomicUsize::new(0)),
    };
    let (pool, _driver) =
      RelayPool::new(factory, PoolConfig::default().with_operation_capacity(1)).unwrap();
    let pooled = pool.relay("wss://relay.example").unwrap();
    let source = crate::streams::OperationSpec::new(|| {
      Ok((
        (),
        Box::pin(futures_util::stream::iter((0_u8..4).map(Ok)))
          as crate::streams::BoxStream<Result<u8, Infallible>>,
      ))
    });
    let mut operation = pooled.guard(source).activate();

    assert!(
      matches!(operation.next().await, Some(Err(_))),
      "capacity-one pooled delivery should report explicit lag before a retained value"
    );
  }

  #[test]
  fn defaults_are_immutable_and_overridable() {
    let defaults = PoolConfig::default();
    let derived = defaults.clone().with_retry_attempts(2);
    assert_eq!(defaults.retry_attempts(), 0);
    assert_eq!(derived.retry_attempts(), 2);
    assert_eq!(defaults.operation_capacity(), 256);

    let calls = Arc::new(AtomicUsize::new(0));
    let factory = FakeFactory {
      calls: Arc::clone(&calls),
      drivers: Arc::new(AtomicUsize::new(0)),
      shutdowns: Arc::new(AtomicUsize::new(0)),
      cleanups: Arc::new(AtomicUsize::new(0)),
    };
    let (pool, _driver) = RelayPool::new(factory, defaults).unwrap();
    let pooled = pool.relay("wss://relay.example").unwrap();
    assert_eq!(pooled.retry_attempts(), 0);
    assert_eq!(pooled.with_retry_attempts(3).retry_attempts(), 3);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let incompatible = PoolConfig::default()
      .with_relay_config(RelayConfig::default().with_request_timeout(Duration::from_secs(1)));
    assert!(matches!(
      pool.relay_with_config("wss://relay.example", incompatible),
      Err(RelayPoolError::ConfigurationConflict { .. })
    ));
  }

  #[test]
  fn configuration_conflict_display_omits_the_identity() {
    let identity = RelayIdentity::try_new("wss://relay.example/?token=SECRET").unwrap();
    let error = RelayPoolError::<Infallible>::ConfigurationConflict { identity };
    assert_eq!(
      error.to_string(),
      "relay already has incompatible physical settings"
    );
  }

  #[tokio::test]
  async fn removal_stales_handles_and_recreation_gets_a_fresh_generation() {
    let factory = FakeFactory {
      calls: Arc::new(AtomicUsize::new(0)),
      drivers: Arc::new(AtomicUsize::new(0)),
      shutdowns: Arc::new(AtomicUsize::new(0)),
      cleanups: Arc::new(AtomicUsize::new(0)),
    };
    let shutdowns = Arc::clone(&factory.shutdowns);
    let (pool, _driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
    let first = pool.relay("wss://relay.example").unwrap();

    assert_eq!(
      pool.remove("wss://relay.example").unwrap(),
      PoolRemoval::Removed
    );
    assert_eq!(
      pool.remove("wss://relay.example").unwrap(),
      PoolRemoval::NotPresent
    );
    assert_eq!(shutdowns.load(Ordering::SeqCst), 1);

    let mut operation = first.subscribe(vec![]).activate();
    assert!(matches!(
      operation.next().await,
      Some(Err(PooledRelayError::Removed))
    ));

    let recreated = pool.relay("wss://relay.example").unwrap();
    assert_ne!(first.generation(), recreated.generation());
  }

  #[test]
  fn driver_drop_releases_children_after_factory_panic() {
    let shutdowns = Arc::new(AtomicUsize::new(0));
    let factory = FakeFactory {
      calls: Arc::default(),
      drivers: Arc::default(),
      shutdowns: shutdowns.clone(),
      cleanups: Arc::default(),
    };
    let (pool, driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
    pool.relay("wss://one.example").unwrap();
    // Simulate a factory panicking during a second admission.
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
      let _admission = pool.state.lock().unwrap();
      panic!("factory panic");
    }));
    assert!(failure.is_err());
    drop(driver);
    assert_eq!(shutdowns.load(Ordering::SeqCst), 1);
  }

  #[tokio::test(start_paused = true)]
  async fn abandoning_driver_closes_admission_and_live_operations() {
    use futures_util::FutureExt;
    for poll_first in [false, true] {
      let shutdowns = Arc::new(AtomicUsize::new(0));
      let factory = FakeFactory {
        calls: Arc::default(),
        drivers: Arc::default(),
        shutdowns: shutdowns.clone(),
        cleanups: Arc::default(),
      };
      let (pool, mut driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
      let handle = pool.relay("wss://one.example").unwrap();
      if poll_first {
        assert!((&mut driver).now_or_never().is_none());
      }
      let late = Arc::new(Notify::new());
      let signal = late.clone();
      let mut live = handle
        .guard(crate::streams::OperationSpec::new(move || {
          let signal = signal.clone();
          Ok((
            (),
            Box::pin(futures_util::stream::once(async move {
              signal.notified().await;
              Ok::<_, ()>(())
            })),
          ))
        }))
        .activate();
      assert!(
        timeout(Duration::from_secs(120), live.next())
          .await
          .is_err()
      );
      let pending = pool.relay("wss://two.example").unwrap();
      drop(driver);
      // Both branches are ready on the next pump poll. Shutdown wins.
      late.notify_one();
      assert!(matches!(
        pool.relay("wss://three.example"),
        Err(RelayPoolError::Shutdown)
      ));
      assert_eq!(shutdowns.load(Ordering::SeqCst), 2);
      assert!(!pool.shutdown());
      assert!(matches!(
        pending
          .subscribe(vec![Filter::default()])
          .activate()
          .next()
          .await,
        Some(Err(PooledRelayError::PoolShutdown))
      ));

      assert!(matches!(
        timeout(Duration::from_secs(1), live.next()).await,
        Ok(Some(Err(PooledRelayError::PoolShutdown)))
      ));
      assert!(live.next().await.is_none());
    }
  }

  #[tokio::test]
  async fn shutdown_waits_for_all_child_drivers() {
    let factory = FakeFactory {
      calls: Arc::new(AtomicUsize::new(0)),
      drivers: Arc::new(AtomicUsize::new(0)),
      shutdowns: Arc::new(AtomicUsize::new(0)),
      cleanups: Arc::new(AtomicUsize::new(0)),
    };
    let shutdowns = Arc::clone(&factory.shutdowns);
    let cleanups = Arc::clone(&factory.cleanups);
    let (pool, driver) = RelayPool::new(factory, PoolConfig::default()).unwrap();
    pool.relay("wss://one.example").unwrap();
    pool.relay("wss://two.example").unwrap();
    let driver = tokio::spawn(driver);
    tokio::task::yield_now().await;

    assert!(pool.shutdown());
    assert!(!pool.shutdown());
    assert!(matches!(
      pool.relay("wss://three.example"),
      Err(RelayPoolError::Shutdown)
    ));
    timeout(Duration::from_secs(1), driver)
      .await
      .expect("aggregate driver should finish after child shutdown")
      .unwrap()
      .unwrap();
    assert_eq!(shutdowns.load(Ordering::SeqCst), 2);
    assert_eq!(cleanups.load(Ordering::SeqCst), 2);
  }
}
