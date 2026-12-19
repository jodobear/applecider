//! Demand-driven sharing for cold, finite streams.

use super::{BoxStream, Capacity, CapacityError, Source, Step};
use futures_util::future::{AbortHandle, Abortable, BoxFuture};
use futures_util::{FutureExt, Stream, StreamExt};
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
mod delivery;

/// Host execution and timers for shared sources. Native callers can keep
/// [`Shared::new`], which uses Tokio. Browser hosts supply local scheduling and
/// a timer future whose drop releases its timer.
#[derive(Clone)]
pub struct ShareHost {
  spawn: Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>,
  sleep: Arc<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>,
}

impl ShareHost {
  /// Supplies task scheduling and relative timers. `spawn` must schedule without
  /// blocking; it must keep polling until completion or cancellation. `sleep`
  /// starts its deadline when called and must not complete before `delay`.
  /// Cancellation requests cleanup on the host's next task poll, not inline.
  /// If the host cannot schedule a reset or drops its timer, the current
  /// reset takes effect immediately. Superseded timers have no effect.
  pub fn new(
    spawn: impl Fn(BoxFuture<'static, ()>) + Send + Sync + 'static,
    sleep: impl Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync + 'static,
  ) -> Self {
    Self {
      spawn: Arc::new(spawn),
      sleep: Arc::new(sleep),
    }
  }

  fn tokio() -> Self {
    Self::new(
      |future| {
        tokio::spawn(future);
      },
      |delay| {
        let deadline = super::deadline_after(delay);
        Box::pin(tokio::time::sleep_until(deadline))
      },
    )
  }

  fn spawn(&self, future: impl std::future::Future<Output = ()> + Send + 'static) -> HostTask {
    let (handle, registration) = AbortHandle::new_pair();
    let task = HostTask(handle);
    (self.spawn)(Box::pin(async move {
      let _ = Abortable::new(future, registration).await;
    }));
    task
  }
}

// Own cancellation before dispatch. The host can queue a task and then panic.
struct HostTask(AbortHandle);

impl Drop for HostTask {
  fn drop(&mut self) {
    self.0.abort();
  }
}

/// Selects when a terminated or unobserved shared generation is discarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetPolicy {
  /// Discard the generation as part of the triggering state transition.
  Immediate,
  /// Retain the generation until another reset condition discards it.
  Never,
  /// Retain the generation for the supplied interval. Intervals beyond about
  /// 30 years, including `Duration::MAX`, never elapse.
  Delayed(Duration),
}

/// Independent lifecycle policies for a [`Shared`] cold source.
///
/// The first applicable reset wins. New demand cancels only the idle timer.
/// Joining a completed or failed generation cannot extend its terminal deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShareConfig {
  capacity: Capacity,
  replay_latest: bool,
  reset_on_error: ResetPolicy,
  reset_on_complete: ResetPolicy,
  reset_on_ref_count_zero: ResetPolicy,
}

impl Default for ShareConfig {
  fn default() -> Self {
    Self::new(64)
  }
}

impl ShareConfig {
  /// Creates a bounded share configuration with immediate terminal resets and
  /// the transport-facing default 60-second zero-demand keep-alive.
  pub fn try_new(capacity: usize) -> Result<Self, CapacityError> {
    Ok(Self {
      capacity: Capacity::for_channel(capacity)?,
      replay_latest: false,
      reset_on_error: ResetPolicy::Immediate,
      reset_on_complete: ResetPolicy::Immediate,
      reset_on_ref_count_zero: ResetPolicy::Delayed(Duration::from_secs(60)),
    })
  }

  /// Creates a bounded share configuration.
  ///
  /// # Panics
  ///
  /// Panics when `capacity` is zero or exceeds [`Capacity::MAX_CHANNEL`].
  /// Use [`try_new`](Self::try_new) for untrusted configuration.
  pub fn new(capacity: usize) -> Self {
    Self::try_new(capacity).expect("share capacity must be within the broadcast limit")
  }

  /// Sets the policy applied after a source error.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_error_reset(mut self, policy: ResetPolicy) -> Self {
    self.reset_on_error = policy;
    self
  }

  /// Sets the policy applied after source completion.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_complete_reset(mut self, policy: ResetPolicy) -> Self {
    self.reset_on_complete = policy;
    self
  }

  /// Sets the policy applied when the final live view is dropped.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_ref_count_reset(mut self, policy: ResetPolicy) -> Self {
    self.reset_on_ref_count_zero = policy;
    self
  }

  /// Replays the most recent value from the live generation to each joining
  /// view before that view receives later live values.
  ///
  /// Replay remains bounded to one value and is cleared when its generation is
  /// discarded by one of the configured reset policies.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_replay_latest(mut self) -> Self {
    self.replay_latest = true;
    self
  }
}

#[derive(Clone)]
enum Terminal<E> {
  Error(delivery::Value<E>),
  Complete,
  Aborted,
}

/// Error observed by a shared view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShareError<E> {
  /// The cold source terminated with an error.
  Source(E),
  /// This bounded view fell behind the shared source.
  Lagged { missed: u64 },
}

impl<E: fmt::Display> fmt::Display for ShareError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Source(error) => error.fmt(f),
      Self::Lagged { missed } => write!(f, "shared view lagged and missed {missed} values"),
    }
  }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for ShareError<E> {}

type Factory<T, E> = dyn Fn() -> BoxStream<Result<T, E>> + Send + Sync + 'static;

/// Records how a generation ended for every view attached to it, including
/// views that outlive a reset. The terminal travels outside the bounded data
/// channel, so it never displaces a value a view has yet to read.
type TerminalCell<E> = Arc<Mutex<Option<Terminal<E>>>>;

fn source_aborted() -> ! {
  panic!("shared source task exited without a terminal result")
}

// Deadlines can check the task without polling a view, acquiring demand,
// or learning the source's error type.
pub(crate) trait SourceStatus: Send + Sync {
  fn check(&self);
}

impl<E: Send> SourceStatus for Mutex<Option<Terminal<E>>> {
  fn check(&self) {
    let aborted = matches!(
      *self.lock().expect("share terminal poisoned"),
      Some(Terminal::Aborted)
    );
    if aborted {
      source_aborted();
    }
  }
}

struct Generation<T, E> {
  id: u64,
  idle_token: u64,
  refs: usize,
  // Fields drop in order. Cancel before releasing values that can wake the source.
  source_task: Option<HostTask>,
  idle_task: Option<HostTask>,
  terminal_task: Option<HostTask>,
  /// Dropped when the source ends, so views drain buffered values, then stop.
  sender: Option<Arc<delivery::Sender<T>>>,
  latest: Option<delivery::Value<T>>,
  terminal: TerminalCell<E>,
}

struct State<T, E> {
  next_id: u64,
  generation: Option<Generation<T, E>>,
}

struct Inner<T, E> {
  factory: Arc<Factory<T, E>>,
  config: ShareConfig,
  host: ShareHost,
  state: Mutex<State<T, E>>,
}

/// A cloneable, inert specification that shares one cold source generation.
///
/// The first polled view starts the source task. Dropping the final active view
/// follows [`ShareConfig::with_ref_count_reset`], which defaults to a 60-second
/// delay. Reset requests task cancellation; resource cleanup may finish later.
///
/// Poll a view to start the shared source.
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// use applecider::streams::{Shared, ShareConfig};
/// Shared::<u8, ()>::new(|| Box::pin(futures_util::stream::empty()), ShareConfig::default()).unwrap();
/// ```
///
/// Intentional discard remains explicit:
///
/// ```
/// #![deny(unused_must_use)]
/// use applecider::streams::{Shared, ShareConfig};
/// let _ = Shared::<u8, ()>::new(|| Box::pin(futures_util::stream::empty()), ShareConfig::default()).unwrap();
/// ```
#[must_use = "shared sources do nothing until a view is polled"]
pub struct Shared<T, E> {
  inner: Arc<Inner<T, E>>,
}

impl<T, E> Clone for Shared<T, E> {
  fn clone(&self) -> Self {
    Self {
      inner: Arc::clone(&self.inner),
    }
  }
}

impl<T, E> Shared<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  /// Creates an inert shared cold-source specification.
  ///
  /// The first polled view calls `factory`. If `factory` panics, the panic
  /// reaches that view's poll, views that joined the generation meanwhile end
  /// without a value, and the next demand calls `factory` again.
  pub fn new<F>(factory: F, config: ShareConfig) -> Result<Self, CapacityError>
  where
    F: Fn() -> BoxStream<Result<T, E>> + Send + Sync + 'static,
  {
    Self::with_host(factory, config, ShareHost::tokio())
  }

  /// Creates a shared source using host-owned tasks and timers.
  /// Demand, replay, reset and cancellation match [`Self::new`].
  /// If dispatch panics, joined views drain buffered items, then panic
  /// unless the source already committed its result.
  pub fn with_host<F>(
    factory: F,
    config: ShareConfig,
    host: ShareHost,
  ) -> Result<Self, CapacityError>
  where
    F: Fn() -> BoxStream<Result<T, E>> + Send + Sync + 'static,
  {
    Ok(Self {
      inner: Arc::new(Inner {
        factory: Arc::new(factory),
        config,
        host,
        state: Mutex::new(State {
          next_id: 0,
          generation: None,
        }),
      }),
    })
  }

  /// Returns a view which acquires demand only on its first poll.
  pub fn events(&self) -> SharedView<T, E> {
    SharedView(View::Direct(Subscription {
      inner: Arc::clone(&self.inner),
      state: ViewState::Cold,
      lease_generation: None,
    }))
  }
}

impl<T, E> Source for Shared<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  type Event = Result<T, ShareError<E>>;

  fn events(&self) -> BoxStream<Self::Event> {
    Box::pin(Shared::events(self))
  }
}

enum ViewState<T, E> {
  Cold,
  Observing {
    sender: std::sync::Weak<delivery::Sender<T>>,
    terminal: TerminalCell<E>,
  },
  Live {
    receiver: Option<delivery::Receiver<T>>,
    pending_value: Option<delivery::Pending<T>>,
    terminal: TerminalCell<E>,
  },
  Error {
    pending: delivery::Pending<E>,
    #[cfg(not(target_family = "wasm"))]
    terminal: TerminalCell<E>,
  },
  Done,
}

/// One independently polled view of a [`Shared`] source.
///
/// Unpolled views acquire no demand. Dropping one active view preserves its
/// siblings. Dropping the last follows the source's configured reset policy.
/// A [completion observer](super::factory_complete_when) only receives values.
/// It never starts or keeps a source running.
///
/// Poll the view to receive values.
///
/// # Panics
///
/// If a [`Shared`] task panics or its host drops it before completion,
/// attached views drain buffered values, then panic. The error reset policy
/// applies. Views joining a retained failure panic without replay.
/// A [completion observer](super::factory_complete_when) instead reaches EOF.
/// Its downstream operation owns the task and propagates the panic.
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// use applecider::streams::{Shared, ShareConfig};
/// let shared = Shared::<u8, ()>::new(|| Box::pin(futures_util::stream::empty()), ShareConfig::default()).unwrap();
/// shared.events();
/// ```
///
/// Intentional discard remains explicit:
///
/// ```
/// #![deny(unused_must_use)]
/// use applecider::streams::{Shared, ShareConfig};
/// let shared = Shared::<u8, ()>::new(|| Box::pin(futures_util::stream::empty()), ShareConfig::default()).unwrap();
/// let _ = shared.events();
/// ```
#[must_use = "shared views receive no values unless polled"]
pub struct SharedView<T: Clone + Send + 'static, E: Clone + Send + 'static>(View<T, E>);

// Keep each buffered delivery's finality and task status together.
// The caller's condition sees only the original values.
enum View<T: Clone + Send + 'static, E: Clone + Send + 'static> {
  Direct(Subscription<T, E>),
  Observer(ViewState<Step<T>, E>),
}

// The downstream join and a deadline further out can observe the same exit.
// Take the result once, releasing the lock before resuming a user panic.
struct ObservationTask(Mutex<ObservationState>);

enum ObservationState {
  Running(tokio::task::JoinHandle<()>),
  Complete,
  Failed,
}

impl ObservationTask {
  fn is_finished(&self) -> bool {
    match &*self.0.lock().expect("observation poisoned") {
      ObservationState::Running(task) => task.is_finished(),
      _ => true,
    }
  }

  fn poll_join(&self, cx: &mut Context<'_>) -> Poll<()> {
    let result = {
      let mut state = self.0.lock().expect("observation poisoned");
      match &mut *state {
        ObservationState::Complete => return Poll::Ready(()),
        ObservationState::Failed => {
          drop(state);
          source_aborted()
        }
        ObservationState::Running(task) => {
          let result = std::task::ready!(Pin::new(task).poll(cx));
          // An outer deadline may check again while the first observer unwinds.
          *state = if result.is_ok() {
            ObservationState::Complete
          } else {
            ObservationState::Failed
          };
          result
        }
      }
    };
    if let Err(error) = result {
      if error.is_panic() {
        std::panic::resume_unwind(error.into_panic());
      }
      panic!("complete_when source runtime shut down");
    }
    Poll::Ready(())
  }
}

impl SourceStatus for ObservationTask {
  fn check(&self) {
    if self.is_finished() {
      // A depleted cooperative budget must not hide a completed join.
      tokio::task::unconstrained(std::future::poll_fn(|cx| self.poll_join(cx)))
        .now_or_never()
        .expect("finished observation must be ready");
    }
  }
}

fn with_dependency(
  status: Arc<dyn SourceStatus>,
  dependency: Option<Arc<dyn SourceStatus>>,
) -> Arc<dyn SourceStatus> {
  match dependency {
    Some(inner) => Arc::new((status, inner)),
    None => status,
  }
}

impl SourceStatus for (Arc<dyn SourceStatus>, Arc<dyn SourceStatus>) {
  fn check(&self) {
    self.0.check();
    self.1.check();
  }
}

// Only downstream owns the task. Even an escaped observer has no factory or
// lease. The weak sender distinguishes an early signal from a closed source.
pub(super) struct Observation<T, E> {
  view: ViewState<Step<T>, E>,
  sender: std::sync::Weak<delivery::Sender<Step<T>>>,
  task: Arc<ObservationTask>,
  cancel: AbortHandle,
}

impl<T, E> Drop for Observation<T, E> {
  fn drop(&mut self) {
    self.cancel.abort();
  }
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> Observation<T, E> {
  pub(super) async fn next(&mut self) -> Option<Result<Step<T>, ShareError<E>>> {
    std::future::poll_fn(|cx| self.view.poll_next(cx)).await
  }

  pub(super) fn is_ending(&self) -> bool {
    // An observer may briefly upgrade its weak sender to subscribe.
    self.sender.strong_count() == 0 || self.task.is_finished()
  }

  pub(super) fn status(&self, source: Option<Arc<dyn SourceStatus>>) -> Arc<dyn SourceStatus> {
    with_dependency(self.task.clone(), source)
  }

  pub(super) async fn join(self) {
    std::future::poll_fn(|cx| self.task.poll_join(cx)).await
  }
}

pub(super) fn observe<T, E, S>(
  source: impl Stream<Item = Result<Step<T>, E>> + Send + 'static,
  condition: impl FnOnce(SharedView<T, E>) -> S,
) -> (Observation<T, E>, S)
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  let sender = delivery::Sender::new(64);
  let receiver = sender.subscribe();
  let terminal = TerminalCell::default();
  let weak = Arc::downgrade(&sender);
  // Let the condition subscribe before spawning. A late poll gets no replay.
  let completion = condition(SharedView(View::Observer(ViewState::Observing {
    sender: weak.clone(),
    terminal: Arc::clone(&terminal),
  })));
  let view = ViewState::Live {
    receiver: Some(receiver),
    pending_value: None,
    terminal: Arc::clone(&terminal),
  };
  // Check cancellation before each source poll, even across ready items.
  let (cancel, registration) = AbortHandle::new_pair();
  let task = tokio::spawn(async move {
    let source = Abortable::new(source, registration);
    futures_util::pin_mut!(source);
    while let Some(item) = source.next().await {
      match item {
        Ok(value) => {
          drop(sender.push(delivery::value(value)));
          sender.wake();
        }
        Err(error) => {
          *terminal.lock().expect("share terminal poisoned") =
            Some(Terminal::Error(delivery::value(error)));
          return;
        }
      }
    }
  });
  (
    Observation {
      view,
      sender: weak,
      task: Arc::new(ObservationTask(Mutex::new(ObservationState::Running(task)))),
      cancel,
    },
    completion,
  )
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> SharedView<T, E> {
  // Only native relay groups consume this status.
  #[cfg(not(target_family = "wasm"))]
  pub(crate) fn source_status(
    &self,
    dependency: Option<Arc<dyn SourceStatus>>,
  ) -> Arc<dyn SourceStatus> {
    let View::Direct(Subscription {
      state: ViewState::Live { terminal, .. } | ViewState::Error { terminal, .. },
      ..
    }) = &self.0
    else {
      panic!("only an attached shared view has a source task");
    };
    with_dependency(terminal.clone(), dependency)
  }
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> Stream for SharedView<T, E> {
  type Item = Result<T, ShareError<E>>;

  fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    match &mut self.get_mut().0 {
      View::Direct(view) => Pin::new(view).poll_next(cx),
      View::Observer(view) => view
        .poll_next(cx)
        .map(|next| next.map(|item| item.map(Step::into_value))),
    }
  }
}

struct Subscription<T: Clone + Send + 'static, E: Clone + Send + 'static> {
  inner: Arc<Inner<T, E>>,
  state: ViewState<T, E>,
  lease_generation: Option<u64>,
}

// Replay and terminal values are never pinned; the receiver is Unpin.
impl<T, E> Unpin for ViewState<T, E> {}

impl<T, E> Subscription<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  fn attach(&mut self) {
    let mut state = self.inner.state.lock().expect("share state poisoned");
    if let Some(generation) = state.generation.as_mut() {
      generation.refs += 1;
      generation.idle_token = generation.idle_token.wrapping_add(1);
      let reset = generation.idle_task.take();
      let failed = matches!(
        *generation.terminal.lock().expect("share terminal poisoned"),
        Some(Terminal::Error(_) | Terminal::Aborted)
      );
      self.state = ViewState::Live {
        receiver: generation.sender.as_ref().map(|sender| sender.subscribe()),
        pending_value: generation
          .latest
          .as_ref()
          .filter(|_| !failed)
          .cloned()
          .map(delivery::Pending::Value),
        terminal: Arc::clone(&generation.terminal),
      };
      self.lease_generation = Some(generation.id);
      drop(state);
      drop(reset);
      return;
    }

    state.next_id = state.next_id.wrapping_add(1);
    let id = state.next_id;
    let sender = delivery::Sender::new(self.inner.config.capacity.get());
    let terminal = TerminalCell::default();
    self.state = ViewState::Live {
      receiver: Some(sender.subscribe()),
      pending_value: None,
      terminal: Arc::clone(&terminal),
    };
    self.lease_generation = Some(id);
    state.generation = Some(Generation {
      id,
      idle_token: 0,
      refs: 1,
      sender: Some(sender),
      latest: None,
      terminal,
      source_task: None,
      idle_task: None,
      terminal_task: None,
    });
    drop(state);
    Inner::start(&self.inner, id);
  }
}

impl<T, E> Stream for Subscription<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  type Item = Result<T, ShareError<E>>;

  fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    let this = self.get_mut();
    if matches!(this.state, ViewState::Cold) {
      this.attach();
    }
    this.state.poll_next(cx)
  }
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> ViewState<T, E> {
  fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<T, ShareError<E>>>> {
    loop {
      match self {
        Self::Cold | Self::Done => return Poll::Ready(None),
        Self::Observing { sender, terminal } => {
          *self = Self::Live {
            receiver: sender.upgrade().map(|tx| tx.subscribe()),
            pending_value: None,
            terminal: terminal.clone(),
          };
        }
        Self::Error { pending, .. } => {
          let error = std::task::ready!(pending.poll_clone(cx));
          *self = Self::Done;
          return Poll::Ready(Some(Err(ShareError::Source(error))));
        }
        Self::Live {
          receiver,
          pending_value,
          terminal,
        } => {
          if let Some(value) = pending_value {
            let value = std::task::ready!(value.poll_clone(cx));
            *pending_value = None;
            return Poll::Ready(Some(Ok(value)));
          }
          if let Some(receiver) = receiver {
            match receiver.read() {
              Err(missed) => return Poll::Ready(Some(Err(ShareError::Lagged { missed }))),
              Ok(Some(value)) => {
                *pending_value = Some(delivery::Pending::Value(value));
                continue;
              }
              Ok(None) => {}
            }
            if std::task::ready!(Pin::new(&mut receiver.changed).poll_next(cx)).is_some() {
              continue;
            }
          }
          let result = terminal.lock().expect("share terminal poisoned").clone();
          if let Some(Terminal::Error(error)) = result {
            *self = Self::Error {
              pending: delivery::Pending::Value(error),
              #[cfg(not(target_family = "wasm"))]
              terminal: terminal.clone(),
            };
            continue;
          }
          *self = Self::Done;
          if matches!(result, Some(Terminal::Aborted)) {
            source_aborted()
          }
          return Poll::Ready(None);
        }
      }
    }
  }
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> Drop for Subscription<T, E> {
  fn drop(&mut self) {
    if let Some(generation) = self.lease_generation.take() {
      Inner::release(&self.inner, generation);
    }
  }
}

impl<T, E> Inner<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  /// Calls the factory for the installed generation `id` without holding the
  /// state lock, so views can join meanwhile and a panic cannot poison it.
  fn start(inner: &Arc<Self>, id: u64) {
    let mut unwinding = Unstarted {
      inner,
      id,
      dispatching: false,
    };
    let source = (inner.factory)();
    unwinding.dispatching = true;
    // Capture the guard before handing the future to the host. The host
    // can discard it without polling even once.
    let guard = SourceTask {
      inner: Arc::clone(inner),
      id,
    };
    // Check cancellation on each source poll, including a run of ready items.
    let (cancel, registration) = AbortHandle::new_pair();
    let task = HostTask(cancel);
    let mut source = Abortable::new(source, registration);
    (inner.host.spawn)(Box::pin(async move {
      let terminal = loop {
        match source.next().await {
          Some(Ok(value)) => Inner::fanout_item(&guard.inner, id, value),
          Some(Err(error)) => break Terminal::Error(delivery::value(error)),
          // A host may poll again synchronously while dispatch unwinds.
          None if source.is_aborted() => return,
          None => break Terminal::Complete,
        }
      };
      drop(source);
      guard.finish(terminal);
    }));
    std::mem::forget(unwinding);
    let mut state = inner.state.lock().expect("share state poisoned");
    if let Some(generation) = state.generation.as_mut().filter(|value| value.id == id) {
      generation.source_task = Some(task);
    }
  }

  fn fanout_item(inner: &Arc<Self>, id: u64, value: T) {
    let value = delivery::value(value);
    let mut state = inner.state.lock().expect("share state poisoned");
    let Some(generation) = state.generation.as_mut().filter(|g| g.id == id) else {
      return;
    };
    let sender = generation.sender.as_ref().expect("live source").clone();
    let previous = inner
      .config
      .replay_latest
      .then(|| generation.latest.replace(value.clone()));
    let evicted = sender.push(value);
    drop(state);
    sender.wake();
    drop((previous, evicted));
  }

  fn release(inner: &Arc<Self>, id: u64) {
    let token = {
      let mut state = inner.state.lock().expect("share state poisoned");
      let Some(generation) = state.generation.as_mut().filter(|value| value.id == id) else {
        return;
      };
      generation.refs = generation.refs.saturating_sub(1);
      if generation.refs != 0 {
        return;
      }
      generation.idle_token
    };
    Self::schedule_reset(
      inner,
      id,
      Reset::Idle(token),
      inner.config.reset_on_ref_count_zero,
    );
  }

  fn schedule_reset(inner: &Arc<Self>, id: u64, cause: Reset, policy: ResetPolicy) {
    let delay = match policy {
      ResetPolicy::Never => return,
      ResetPolicy::Delayed(delay) if !delay.is_zero() => delay,
      _ => return Self::reset(inner, id, cause),
    };
    let pending = PendingReset {
      inner: Arc::clone(inner),
      id,
      cause,
    };
    // A host can shut down during cleanup. Do not unwind a second time from Drop.
    let task = catch_unwind(AssertUnwindSafe(|| {
      let sleep = (inner.host.sleep)(delay);
      inner.host.spawn(async move {
        sleep.await;
        drop(pending);
      })
    }));
    let Ok(task) = task else {
      Self::reset(inner, id, cause);
      return;
    };
    let mut state = inner.state.lock().expect("share state poisoned");
    if let Some(generation) = state.generation.as_mut().filter(|g| cause.applies(g, id)) {
      match cause {
        Reset::Idle(_) => generation.idle_task = Some(task),
        Reset::Terminal => generation.terminal_task = Some(task),
      }
    }
  }

  fn reset(inner: &Arc<Self>, id: u64, cause: Reset) {
    let removed = {
      let mut state = inner.state.lock().expect("share state poisoned");
      let matches = state
        .generation
        .as_ref()
        .is_some_and(|g| cause.applies(g, id));
      matches.then(|| state.generation.take()).flatten()
    };
    // Cancellation can wake a task that needs the same lock.
    drop(removed);
  }
}

#[derive(Clone, Copy)]
enum Reset {
  Idle(u64),
  Terminal,
}

impl Reset {
  fn applies<T, E>(self, generation: &Generation<T, E>, id: u64) -> bool {
    generation.id == id
      && match self {
        Self::Idle(token) => generation.refs == 0 && generation.idle_token == token,
        Self::Terminal => generation.sender.is_none(),
      }
  }
}

// Own the reset even if the host drops the timer before its first poll.
struct PendingReset<T: Clone + Send + 'static, E: Clone + Send + 'static> {
  inner: Arc<Inner<T, E>>,
  id: u64,
  cause: Reset,
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> Drop for PendingReset<T, E> {
  fn drop(&mut self) {
    Inner::reset(&self.inner, self.id, self.cause);
  }
}

struct SourceTask<T: Clone + Send + 'static, E: Clone + Send + 'static> {
  inner: Arc<Inner<T, E>>,
  id: u64,
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> SourceTask<T, E> {
  fn finish(&self, terminal: Terminal<E>) {
    let policy = match terminal {
      Terminal::Error(_) | Terminal::Aborted => self.inner.config.reset_on_error,
      Terminal::Complete => self.inner.config.reset_on_complete,
    };
    let mut state = self.inner.state.lock().expect("share state poisoned");
    let Some(generation) = state.generation.as_mut().filter(|g| g.id == self.id) else {
      return;
    };
    // Taking the sender commits exactly one result. A normal return and
    // cancellation after reset both make the guard's Drop a no-op.
    let Some(sender) = generation.sender.take() else {
      return;
    };
    *generation.terminal.lock().expect("share terminal poisoned") = Some(terminal);
    drop(state);
    // Apply immediate reset before waking a view that may request a new run.
    Inner::schedule_reset(&self.inner, self.id, Reset::Terminal, policy);
    drop(sender);
  }
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> Drop for SourceTask<T, E> {
  fn drop(&mut self) {
    self.finish(Terminal::Aborted);
  }
}

/// Roll back synchronous startup failure. A factory panic happens before
/// the task guard exists, so joined views still see an empty stream.
struct Unstarted<'a, T: Clone + Send + 'static, E: Clone + Send + 'static> {
  inner: &'a Arc<Inner<T, E>>,
  id: u64,
  dispatching: bool,
}

impl<T: Clone + Send + 'static, E: Clone + Send + 'static> Drop for Unstarted<'_, T, E> {
  fn drop(&mut self) {
    // The lock is never held across user code, so it is not poisoned here.
    let removed = self.inner.state.lock().ok().and_then(|mut state| {
      let current = state.generation.as_ref()?.id == self.id;
      current.then(|| state.generation.take()).flatten()
    });
    // A queued task may outlive rollback. Publish failure before the sender closes.
    if let Some(generation) = removed
      && self.dispatching
      && generation.sender.is_some()
    {
      *generation.terminal.lock().expect("share terminal poisoned") = Some(Terminal::Aborted);
    }
  }
}

#[cfg(test)]
mod tests {
  use super::{ResetPolicy, ShareConfig, ShareError, Shared};
  use crate::streams::BoxStream;
  use futures_util::stream;
  use futures_util::{FutureExt, StreamExt};
  use std::marker::PhantomPinned;
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};

  #[test]
  fn views_preserve_send_and_sync_bounds() {
    fn send<T: Send>() {}
    fn sync<T: Sync>() {}
    send::<super::SharedView<std::cell::Cell<u8>, std::cell::Cell<u8>>>();
    sync::<super::SharedView<u8, ()>>();
  }

  #[cfg(not(target_family = "wasm"))]
  #[tokio::test]
  async fn membership_status_survives_a_pending_error_clone() {
    let source = Shared::new(
      || Box::pin(stream::iter([Err::<u8, _>(7)])),
      ShareConfig::new(1).with_error_reset(ResetPolicy::Never),
    )
    .unwrap();
    let mut view = source.events();
    assert!(view.next().now_or_never().is_none());
    assert_eq!(
      source.events().next().await,
      Some(Err(ShareError::Source(7)))
    );
    let cell = source
      .inner
      .state
      .lock()
      .unwrap()
      .generation
      .as_ref()
      .unwrap()
      .terminal
      .clone();
    let Some(super::Terminal::Error(value)) = cell.lock().unwrap().clone() else {
      panic!("missing error")
    };
    let cloning = value.try_lock().unwrap();
    assert!(view.next().now_or_never().is_none());
    view.source_status(None).check();
    drop(cloning);
    assert_eq!(view.next().await, Some(Err(ShareError::Source(7))));
    assert_eq!(view.next().await, None);
  }

  #[test]
  fn item_callbacks_can_release_a_reader_of_the_same_slot() {
    use std::sync::Mutex;
    struct Item {
      sibling: Arc<Mutex<Option<super::SharedView<Item, ()>>>>,
      on_drop: bool,
    }
    impl Clone for Item {
      fn clone(&self) -> Self {
        if !self.on_drop {
          let view = self.sibling.lock().unwrap().take();
          drop(view);
        }
        Self {
          sibling: self.sibling.clone(),
          on_drop: self.on_drop,
        }
      }
    }
    impl Drop for Item {
      fn drop(&mut self) {
        if self.on_drop {
          let view = self.sibling.lock().unwrap().take();
          drop(view);
        }
      }
    }
    for on_drop in [false, true] {
      let (tx, mut tasks) = tokio::sync::mpsc::unbounded_channel();
      let host = super::ShareHost::new(move |task| tx.send(task).unwrap(), |_| unreachable!());
      let sibling = Arc::new(Mutex::new(None));
      let held = sibling.clone();
      let shared = Shared::with_host(
        move || {
          let held = held.clone();
          Box::pin(stream::iter(0..=usize::from(on_drop)).map(move |_| {
            Ok(Item {
              sibling: held.clone(),
              on_drop,
            })
          }))
        },
        ShareConfig::new(1),
        host,
      )
      .unwrap();
      let mut first = shared.events();
      let mut second = shared.events();
      assert!(first.next().now_or_never().is_none());
      assert!(second.next().now_or_never().is_none());
      *sibling.lock().unwrap() = Some(second);
      assert_eq!(tasks.try_recv().unwrap().now_or_never(), Some(()));
      if on_drop {
        assert!(sibling.lock().unwrap().is_none());
        assert!(matches!(
          first.next().now_or_never(),
          Some(Some(Err(ShareError::Lagged { missed: 1 })))
        ));
      } else {
        assert!(sibling.lock().unwrap().is_some());
      }
      assert!(matches!(first.next().now_or_never(), Some(Some(Ok(_)))));
      assert!(sibling.lock().unwrap().is_none());
      assert!(matches!(first.next().now_or_never(), Some(None)));
    }
  }

  #[test]
  fn wake_can_retire_a_sibling_and_join_during_replay() {
    use std::sync::Mutex;
    use std::task::{Context, Wake, Waker};
    struct Join {
      shared: Shared<usize, ()>,
      sibling: Mutex<Option<super::SharedView<usize, ()>>>,
      joined: Mutex<Option<super::SharedView<usize, ()>>>,
    }
    impl Wake for Join {
      fn wake(self: Arc<Self>) {
        // Check before reentry so a regression fails instead of hanging the test.
        if self.shared.inner.state.try_lock().is_err() {
          return;
        }
        drop(self.sibling.lock().unwrap().take());
        let mut view = self.shared.events();
        assert_eq!(view.next().now_or_never(), Some(Some(Ok(1))));
        *self.joined.lock().unwrap() = Some(view);
      }
    }
    let (tx, mut tasks) = tokio::sync::mpsc::unbounded_channel();
    let host = super::ShareHost::new(move |task| tx.send(task).unwrap(), |_| unreachable!());
    let shared = Shared::with_host(
      || Box::pin(stream::iter((1..=5).map(Ok))),
      ShareConfig::new(2)
        .with_replay_latest()
        .with_ref_count_reset(ResetPolicy::Immediate),
      host,
    )
    .unwrap();
    let mut first = shared.events();
    let mut sibling = shared.events();
    assert!(sibling.next().now_or_never().is_none());
    let join = Arc::new(Join {
      shared,
      sibling: Mutex::new(Some(sibling)),
      joined: Mutex::new(None),
    });
    let waker = Waker::from(join.clone());
    assert!(
      std::future::Future::poll(
        std::pin::pin!(first.next()),
        &mut Context::from_waker(&waker)
      )
      .is_pending()
    );
    assert_eq!(tasks.try_recv().unwrap().now_or_never(), Some(()));
    let mut joined = join
      .joined
      .lock()
      .unwrap()
      .take()
      .expect("wake must run outside generation lock");
    for (view, missed) in [(&mut first, 3), (&mut joined, 2)] {
      assert_eq!(
        view.next().now_or_never(),
        Some(Some(Err(ShareError::Lagged { missed })))
      );
      assert_eq!(view.next().now_or_never(), Some(Some(Ok(4))));
      assert_eq!(view.next().now_or_never(), Some(Some(Ok(5))));
      assert_eq!(view.next().now_or_never(), Some(None));
    }
  }

  #[test]
  fn ready_source_stops_only_when_its_generation_is_discarded() {
    for (policy, sibling, expected) in [
      (ResetPolicy::Immediate, false, 1),
      (ResetPolicy::Immediate, true, 8),
      (ResetPolicy::Never, false, 8),
    ] {
      let (tx, mut tasks) = tokio::sync::mpsc::unbounded_channel();
      let host = super::ShareHost::new(move |task| tx.send(task).unwrap(), |_| unreachable!());
      let final_view = Arc::new(std::sync::Mutex::new(None));
      let polls = Arc::new(AtomicUsize::new(0));
      let active = final_view.clone();
      let calls = polls.clone();
      let shared = Shared::<usize, ()>::with_host(
        move || {
          let active = active.clone();
          let calls = calls.clone();
          Box::pin(stream::iter(0..8).map(move |item| {
            calls.fetch_add(1, Ordering::SeqCst);
            drop(active.lock().unwrap().take());
            Ok(item)
          }))
        },
        ShareConfig::new(8).with_ref_count_reset(policy),
        host,
      )
      .unwrap();
      let mut view = shared.events();
      assert!(view.next().now_or_never().is_none());
      let mut kept = shared.events();
      if sibling {
        assert!(kept.next().now_or_never().is_none());
      }
      *final_view.lock().unwrap() = Some(view);
      assert_eq!(tasks.try_recv().unwrap().now_or_never(), Some(()));
      assert_eq!(polls.load(Ordering::SeqCst), expected);
      if sibling {
        assert_eq!(
          kept.collect::<Vec<_>>().now_or_never(),
          Some((0..8).map(Ok).collect())
        );
      }
    }
  }

  #[tokio::test]
  async fn observation_failure_remains_visible_during_outer_unwind() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    for check_first in [false, true] {
      let source = stream::poll_fn(
        |_| -> std::task::Poll<Option<Result<super::Step<u8>, ()>>> { panic!("inner source") },
      );
      let (downstream, _) = super::observe(source, |_| ());
      let status = downstream.status(None);
      tokio::task::yield_now().await;
      assert!(downstream.is_ending());
      let check = || catch_unwind(AssertUnwindSafe(|| status.check())).unwrap_err();
      if check_first {
        assert_eq!(check().downcast_ref::<&str>(), Some(&"inner source"));
      }
      let panic = AssertUnwindSafe(downstream.join())
        .catch_unwind()
        .await
        .unwrap_err();
      if !check_first {
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"inner source"));
      }
      // The outer task may still be dropping user callbacks after this join.
      check();
    }
  }

  #[tokio::test]
  async fn complete_when_subscribing_observer_cannot_mask_task_exit() {
    let source = stream::iter([Ok::<_, ()>(super::Step::More(1))]);
    let (mut downstream, _) = super::observe(source, |_| ());
    // Hold the temporary sender from observer subscription across task exit.
    let subscribing = downstream.sender.upgrade().unwrap();
    assert!(!downstream.is_ending());
    assert!(matches!(
      downstream.next().await,
      Some(Ok(super::Step::More(1)))
    ));
    assert!(downstream.is_ending());
    drop(subscribing);
    downstream.join().await;
  }

  #[tokio::test]
  async fn non_unpin_values_replay_and_errors_terminate_current_and_late_views() {
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    let receiver = std::sync::Mutex::new(Some(receiver));
    let shared = Shared::new(
      move || {
        Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(
          receiver.lock().unwrap().take().unwrap(),
        )) as BoxStream<_>
      },
      ShareConfig::new(8)
        .with_replay_latest()
        .with_error_reset(ResetPolicy::Never),
    )
    .unwrap();
    let mut first = std::pin::pin!(shared.events());
    assert!(first.next().now_or_never().is_none());

    sender.send(Ok((7, PhantomPinned))).unwrap();
    assert_eq!(first.next().await, Some(Ok((7, PhantomPinned))));
    let mut joining = std::pin::pin!(shared.events());
    assert_eq!(
      joining.next().now_or_never(),
      Some(Some(Ok((7, PhantomPinned))))
    );

    sender.send(Err(PhantomPinned)).unwrap();
    assert_eq!(
      first.next().await,
      Some(Err(ShareError::Source(PhantomPinned)))
    );
    assert_eq!(
      joining.next().await,
      Some(Err(ShareError::Source(PhantomPinned)))
    );
    assert_eq!(first.next().await, None);
    assert_eq!(joining.next().await, None);
    let mut late = std::pin::pin!(shared.events());
    assert_eq!(
      late.next().await,
      Some(Err(ShareError::Source(PhantomPinned)))
    );
    assert_eq!(late.next().await, None);
  }

  #[tokio::test]
  async fn completion_preserves_last_value_and_late_replay() {
    let shared = Shared::new(
      || Box::pin(stream::iter([Ok::<u8, ()>(42)])) as BoxStream<_>,
      ShareConfig::new(1)
        .with_replay_latest()
        .with_complete_reset(ResetPolicy::Never),
    )
    .unwrap();
    let first: Vec<_> = shared.events().collect().await;
    assert_eq!(first, [Ok(42u8)]);
    let late: Vec<_> = shared.events().collect().await;
    assert_eq!(late, [Ok(42u8)]);
  }

  #[tokio::test]
  async fn moving_active_views_preserves_pending_delivery_replay_and_errors() {
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    let receiver = std::sync::Mutex::new(Some(receiver));
    let shared = Shared::new(
      move || {
        Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(
          receiver.lock().unwrap().take().unwrap(),
        )) as BoxStream<_>
      },
      ShareConfig::new(8)
        .with_replay_latest()
        .with_error_reset(ResetPolicy::Never),
    )
    .unwrap();
    let mut views = [shared.events(), shared.events()];
    let original_address = std::ptr::from_ref(&views[0]);
    assert!(views[0].next().now_or_never().is_none());

    views.swap(0, 1);
    assert_ne!(original_address, std::ptr::from_ref(&views[1]));
    sender.send(Ok((7, PhantomPinned))).unwrap();
    assert_eq!(views[1].next().await, Some(Ok((7, PhantomPinned))));
    assert_eq!(
      views[0].next().now_or_never(),
      Some(Some(Ok((7, PhantomPinned))))
    );
    assert!(views[0].next().now_or_never().is_none());
    assert!(views[1].next().now_or_never().is_none());

    views.swap(0, 1);
    sender.send(Err(PhantomPinned)).unwrap();
    for view in &mut views {
      assert_eq!(
        view.next().await,
        Some(Err(ShareError::Source(PhantomPinned)))
      );
      assert_eq!(view.next().await, None);
    }
  }

  #[tokio::test]
  async fn concurrent_first_demand_opens_one_cold_session() {
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&opens);
    let shared = Shared::new(
      move || {
        observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(stream::iter([Ok::<_, &'static str>(7)])) as BoxStream<_>
      },
      ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Never),
    )
    .unwrap();
    let mut first = shared.events();
    let mut second = shared.events();

    let (left, right) = tokio::join!(first.next(), second.next());

    assert_eq!(left, Some(Ok(7)));
    assert_eq!(right, Some(Ok(7)));
    assert_eq!(opens.load(Ordering::SeqCst), 1);
  }

  #[test]
  fn abandoned_timer_resets_only_the_current_generation() {
    let (tx, mut tasks) = tokio::sync::mpsc::unbounded_channel();
    let host = super::ShareHost::new(
      move |task| tx.send(task).unwrap(),
      |_| Box::pin(std::future::pending()),
    );
    let delay = ResetPolicy::Delayed(std::time::Duration::from_secs(1));
    let shared = Shared::with_host(
      || Box::pin(stream::pending::<Result<u8, ()>>()),
      ShareConfig::new(1)
        .with_error_reset(delay)
        .with_ref_count_reset(delay),
      host,
    )
    .unwrap();
    let attach = || {
      let mut view = shared.events();
      assert!(view.next().now_or_never().is_none());
      view
    };
    let first = attach();
    let source = tasks.try_recv().unwrap();
    drop(first);
    let stale = tasks.try_recv().unwrap();
    drop(attach());
    let current = tasks.try_recv().unwrap();
    drop(stale);
    let live = attach();
    assert!(tasks.try_recv().is_err());
    drop(current);
    drop(source);
    let reset = tasks.try_recv().unwrap();
    drop(reset);
    let _next = attach();
    let _fresh = tasks.try_recv().unwrap();
    drop(live);
  }

  #[tokio::test(start_paused = true)]
  async fn renewed_demand_does_not_postpone_terminal_reset() {
    use std::time::Duration;
    for failed in [false, true] {
      let starts = Arc::new(AtomicUsize::new(0));
      let count = starts.clone();
      let delay = ResetPolicy::Delayed(Duration::from_secs(1));
      let shared = Shared::new(
        move || {
          let n = count.fetch_add(1, Ordering::SeqCst);
          let value = if failed && n == 0 { Err(()) } else { Ok(n) };
          Box::pin(stream::iter([value]))
        },
        ShareConfig::new(1)
          .with_error_reset(delay)
          .with_complete_reset(delay)
          .with_replay_latest(),
      )
      .unwrap();
      for _ in 0..2 {
        let mut view = shared.events();
        let expected = if failed {
          Err(ShareError::Source(()))
        } else {
          Ok(0)
        };
        assert_eq!(view.next().await, Some(expected));
        assert_eq!(view.next().await, None);
        drop(view);
        tokio::time::advance(Duration::from_millis(600)).await;
        tokio::task::yield_now().await;
      }
      assert_eq!(shared.events().next().await, Some(Ok(1)));
    }
  }

  #[test]
  fn host_drop_before_poll_fails_waiters_and_stale_drop_spares_replacement() {
    let (tx, mut tasks) = tokio::sync::mpsc::unbounded_channel();
    let host = super::ShareHost::new(
      move |task| tx.send(task).unwrap(),
      |_| panic!("unexpected timer"),
    );
    let shared = Shared::with_host(
      || Box::pin(stream::pending::<Result<u8, ()>>()),
      ShareConfig::new(1).with_ref_count_reset(ResetPolicy::Immediate),
      host,
    )
    .unwrap();
    let mut cancelled = shared.events();
    assert!(cancelled.next().now_or_never().is_none());
    let old = tasks.try_recv().unwrap();
    drop(cancelled);
    let mut live = shared.events();
    assert!(live.next().now_or_never().is_none());
    let current = tasks.try_recv().unwrap();
    drop(old);
    let mut sibling = shared.events();
    assert!(sibling.next().now_or_never().is_none());
    assert!(tasks.try_recv().is_err());
    drop(current);
    for mut view in [live, sibling] {
      let result =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| view.next().now_or_never()));
      assert!(result.is_err());
    }
    let mut fresh = shared.events();
    assert!(fresh.next().now_or_never().is_none());
    assert!(tasks.try_recv().is_ok());
  }

  #[cfg(not(target_family = "wasm"))]
  #[test]
  fn runtime_shutdown_fails_pending_share_before_first_value() {
    let runtime = tokio::runtime::Builder::new_current_thread()
      .build()
      .unwrap();
    let shared = Shared::new(
      || Box::pin(stream::pending::<Result<u8, ()>>()),
      ShareConfig::new(1)
        .with_error_reset(ResetPolicy::Never)
        .with_ref_count_reset(ResetPolicy::Never),
    )
    .unwrap();
    let mut view = shared.events();
    runtime.block_on(async {
      assert!(view.next().now_or_never().is_none());
      tokio::task::yield_now().await;
    });
    drop(runtime);
    for mut view in [view, shared.events()] {
      let result =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| view.next().now_or_never()));
      assert!(result.is_err());
    }
  }

  #[test]
  fn reset_cancels_source_before_releasing_replay() {
    use std::task::{Context, Wake, Waker};

    struct OnCancel {
      replay: std::sync::Weak<()>,
      retained: AtomicUsize,
    }
    impl Wake for OnCancel {
      fn wake(self: Arc<Self>) {
        self
          .retained
          .store(self.replay.strong_count(), Ordering::SeqCst);
      }
    }

    let (tx, mut tasks) = tokio::sync::mpsc::unbounded_channel();
    let host = super::ShareHost::new(
      move |task| tx.send(task).unwrap(),
      |_| panic!("unexpected timer"),
    );
    let shared = Shared::with_host(
      || Box::pin(stream::iter([Ok::<_, ()>(Arc::new(()))]).chain(stream::pending())),
      ShareConfig::new(1)
        .with_replay_latest()
        .with_ref_count_reset(ResetPolicy::Immediate),
      host,
    )
    .unwrap();
    let mut view = shared.events();
    assert!(view.next().now_or_never().is_none());
    let mut task = tasks.try_recv().unwrap();
    assert!(task.as_mut().now_or_never().is_none());
    let value = view.next().now_or_never().unwrap().unwrap().unwrap();
    let cancel = Arc::new(OnCancel {
      replay: Arc::downgrade(&value),
      retained: AtomicUsize::new(0),
    });
    drop(value);
    let waker = Waker::from(cancel.clone());
    assert!(
      task
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending()
    );
    drop(view);
    assert!(cancel.retained.load(Ordering::SeqCst) > 0);
    assert_eq!(cancel.replay.strong_count(), 0);
    assert!(task.now_or_never().is_some());
  }

  #[test]
  fn dispatch_panic_cannot_become_eof_during_synchronous_abort() {
    use std::sync::{Mutex, OnceLock};
    use std::task::{Context, Wake, Waker};
    struct Repoll(Mutex<Option<super::BoxFuture<'static, ()>>>);
    impl Wake for Repoll {
      fn wake(self: Arc<Self>) {
        let task = self.0.lock().unwrap().take().unwrap();
        assert!(task.now_or_never().is_some());
      }
    }
    let shared = Arc::new(OnceLock::<Shared<u8, ()>>::new());
    let hook = Arc::downgrade(&shared);
    let (tx, mut joined) = tokio::sync::mpsc::unbounded_channel();
    let host = super::ShareHost::new(
      move |mut task| {
        let mut other = hook.upgrade().unwrap().get().unwrap().events();
        assert!(other.next().now_or_never().is_none());
        tx.send(other).unwrap();
        let repoll = Arc::new(Repoll(Mutex::new(None)));
        let waker = Waker::from(repoll.clone());
        assert!(
          task
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
        );
        *repoll.0.lock().unwrap() = Some(task);
        panic!("dispatch rejected");
      },
      |_| unreachable!(),
    );
    let source = shared.get_or_init(|| {
      Shared::with_host(
        || Box::pin(stream::pending()),
        ShareConfig::new(1).with_complete_reset(ResetPolicy::Never),
        host,
      )
      .unwrap()
    });
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
      source.events().next().now_or_never()
    }));
    assert_eq!(
      result.unwrap_err().downcast_ref::<&str>(),
      Some(&"dispatch rejected")
    );
    let mut view = joined.try_recv().unwrap();
    let result =
      std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| view.next().now_or_never()));
    assert!(result.is_err(), "cancelled source reported completion");
  }

  #[test]
  fn joined_view_drains_before_dispatch_failure_unless_source_already_ended() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    for complete in [false, true] {
      let shared = Arc::new(std::sync::OnceLock::<Shared<u8, ()>>::new());
      let hook = Arc::downgrade(&shared);
      let (tx, mut joined) = tokio::sync::mpsc::unbounded_channel();
      let host = super::ShareHost::new(
        move |mut task| {
          let mut view = hook.upgrade().unwrap().get().unwrap().events();
          assert!(view.next().now_or_never().is_none());
          assert_eq!(task.as_mut().now_or_never().is_some(), complete);
          tx.send((view, task)).unwrap();
          panic!("dispatch rejected");
        },
        |_| panic!("unexpected timer"),
      );
      let source = Shared::with_host(
        move || {
          Box::pin(async_stream::stream! {
            yield Ok(7);
            if !complete { std::future::pending::<()>().await; }
          })
        },
        ShareConfig::new(1).with_complete_reset(ResetPolicy::Never),
        host,
      )
      .unwrap();
      let source = shared.get_or_init(|| source);
      let failure = catch_unwind(AssertUnwindSafe(|| source.events().next().now_or_never()));
      assert_eq!(
        failure.unwrap_err().downcast_ref::<&str>(),
        Some(&"dispatch rejected")
      );
      let (mut view, task) = joined.try_recv().unwrap();
      assert_eq!(view.next().now_or_never(), Some(Some(Ok(7))));
      let outcome = catch_unwind(AssertUnwindSafe(|| view.next().now_or_never()));
      if complete {
        assert_eq!(outcome.unwrap(), Some(None));
      } else {
        assert!(outcome.is_err());
        assert!(task.now_or_never().is_some());
      }
    }
  }

  #[test]
  fn rejected_startup_releases_source_and_reset_tasks() {
    for queued in [false, true] {
      let (tx, mut tasks) = tokio::sync::mpsc::unbounded_channel();
      let spawns = AtomicUsize::new(0);
      let host = super::ShareHost::new(
        move |task| {
          let reject = spawns.fetch_add(1, Ordering::SeqCst) == 0;
          if !reject || queued {
            tx.send(task).unwrap();
          }
          assert!(!reject, "source rejected");
        },
        |_| Box::pin(std::future::pending()),
      );
      let capture = Arc::new(());
      let retained = Arc::downgrade(&capture);
      let shared = Shared::with_host(
        move || {
          let _ = &capture;
          Box::pin(stream::pending::<Result<u8, ()>>())
        },
        ShareConfig::new(1)
          .with_error_reset(ResetPolicy::Delayed(std::time::Duration::from_secs(60)))
          .with_ref_count_reset(ResetPolicy::Immediate),
        host,
      )
      .unwrap();
      let mut first = shared.events();
      let failure =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| first.next().now_or_never()));
      assert_eq!(
        failure.unwrap_err().downcast_ref::<&str>(),
        Some(&"source rejected")
      );
      drop(first);
      let stale = tasks.try_recv().unwrap();
      let mut fresh = shared.events();
      assert!(fresh.next().now_or_never().is_none());
      let mut source = tasks.try_recv().unwrap();
      assert!(stale.now_or_never().is_some(), "queued={queued}");
      assert!(source.as_mut().now_or_never().is_none());
      drop(fresh);
      drop(shared);
      assert!(source.now_or_never().is_some());
      assert!(retained.upgrade().is_none());
    }
  }

  #[test]
  fn spawn_panic_with_unavailable_timer_leaves_share_restartable() {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let host = super::ShareHost::new(
      move |task| {
        if count.fetch_add(1, Ordering::SeqCst) == 0 {
          panic!("spawn panic");
        }
        assert!(task.now_or_never().is_some());
      },
      |_| panic!("host timer unavailable"),
    );
    let shared = Shared::with_host(
      || Box::pin(stream::iter([Ok::<u8, ()>(7)])),
      ShareConfig::new(1).with_error_reset(ResetPolicy::Delayed(std::time::Duration::from_secs(1))),
      host,
    )
    .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
      shared.events().next().now_or_never()
    }));
    assert_eq!(
      result.unwrap_err().downcast_ref::<&str>(),
      Some(&"spawn panic")
    );
    assert_eq!(shared.events().next().now_or_never(), Some(Some(Ok(7))));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
  }

  #[tokio::test(start_paused = true)]
  async fn failed_source_drains_attached_views_and_fails_late_demand_until_reset() {
    use std::time::Duration;
    for idle in [
      ResetPolicy::Never,
      ResetPolicy::Delayed(Duration::from_secs(60)),
    ] {
      let delay = Duration::from_secs(1);
      let calls = Arc::new(AtomicUsize::new(0));
      let starts = calls.clone();
      let shared = Shared::new(
        move || {
          let generation = starts.fetch_add(1, Ordering::SeqCst);
          Box::pin(async_stream::stream! {
            yield Ok::<_, ()>(generation);
            assert_ne!(generation, 0, "source panic");
          })
        },
        ShareConfig::new(1)
          .with_replay_latest()
          .with_error_reset(ResetPolicy::Delayed(delay))
          .with_ref_count_reset(idle),
      )
      .unwrap();
      let mut first = shared.events();
      let mut sibling = shared.events();
      assert!(first.next().now_or_never().is_none());
      assert!(sibling.next().now_or_never().is_none());
      assert_eq!(first.next().await, Some(Ok(0)));
      assert_eq!(sibling.next().await, Some(Ok(0)));
      for mut view in [first, sibling, shared.events()] {
        let failed = tokio::time::timeout(delay, tokio::spawn(async move { view.next().await }))
          .await
          .unwrap();
        assert!(failed.unwrap_err().is_panic());
      }
      assert_eq!(calls.load(Ordering::SeqCst), 1);
      tokio::time::advance(delay).await;
      tokio::task::yield_now().await;
      assert_eq!(shared.events().next().await, Some(Ok(1)));
    }
  }

  #[tokio::test(start_paused = true)]
  async fn factory_panic_leaves_the_share_restartable() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let slot = Arc::new(std::sync::OnceLock::<Shared<u8, ()>>::new());
    let hook = Arc::downgrade(&slot);
    let (tx, mut joined) = tokio::sync::mpsc::unbounded_channel();
    let shared = Shared::new(
      move || {
        if counted.fetch_add(1, Ordering::SeqCst) == 0 {
          let mut view = hook.upgrade().unwrap().get().unwrap().events();
          assert!(view.next().now_or_never().is_none());
          tx.send(view).unwrap();
          panic!("factory bug");
        }
        Box::pin(stream::iter([Ok::<u8, ()>(1)])) as BoxStream<_>
      },
      ShareConfig::new(1),
    )
    .unwrap();
    let shared = slot.get_or_init(|| shared);
    let mut starter = shared.events();
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
      starter.next().now_or_never()
    }));
    assert_eq!(
      unwound.unwrap_err().downcast_ref::<&str>(),
      Some(&"factory bug")
    );
    assert_eq!(joined.try_recv().unwrap().next().now_or_never(), Some(None));
    drop(starter);
    let restarted = tokio::time::timeout(std::time::Duration::from_secs(1), shared.events().next())
      .await
      .expect("fresh view stalled after factory panic");
    assert_eq!(restarted, Some(Ok(1u8)));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
  }

  // Needs OS threads, which the browser WASM probe has neither at runtime nor
  // in its Tokio features.
  #[cfg(not(target_family = "wasm"))]
  #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
  async fn views_join_while_the_factory_runs_outside_the_lock() {
    let opens = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(std::sync::Barrier::new(2));
    let release = Arc::new(std::sync::Barrier::new(2));
    let shared = Shared::new(
      {
        let (opens, entered, release) = (opens.clone(), entered.clone(), release.clone());
        move || {
          if opens.fetch_add(1, Ordering::SeqCst) == 0 {
            entered.wait();
            release.wait();
          }
          Box::pin(stream::iter([Ok::<u8, ()>(7)])) as BoxStream<_>
        }
      },
      ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();
    let handle = tokio::runtime::Handle::current();
    let starter = {
      let shared = shared.clone();
      std::thread::spawn(move || handle.block_on(shared.events().next()))
    };
    let waiter = Arc::clone(&entered);
    tokio::task::spawn_blocking(move || waiter.wait())
      .await
      .unwrap();
    // While the factory runs, one view joins and stays; another joins and leaves.
    let joining = tokio::task::spawn_blocking({
      let shared = shared.clone();
      move || {
        let mut leaving = shared.events();
        let mut joiner = shared.events();
        let polled = (joiner.next().now_or_never(), leaving.next().now_or_never());
        (joiner, polled)
      }
    });
    let joined = tokio::time::timeout(std::time::Duration::from_secs(1), joining).await;
    tokio::task::spawn_blocking(move || release.wait())
      .await
      .unwrap();
    let (mut joiner, polled) = joined.expect("join blocked on the factory").unwrap();
    assert_eq!(polled, (None, None));
    assert_eq!(starter.join().unwrap(), Some(Ok(7u8)));
    assert_eq!(joiner.next().await, Some(Ok(7)));
    assert_eq!(opens.load(Ordering::SeqCst), 1);
    drop(joiner);
    // Every view left, so the next demand starts a fresh generation.
    assert_eq!(shared.events().next().await, Some(Ok(7)));
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn replay_latest_is_ref_counted_atomic_and_resets() {
    let opens = Arc::new(AtomicUsize::new(0));
    let sender = Arc::new(std::sync::Mutex::new(None));
    let observed_opens = Arc::clone(&opens);
    let observed_sender = Arc::clone(&sender);
    let shared: Shared<u8, &'static str> = Shared::new(
      move || {
        observed_opens.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Result<u8, &'static str>>();
        *observed_sender.lock().unwrap() = Some(tx);
        Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(rx)) as BoxStream<_>
      },
      ShareConfig::new(8)
        .with_replay_latest()
        .with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();

    let mut first = shared.events();
    assert!(first.next().now_or_never().is_none());
    assert_eq!(opens.load(Ordering::SeqCst), 1);
    sender
      .lock()
      .unwrap()
      .as_ref()
      .unwrap()
      .send(Ok::<u8, &'static str>(7))
      .unwrap();
    assert_eq!(first.next().await, Some(Ok(7)));

    let mut joining = shared.events();
    assert_eq!(joining.next().now_or_never(), Some(Some(Ok(7))));

    drop(first);
    drop(joining);
    tokio::task::yield_now().await;
    let mut replacement = shared.events();
    assert!(replacement.next().now_or_never().is_none());
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn final_view_immediate_reset_drops_session_tree_once() {
    struct Session(Arc<AtomicUsize>);
    impl Drop for Session {
      fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
      }
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&drops);
    let shared = Shared::new(
      move || {
        let session = Session(Arc::clone(&observed));
        Box::pin(async_stream::stream! {
          let _session = session;
          std::future::pending::<()>().await;
          yield Ok::<u8, &'static str>(0);
        }) as BoxStream<_>
      },
      ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();
    let mut first = shared.events();
    let mut second = shared.events();
    assert!(first.next().now_or_never().is_none());
    assert!(second.next().now_or_never().is_none());

    drop(first);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(second);
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn terminal_reaches_current_views_before_fresh_generation() {
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&opens);
    let shared = Shared::new(
      move || {
        let generation = observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(stream::iter(if generation == 0 {
          vec![Ok(1), Err("ended")]
        } else {
          vec![Ok(2)]
        })) as BoxStream<_>
      },
      ShareConfig::new(8),
    )
    .unwrap();
    let mut first = shared.events();
    let mut second = shared.events();

    let (left, right) = tokio::join!(first.next(), second.next());
    assert_eq!(left, Some(Ok(1)));
    assert_eq!(right, Some(Ok(1)));
    assert!(matches!(first.next().await, Some(Err(_))));
    assert!(matches!(second.next().await, Some(Err(_))));
    let mut later = shared.events();
    assert_eq!(later.next().await, Some(Ok(2)));
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn terminal_policy_is_independent_from_final_drop_policy() {
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&opens);
    let shared = Shared::new(
      move || {
        observed.fetch_add(1, Ordering::SeqCst);
        Box::pin(stream::iter([Err::<u8, _>("ended")])) as BoxStream<_>
      },
      ShareConfig::new(8)
        .with_error_reset(ResetPolicy::Delayed(std::time::Duration::from_secs(60)))
        .with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();
    let mut first = shared.events();

    assert!(matches!(first.next().await, Some(Err(_))));
    drop(first);
    let mut later = shared.events();
    assert!(matches!(later.next().await, Some(Err(_))));
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }

  #[tokio::test(start_paused = true)]
  async fn stale_terminal_timer_cannot_reset_replacement_generation() {
    let opens = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&opens);
    let shared = Shared::new(
      move || {
        let generation = observed.fetch_add(1, Ordering::SeqCst);
        if generation == 0 {
          Box::pin(stream::iter([Err::<u8, _>("ended")])) as BoxStream<_>
        } else {
          Box::pin(async_stream::stream! {
            std::future::pending::<()>().await;
            yield Ok::<u8, &'static str>(0);
          }) as BoxStream<_>
        }
      },
      ShareConfig::new(8)
        .with_error_reset(ResetPolicy::Delayed(std::time::Duration::from_secs(10)))
        .with_ref_count_reset(ResetPolicy::Immediate),
    )
    .unwrap();
    let mut first = shared.events();
    assert!(matches!(first.next().await, Some(Err(_))));
    drop(first);
    let mut replacement = shared.events();
    assert!(replacement.next().now_or_never().is_none());

    tokio::time::advance(std::time::Duration::from_secs(10)).await;
    tokio::task::yield_now().await;
    let mut sibling = shared.events();
    assert!(sibling.next().now_or_never().is_none());
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }

  fn pending_session(
    opens: Arc<AtomicUsize>,
    drops: Arc<AtomicUsize>,
  ) -> impl Fn() -> BoxStream<Result<u8, &'static str>> + Send + Sync + 'static {
    move || {
      struct Session(Arc<AtomicUsize>);
      impl Drop for Session {
        fn drop(&mut self) {
          self.0.fetch_add(1, Ordering::SeqCst);
        }
      }
      opens.fetch_add(1, Ordering::SeqCst);
      let session = Session(Arc::clone(&drops));
      Box::pin(async_stream::stream! {
        let _session = session;
        std::future::pending::<()>().await;
        yield Ok(0);
      })
    }
  }

  #[tokio::test(start_paused = true)]
  async fn default_keep_alive_closes_after_sixty_seconds() {
    let opens = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let shared = Shared::new(
      pending_session(Arc::clone(&opens), Arc::clone(&drops)),
      ShareConfig::default(),
    )
    .unwrap();
    let mut view = shared.events();
    assert!(view.next().now_or_never().is_none());
    drop(view);

    tokio::time::advance(std::time::Duration::from_secs(59)).await;
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }

  #[tokio::test(start_paused = true)]
  async fn demand_before_keep_alive_deadline_reuses_session() {
    let opens = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let shared = Shared::new(
      pending_session(Arc::clone(&opens), Arc::clone(&drops)),
      ShareConfig::new(8),
    )
    .unwrap();
    let mut first = shared.events();
    assert!(first.next().now_or_never().is_none());
    drop(first);
    tokio::time::advance(std::time::Duration::from_secs(59)).await;

    let mut renewed = shared.events();
    assert!(renewed.next().now_or_never().is_none());
    tokio::time::advance(std::time::Duration::from_secs(2)).await;
    tokio::task::yield_now().await;
    assert_eq!(opens.load(Ordering::SeqCst), 1);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
  }

  #[tokio::test(start_paused = true)]
  async fn keep_alive_of_duration_max_never_resets() {
    let opens = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let never = ResetPolicy::Delayed(std::time::Duration::MAX);
    let shared = Shared::new(
      pending_session(Arc::clone(&opens), Arc::clone(&drops)),
      ShareConfig::new(8).with_ref_count_reset(never),
    )
    .unwrap();
    let mut first = shared.events();
    assert!(first.next().now_or_never().is_none());
    drop(first);
    tokio::time::advance(std::time::Duration::from_secs(86_400 * 365)).await;
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    let mut renewed = shared.events();
    assert!(renewed.next().now_or_never().is_none());
    assert_eq!(opens.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn zero_keep_alive_resets_immediately() {
    let opens = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let shared = Shared::new(
      pending_session(Arc::clone(&opens), Arc::clone(&drops)),
      ShareConfig::new(8).with_ref_count_reset(ResetPolicy::Delayed(std::time::Duration::ZERO)),
    )
    .unwrap();
    let mut first = shared.events();
    assert!(first.next().now_or_never().is_none());
    drop(first);
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);

    let mut replacement = shared.events();
    assert!(replacement.next().now_or_never().is_none());
    assert_eq!(opens.load(Ordering::SeqCst), 2);
  }
}
