//! Lazy, single-consumer operation streams.

use crate::streams::BoxStream;
use futures_util::Stream;
use futures_util::stream::FusedStream;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use crate::streams::operators::SharedOperationSpec;
use crate::streams::share::SourceStatus;

// Before any item reaches downstream, a deadline must still see a failed
// observer. Sequential operators share a slot, replacing it on each attempt.
// A worker may itself observe another source, so it gets a separate slot.
#[derive(Default)]
pub(super) struct DeadlineWatch(Mutex<Option<Arc<dyn SourceStatus>>>);

impl DeadlineWatch {
  pub(super) fn clear(&self) {
    let previous = self.0.lock().unwrap().take();
    drop(previous);
  }

  pub(super) fn observe(&self, status: Arc<dyn SourceStatus>) {
    let previous = self.0.lock().unwrap().replace(status);
    drop(previous);
  }
}

impl SourceStatus for DeadlineWatch {
  fn check(&self) {
    let status = self.0.lock().unwrap().clone();
    if let Some(status) = status {
      status.check();
    }
  }
}

type Activator<T, E, L> = dyn Fn(Option<Arc<DeadlineWatch>>) -> Result<(L, OperationStream<Result<T, E>>), E>
  + Send
  + Sync
  + 'static;

// Only the producer knows whether a value also ends demand. Ordinary streams
// can recover from errors, so their items never imply completion.
#[derive(Clone)]
pub(crate) enum Step<T> {
  More(T),
  // More values are possible, but a background dependency can fail
  // while the caller holds this delivery across a deadline.
  Watching(T, Arc<dyn SourceStatus>),
  Last(T),
  // No further items, but a tap still needs to distinguish EOF from drop.
  Finishing(T, Option<Arc<dyn SourceStatus>>),
}

impl<T> Step<T> {
  pub(super) fn into_value(self) -> T {
    self.into_parts().0
  }

  pub(crate) fn into_parts(self) -> (T, Option<Arc<dyn SourceStatus>>) {
    match self {
      Self::More(value) | Self::Last(value) => (value, None),
      Self::Watching(value, source) => (value, Some(source)),
      Self::Finishing(value, source) => (value, source),
    }
  }
}

enum OperationStream<T> {
  Plain(BoxStream<T>),
  Marked(BoxStream<Step<T>>),
}

impl<T> OperationStream<T> {
  fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Step<T>>> {
    match self {
      Self::Plain(stream) => stream
        .as_mut()
        .poll_next(cx)
        .map(|item| item.map(Step::More)),
      Self::Marked(stream) => stream.as_mut().poll_next(cx),
    }
  }
}

/// An inert, cloneable specification for constructing independent operations.
///
/// Creating, cloning, or dropping a specification does not activate the
/// operation. Each call to [`activate`](Self::activate) creates a fresh,
/// single-consumer [`Operation`], whose resource is acquired on its first poll.
///
/// ```
/// use futures_util::stream;
/// use applecider::streams::{BoxStream, OperationSpec};
///
/// let spec: OperationSpec<u8, (), ()> = OperationSpec::new(|| {
///   let values: BoxStream<Result<u8, ()>> = Box::pin(stream::iter([Ok(1)]));
///   Ok(((), values))
/// });
/// let operation = spec.activate();
/// drop(operation); // The activator was never called.
/// ```
///
/// Ignoring this specification skips its executions.
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// use applecider::streams::OperationSpec;
/// OperationSpec::<u8, (), ()>::new(|| Ok(((), Box::pin(futures_util::stream::empty()))));
/// ```
///
/// Intentional discard remains explicit:
///
/// ```
/// #![deny(unused_must_use)]
/// use applecider::streams::OperationSpec;
/// let _ = OperationSpec::<u8, (), ()>::new(|| Ok(((), Box::pin(futures_util::stream::empty()))));
/// ```
#[must_use = "operation specifications do nothing until activated and polled"]
pub struct OperationSpec<T, E, L> {
  activator: Arc<Activator<T, E, L>>,
}

impl<T, E, L> Clone for OperationSpec<T, E, L> {
  fn clone(&self) -> Self {
    Self {
      activator: Arc::clone(&self.activator),
    }
  }
}

impl<T, E, L> OperationSpec<T, E, L> {
  /// Creates an inert operation specification.
  ///
  /// The activator is called once, and only when the returned operation is
  /// first polled. Its opaque lease is retained until the stream completes or
  /// the operation is dropped.
  pub fn new<A>(activator: A) -> Self
  where
    A: Fn() -> Result<(L, BoxStream<Result<T, E>>), E> + Send + Sync + 'static,
  {
    Self {
      activator: Arc::new(move |_| {
        activator().map(|(lease, stream)| (lease, OperationStream::Plain(stream)))
      }),
    }
  }

  pub(crate) fn from_steps<A>(activator: A) -> Self
  where
    A: Fn() -> Result<(L, BoxStream<Step<Result<T, E>>>), E> + Send + Sync + 'static,
  {
    Self::from_operator(move |_| activator())
  }

  pub(super) fn from_operator<A>(activator: A) -> Self
  where
    A: Fn(Option<Arc<DeadlineWatch>>) -> Result<(L, BoxStream<Step<Result<T, E>>>), E>
      + Send
      + Sync
      + 'static,
  {
    Self {
      activator: Arc::new(move |watch| {
        activator(watch).map(|(lease, stream)| (lease, OperationStream::Marked(stream)))
      }),
    }
  }

  /// Constructs a fresh single-consumer operation without acquiring its lease.
  pub fn activate(&self) -> Operation<T, E, L> {
    self.activate_under(None)
  }

  pub(super) fn activate_under(&self, watch: Option<Arc<DeadlineWatch>>) -> Operation<T, E, L> {
    Operation {
      state: OperationState::Unactivated(Some(Arc::clone(&self.activator)), watch),
    }
  }

  /// Applies one deadline to each fresh execution of this specification.
  ///
  /// The deadline starts when the wrapper is first polled, not when it is
  /// constructed, and values emitted by the child do not reset it.
  /// A zero duration is allowed; a ready child may yield before the runtime's
  /// timer first reports readiness.
  pub fn timeout(self, duration: Duration, timeout_error: E) -> OperationSpec<T, E, ()>
  where
    T: Send + 'static,
    E: Clone + Send + 'static,
    L: Send + 'static,
  {
    crate::streams::operators::factory_timeout(self, duration, timeout_error)
  }

  /// Reconstructs a fresh execution after selected errors.
  ///
  /// `retries` counts additional executions after the initial one. Values
  /// emitted before a retryable error remain observable.
  pub fn retry<P>(self, retries: usize, retryable: P) -> OperationSpec<T, E, ()>
  where
    T: Send + 'static,
    E: Send + 'static,
    L: Send + 'static,
    P: Fn(&E) -> bool + Send + Sync + 'static,
  {
    crate::streams::operators::factory_retry(self, retries, retryable)
  }

  /// Repeats a normally completed execution `repeats` additional times.
  pub fn repeat(self, repeats: usize) -> OperationSpec<T, E, ()>
  where
    T: Send + 'static,
    E: Send + 'static,
    L: Send + 'static,
  {
    crate::streams::operators::factory_repeat(self, repeats)
  }

  /// Observes each execution's values, completion, and cancellation.
  pub fn tap<N, C, X>(self, on_next: N, on_complete: C, on_cancel: X) -> OperationSpec<T, E, ()>
  where
    T: Send + 'static,
    E: Send + 'static,
    L: Send + 'static,
    N: Fn(&Result<T, E>) + Send + Sync + 'static,
    C: Fn() + Send + Sync + 'static,
    X: Fn() + Send + Sync + 'static,
  {
    crate::streams::operators::factory_tap(self, on_next, on_complete, on_cancel)
  }

  /// Shares one bounded child execution while subscriber demand overlaps.
  ///
  /// # Panics
  ///
  /// Panics unless `capacity` is in 1..=[`crate::streams::Capacity::MAX_CHANNEL`].
  pub fn share(self, capacity: usize) -> SharedOperationSpec<T, E>
  where
    T: Clone + Send + 'static,
    E: Clone + Send + 'static,
    L: Send + 'static,
  {
    SharedOperationSpec::new(self, capacity)
  }

  /// Completes an execution when a condition observing the same shared source
  /// emits its first successful item.
  ///
  /// The condition may consume ahead of downstream. Completion does not drain
  /// that buffered prefix. A final downstream item ends the operation without
  /// another condition poll. See [`crate::streams::factory_complete_when`] for
  /// polling order and source cancellation.
  ///
  /// # Panics
  ///
  /// First poll requires a Tokio runtime. Polling for source completion
  /// propagates source task panics and panics if its runtime shut down
  /// while the source was active.
  pub fn complete_when<C, S, Signal>(
    self,
    condition: C,
  ) -> OperationSpec<T, crate::streams::ShareError<E>, ()>
  where
    T: Clone + Send + 'static,
    E: Clone + Send + 'static,
    L: Send + 'static,
    C: Fn(crate::streams::SharedView<T, E>) -> S + Send + Sync + 'static,
    S: Stream<Item = Result<Signal, crate::streams::ShareError<E>>> + Send + 'static,
    Signal: Send + 'static,
  {
    crate::streams::operators::factory_complete_when(self, condition)
  }
}

/// A lazy, single-consumer operation stream.
///
/// Operations deliberately do not implement `Clone`. Repeating work requires
/// activating an [`OperationSpec`] again, which creates independent demand.
/// Dropping an unpolled operation never calls its activator. Dropping an active
/// operation drops its owned stream and lease. Any cleanup scheduled by those
/// resources follows their own contracts; dropping does not await it.
///
/// Poll the operation to execute it, or explicitly discard it.
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// use applecider::streams::OperationSpec;
/// let spec = OperationSpec::<u8, (), ()>::new(|| Ok(((), Box::pin(futures_util::stream::empty()))));
/// spec.activate();
/// ```
///
/// Intentional discard remains explicit:
///
/// ```
/// #![deny(unused_must_use)]
/// use applecider::streams::OperationSpec;
/// let spec = OperationSpec::<u8, (), ()>::new(|| Ok(((), Box::pin(futures_util::stream::empty()))));
/// let _ = spec.activate();
/// ```
#[must_use = "operations do nothing until polled"]
pub struct Operation<T, E, L> {
  state: OperationState<T, E, L>,
}

enum OperationState<T, E, L> {
  Unactivated(Option<Arc<Activator<T, E, L>>>, Option<Arc<DeadlineWatch>>),
  Active {
    _lease: L,
    finishing: bool,
    source: Option<Arc<dyn SourceStatus>>,
    stream: OperationStream<Result<T, E>>,
  },
  Terminated,
}

// Inline values and leases are never pinned. The inner stream stays pinned
// in its own allocation when this wrapper moves.
impl<T, E, L> Unpin for Operation<T, E, L> {}

impl<T, E, L> Operation<T, E, L> {
  pub(crate) fn has_final_item(&self) -> bool {
    matches!(
      self.state,
      OperationState::Terminated
        | OperationState::Active {
          finishing: true,
          ..
        }
    )
  }

  // Retry and repeat terminate on errors even from recoverable streams.
  // Release such a source before calling user policy. Preserve pending EOF
  // callbacks when the producer already marked the error as its final item.
  pub(super) fn stop_on_error(&mut self) {
    if !self.has_final_item() {
      self.state = OperationState::Terminated;
    }
  }

  // Capture delivery status in the same poll as the item, before a merge
  // or broadcast can separate it from the producing operation.
  pub(crate) fn deliveries<D>(
    mut self,
    deliver: impl Fn(&Self, Result<T, E>) -> D,
  ) -> impl Stream<Item = D> {
    use futures_util::StreamExt;
    async_stream::stream! {
      while let Some(item) = self.next().await {
        yield deliver(&self, item);
      }
    }
  }

  pub(super) fn source_status(&self) -> Option<&Arc<dyn SourceStatus>> {
    match &self.state {
      OperationState::Active { source, .. } => source.as_ref(),
      _ => None,
    }
  }

  pub(crate) fn forward_step<U>(&self, item: U) -> Step<U> {
    if self.is_terminated() {
      Step::Last(item)
    } else if self.has_final_item() {
      Step::Finishing(item, self.source_status().cloned())
    } else {
      self.more_step(item)
    }
  }

  // Repeat changes whether this delivery ends demand, never its dependencies.
  pub(super) fn more_step<U>(&self, item: U) -> Step<U> {
    if let Some(source) = self.source_status() {
      Step::Watching(item, Arc::clone(source))
    } else {
      Step::More(item)
    }
  }
}

impl<T, E, L> Stream for Operation<T, E, L> {
  type Item = Result<T, E>;

  fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    let this = self.get_mut();

    loop {
      match &mut this.state {
        OperationState::Unactivated(activator, watch) => {
          let activator = activator
            .take()
            .expect("an unactivated operation retains its activator");
          this.state = match activator(watch.take()) {
            Ok((lease, stream)) => OperationState::Active {
              _lease: lease,
              finishing: false,
              source: None,
              stream,
            },
            Err(error) => {
              this.state = OperationState::Terminated;
              return Poll::Ready(Some(Err(error)));
            }
          };
        }
        OperationState::Active {
          stream,
          finishing,
          source,
          ..
        } => match stream.poll_next(cx) {
          Poll::Ready(Some(Step::Finishing(item, status))) => {
            *source = status;
            *finishing = true;
            return Poll::Ready(Some(item));
          }
          Poll::Ready(Some(Step::Last(item))) => {
            this.state = OperationState::Terminated;
            return Poll::Ready(Some(item));
          }
          Poll::Ready(None) => {
            this.state = OperationState::Terminated;
            return Poll::Ready(None);
          }
          Poll::Ready(Some(Step::Watching(item, status))) => {
            *source = Some(status);
            return Poll::Ready(Some(item));
          }
          Poll::Ready(Some(Step::More(item))) => {
            *source = None;
            return Poll::Ready(Some(item));
          }
          Poll::Pending => return Poll::Pending,
        },
        OperationState::Terminated => return Poll::Ready(None),
      }
    }
  }
}

impl<T, E, L> FusedStream for Operation<T, E, L> {
  fn is_terminated(&self) -> bool {
    matches!(self.state, OperationState::Terminated)
  }
}

#[cfg(test)]
mod tests {
  use super::{OperationSpec, OperationState};
  use futures_util::stream::FusedStream;
  use futures_util::{FutureExt, StreamExt, stream};
  use std::marker::PhantomPinned;
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};

  struct Lease(Arc<AtomicUsize>);

  impl Drop for Lease {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn specification(
    acquisitions: Arc<AtomicUsize>,
    releases: Arc<AtomicUsize>,
  ) -> OperationSpec<u8, &'static str, Lease> {
    OperationSpec::new(move || {
      acquisitions.fetch_add(1, Ordering::SeqCst);
      Ok((
        Lease(Arc::clone(&releases)),
        Box::pin(stream::iter([Ok(1), Ok(2)])),
      ))
    })
  }

  #[test]
  fn construction_cloning_and_unpolled_drop_are_inert() {
    let acquisitions = Arc::new(AtomicUsize::new(0));
    let releases = Arc::new(AtomicUsize::new(0));
    let spec = specification(Arc::clone(&acquisitions), Arc::clone(&releases));
    let clone = spec.clone();
    drop(spec.activate());
    drop(spec);
    drop(clone);

    assert_eq!(acquisitions.load(Ordering::SeqCst), 0);
    assert_eq!(releases.load(Ordering::SeqCst), 0);
  }

  #[tokio::test]
  async fn cloned_specifications_create_independent_operations() {
    let acquisitions = Arc::new(AtomicUsize::new(0));
    let releases = Arc::new(AtomicUsize::new(0));
    let spec = specification(Arc::clone(&acquisitions), Arc::clone(&releases));
    let mut first = spec.activate();
    let mut second = spec.clone().activate();

    assert_eq!(first.next().await, Some(Ok(1)));
    assert_eq!(second.next().await, Some(Ok(1)));
    assert_eq!(acquisitions.load(Ordering::SeqCst), 2);
    drop(first);
    drop(second);
    assert_eq!(releases.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn completion_releases_once_and_permanently_fuses() {
    let acquisitions = Arc::new(AtomicUsize::new(0));
    let releases = Arc::new(AtomicUsize::new(0));
    let mut operation = specification(Arc::clone(&acquisitions), Arc::clone(&releases)).activate();

    assert_eq!(operation.next().await, Some(Ok(1)));
    assert_eq!(operation.next().await, Some(Ok(2)));
    assert_eq!(operation.next().await, None);
    assert!(operation.is_terminated());
    assert_eq!(operation.next().await, None);
    assert_eq!(acquisitions.load(Ordering::SeqCst), 1);
    assert_eq!(releases.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn non_unpin_items_errors_and_leases_complete_and_release() {
    let releases = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&releases);
    let spec = OperationSpec::new(move || {
      Ok((
        (Lease(Arc::clone(&observed)), PhantomPinned),
        Box::pin(stream::iter([Ok(PhantomPinned), Err(PhantomPinned)])),
      ))
    });
    let mut operation = std::pin::pin!(spec.activate());

    assert_eq!(operation.next().await, Some(Ok(PhantomPinned)));
    assert_eq!(operation.next().await, Some(Err(PhantomPinned)));
    assert_eq!(releases.load(Ordering::SeqCst), 0);
    assert_eq!(operation.next().await, None);
    assert!(operation.is_terminated());
    assert_eq!(releases.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn moving_active_operation_keeps_child_pinned_and_releases_lease() {
    let releases = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&releases);
    let spec = OperationSpec::new(move || {
      Ok((
        (Lease(Arc::clone(&observed)), PhantomPinned),
        Box::pin(async_stream::stream! {
          let marker = 7_u8;
          let borrowed = &marker;
          let address = std::ptr::from_ref(borrowed) as usize;
          yield Ok::<_, PhantomPinned>((address, PhantomPinned));
          assert_eq!(std::ptr::from_ref(&marker) as usize, address);
          tokio::task::yield_now().await;
          assert_eq!(*borrowed, 7);
          yield Ok((std::ptr::from_ref(&marker) as usize, PhantomPinned));
        }),
      ))
    });
    let mut operations = [spec.activate(), spec.activate()];
    let original_address = std::ptr::from_ref(&operations[0]);
    let child_address = operations[0].next().await.unwrap().unwrap();

    operations.swap(0, 1);
    assert_ne!(original_address, std::ptr::from_ref(&operations[1]));
    assert!(operations[1].next().now_or_never().is_none());
    operations.swap(0, 1);
    assert_eq!(releases.load(Ordering::SeqCst), 0);
    assert_eq!(operations[0].next().await, Some(Ok(child_address)));
    assert_eq!(operations[0].next().await, None);
    assert!(operations[0].is_terminated());
    drop(operations);
    assert_eq!(releases.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn non_unpin_activation_error_is_emitted_once_then_fused() {
    let spec: OperationSpec<PhantomPinned, PhantomPinned, PhantomPinned> =
      OperationSpec::new(|| Err(PhantomPinned));
    let mut operation = std::pin::pin!(spec.activate());

    assert_eq!(operation.next().await, Some(Err(PhantomPinned)));
    assert!(operation.is_terminated());
    assert_eq!(operation.next().await, None);
  }

  #[tokio::test]
  async fn activation_failure_is_emitted_once_then_fused() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&attempts);
    let spec: OperationSpec<(), &'static str, ()> = OperationSpec::new(move || {
      observed.fetch_add(1, Ordering::SeqCst);
      Err("unavailable")
    });
    let mut operation = spec.activate();

    assert_eq!(operation.next().await, Some(Err("unavailable")));
    assert!(matches!(operation.state, OperationState::Terminated));
    assert_eq!(operation.next().await, None);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
  }
}
