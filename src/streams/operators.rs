//! Stream operators — the transformations rxjs gives you as pipeable operators.
//!
//! `futures_util::StreamExt` already covers the pointwise ones: `map`, `filter`,
//! `take_while`, `scan`, `chain`, `fold`. What it does not cover is the family
//! that depends on *time* and on values from more than one source. Those are
//! here, as free functions taking their sources by value.
//!
//! Two of them ([`share`] and [`share_replay`]) return a driver alongside their
//! result. That is the cold/hot distinction made concrete: rxjs `share()` is
//! free because an `Observable` is a cold factory the operator can subscribe to
//! itself. A Rust `Stream` is inert and single-consumer, so turning one into a
//! shared source means *someone* has to poll it — and this crate never decides
//! that for you.

use super::operation::DeadlineWatch;
use super::share::SourceStatus;
use super::{
  BoxStream, Capacity, Driver, Multicast, OperationSpec, Replay, ResetPolicy, ShareConfig,
  ShareError, Shared, SharedView, Step, StreamError,
};
use async_stream::stream;
use futures_util::{FutureExt, Stream, StreamExt, pin_mut, stream::iter};
use lru::LruCache;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio_stream::StreamMap;

/// Shares one operation activation with a completion observer.
///
/// On first poll, the condition's bounded view subscribes to this activation
/// without replay. Only downstream owns the source task. Completion or drop
/// requests cancellation even if a worker retains the view. The runtime
/// releases the source lease when it processes cancellation.
///
/// The first condition signal ends the operation after forwarding at most one
/// ready downstream item. A condition error ends it with that error. An empty
/// condition leaves the source running. The observer can consume ahead of
/// downstream, so a signal can cut off a buffered prefix.
///
/// Downstream has priority until its first value, then the condition has
/// priority. Once downstream delivers a final item, the operation ends without
/// polling the condition again. A callback on that item may never run and
/// cannot append an error after the final result.
///
/// # Panics
///
/// First poll requires a Tokio runtime. Keep it alive until the operation
/// ends or is dropped. Before reporting normal source completion, downstream
/// resumes any source task panic or panics if the runtime cancelled the task.
/// An early condition signal can still stop a live source without waiting.
pub fn factory_complete_when<T, E, L, C, S, Signal>(
  factory: OperationSpec<T, E, L>,
  condition: C,
) -> OperationSpec<T, ShareError<E>, ()>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
  L: Send + 'static,
  C: Fn(SharedView<T, E>) -> S + Send + Sync + 'static,
  S: Stream<Item = Result<Signal, ShareError<E>>> + Send + 'static,
  Signal: Send + 'static,
{
  use futures_util::future::Either::{Left, Right};

  OperationSpec::from_operator(move |watch| {
    let inner = watch.as_ref().map(|_| Arc::default());
    let source = factory
      .activate_under(inner.clone())
      .deliveries(|child, item| item.map(|value| child.forward_step(value)));
    let (mut downstream, completion) = super::share::observe(source, &condition);
    if let (Some(watch), Some(inner)) = (watch, inner) {
      watch.observe(downstream.status(Some(inner)));
    }
    let mut completion = Box::pin(completion);
    let values = stream! {
      let mut completion_open = true;
      let mut downstream_has_progressed = false;
      let last = loop {
        let next = if downstream_has_progressed {
          tokio::select! {
            biased;
            item = completion.next(), if completion_open => Left(item),
            item = downstream.next() => Right(item),
          }
        } else {
          tokio::select! {
            biased;
            item = downstream.next() => Right(item),
            item = completion.next(), if completion_open => Left(item),
          }
        };
        match next {
          Left(Some(Ok(_))) => break downstream.next().now_or_never().flatten(),
          Left(Some(Err(error))) => break Some(Err(error)),
          Left(None) => completion_open = false,
          Right(Some(Ok(Step::More(value)))) => {
            downstream_has_progressed = true;
            yield Step::Watching(Ok(value), downstream.status(None));
          }
          Right(Some(Ok(Step::Watching(value, status)))) => {
            downstream_has_progressed = true;
            yield Step::Watching(Ok(value), downstream.status(Some(status)));
          }
          Right(last) => break last,
        }
      };
      drop(completion);
      // A condition can signal on observer EOF with values still queued.
      // Only cut off a live, unfinished source without checking its outcome.
      let closed = downstream.is_ending();
      match last {
        Some(Err(error)) => { yield Step::Last(Err(error)); return; }
        Some(Ok(Step::More(value) | Step::Watching(value, _))) if !closed => { yield Step::Last(Ok(value)); return; }
        None if !closed => return,
        // Deliver the final value now. A tap can still panic in its EOF
        // callback, so check the task before repeat can restart.
        Some(Ok(step)) => {
          let (value, source) = step.into_parts();
          yield Step::Finishing(Ok(value), Some(downstream.status(source)));
        }
        None => {}
      }
      downstream.join().await;
    };
    Ok(((), Box::pin(values)))
  })
}

/// A value emitted by a keyed child stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tagged<K, T> {
  /// The identity of the child that emitted [`value`](Self::value).
  pub key: K,
  /// The child stream's original value.
  pub value: T,
}

/// Dynamically merges keyed child streams in observed readiness order.
///
/// Each child's internal order is preserved. Replacing or removing a key drops
/// its previous child synchronously, and dropping the merge drops every
/// remaining child.
pub struct TaggedMerge<K, T> {
  children: StreamMap<K, BoxStream<T>>,
}

impl<K, T> TaggedMerge<K, T>
where
  K: Eq + Hash,
{
  /// Creates an empty keyed merge.
  pub fn new() -> Self {
    Self {
      children: StreamMap::new(),
    }
  }

  /// Inserts a child stream, synchronously dropping a previous child at `key`.
  pub fn insert<S>(&mut self, key: K, stream: S)
  where
    S: Stream<Item = T> + Send + 'static,
  {
    let _ = self.children.insert(key, Box::pin(stream));
  }

  /// Removes and drops the child at `key`, returning whether one was present.
  pub fn remove(&mut self, key: &K) -> bool {
    self.children.remove(key).is_some()
  }

  /// Returns whether there are no active child streams.
  pub fn is_empty(&self) -> bool {
    self.children.is_empty()
  }
}

impl<K, T> Default for TaggedMerge<K, T>
where
  K: Eq + Hash,
{
  fn default() -> Self {
    Self::new()
  }
}

impl<K, T> Stream for TaggedMerge<K, T>
where
  K: Clone + Eq + Hash + Unpin,
{
  type Item = Tagged<K, T>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    let this = self.as_mut().get_mut();
    match Pin::new(&mut this.children).poll_next(cx) {
      Poll::Ready(Some((key, value))) => Poll::Ready(Some(Tagged { key, value })),
      Poll::Ready(None) => Poll::Ready(None),
      Poll::Pending => Poll::Pending,
    }
  }
}

/// Suppresses repeated caller-selected keys with activation-local bounded LRU
/// state while forwarding items without an extracted key unchanged.
pub fn dedup_lru_by<S, K, F>(
  source: S,
  capacity: Capacity,
  mut extract: F,
) -> impl Stream<Item = S::Item>
where
  S: Stream,
  K: Eq + Hash,
  F: FnMut(&S::Item) -> Option<K>,
{
  stream! {
    let mut source = Box::pin(source);
    // `sparse` grows per key up to the bound instead of reserving it up front.
    let mut seen = LruCache::sparse(
      NonZeroUsize::new(capacity.get()).expect("Capacity is validated non-zero"),
    );
    while let Some(item) = source.next().await {
      match extract(&item) {
        Some(key) if seen.get(&key).is_some() => {}
        Some(key) => {
          seen.put(key, ());
          yield item;
        }
        None => yield item,
      }
    }
  }
}

/// Applies an activation-scoped deadline to an operation factory.
///
/// The timer starts on first poll and does not reset after child values.
/// Zero duration is allowed; a ready child can yield before the runtime timer
/// reports readiness. Timeout drops the child before emitting `timeout_error`.
pub fn factory_timeout<T, E, L>(
  factory: OperationSpec<T, E, L>,
  duration: Duration,
  timeout_error: E,
) -> OperationSpec<T, E, ()>
where
  T: Send + 'static,
  E: Clone + Send + 'static,
  L: Send + 'static,
{
  let timeout_error = Arc::new(std::sync::Mutex::new(timeout_error));
  OperationSpec::from_operator(move |watch| {
    let watch = watch.unwrap_or_default();
    let mut child = Box::pin(factory.activate_under(Some(watch.clone())));
    let error = timeout_error
      .lock()
      .expect("timeout error poisoned")
      .clone();
    let values = stream! {
      let expires = super::deadline_after(duration);
      let deadline = async {
        if duration.is_zero() {
          tokio::time::sleep_until(expires).await;
        } else {
          super::wait_until(expires).await;
        }
      };
      tokio::pin!(deadline);
      loop {
        tokio::select! {
          biased;
          _ = &mut deadline, if !child.has_final_item() => {
            // Never turn a known task failure into a retryable timeout.
            watch.check();
            if let Some(source) = child.source_status() {
              source.check();
            }
            drop(child);
            yield Step::Last(Err(error));
            return;
          }
          item = child.next() => match item {
            Some(item) => yield child.forward_step(item),
            None => return,
          }
        }
      }
    };
    Ok(((), Box::pin(values)))
  })
}

// An outer deadline can still hold the last delivery while the next
// attempt is pending. Retire its dependency only on an actual restart.
// Unwinding must leave the failure visible to enclosing observers.
#[derive(Default)]
struct Attempt(Option<Arc<AtomicBool>>);

struct AttemptStatus {
  retired: Arc<AtomicBool>,
  source: Arc<dyn SourceStatus>,
}

impl SourceStatus for AttemptStatus {
  fn check(&self) {
    if !self.retired.load(Ordering::Acquire) {
      self.source.check();
    }
  }
}

impl Attempt {
  fn track<T>(&mut self, step: Step<T>) -> Step<T> {
    let Step::Watching(value, source) = step else {
      return step;
    };
    let retired = self.0.get_or_insert_with(Arc::default).clone();
    Step::Watching(value, Arc::new(AttemptStatus { retired, source }))
  }

  fn retire(self, watch: &Option<Arc<DeadlineWatch>>) {
    if let Some(retired) = self.0 {
      retired.store(true, Ordering::Release);
    }
    if let Some(watch) = watch {
      watch.clear();
    }
  }
}

/// Retries selected failures by activating wholly fresh child executions.
pub fn factory_retry<T, E, L, P>(
  factory: OperationSpec<T, E, L>,
  retries: usize,
  retryable: P,
) -> OperationSpec<T, E, ()>
where
  T: Send + 'static,
  E: Send + 'static,
  L: Send + 'static,
  P: Fn(&E) -> bool + Send + Sync + 'static,
{
  let retryable = Arc::new(retryable);
  OperationSpec::from_operator(move |watch| {
    let factory = factory.clone();
    let retryable = Arc::clone(&retryable);
    let values = stream! {
      let mut remaining = retries;
      'attempt: loop {
        let mut child = factory.activate_under(watch.clone());
        let mut attempt = Attempt::default();
        while let Some(item) = child.next().await {
          if let Err(error) = &item {
            child.stop_on_error();
            if remaining > 0 && retryable(error) {
              remaining -= 1;
              attempt.retire(&watch);
              continue 'attempt;
            }
          }
          let step = child.forward_step(item);
          yield if remaining > 0 { attempt.track(step) } else { step };
        }
        return;
      }
    };
    Ok(((), Box::pin(values)))
  })
}

/// Repeats normal completion by activating fresh child executions.
pub fn factory_repeat<T, E, L>(
  factory: OperationSpec<T, E, L>,
  repeats: usize,
) -> OperationSpec<T, E, ()>
where
  T: Send + 'static,
  E: Send + 'static,
  L: Send + 'static,
{
  OperationSpec::from_operator(move |watch| {
    let factory = factory.clone();
    let values = stream! {
      let mut remaining = repeats;
      loop {
        let mut child = factory.activate_under(watch.clone());
        let mut attempt = Attempt::default();
        while let Some(item) = child.next().await {
          if item.is_err() {
            child.stop_on_error();
            remaining = 0;
          }
          if remaining == 0 {
            yield child.forward_step(item);
          } else {
            yield attempt.track(child.more_step(item));
          }
        }
        if remaining == 0 {
          return;
        }
        attempt.retire(&watch);
        remaining -= 1;
      }
    };
    Ok(((), Box::pin(values)))
  })
}

/// Applies lifecycle taps independently to every factory activation.
pub fn factory_tap<T, E, L, N, C, X>(
  factory: OperationSpec<T, E, L>,
  on_next: N,
  on_complete: C,
  on_cancel: X,
) -> OperationSpec<T, E, ()>
where
  T: Send + 'static,
  E: Send + 'static,
  L: Send + 'static,
  N: Fn(&Result<T, E>) + Send + Sync + 'static,
  C: Fn() + Send + Sync + 'static,
  X: Fn() + Send + Sync + 'static,
{
  let on_next = Arc::new(on_next);
  let on_complete = Arc::new(on_complete);
  let on_cancel = Arc::new(on_cancel);
  OperationSpec::from_operator(move |watch| {
    let next = Arc::clone(&on_next);
    let complete = Arc::clone(&on_complete);
    let cancel = Arc::clone(&on_cancel);
    let mut tapped = tap(
      factory.activate_under(watch),
      move |item| next(item),
      move || complete(),
      move || cancel(),
    );
    let values = stream! {
      while let Some(value) = tapped.next().await {
        if tapped.source.has_final_item() {
          yield Step::Finishing(value, tapped.source.source_status().cloned());
        } else {
          yield tapped.source.forward_step(value);
        }
      }
    };
    Ok(((), Box::pin(values)))
  })
}

/// Inert bounded sharing for an [`OperationSpec`].
///
/// Dropping the final active view requests immediate source-task cancellation.
/// The runtime may finish releasing that task's resources later.
///
/// Poll an activated view to execute the shared specification.
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// use applecider::streams::OperationSpec;
/// let spec = OperationSpec::<u8, (), ()>::new(|| Ok(((), Box::pin(futures_util::stream::empty()))));
/// spec.share(1);
/// ```
///
/// Intentional discard remains explicit:
///
/// ```
/// #![deny(unused_must_use)]
/// use applecider::streams::OperationSpec;
/// let spec = OperationSpec::<u8, (), ()>::new(|| Ok(((), Box::pin(futures_util::stream::empty()))));
/// let _ = spec.share(1);
/// ```
#[derive(Clone)]
#[must_use = "shared operation specifications do nothing until an activated view is polled"]
pub struct SharedOperationSpec<T: Clone + Send + 'static, E: Clone + Send + 'static> {
  inner: Shared<T, E>,
}

impl<T, E> SharedOperationSpec<T, E>
where
  T: Clone + Send + 'static,
  E: Clone + Send + 'static,
{
  pub(crate) fn new<L>(factory: OperationSpec<T, E, L>, capacity: usize) -> Self
  where
    L: Send + 'static,
  {
    let config = ShareConfig::new(capacity)
      .with_error_reset(ResetPolicy::Immediate)
      .with_complete_reset(ResetPolicy::Immediate)
      .with_ref_count_reset(ResetPolicy::Immediate);
    let inner =
      Shared::new(move || Box::pin(factory.activate()), config).expect("validated share capacity");
    Self { inner }
  }

  /// Opens an inert view which joins or starts the current child on first poll.
  pub fn activate(&self) -> SharedView<T, E> {
    self.inner.events()
  }
}

/// Transparently observes values and terminal lifecycle without changing them.
pub fn tap<S, N, C, X>(source: S, on_next: N, on_complete: C, on_cancel: X) -> Tap<S, N, C, X>
where
  S: Stream,
  N: FnMut(&S::Item),
  C: FnMut(),
  X: FnMut(),
{
  Tap {
    source: Box::pin(source),
    on_next,
    on_complete,
    on_cancel,
    terminated: false,
  }
}

/// Stream returned by [`tap`].
///
/// Poll the stream to yield values. Dropping it before completion calls the cancellation callback, even when unpolled.
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// use applecider::streams::tap;
/// tap(futures_util::stream::iter([7]), |_| {}, || {}, || {});
/// ```
///
/// Intentional discard remains explicit:
///
/// ```
/// #![deny(unused_must_use)]
/// use applecider::streams::tap;
/// let _ = tap(futures_util::stream::iter([7]), |_| {}, || {}, || {});
/// ```
#[must_use = "tapped streams yield no values unless polled"]
pub struct Tap<S: Stream, N, C, X: FnMut()> {
  source: Pin<Box<S>>,
  on_next: N,
  on_complete: C,
  on_cancel: X,
  terminated: bool,
}

impl<S, N, C, X> Stream for Tap<S, N, C, X>
where
  S: Stream,
  N: FnMut(&S::Item) + Unpin,
  C: FnMut() + Unpin,
  X: FnMut() + Unpin,
{
  type Item = S::Item;

  fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    let this = self.get_mut();
    match this.source.as_mut().poll_next(cx) {
      Poll::Ready(Some(value)) => {
        (this.on_next)(&value);
        Poll::Ready(Some(value))
      }
      Poll::Ready(None) => {
        if !this.terminated {
          this.terminated = true;
          (this.on_complete)();
        }
        Poll::Ready(None)
      }
      Poll::Pending => Poll::Pending,
    }
  }
}

impl<S, N, C, X> Drop for Tap<S, N, C, X>
where
  S: Stream,
  X: FnMut(),
{
  fn drop(&mut self) {
    if !self.terminated {
      (self.on_cancel)();
    }
  }
}

/// Emits `value`, then everything `source` emits.
///
/// rxjs `startWith`.
pub fn start_with<S>(source: S, value: S::Item) -> impl Stream<Item = S::Item>
where
  S: Stream,
{
  iter(std::iter::once(value)).chain(source)
}

/// Drops any value equal to the one immediately before it.
///
/// rxjs `distinctUntilChanged`. Note this only suppresses *consecutive*
/// duplicates; a value that reappears after a different one is emitted again.
pub fn distinct_until_changed<S>(source: S) -> impl Stream<Item = S::Item>
where
  S: Stream,
  S::Item: Clone + PartialEq,
{
  stream! {
    pin_mut!(source);
    let mut previous: Option<S::Item> = None;
    while let Some(value) = source.next().await {
      if previous.as_ref() == Some(&value) {
        continue;
      }
      previous = Some(value.clone());
      yield value;
    }
  }
}

/// Pairs the newest value from each source, emitting whenever either advances.
///
/// rxjs `combineLatest`. Nothing is emitted until *both* sources have produced
/// a value; after that every advance on either side emits a fresh pair. The
/// result completes once both sources have.
pub fn combine_latest<A, B>(left: A, right: B) -> impl Stream<Item = (A::Item, B::Item)>
where
  A: Stream,
  A::Item: Clone,
  B: Stream,
  B::Item: Clone,
{
  stream! {
    pin_mut!(left);
    pin_mut!(right);
    let (mut newest_left, mut newest_right) = (None, None);
    let (mut left_done, mut right_done) = (false, false);

    loop {
      let advanced = tokio::select! {
        value = left.next(), if !left_done => match value {
          Some(value) => { newest_left = Some(value); true }
          None => { left_done = true; false }
        },
        value = right.next(), if !right_done => match value {
          Some(value) => { newest_right = Some(value); true }
          None => { right_done = true; false }
        },
        else => break,
      };

      if !advanced {
        continue;
      }
      if let (Some(left), Some(right)) = (&newest_left, &newest_right) {
        yield (left.clone(), right.clone());
      }
    }
  }
}

/// Emits each `source` value paired with the newest value seen from `other`.
///
/// rxjs `withLatestFrom`. Unlike [`combine_latest`] this is asymmetric: `other`
/// advancing never emits on its own, it only updates what the next `source`
/// value will be paired with. Source values arriving before `other` has
/// produced anything are dropped.
///
/// Polling is biased toward `other`, so when values from both are already
/// pending the pair carries the freshest `other` value available.
pub fn with_latest_from<S, O>(source: S, other: O) -> impl Stream<Item = (S::Item, O::Item)>
where
  S: Stream,
  O: Stream,
  O::Item: Clone,
{
  stream! {
    pin_mut!(source);
    pin_mut!(other);
    let mut newest: Option<O::Item> = None;
    let mut other_done = false;

    loop {
      tokio::select! {
        biased;
        value = other.next(), if !other_done => match value {
          Some(value) => newest = Some(value),
          None => other_done = true,
        },
        value = source.next() => match value {
          Some(value) => {
            if let Some(newest) = newest.clone() {
              yield (value, newest);
            }
          }
          None => break,
        },
      }
    }
  }
}

/// Replaces the inner stream every time `source` emits, dropping the old one.
///
/// rxjs `switchMap`. The previous inner stream is dropped the moment a new
/// source value arrives — in Rust that drop *is* the unsubscribe, so any work
/// it owned is cancelled. The result completes when the source has completed
/// and the last inner stream has finished.
pub fn switch_map<S, F, I>(source: S, mut project: F) -> impl Stream<Item = I::Item>
where
  S: Stream,
  F: FnMut(S::Item) -> I,
  I: Stream,
{
  stream! {
    pin_mut!(source);
    let mut inner: Option<Pin<Box<I>>> = None;
    let mut source_done = false;

    loop {
      let Some(current) = inner.as_mut() else {
        if source_done {
          break;
        }
        match source.next().await {
          Some(value) => {
            inner = Some(Box::pin(project(value)));
            continue;
          }
          None => break,
        }
      };

      let (mut switch_to, mut emit, mut inner_done) = (None, None, false);
      tokio::select! {
        biased;
        value = source.next(), if !source_done => match value {
          Some(value) => switch_to = Some(value),
          None => source_done = true,
        },
        item = current.next() => match item {
          Some(item) => emit = Some(item),
          None => inner_done = true,
        },
      }

      if let Some(value) = switch_to {
        // Dropping the old inner stream here is the unsubscribe.
        inner = Some(Box::pin(project(value)));
      } else if inner_done {
        inner = None;
      }
      if let Some(item) = emit {
        yield item;
      }
    }
  }
}

/// Rebuilds the stream from `factory` each time it yields an error.
///
/// rxjs `retry`. rxjs can resubscribe because an `Observable` is a cold
/// factory; a Rust `Stream` is single-use, so the factory has to be explicit.
/// Values already emitted before a failure are *not* replayed. After `attempts`
/// retries are exhausted the final error is emitted and the stream ends.
pub fn retry<F, S, T, E>(mut factory: F, attempts: usize) -> impl Stream<Item = Result<T, E>>
where
  F: FnMut() -> S,
  S: Stream<Item = Result<T, E>>,
{
  stream! {
    let mut remaining = attempts;
    loop {
      let source = factory();
      pin_mut!(source);
      let mut failure = None;
      while let Some(item) = source.next().await {
        match item {
          Ok(value) => yield Ok(value),
          Err(error) => {
            failure = Some(error);
            break;
          }
        }
      }
      match failure {
        None => return,
        Some(error) => {
          if remaining == 0 {
            yield Err(error);
            return;
          }
          remaining -= 1;
        }
      }
    }
  }
}

/// Turns one inert stream into a shared `Multicast` and the driver feeding it.
///
/// rxjs `share`. Spawning or awaiting the returned [`Driver`] is what starts the
/// work; until then the source is not polled and subscribers see nothing. The
/// driver finishes when the source completes.
///
/// # Panics
///
/// Panics unless `capacity` is in 1..=[`crate::streams::Capacity::MAX_CHANNEL`].
pub fn share<S>(source: S, capacity: usize) -> (Multicast<S::Item>, Driver)
where
  S: Stream + Send + 'static,
  S::Item: Clone + Send + 'static,
{
  let shared = Multicast::new(capacity);
  let sink = shared.clone();
  let driver: Driver = Box::pin(async move {
    pin_mut!(source);
    while let Some(value) = source.next().await {
      sink.send(value);
    }
    Ok(())
  });
  (shared, driver)
}

/// Turns one inert stream into a shared `Replay` and the driver feeding it.
///
/// rxjs `shareReplay(depth)`. Subscribers joining after the driver has started
/// receive the last `depth` values before continuing live.
///
/// # Panics
///
/// Panics if `depth` is zero or `capacity` is outside
/// 1..=[`crate::streams::Capacity::MAX_CHANNEL`].
pub fn share_replay<S>(source: S, depth: usize, capacity: usize) -> (Replay<S::Item>, Driver)
where
  S: Stream + Send + 'static,
  S::Item: Clone + Send + 'static,
{
  let shared = Replay::new(depth, capacity);
  let sink = shared.clone();
  let driver: Driver = Box::pin(async move {
    pin_mut!(source);
    while let Some(value) = source.next().await {
      sink.send(value);
    }
    Ok(())
  });
  (shared, driver)
}

/// Drops the lag reports from a bounded view, keeping only delivered values.
///
/// Use this only where losing values silently is genuinely acceptable; the
/// point of [`StreamError`] is that it usually is not.
pub fn ignore_lag<S, T>(source: S) -> BoxStream<T>
where
  S: Stream<Item = Result<T, StreamError>> + Send + 'static,
  T: Send + 'static,
{
  Box::pin(source.filter_map(|value| std::future::ready(value.ok())))
}

#[cfg(test)]
mod tests {
  use super::super::Multicast;
  use super::{
    Tagged, TaggedMerge, combine_latest, dedup_lru_by, distinct_until_changed, retry, share,
    share_replay, start_with, switch_map, tap, with_latest_from,
  };
  use futures_util::{FutureExt, Stream, StreamExt, stream::iter};
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use std::time::Duration;
  use tokio::sync::mpsc;
  use tokio_stream::wrappers::ReceiverStream;

  struct Lease(Arc<AtomicUsize>);

  impl Drop for Lease {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn channel<T>() -> (mpsc::Sender<T>, impl Stream<Item = T>) {
    let (tx, rx) = mpsc::channel(16);
    (tx, ReceiverStream::new(rx))
  }

  #[test]
  fn complete_when_runtime_shutdown_cannot_repeat_pending_work() {
    let runtime = || {
      tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
    };
    for repeats in [0, 1] {
      let (started, mut activations) = mpsc::unbounded_channel();
      let mut op = crate::streams::OperationSpec::new(move || {
        started.send(()).unwrap();
        Ok((
          (),
          Box::pin(futures_util::stream::pending::<Result<(), ()>>()),
        ))
      })
      .complete_when(|_| futures_util::stream::pending::<Result<(), _>>())
      .repeat(repeats)
      .activate();

      runtime().block_on(async {
        assert!(op.next().now_or_never().is_none());
        tokio::time::timeout(Duration::from_secs(1), activations.recv())
          .await
          .unwrap()
          .unwrap();
      });
      let result = runtime().block_on(async {
        tokio::time::timeout(Duration::from_secs(1), tokio::spawn(op.collect::<Vec<_>>())).await
      });
      assert!(
        activations.try_recv().is_err(),
        "unexpected second activation"
      );
      let panic = result.unwrap().unwrap_err().into_panic();
      assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"complete_when source runtime shut down")
      );
    }
  }

  #[tokio::test(start_paused = true)]
  async fn complete_when_observer_eof_cannot_hide_a_source_panic() {
    use crate::streams::{OperationSpec, ShareError};
    for signal in [true, false] {
      let starts = Arc::new(AtomicUsize::new(0));
      let count = starts.clone();
      let mut op = OperationSpec::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
        Ok(((), Box::pin(iter([Ok::<_, ()>(1), Ok(2), Ok(3)]))))
      })
      .tap(|_| {}, || panic!("source completion failed"), || {})
      .complete_when(move |mut view| {
        async_stream::stream! {
          while let Some(item) = view.next().await {
            item.unwrap();
          }
          yield if signal { Ok(()) } else { Err(ShareError::Source(())) };
        }
      })
      .repeat(1)
      .activate();

      assert_eq!(op.next().await, Some(Ok(1)));
      if signal {
        assert_eq!(op.next().await, Some(Ok(2)));
      }
      let result =
        tokio::time::timeout(Duration::from_secs(1), tokio::spawn(op.collect::<Vec<_>>()))
          .await
          .unwrap();
      assert_eq!(starts.load(Ordering::SeqCst), 1);
      if signal {
        let panic = result.unwrap_err().into_panic();
        assert_eq!(
          panic.downcast_ref::<&str>(),
          Some(&"source completion failed")
        );
      } else {
        assert_eq!(result.unwrap(), [Err(ShareError::Source(()))]);
      }
    }
  }

  #[tokio::test(start_paused = true)]
  async fn complete_when_retained_observer_cannot_hold_a_live_source() {
    tokio::time::timeout(Duration::from_secs(1), async {
      let (inputs, mut sources) = mpsc::unbounded_channel();
      let (handoff, mut workers) = mpsc::unbounded_channel();
      let spec = crate::streams::OperationSpec::new(move || {
        let (tx, rx) = mpsc::channel::<Result<u8, ()>>(1);
        inputs.send(tx).unwrap();
        Ok(((), Box::pin(ReceiverStream::new(rx))))
      })
      .complete_when(move |mut view| {
        assert!(view.next().now_or_never().is_none());
        handoff.send(view).unwrap();
        futures_util::stream::pending::<Result<(), _>>()
      });

      drop(spec.clone().activate());
      assert!(workers.try_recv().is_err());
      assert!(sources.try_recv().is_err());
      let mut op = spec.activate();
      assert!(op.next().now_or_never().is_none());
      let mut observer = workers.try_recv().unwrap();
      let tx = sources.recv().await.unwrap();
      tx.send(Ok(7)).await.unwrap();
      assert_eq!(observer.next().await, Some(Ok(7)));
      assert_eq!(op.next().await, Some(Ok(7)));

      drop(op);
      tx.closed().await;
      assert_eq!(observer.next().await, None);
    })
    .await
    .unwrap();
  }

  #[tokio::test(start_paused = true)]
  async fn complete_when_only_polls_conditions_before_terminal_delivery() {
    use crate::streams::{OperationSpec, ShareError, Step};
    for terminal in [true, false] {
      for fail in [true, false] {
        let hits = Arc::new(AtomicUsize::new(0));
        let observed = hits.clone();
        let mut op = OperationSpec::from_steps(move || {
          let steps = if terminal {
            vec![Step::Last(Ok(1))]
          } else {
            vec![Step::More(Ok(1)), Step::Last(Ok(2))]
          };
          Ok(((), Box::pin(iter(steps))))
        })
        .complete_when(move |view| {
          let observed = observed.clone();
          view.map(move |item| {
            assert_eq!(item, Ok(1));
            observed.fetch_add(1, Ordering::SeqCst);
            if fail {
              Err(ShareError::Source("condition"))
            } else {
              Ok(())
            }
          })
        })
        .activate();

        assert_eq!(op.next().await, Some(Ok(1)));
        if !terminal {
          let expected = if fail {
            Err(ShareError::Source("condition"))
          } else {
            Ok(2)
          };
          assert_eq!(op.next().await, Some(expected));
        }
        assert_eq!(op.next().await, None);
        assert_eq!(hits.load(Ordering::SeqCst), usize::from(!terminal));
      }
    }
  }

  #[tokio::test(start_paused = true)]
  async fn complete_when_preserves_buffered_prefix_until_signal_or_error() {
    use crate::streams::{OperationSpec, ShareError};
    let limit = Duration::from_secs(1);
    for case in [
      "signal",
      "condition error",
      "source error",
      "no signal",
      "early signal",
    ] {
      let activations = Arc::new(AtomicUsize::new(0));
      let count = activations.clone();
      let source = OperationSpec::new(move || {
        count.fetch_add(1, Ordering::SeqCst);
        Ok(((), Box::pin(iter([Ok(1), Ok(2), Ok(3), Err("source")]))))
      });
      let spec = source
        .complete_when(move |view| -> crate::streams::BoxStream<Result<(), _>> {
          match case {
            "signal" => Box::pin(view.skip(2).map(|item| item.map(|_| ()))),
            "condition error" => Box::pin(view.map(|_| Err(ShareError::Source("condition")))),
            "early signal" => Box::pin(iter([Ok(())])),
            "source error" => Box::pin(futures_util::stream::pending()),
            _ => Box::pin(futures_util::stream::empty()),
          }
        })
        .timeout(limit, ShareError::Source("timeout"));
      let mut op = spec.activate();
      assert_eq!(activations.load(Ordering::SeqCst), 0);
      if case == "early signal" {
        assert_eq!(op.next().await, None);
        tokio::task::yield_now().await;
        assert_eq!(activations.load(Ordering::SeqCst), 0);
        continue;
      }
      assert_eq!(op.next().await, Some(Ok(1)));
      match case {
        "signal" => assert_eq!(op.next().await, Some(Ok(2))),
        "condition error" => {
          assert_eq!(op.next().await, Some(Err(ShareError::Source("condition"))))
        }
        _ => {
          assert_eq!(op.next().await, Some(Ok(2)));
          assert_eq!(op.next().await, Some(Ok(3)));
          assert_eq!(op.next().await, Some(Err(ShareError::Source("source"))));
        }
      }
      tokio::time::advance(2 * limit).await;
      assert_eq!(op.next().await, None, "{case}");
      assert_eq!(activations.load(Ordering::SeqCst), 1);
    }
  }

  #[tokio::test(start_paused = true)]
  async fn complete_when_tracks_each_buffered_delivery_without_restarting() {
    use crate::streams::{OperationSpec, ShareError, Step};
    let limit = Duration::from_secs(1);
    for consume_last in [false, true] {
      let activations = Arc::new(AtomicUsize::new(0));
      let count = activations.clone();
      let source = OperationSpec::from_steps(move || {
        count.fetch_add(1, Ordering::SeqCst);
        Ok(((), Box::pin(iter([Step::More(Ok(1)), Step::Last(Ok(2))]))))
      });
      let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
      let gate = ready.clone();
      let mut op = source
        .complete_when(move |mut view| {
          let gate = gate.clone();
          futures_util::stream::poll_fn(move |cx| {
            if gate.load(Ordering::SeqCst) {
              let result = view.poll_next_unpin(cx);
              assert!(matches!(result, std::task::Poll::Ready(None)));
              result
            } else {
              std::task::Poll::Pending
            }
          })
        })
        .timeout(limit, ShareError::Source("timeout"))
        .activate();
      // The source task has buffered both values and finished. Attaching the
      // condition now must not start another generation.
      assert_eq!(op.next().await, Some(Ok(1)));
      ready.store(true, Ordering::SeqCst);
      if consume_last {
        assert_eq!(op.next().await, Some(Ok(2)));
        tokio::task::yield_now().await;
      }
      tokio::time::advance(2 * limit).await;
      if !consume_last {
        assert_eq!(op.next().await, Some(Err(ShareError::Source("timeout"))));
      }
      assert_eq!(op.next().await, None);
      assert_eq!(activations.load(Ordering::SeqCst), 1);
    }
  }

  #[tokio::test]
  async fn complete_when_drops_one_shared_tree() {
    let drops = Arc::new(AtomicUsize::new(0));
    let sender = Arc::new(std::sync::Mutex::new(None));
    let released = Arc::clone(&drops);
    let captured = Arc::clone(&sender);
    let source = crate::streams::OperationSpec::new(move || {
      let (tx, rx) = mpsc::unbounded_channel::<Result<u8, &'static str>>();
      *captured.lock().unwrap() = Some(tx);
      Ok((
        Lease(Arc::clone(&released)),
        Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(rx))
          as crate::streams::BoxStream<Result<u8, &'static str>>,
      ))
    });
    let wrapped = source.complete_when(|view| view.map(|item| item.map(|_| ())));
    let mut downstream = wrapped.activate();

    assert!(downstream.next().now_or_never().is_none());
    tokio::task::yield_now().await;
    assert!(downstream.next().now_or_never().is_none());
    let tx = sender.lock().unwrap().as_ref().unwrap().clone();
    tx.send(Ok(7)).unwrap();
    assert_eq!(downstream.next().await, Some(Ok(7)));
    assert_eq!(downstream.next().await, None);
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn complete_when_ready_condition_cannot_starve_behind_ready_downstream() {
    let drops = Arc::new(AtomicUsize::new(0));
    let released = Arc::clone(&drops);
    let source = crate::streams::OperationSpec::new(move || {
      let ready = futures_util::stream::iter((0_u8..64).map(Ok));
      let pending = futures_util::stream::pending::<Result<u8, &'static str>>();
      Ok((
        Lease(Arc::clone(&released)),
        Box::pin(ready.chain(pending)) as crate::streams::BoxStream<_>,
      ))
    });
    let wrapped = source.complete_when(|view| view.map(|item| item.map(|_| ())));
    let values = wrapped.activate().collect::<Vec<_>>().await;

    assert!(
      values.len() <= 2,
      "a queued completion signal must win within bounded downstream polls"
    );
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn tagged_merge_preserves_child_order_and_ready_arrival() {
    let (left_tx, left_rx) = mpsc::unbounded_channel();
    let (right_tx, right_rx) = mpsc::unbounded_channel();
    let mut merged = TaggedMerge::new();
    merged.insert(
      "left",
      tokio_stream::wrappers::UnboundedReceiverStream::new(left_rx),
    );
    merged.insert(
      "right",
      tokio_stream::wrappers::UnboundedReceiverStream::new(right_rx),
    );

    right_tx.send(10).unwrap();
    assert_eq!(
      merged.next().await,
      Some(Tagged {
        key: "right",
        value: 10,
      })
    );
    left_tx.send(1).unwrap();
    assert_eq!(
      merged.next().await,
      Some(Tagged {
        key: "left",
        value: 1,
      })
    );
    left_tx.send(2).unwrap();
    assert_eq!(
      merged.next().await,
      Some(Tagged {
        key: "left",
        value: 2,
      })
    );
    drop(left_tx);
    drop(right_tx);
    assert_eq!(merged.next().await, None);
  }

  #[test]
  fn tagged_merge_replaces_removes_and_drops_children() {
    struct TrackedStream(Arc<AtomicUsize>);
    impl Stream for TrackedStream {
      type Item = u8;

      fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
      ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Pending
      }
    }
    impl Drop for TrackedStream {
      fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
      }
    }

    let drops = Arc::new(AtomicUsize::new(0));
    let mut merged = TaggedMerge::new();
    merged.insert("relay", TrackedStream(Arc::clone(&drops)));
    merged.insert("relay", TrackedStream(Arc::clone(&drops)));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(merged.remove(&"relay"));
    assert!(!merged.remove(&"relay"));
    assert_eq!(drops.load(Ordering::SeqCst), 2);
  }

  #[tokio::test]
  async fn dedup_preserves_first_tag_and_reemits_after_eviction() {
    let items = iter([
      Tagged {
        key: "alpha",
        value: Some("a"),
      },
      Tagged {
        key: "status",
        value: None,
      },
      Tagged {
        key: "beta",
        value: Some("a"),
      },
      Tagged {
        key: "gamma",
        value: Some("b"),
      },
      Tagged {
        key: "delta",
        value: Some("c"),
      },
      Tagged {
        key: "epsilon",
        value: Some("a"),
      },
    ]);

    assert_eq!(
      dedup_lru_by(items, crate::streams::Capacity::new(2).unwrap(), |item| {
        item.value
      })
      .collect::<Vec<_>>()
      .await,
      vec![
        Tagged {
          key: "alpha",
          value: Some("a"),
        },
        Tagged {
          key: "status",
          value: None,
        },
        Tagged {
          key: "gamma",
          value: Some("b"),
        },
        Tagged {
          key: "delta",
          value: Some("c"),
        },
        Tagged {
          key: "epsilon",
          value: Some("a"),
        },
      ]
    );
  }

  #[tokio::test]
  async fn dedup_capacity_is_not_preallocated() {
    // The cache grows per key, so a capacity too large to allocate up front works.
    let capacity = crate::streams::Capacity::new(usize::MAX).unwrap();
    let deduped = dedup_lru_by(iter([1u8, 2, 1, 3, 2]), capacity, |value| Some(*value));
    assert_eq!(deduped.collect::<Vec<_>>().await, vec![1, 2, 3]);
  }

  #[tokio::test]
  async fn dedup_lru_by_keeps_empty_single_and_independent_activations() {
    let capacity = crate::streams::Capacity::new(1).unwrap();
    assert!(
      dedup_lru_by(iter::<[u8; 0]>([]), capacity, |_| Some(0u8))
        .collect::<Vec<_>>()
        .await
        .is_empty()
    );
    let first = dedup_lru_by(iter([1u8]), capacity, |value| Some(*value));
    let second = dedup_lru_by(iter([1u8]), capacity, |value| Some(*value));
    assert_eq!(first.collect::<Vec<_>>().await, vec![1]);
    assert_eq!(second.collect::<Vec<_>>().await, vec![1]);
  }

  async fn collect<S: Stream>(source: S) -> Vec<S::Item> {
    Box::pin(source).collect().await
  }

  #[tokio::test]
  async fn start_with_prepends_before_the_source() {
    assert_eq!(collect(start_with(iter(1..=3), 0)).await, vec![0, 1, 2, 3]);
  }

  #[tokio::test]
  async fn distinct_until_changed_only_drops_consecutive_repeats() {
    let source = iter(vec![1, 1, 2, 2, 2, 1, 3, 3]);
    assert_eq!(
      collect(distinct_until_changed(source)).await,
      vec![1, 2, 1, 3]
    );
  }

  #[tokio::test]
  async fn combine_latest_waits_for_both_then_emits_on_either() {
    let (left_tx, left) = channel();
    let (right_tx, right) = channel();
    let mut combined = Box::pin(combine_latest(left, right));

    // A lone left value cannot pair with anything yet.
    left_tx.send("a").await.unwrap();
    right_tx.send(1).await.unwrap();
    assert_eq!(combined.next().await, Some(("a", 1)));

    // From here every advance on either side emits a fresh pair.
    left_tx.send("b").await.unwrap();
    assert_eq!(combined.next().await, Some(("b", 1)));

    right_tx.send(2).await.unwrap();
    assert_eq!(combined.next().await, Some(("b", 2)));

    // One side ending does not end the pair stream.
    drop(left_tx);
    right_tx.send(3).await.unwrap();
    assert_eq!(combined.next().await, Some(("b", 3)));

    drop(right_tx);
    assert_eq!(combined.next().await, None);
  }

  #[tokio::test]
  async fn with_latest_from_emits_only_when_the_source_advances() {
    let (source_tx, source) = channel();
    let (other_tx, other) = channel();
    let mut paired = Box::pin(with_latest_from(source, other));

    // `other` has produced nothing, so this source value is dropped.
    source_tx.send("dropped").await.unwrap();
    assert!(
      tokio::time::timeout(std::time::Duration::from_millis(10), paired.next())
        .await
        .is_err()
    );

    // `other` advancing never emits on its own — only the next source value does.
    other_tx.send(1).await.unwrap();
    source_tx.send("kept").await.unwrap();
    assert_eq!(paired.next().await, Some(("kept", 1)));

    other_tx.send(2).await.unwrap();
    source_tx.send("again").await.unwrap();
    assert_eq!(paired.next().await, Some(("again", 2)));

    // The source ending ends the pair stream, even though `other` is still open.
    drop(source_tx);
    assert_eq!(paired.next().await, None);
  }

  #[tokio::test]
  async fn switch_map_abandons_the_previous_inner_stream() {
    let (outer_tx, outer) = channel();
    let live: Arc<AtomicUsize> = Arc::default();

    let counter = live.clone();
    let mut switched = Box::pin(switch_map(outer, move |start: u32| {
      let counter = counter.clone();
      counter.fetch_add(1, Ordering::SeqCst);
      Box::pin(async_stream::stream! {
        for offset in 0..1_000u32 {
          tokio::task::yield_now().await;
          yield start + offset;
        }
        counter.fetch_sub(1, Ordering::SeqCst);
      }) as std::pin::Pin<Box<dyn Stream<Item = u32> + Send>>
    }));

    outer_tx.send(100).await.unwrap();
    assert_eq!(switched.next().await, Some(100));

    outer_tx.send(200).await.unwrap();
    // The first inner stream never ran to completion, so it never decremented.
    assert_eq!(switched.next().await, Some(200));
    assert_eq!(live.load(Ordering::SeqCst), 2);

    drop(outer_tx);
    assert_eq!(switched.next().await, Some(201));
  }

  #[tokio::test]
  async fn retry_rebuilds_the_stream_and_gives_up_after_the_budget() {
    let attempts: Arc<AtomicUsize> = Arc::default();
    let counter = attempts.clone();
    let retried = retry(
      move || {
        let attempt = counter.fetch_add(1, Ordering::SeqCst);
        iter(vec![Ok(attempt), Err("boom")])
      },
      2,
    );

    assert_eq!(
      collect(retried).await,
      vec![Ok(0), Ok(1), Ok(2), Err("boom")]
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
  }

  #[tokio::test]
  async fn tap_preserves_values_and_observes_all_terminal_paths() {
    let next = Arc::new(AtomicUsize::new(0));
    let complete = Arc::new(AtomicUsize::new(0));
    let cancel = Arc::new(AtomicUsize::new(0));
    let tapped = tap(
      iter([Ok::<_, &'static str>(1), Err("boom")]),
      {
        let next = next.clone();
        move |_| {
          next.fetch_add(1, Ordering::SeqCst);
        }
      },
      {
        let complete = complete.clone();
        move || {
          complete.fetch_add(1, Ordering::SeqCst);
        }
      },
      {
        let cancel = cancel.clone();
        move || {
          cancel.fetch_add(1, Ordering::SeqCst);
        }
      },
    );
    assert_eq!(collect(tapped).await, vec![Ok(1), Err("boom")]);
    assert_eq!(next.load(Ordering::SeqCst), 2);
    assert_eq!(complete.load(Ordering::SeqCst), 1);
    assert_eq!(cancel.load(Ordering::SeqCst), 0);

    let mut cancelled = Box::pin(tap(futures_util::stream::pending::<u8>(), |_| {}, || {}, {
      let cancel = cancel.clone();
      move || {
        cancel.fetch_add(1, Ordering::SeqCst);
      }
    }));
    assert!(
      tokio::time::timeout(std::time::Duration::from_millis(1), cancelled.next())
        .await
        .is_err()
    );
    drop(cancelled);
    assert_eq!(cancel.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn share_does_nothing_until_its_driver_runs() {
    let (tx, source) = channel();
    let (shared, driver) = share(source, 8);
    let mut view = shared.subscribe();

    tx.send("before").await.unwrap();
    assert!(
      tokio::time::timeout(std::time::Duration::from_millis(10), view.next())
        .await
        .is_err(),
      "nothing should flow while the driver is unspawned"
    );

    let driver = tokio::spawn(driver);
    assert_eq!(view.next().await, Some(Ok("before")));

    tx.send("after").await.unwrap();
    assert_eq!(view.next().await, Some(Ok("after")));

    drop(tx);
    driver.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn share_replay_hands_late_subscribers_the_recent_values() {
    let (tx, source) = channel();
    let (shared, driver) = share_replay(source, 2, 8);
    let driver = tokio::spawn(driver);

    for value in 1..=3 {
      tx.send(value).await.unwrap();
    }
    // Let the driver drain the channel before subscribing.
    let mut early = shared.subscribe();
    assert_eq!(early.next().await, Some(Ok(1)));
    assert_eq!(early.next().await, Some(Ok(2)));
    assert_eq!(early.next().await, Some(Ok(3)));

    let mut late = shared.subscribe();
    assert_eq!(late.next().await, Some(Ok(2)));
    assert_eq!(late.next().await, Some(Ok(3)));

    drop(tx);
    driver.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn share_composes_with_the_multicast_primitive() {
    let source: Multicast<u8> = Multicast::new(4);
    assert_eq!(source.subscriber_count(), 0);
    let (shared, driver) = share(source.subscribe(), 4);
    let mut view = shared.subscribe();
    let driver = tokio::spawn(driver);

    tokio::task::yield_now().await;
    source.send(7);
    assert_eq!(view.next().await, Some(Ok(Ok(7))));

    drop(source);
    driver.await.unwrap().unwrap();
  }

  #[tokio::test]
  async fn factory_retry_reconstructs_and_preserves_values() {
    let activations = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&activations);
    let released = Arc::clone(&drops);
    let spec = crate::streams::OperationSpec::new(move || {
      let attempt = observed.fetch_add(1, Ordering::SeqCst);
      Ok((
        Lease(Arc::clone(&released)),
        Box::pin(iter([Ok(attempt), Err("retry")])) as crate::streams::BoxStream<_>,
      ))
    });
    let wrapped = spec.retry(2, |error| *error == "retry");
    let clone = wrapped.clone();
    drop(wrapped.activate());
    assert_eq!(activations.load(Ordering::SeqCst), 0);

    assert_eq!(
      clone.activate().collect::<Vec<_>>().await,
      vec![Ok(0usize), Ok(1usize), Ok(2usize), Err("retry")]
    );
    assert_eq!(activations.load(Ordering::SeqCst), 3);
    assert_eq!(drops.load(Ordering::SeqCst), 3);

    let repeated = crate::streams::OperationSpec::new(|| {
      Ok((
        (),
        Box::pin(iter([Ok::<_, &'static str>(7usize)])) as crate::streams::BoxStream<_>,
      ))
    })
    .repeat(1);
    assert_eq!(
      repeated.activate().collect::<Vec<_>>().await,
      vec![Ok(7usize), Ok(7usize)]
    );
  }

  #[tokio::test(start_paused = true)]
  async fn retry_retires_the_worker_before_constructing_the_next_observer() {
    use super::{DeadlineWatch, SourceStatus};
    use crate::streams::{OperationSpec, ShareError};
    let watch = Arc::new(DeadlineWatch::default());
    let deadline = watch.clone();
    let mut op = OperationSpec::new(|| Ok(((), Box::pin(iter([Err::<(), _>("retry")])))))
      .tap(|_| {}, || {}, || panic!("retired worker cleanup"))
      .complete_when(move |_| {
        // An enclosing deadline can check the slot while this constructor
        // runs, before complete_when can register the replacement task.
        deadline.check();
        futures_util::stream::pending::<Result<(), _>>()
      })
      .retry(1, |_| true)
      .activate_under(Some(watch));
    assert_eq!(op.next().await, Some(Err(ShareError::Source("retry"))));
    assert_eq!(op.next().await, None);
  }

  #[tokio::test(start_paused = true)]
  async fn retry_and_repeat_retire_the_previous_delivery_before_replacement() {
    use crate::streams::{BoxStream, OperationSpec, ShareError};
    for retry in [false, true] {
      for panic_on_cancel in [false, true] {
        let starts = Arc::new(AtomicUsize::new(0));
        let attempts = starts.clone();
        let cancellations = Arc::new(AtomicUsize::new(0));
        let cancelled = cancellations.clone();
        let source = OperationSpec::<u8, &str, ()>::new(move || {
          let first = (attempts.fetch_add(1, Ordering::SeqCst) == 0).then_some(Ok(1));
          Ok((
            (),
            Box::pin(iter(first).chain(futures_util::stream::pending())),
          ))
        })
        .tap(
          |_| {},
          || {},
          move || {
            if cancelled.fetch_add(1, Ordering::SeqCst) == 0 && panic_on_cancel {
              panic!("retired worker cleanup");
            }
          },
        )
        .complete_when(move |view| -> BoxStream<_> {
          Box::pin(view.map(move |_| {
            if retry {
              Err(ShareError::Source("retry"))
            } else {
              Ok(())
            }
          }))
        });
        let repeated = if retry {
          source.retry(1, |error| matches!(error, ShareError::Source("retry")))
        } else {
          source.repeat(1)
        };
        let mut op = repeated
          .timeout(Duration::from_secs(5), ShareError::Source("expired"))
          .activate();
        assert_eq!(op.next().await, Some(Ok(1)));
        // The condition retires the first worker. Its cancellation runs
        // after replacement, while the new worker still has no value.
        assert!(op.next().now_or_never().is_none());
        tokio::task::yield_now().await;
        assert_eq!(starts.load(Ordering::SeqCst), 2);
        assert_eq!(cancellations.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_secs(6)).await;
        assert_eq!(op.next().await, Some(Err(ShareError::Source("expired"))));
        assert_eq!(op.next().await, None);
        tokio::task::yield_now().await;
        assert_eq!(cancellations.load(Ordering::SeqCst), 2);
      }
    }
  }

  #[tokio::test(start_paused = true)]
  async fn deadline_checks_the_replacement_worker_before_its_first_delivery() {
    use crate::streams::{OperationSpec, ShareError};
    for fail in [false, true] {
      let attempts = Arc::new(AtomicUsize::new(0));
      let starts = attempts.clone();
      let ready = Arc::new(tokio::sync::Notify::new());
      let signal = ready.clone();
      let mut op = OperationSpec::new(move || {
        let item = match starts.fetch_add(1, Ordering::SeqCst) {
          0 => Err("retry"),
          1 => Ok(7),
          _ => panic!("extra activation"),
        };
        Ok(((), Box::pin(iter([item]))))
      })
      .tap(
        move |item| {
          if item.is_ok() {
            signal.notify_one();
            assert!(!fail, "second worker failed");
          }
        },
        || {},
        || {},
      )
      .complete_when(|_| futures_util::stream::pending::<Result<(), _>>())
      .retry(1, |error| matches!(error, ShareError::Source("retry")))
      .timeout(Duration::from_secs(2), ShareError::Source("timeout"))
      .activate();
      tokio::select! {
        biased;
        _ = ready.notified() => {},
        item = op.next() => panic!("premature delivery: {item:?}"),
      }
      tokio::time::advance(Duration::from_secs(3)).await;
      let result = tokio::spawn(async move { op.next().await }).await;
      if fail {
        assert_eq!(
          result.unwrap_err().into_panic().downcast_ref::<&str>(),
          Some(&"second worker failed")
        );
      } else {
        assert_eq!(result.unwrap(), Some(Err(ShareError::Source("timeout"))));
      }
      assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }
  }

  #[tokio::test(start_paused = true)]
  async fn timeout_preserves_recoverable_errors_and_unconsumed_deadlines() {
    let span = Duration::from_secs(5);
    for delayed in [false, true] {
      let spec = crate::streams::OperationSpec::new(|| {
        Ok(((), Box::pin(iter([Err("recoverable"), Ok(7)]))))
      });
      let mut op = spec.timeout(span, "timeout").activate();
      assert_eq!(op.next().await, Some(Err("recoverable")));
      if delayed {
        tokio::time::advance(span * 2).await;
      }
      assert_eq!(
        op.next().await,
        Some(if delayed { Err("timeout") } else { Ok(7) })
      );
      assert_eq!(op.next().await, None);
    }
  }

  #[tokio::test(start_paused = true)]
  async fn zero_follows_timer_readiness_and_extreme_deadlines_allow_ready_values() {
    let first = |span| {
      let spec = crate::streams::OperationSpec::new(|| Ok(((), Box::pin(iter([Ok(7)])))));
      spec
        .timeout(span, "timeout")
        .activate()
        .next()
        .now_or_never()
    };
    // Tokio rounds deadlines up to the next millisecond between ticks.
    assert_eq!(first(Duration::ZERO), Some(Some(Err("timeout"))));
    tokio::time::advance(Duration::from_micros(1)).await;
    assert_eq!(first(Duration::ZERO), Some(Some(Ok(7))));
    assert_eq!(first(Duration::MAX), Some(Some(Ok(7))));
  }

  #[tokio::test(start_paused = true)]
  async fn terminating_operators_release_recoverable_sources_without_polling_ahead() {
    for retry in [false, true] {
      let drops = Arc::new(AtomicUsize::new(0));
      let released = drops.clone();
      let spec = crate::streams::OperationSpec::new(move || {
        let values = iter([Err::<u8, _>("error")]).chain(futures_util::stream::poll_fn(|_| {
          panic!("polled after error")
        }));
        Ok((Lease(released.clone()), Box::pin(values)))
      });
      let span = Duration::from_secs(1);
      let stopped = if retry {
        let count = drops.clone();
        spec.retry(1, move |_| {
          assert_eq!(count.load(Ordering::SeqCst), 1);
          false
        })
      } else {
        spec.repeat(1)
      };
      let mut op = stopped.timeout(span, "timeout").activate();
      assert_eq!(op.next().await, Some(Err("error")));
      assert_eq!(drops.load(Ordering::SeqCst), 1);
      tokio::time::advance(2 * span).await;
      assert_eq!(op.next().await, None);
    }
  }

  #[tokio::test(start_paused = true)]
  async fn factory_timeout_starts_on_first_poll_and_drops_child() {
    let drops = Arc::new(AtomicUsize::new(0));
    let released = Arc::clone(&drops);
    let spec = crate::streams::OperationSpec::new(move || {
      Ok((
        Lease(Arc::clone(&released)),
        Box::pin(futures_util::stream::pending()) as crate::streams::BoxStream<Result<u8, _>>,
      ))
    });
    let wrapped = spec.timeout(Duration::from_secs(5), "timeout");
    tokio::time::advance(Duration::from_secs(10)).await;
    let mut execution = wrapped.activate();
    assert!(execution.next().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(execution.next().await, Some(Err("timeout")));
    assert_eq!(execution.next().await, None);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }

  #[tokio::test]
  async fn shared_factory_is_inert_bounded_and_last_drop_cancels_child() {
    let activations = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let sender = Arc::new(std::sync::Mutex::new(None));
    let observed = Arc::clone(&activations);
    let released = Arc::clone(&drops);
    let captured = Arc::clone(&sender);
    let spec = crate::streams::OperationSpec::new(move || {
      observed.fetch_add(1, Ordering::SeqCst);
      let (tx, rx) = mpsc::unbounded_channel();
      *captured.lock().unwrap() = Some(tx);
      Ok((
        Lease(Arc::clone(&released)),
        Box::pin(tokio_stream::wrappers::UnboundedReceiverStream::new(rx))
          as crate::streams::BoxStream<Result<u8, &'static str>>,
      ))
    });
    let shared = spec.share(2);
    let clone = shared.clone();
    assert_eq!(activations.load(Ordering::SeqCst), 0);
    let mut fast = shared.activate();
    let mut slow = clone.activate();
    assert!(fast.next().now_or_never().is_none());
    assert!(slow.next().now_or_never().is_none());
    tokio::task::yield_now().await;
    assert_eq!(activations.load(Ordering::SeqCst), 1);

    let tx = sender.lock().unwrap().as_ref().unwrap().clone();
    tx.send(Ok(0)).unwrap();
    assert_eq!(fast.next().await, Some(Ok(0)));
    assert_eq!(slow.next().await, Some(Ok(0)));
    for value in 1..=4 {
      tx.send(Ok(value)).unwrap();
      assert_eq!(fast.next().await, Some(Ok(value)));
    }
    assert!(matches!(
      slow.next().await,
      Some(Err(crate::streams::ShareError::Lagged { missed: 2 }))
    ));
    drop(fast);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(slow);
    tokio::task::yield_now().await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  }
}
