//! Hot multicast sources — shared values already in flight.
//!
//! A [`BoxStream`] is *inert*: whoever polls it drives it, and it has one
//! consumer. The three types here are the opposite — each owns a value or a
//! feed that exists whether or not anyone is watching, and hands out
//! independent read-only views of it. They are the primitive every driver in
//! this crate uses to publish what it produced.
//!
//! They differ only in what a *late* subscriber sees:
//!
//! | Type | A subscriber joining now receives |
//! |------|-----------------------------------|
//! | [`Multicast`] | only values sent after it subscribed |
//! | [`Latest`] | the latest value at first poll, then updates that may skip intermediate states |
//! | [`Replay`] | up to `n` retained values, then live updates subject to lag |
//!
//! [`Multicast`] and [`Replay`] are bounded and lossy: a subscriber that falls
//! behind receives [`StreamError::Lagged`] and continues from the newest
//! retained value, rather than stalling the sender or its sibling subscribers.
//! [`Latest`] cannot lag — it only ever holds one value, so a slow subscriber
//! silently skips intermediate ones.

use super::{BoxStream, Capacity, CapacityError, Source, StreamError};
use futures_util::{StreamExt, stream};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, watch};
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::wrappers::{BroadcastStream, WatchStream};

fn lag(error: BroadcastStreamRecvError) -> StreamError {
  match error {
    BroadcastStreamRecvError::Lagged(missed) => StreamError::Lagged { missed },
  }
}

/// A bounded, lossy fan-out source with no memory.
///
/// Sending never blocks and never fails; with no subscribers the value is
/// simply dropped. Cloning a `Multicast` produces another handle to the same
/// source, so drivers can hand copies to whatever produces values.
pub struct Multicast<T> {
  sender: broadcast::Sender<T>,
}

impl<T> Clone for Multicast<T> {
  fn clone(&self) -> Self {
    Self {
      sender: self.sender.clone(),
    }
  }
}

impl<T: Clone + Send + 'static> Multicast<T> {
  /// Tries to create a source retaining `capacity` values per subscriber.
  pub fn try_new(capacity: usize) -> Result<Self, CapacityError> {
    let capacity = Capacity::for_channel(capacity)?;
    let (sender, _) = broadcast::channel(capacity.get());
    Ok(Self { sender })
  }

  /// Creates a source retaining `capacity` values for subscribers to catch up on.
  ///
  /// # Panics
  ///
  /// Panics if `capacity` is zero or exceeds [`Capacity::MAX_CHANNEL`].
  pub(crate) fn new(capacity: usize) -> Self {
    Self::try_new(capacity).expect("multicast capacity must be within the broadcast limit")
  }

  /// Publishes a value, returning how many subscribers it reached.
  pub fn send(&self, value: T) -> usize {
    self.sender.send(value).unwrap_or(0)
  }

  /// Opens an independent view of every value sent from now on.
  pub fn subscribe(&self) -> BoxStream<Result<T, StreamError>> {
    Box::pin(BroadcastStream::new(self.sender.subscribe()).map(|value| value.map_err(lag)))
  }

  /// Returns how many views are currently open.
  pub fn subscriber_count(&self) -> usize {
    self.sender.receiver_count()
  }
}

impl<T: Clone + Send + 'static> Source for Multicast<T> {
  type Event = Result<T, StreamError>;

  fn events(&self) -> BoxStream<Self::Event> {
    self.subscribe()
  }
}

/// A source that always holds exactly one current value.
///
/// This is the shape of a status or state feed: there is no such thing as an
/// empty `Latest`, [`get`](Self::get) is always answerable, and every
/// subscriber receives the latest value when it first polls its view.
pub struct Latest<T> {
  sender: Arc<watch::Sender<T>>,
}

impl<T> Clone for Latest<T> {
  fn clone(&self) -> Self {
    Self {
      sender: self.sender.clone(),
    }
  }
}

impl<T: Clone + Send + Sync + 'static> Latest<T> {
  /// Creates a source already holding `initial`.
  pub fn new(initial: T) -> Self {
    Self {
      sender: Arc::new(watch::Sender::new(initial)),
    }
  }

  /// Replaces the current value, returning the one it displaced.
  pub fn set(&self, value: T) -> T {
    self.sender.send_replace(value)
  }

  /// Reads the current value without subscribing.
  pub fn get(&self) -> T {
    self.sender.borrow().clone()
  }

  /// Opens an independent view starting from the current value.
  pub fn subscribe(&self) -> BoxStream<T> {
    Box::pin(WatchStream::new(self.sender.subscribe()))
  }

  /// Returns how many views are currently open.
  pub fn subscriber_count(&self) -> usize {
    self.sender.receiver_count()
  }

  /// Resolves with the first observed value satisfying `predicate`.
  ///
  /// The current value is checked first. Rapid replacements can cause the
  /// receiver to skip intermediate values, including a brief match.
  #[cfg(test)]
  pub async fn wait_for(&self, predicate: impl FnMut(&T) -> bool) -> T {
    self
      .sender
      .subscribe()
      .wait_for(predicate)
      .await
      .expect("sender is held by this handle")
      .clone()
  }
}

struct ReplayInner<T> {
  retained: Mutex<VecDeque<T>>,
  depth: usize,
  live: broadcast::Sender<T>,
}

/// A bounded fan-out source that replays its most recent values to newcomers.
///
/// A subscriber receives up to `depth` retained values and then continues with
/// the live feed. Replay and live delivery are established atomically, so a
/// value sent concurrently with a subscription is delivered exactly once.
pub struct Replay<T> {
  inner: Arc<ReplayInner<T>>,
}

impl<T> Clone for Replay<T> {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
    }
  }
}

impl<T: Clone + Send + 'static> Replay<T> {
  /// Tries to create a replay source with bounded retained and live buffers.
  pub fn try_new(depth: usize, live_capacity: usize) -> Result<Self, CapacityError> {
    let depth = Capacity::new(depth)?;
    let live_capacity = Capacity::for_channel(live_capacity)?;
    let (live, _) = broadcast::channel(live_capacity.get());
    Ok(Self {
      inner: Arc::new(ReplayInner {
        // Grows per send up to `depth`; a large depth reserves nothing up front.
        retained: Mutex::new(VecDeque::new()),
        depth: depth.get(),
        live,
      }),
    })
  }

  /// Creates a source replaying the last `depth` values to each new subscriber.
  ///
  /// `live_capacity` bounds how far a subscriber may fall behind the live feed
  /// before it lags.
  ///
  /// # Panics
  ///
  /// Panics if `depth` is zero or `live_capacity` is outside
  /// 1..=[`Capacity::MAX_CHANNEL`].
  pub(crate) fn new(depth: usize, live_capacity: usize) -> Self {
    Self::try_new(depth, live_capacity)
      .expect("replay depth must be non-zero and live capacity within the broadcast limit")
  }

  /// Publishes a value, retaining it and returning how many subscribers it reached.
  pub fn send(&self, value: T) -> usize {
    let mut retained = self.inner.retained.lock().expect("replay buffer poisoned");
    if retained.len() == self.inner.depth {
      retained.pop_front();
    }
    retained.push_back(value.clone());
    // Published while holding the lock, so a concurrent `subscribe` either sees
    // this value in the replay or receives it live — never both, never neither.
    self.inner.live.send(value).unwrap_or(0)
  }

  /// Opens an independent view of the retained values followed by the live feed.
  pub fn subscribe(&self) -> BoxStream<Result<T, StreamError>> {
    let retained = self.inner.retained.lock().expect("replay buffer poisoned");
    let live = BroadcastStream::new(self.inner.live.subscribe());
    let replayed: Vec<T> = retained.iter().cloned().collect();
    drop(retained);
    Box::pin(stream::iter(replayed.into_iter().map(Ok)).chain(live.map(|value| value.map_err(lag))))
  }

  /// Returns how many views are currently open.
  pub fn subscriber_count(&self) -> usize {
    self.inner.live.receiver_count()
  }
}

#[cfg(test)]
mod tests {
  use super::super::{CapacityError, Source, StreamError, strict_on_lag};
  use super::{Latest, Multicast, Replay};
  use futures_util::StreamExt;

  #[test]
  fn broadcast_limits_leave_replay_retention_independent() {
    use super::Capacity;
    for value in [0, Capacity::MAX_CHANNEL + 1, usize::MAX] {
      let error = Capacity::for_channel(value).unwrap_err();
      assert_eq!(Multicast::<u8>::try_new(value).err(), Some(error));
      assert_eq!(Replay::<u8>::try_new(usize::MAX, value).err(), Some(error));
    }
    assert!(Replay::<u8>::try_new(usize::MAX, 1).is_ok());
  }

  #[test]
  fn multicast_rejects_zero_capacity_without_unwinding() {
    assert!(matches!(
      Multicast::<u8>::try_new(0),
      Err(CapacityError::Zero)
    ));
    assert!(Multicast::<u8>::try_new(1).is_ok());
  }

  #[tokio::test]
  async fn slow_view_lags_without_stalling_fast_view() {
    let source = Multicast::try_new(2).unwrap();
    let mut fast = source.events();
    let mut slow = source.events();

    for value in 0..5 {
      source.send(value);
      assert_eq!(fast.next().await, Some(Ok(value)));
    }

    assert_eq!(
      slow.next().await,
      Some(Err(StreamError::Lagged { missed: 3 }))
    );
    assert_eq!(slow.next().await, Some(Ok(3)));
    assert_eq!(slow.next().await, Some(Ok(4)));
  }

  #[tokio::test]
  async fn strict_view_fuses_while_default_view_recovers() {
    let source = Multicast::try_new(2).unwrap();
    let mut default = source.events();
    let mut strict = strict_on_lag(source.events());

    for value in 0..5 {
      source.send(value);
    }

    let lag = Some(Err(StreamError::Lagged { missed: 3 }));
    assert_eq!(default.next().await, lag);
    assert_eq!(strict.next().await, lag);
    assert_eq!(default.next().await, Some(Ok(3)));
    assert_eq!(strict.next().await, None);
    assert_eq!(strict.next().await, None);
  }

  #[tokio::test]
  async fn equal_values_are_delivered_in_send_order_without_deduplication() {
    let source = Multicast::try_new(2).unwrap();
    let mut view = source.events();
    source.send(7);
    source.send(7);

    assert_eq!(view.next().await, Some(Ok(7)));
    assert_eq!(view.next().await, Some(Ok(7)));
  }

  #[tokio::test]
  async fn multicast_delivers_to_every_view_but_not_retroactively() {
    let source = Multicast::new(8);
    assert_eq!(source.send("dropped"), 0);

    let mut first = source.subscribe();
    let mut second = source.subscribe();
    assert_eq!(source.subscriber_count(), 2);
    assert_eq!(source.send("shared"), 2);

    assert_eq!(first.next().await, Some(Ok("shared")));
    assert_eq!(second.next().await, Some(Ok("shared")));
  }

  #[tokio::test]
  async fn multicast_reports_the_values_a_slow_view_missed() {
    let source = Multicast::new(2);
    let mut view = source.subscribe();
    for value in 0..5 {
      source.send(value);
    }

    assert_eq!(
      view.next().await,
      Some(Err(StreamError::Lagged { missed: 3 }))
    );
    assert_eq!(view.next().await, Some(Ok(3)));
    assert_eq!(view.next().await, Some(Ok(4)));
  }

  #[tokio::test]
  async fn latest_starts_every_view_at_the_current_value() {
    let source = Latest::new("dormant");
    let mut early = source.subscribe();
    assert_eq!(early.next().await, Some("dormant"));

    assert_eq!(source.set("open"), "dormant");
    assert_eq!(source.get(), "open");

    let mut late = source.subscribe();
    assert_eq!(late.next().await, Some("open"));
    assert_eq!(early.next().await, Some("open"));
  }

  #[tokio::test]
  async fn latest_view_skips_intermediate_values_instead_of_lagging() {
    let source = Latest::new(0);
    let mut view = source.subscribe();
    assert_eq!(view.next().await, Some(0));

    for value in 1..=10 {
      source.set(value);
    }
    assert_eq!(view.next().await, Some(10));
  }

  #[tokio::test]
  async fn latest_wait_for_sees_the_current_value_and_later_ones() {
    let source = Latest::new(0);
    assert_eq!(source.wait_for(|value| *value == 0).await, 0);

    let writer = source.clone();
    tokio::spawn(async move {
      for value in 1..=3 {
        writer.set(value);
        tokio::task::yield_now().await;
      }
    });
    assert_eq!(source.wait_for(|value| *value >= 3).await, 3);
  }

  #[tokio::test]
  async fn replay_hands_a_late_view_the_retained_values_first() {
    let source = Replay::new(2, 8);
    source.send("first");
    source.send("second");
    source.send("third");

    let mut view = source.subscribe();
    assert_eq!(view.next().await, Some(Ok("second")));
    assert_eq!(view.next().await, Some(Ok("third")));

    source.send("fourth");
    assert_eq!(view.next().await, Some(Ok("fourth")));
  }

  #[tokio::test]
  async fn replay_depth_is_not_preallocated() {
    // Storage grows per send, so a depth too large to allocate up front works.
    let values = futures_util::stream::iter([1, 2, 3]);
    let (source, driver) = crate::streams::share_replay(values, usize::MAX, 1);
    driver.await.unwrap();
    let replayed: Vec<_> = source.subscribe().take(3).collect().await;
    assert_eq!(replayed, [Ok(1), Ok(2), Ok(3)]);
  }

  #[tokio::test]
  async fn replay_does_not_duplicate_a_value_across_the_seam() {
    let source = Replay::new(4, 8);
    source.send(1);
    let mut view = source.subscribe();
    source.send(2);

    assert_eq!(view.next().await, Some(Ok(1)));
    assert_eq!(view.next().await, Some(Ok(2)));
    assert!(
      tokio::time::timeout(std::time::Duration::from_millis(10), view.next())
        .await
        .is_err()
    );
  }
}
