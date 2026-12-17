//! Read-only stream primitives.

use futures_util::Stream;
use futures_util::StreamExt;
use std::fmt;
use std::num::NonZeroUsize;
use std::pin::Pin;

/// A boxed, sendable stream for a single subscription.
///
/// Unlike an RxJS `Observable`, this value is not a reusable factory. Use
/// [`OperationSpec`](crate::streams::OperationSpec) when each subscription must
/// construct fresh operation state.
pub type BoxStream<T> = Pin<Box<dyn Stream<Item = T> + Send + 'static>>;

#[derive(Clone, Debug, PartialEq, Eq)]
/// Reports that a bounded event subscriber missed values.
///
/// Read-only views of a hot source are bounded: a slow consumer loses values
/// rather than stalling the producer or its other consumers. The loss is
/// reported in-band so a consumer can recover instead of silently diverging.
pub enum StreamError {
  /// The consumer fell behind and the bounded source overwrote `missed` values.
  Lagged { missed: u64 },
}

/// Error returned when constructing a bounded stream primitive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CapacityError {
  /// A broadcast buffer exceeds the supported eager-allocation bound.
  TooLarge { max: usize },
  /// Bounded primitives require room for at least one value.
  Zero,
}

/// Validated non-zero retention capacity.
///
/// Broadcast buffers additionally require [`Capacity::for_channel`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capacity(NonZeroUsize);

impl Capacity {
  /// Largest supported broadcast buffer, before power-of-two rounding.
  ///
  /// Bounds eager slot allocation on native and WASM targets. This is not a
  /// memory guarantee for arbitrary item sizes or a limit on lazy retention.
  pub const MAX_CHANNEL: usize = 1 << 20;

  /// Validates non-zero retention without imposing a channel allocation limit.
  pub fn new(value: usize) -> Result<Self, CapacityError> {
    NonZeroUsize::new(value)
      .map(Self)
      .ok_or(CapacityError::Zero)
  }

  /// Validates a broadcast capacity without allocating its buffer.
  ///
  /// Returns [`CapacityError::Zero`] for zero or [`CapacityError::TooLarge`]
  /// above [`Self::MAX_CHANNEL`]. Unrelated retention uses [`Self::new`].
  pub fn for_channel(value: usize) -> Result<Self, CapacityError> {
    let capacity = Self::new(value)?;
    if value > Self::MAX_CHANNEL {
      return Err(CapacityError::TooLarge {
        max: Self::MAX_CHANNEL,
      });
    }
    Ok(capacity)
  }

  /// Returns the validated capacity.
  pub fn get(self) -> usize {
    self.0.get()
  }
}

/// Non-blocking admission failure for a bounded producer command path.
///
/// This is deliberately separate from [`StreamError`]: saturation occurs while
/// admitting producer work, whereas lag is observed later by a consumer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionError {
  /// The bounded producer queue has no remaining capacity.
  Saturated,
}

/// The read half of a shared source: hands out independent views of one feed.
///
/// Implementors are cheap, cloneable *handles*. Calling [`events`](Self::events)
/// does not start anything and does not consume the source — each call returns
/// a fresh view, and any number of them may be open at once.
pub trait Source: Clone + Send + Sync + 'static {
  /// Values emitted by this source.
  type Event: Clone + Send + 'static;

  /// Opens an independent view of this source's values.
  fn events(&self) -> BoxStream<Self::Event>;
}

impl fmt::Display for StreamError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Lagged { missed } => write!(f, "subscriber lagged and missed {missed} values"),
    }
  }
}

impl std::error::Error for StreamError {}

impl fmt::Display for CapacityError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Zero => f.write_str("capacity must be non-zero"),
      Self::TooLarge { max } => write!(f, "broadcast capacity must not exceed {max}"),
    }
  }
}

impl std::error::Error for CapacityError {}

impl fmt::Display for AdmissionError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("bounded producer path is saturated")
  }
}

impl std::error::Error for AdmissionError {}

/// Converts a loss-reporting stream into a strict stream.
///
/// The returned view forwards ordinary items, yields the first lag error, and
/// then remains permanently terminated. The input stream itself and other
/// views are unaffected.
pub fn strict_on_lag<T, S>(stream: S) -> BoxStream<Result<T, StreamError>>
where
  T: Send + 'static,
  S: Stream<Item = Result<T, StreamError>> + Send + 'static,
{
  Box::pin(async_stream::stream! {
    let mut stream = Box::pin(stream);
    while let Some(item) = stream.next().await {
      let lagged = matches!(item, Err(StreamError::Lagged { .. }));
      yield item;
      if lagged {
        break;
      }
    }
  })
}

#[cfg(test)]
mod tests {
  use super::{AdmissionError, Capacity, CapacityError, StreamError, strict_on_lag};
  use futures_util::{StreamExt, stream};

  #[test]
  fn zero_capacity_is_rejected_without_panicking() {
    assert_eq!(Capacity::new(0), Err(CapacityError::Zero));
    assert_eq!(Capacity::new(1).map(Capacity::get), Ok(1));
  }

  #[test]
  fn oversize_config_fails_before_allocation() {
    let max = Capacity::MAX_CHANNEL;
    assert_eq!(Capacity::for_channel(0), Err(CapacityError::Zero));
    for value in [1, max] {
      assert_eq!(Capacity::for_channel(value).map(Capacity::get), Ok(value));
    }
    for value in [max + 1, usize::MAX] {
      assert_eq!(
        Capacity::for_channel(value),
        Err(CapacityError::TooLarge { max })
      );
    }
    assert_eq!(Capacity::new(usize::MAX).map(Capacity::get), Ok(usize::MAX));
  }

  #[test]
  fn producer_saturation_is_distinct_from_delivery_loss() {
    assert_eq!(AdmissionError::Saturated, AdmissionError::Saturated);
    assert_ne!(
      AdmissionError::Saturated.to_string(),
      StreamError::Lagged { missed: 1 }.to_string()
    );
  }

  #[tokio::test]
  async fn strict_adapter_yields_first_lag_then_fuses() {
    let input = stream::iter([Ok(1), Err(StreamError::Lagged { missed: 2 }), Ok(4)]);
    let mut strict = strict_on_lag(input);

    assert_eq!(strict.next().await, Some(Ok(1)));
    assert_eq!(
      strict.next().await,
      Some(Err(StreamError::Lagged { missed: 2 }))
    );
    assert_eq!(strict.next().await, None);
    assert_eq!(strict.next().await, None);
  }
}
