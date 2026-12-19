//! Driver primitives — the explicit futures that make inert sockets run.

use futures_util::Future;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

/// Returns the instant `delay` from now for a driver timer.
///
/// Delays beyond about 30 years, including `Duration::MAX`, mean "never" and
/// saturate there, as `tokio::time::sleep` does; adding them to an `Instant`
/// would panic.
pub(crate) fn deadline_after(delay: Duration) -> Instant {
  Instant::now() + delay.min(Duration::from_secs(86_400 * 365 * 30))
}

// A sibling future can advance the clock before Tokio services the timer.
// Recheck on every poll, including resumes inside a pending select.
pub(crate) async fn wait_until(deadline: Instant) {
  let timer = tokio::time::sleep_until(deadline);
  tokio::pin!(timer);
  std::future::poll_fn(|cx| {
    if Instant::now() >= deadline {
      Poll::Ready(())
    } else {
      timer.as_mut().poll(cx)
    }
  })
  .await
}

/// Type-erased future for a composed layer driver.
pub type Driver = Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send>>;

#[derive(Clone, Debug, PartialEq, Eq)]
/// Fatal error returned by a type-erased layer driver.
pub struct DriverError(pub String);

impl fmt::Display for DriverError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl std::error::Error for DriverError {}

/// Typed outcome returned when work reaches a permanently stopped driver.
///
/// Protocol and domain failures belong to their respective layers; this value
/// only reports that the owning driver no longer admits or retains work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DriverStopped;

impl fmt::Display for DriverStopped {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("driver stopped")
  }
}

impl std::error::Error for DriverStopped {}

/// Cloneable, out-of-band control for permanently stopping a [`Driver`].
///
/// [`shutdown`](Self::shutdown) is synchronous and idempotent. Drivers should
/// include [`cancelled`](Self::cancelled) in every internal wait and finish
/// releasing owned work before their separately owned [`Driver`] resolves.
///
/// ```rust,no_run
/// use applecider::streams::{Driver, Shutdown};
///
/// # async fn run() {
/// let shutdown = Shutdown::new();
/// let driver_shutdown = shutdown.clone();
/// let driver: Driver = Box::pin(async move {
///   driver_shutdown.cancelled().await;
///   // Release driver-owned resources and reject observable queued work here.
///   Ok(())
/// });
///
/// shutdown.shutdown(); // synchronous signal
/// driver.await.unwrap(); // cleanup confirmation
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Shutdown {
  shared: Arc<ShutdownState>,
}

#[derive(Debug)]
struct ShutdownState {
  stopped: AtomicBool,
  changed: Notify,
}

impl Shutdown {
  /// Creates an unset shutdown control.
  pub fn new() -> Self {
    Self {
      shared: Arc::new(ShutdownState {
        stopped: AtomicBool::new(false),
        changed: Notify::new(),
      }),
    }
  }

  /// Permanently signals shutdown and wakes every waiting driver task.
  pub fn shutdown(&self) {
    if !self.shared.stopped.swap(true, Ordering::AcqRel) {
      self.shared.changed.notify_waiters();
    }
  }

  /// Returns whether shutdown has been permanently signalled.
  pub fn is_shutdown(&self) -> bool {
    self.shared.stopped.load(Ordering::Acquire)
  }

  /// Waits until shutdown is signalled without consuming a bounded queue slot.
  ///
  /// Wrap this wait with [`futures_util::stream::once`] to receive one item and
  /// then EOF. Dropping a pending wait removes its wake registration.
  pub async fn cancelled(&self) {
    loop {
      if self.is_shutdown() {
        return;
      }
      let changed = self.shared.changed.notified();
      if self.is_shutdown() {
        return;
      }
      changed.await;
    }
  }
}

impl Default for Shutdown {
  fn default() -> Self {
    Self::new()
  }
}

#[cfg(test)]
mod tests {
  use super::{Driver, DriverStopped, Shutdown};
  use std::sync::Arc;
  use std::sync::atomic::{AtomicUsize, Ordering};
  use tokio::sync::{mpsc, oneshot};
  use tokio::time::{Duration, timeout};

  #[derive(Clone, Copy, Debug)]
  enum WaitState {
    Connect,
    Backoff,
    Idle,
    Active,
  }

  struct Lease(Arc<AtomicUsize>);

  impl Drop for Lease {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::SeqCst);
    }
  }

  struct Request {
    result: oneshot::Sender<Result<(), DriverStopped>>,
    _lease: Lease,
  }

  #[derive(Clone)]
  struct HarnessHandle {
    shutdown: Shutdown,
    requests: mpsc::Sender<Request>,
    releases: Arc<AtomicUsize>,
  }

  impl HarnessHandle {
    fn submit(&self) -> Result<oneshot::Receiver<Result<(), DriverStopped>>, DriverStopped> {
      if self.shutdown.is_shutdown() {
        return Err(DriverStopped);
      }
      let (result, response) = oneshot::channel();
      self
        .requests
        .try_send(Request {
          result,
          _lease: Lease(Arc::clone(&self.releases)),
        })
        .map_err(|_| DriverStopped)?;
      Ok(response)
    }

    fn shutdown(&self) {
      self.shutdown.shutdown();
    }
  }

  fn harness(state: WaitState) -> (HarnessHandle, Driver) {
    let shutdown = Shutdown::new();
    let driver_shutdown = shutdown.clone();
    let releases = Arc::new(AtomicUsize::new(0));
    let (requests, mut receiver) = mpsc::channel::<Request>(2);
    let handle = HarnessHandle {
      shutdown,
      requests,
      releases: Arc::clone(&releases),
    };
    let driver = Box::pin(async move {
      let mut active = if matches!(state, WaitState::Active) {
        receiver.recv().await
      } else {
        None
      };

      driver_shutdown.cancelled().await;

      if let Some(request) = active.take() {
        let _ = request.result.send(Err(DriverStopped));
      }
      while let Ok(request) = receiver.try_recv() {
        let _ = request.result.send(Err(DriverStopped));
      }
      drop(receiver);
      Ok(())
    });
    (handle, driver)
  }

  #[tokio::test]
  async fn shutdown_is_synchronous_idempotent_and_permanent() {
    let (handle, driver) = harness(WaitState::Idle);

    handle.shutdown();
    handle.shutdown();

    assert!(handle.shutdown.is_shutdown());
    assert_eq!(handle.submit().unwrap_err(), DriverStopped);
    timeout(Duration::from_millis(50), driver)
      .await
      .expect("shutdown should wake the driver")
      .expect("driver cleanup should succeed");
  }

  #[tokio::test]
  async fn shutdown_wakes_every_driver_wait_category() {
    for state in [
      WaitState::Connect,
      WaitState::Backoff,
      WaitState::Idle,
      WaitState::Active,
    ] {
      let (handle, driver) = harness(state);
      if matches!(state, WaitState::Active) {
        let _active = handle.submit().expect("active request should be admitted");
        tokio::task::yield_now().await;
      }

      handle.shutdown();
      timeout(Duration::from_millis(50), driver)
        .await
        .expect("shutdown should preempt every modeled wait")
        .expect("driver cleanup should succeed");
    }
  }

  #[tokio::test]
  async fn shutdown_cancels_observable_work_and_releases_before_resolution() {
    let (handle, driver) = harness(WaitState::Active);
    let active = handle.submit().expect("active request should be admitted");
    let queued = handle.submit().expect("queued request should be admitted");
    tokio::task::yield_now().await;

    handle.shutdown();
    driver.await.expect("driver cleanup should succeed");

    assert_eq!(active.await.unwrap(), Err(DriverStopped));
    assert_eq!(queued.await.unwrap(), Err(DriverStopped));
    assert_eq!(handle.releases.load(Ordering::SeqCst), 2);
    assert_eq!(handle.submit().unwrap_err(), DriverStopped);
  }

  #[tokio::test]
  async fn shutdown_bypasses_a_full_work_queue() {
    let (handle, driver) = harness(WaitState::Connect);
    let first = handle.submit().expect("first request should fill queue");
    let second = handle.submit().expect("second request should fill queue");

    handle.shutdown();
    timeout(Duration::from_millis(50), driver)
      .await
      .expect("full queue must not delay shutdown")
      .expect("driver cleanup should succeed");

    assert_eq!(first.await.unwrap(), Err(DriverStopped));
    assert_eq!(second.await.unwrap(), Err(DriverStopped));
  }
}
