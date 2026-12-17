//! Write-half and duplex stream primitives.

use super::Source;
use futures_util::future::BoxFuture;
use std::fmt;

/// The write half of a shared sink: accepts values from any number of holders.
///
/// Implementors are cheap, cloneable *handles*. Sending does not itself perform
/// the work — it hands the value to whatever driver owns the far end.
pub trait Sender: Clone + Send + Sync + 'static {
  /// Values accepted by this sink.
  type Outbound: Clone + Send + 'static;

  /// Queues a value, waiting for capacity or readiness as needed.
  fn send(&self, value: Self::Outbound) -> BoxFuture<'static, Result<(), SendError>>;

  /// Sends with a cleanup obligation. Move the token through admission and any
  /// acknowledgement, arm immediately before the first possible write, and
  /// return it on success. Dropping an armed token runs cleanup exactly once.
  fn send_scoped(
    &self,
    value: Self::Outbound,
    cleanup: SendCleanup,
  ) -> BoxFuture<'static, Result<SendCleanup, SendError>>;

  /// Attempts to queue a value immediately, failing rather than waiting.
  fn try_send(&self, value: Self::Outbound) -> Result<(), SendError>;
}

/// Both halves of one shared, bidirectional feed, plus the ability to stop it.
///
/// A `Duplex` is a handle, not the work itself: it is inert until some explicit
/// [`Driver`](super::Driver) future is polled by the application. The two halves
/// are independent — [`Source::events`] can be used without ever sending, and
/// [`Sender::send`] without ever subscribing.
pub trait Duplex: Source + Sender {
  /// Permanently stops this feed and its driver.
  fn shutdown(&self);
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failure to enqueue or deliver a socket value.
pub enum SendError {
  NotOpen,
  Stale,
  Stopped,
  Failed(String),
}

impl fmt::Display for SendError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::NotOpen => f.write_str("socket is not open"),
      Self::Stale => f.write_str("socket connection changed before the write"),
      Self::Stopped => f.write_str("socket driver stopped"),
      Self::Failed(error) => f.write_str(error),
    }
  }
}

impl std::error::Error for SendError {}

/// Move-only cleanup obligation carried from send admission into its caller.
/// Unarmed drops have no effect. Cleanup must be synchronous, bounded and
/// non-panicking. Capture the originating session, never a handle that can
/// select a replacement. Queue rejection or failure before arming drops the
/// obligation silently; failure after arming attempts cleanup on drop.
pub struct SendCleanup {
  action: Option<Box<dyn FnOnce() + Send>>,
  armed: bool,
}

impl SendCleanup {
  /// Creates an unarmed obligation without performing I/O.
  pub fn new(action: impl FnOnce() + Send + 'static) -> Self {
    Self {
      action: Some(Box::new(action)),
      armed: false,
    }
  }
  /// Arms cleanup immediately before a write may become observable.
  pub fn arm(&mut self) {
    self.armed = true;
  }
  /// Suppresses cleanup when the peer or session has already ended the work.
  pub fn disarm(&mut self) {
    self.action = None;
  }
  /// Attempts armed cleanup once, including when the bounded queue rejects it.
  pub fn attempt(&mut self) {
    if self.armed
      && let Some(action) = self.action.take()
    {
      action();
    }
  }
}

impl Drop for SendCleanup {
  fn drop(&mut self) {
    self.attempt();
  }
}

#[cfg(test)]
mod tests {
  use super::SendCleanup;
  use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  };

  #[test]
  fn cleanup_requires_arm_and_runs_once_unless_disarmed() {
    let calls = Arc::new(AtomicUsize::new(0));
    for schedule in 0..4 {
      let calls = calls.clone();
      let mut cleanup = SendCleanup::new(move || {
        calls.fetch_add(1, Ordering::SeqCst);
      });
      if schedule > 0 {
        cleanup.arm();
      }
      if schedule == 2 {
        cleanup.disarm();
      }
      if schedule == 3 {
        cleanup.attempt();
        cleanup.attempt();
      }
      drop(cleanup);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
  }
}
