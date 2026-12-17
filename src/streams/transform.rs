//! Stream transformer primitives — how one duplex layer wraps another.
//!
//! A transformer takes a [`Duplex`] and produces a new `Duplex` whose `Event`
//! type is a superset of the inner one. The rule this layer encodes is that a
//! transformer may *consume* the values it understands, but every value it does
//! not understand stays visible to the next layer as a **parent** value with its
//! concrete type intact — so no layer erases the one below it.

use super::{BoxStream, Duplex, SendCleanup, SendError, Sender, Source};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;

/// Type-preserving fan-out layer. Backends provide the bounded fan-out; this
/// wrapper makes that layer explicit and composes its parent event type.
#[derive(Clone)]
pub struct Multiplex<S> {
  inner: S,
}

impl<S> Multiplex<S> {
  /// Makes fan-out an explicit type-preserving layer.
  pub fn new(inner: S) -> Self {
    Self { inner }
  }

  /// Returns the socket wrapped by this layer.
  pub fn inner(&self) -> &S {
    &self.inner
  }
}

#[derive(Clone, Debug)]
/// Event union introduced by [`Multiplex`].
pub enum MultiplexEvent<E> {
  Parent(E),
}

#[derive(Clone, Debug)]
/// Parent-value union introduced by [`Multiplex`].
pub enum MultiplexParent<P> {
  Inner(P),
}

impl<S: Source> Source for Multiplex<S> {
  type Event = MultiplexEvent<S::Event>;

  fn events(&self) -> BoxStream<<Self as Source>::Event> {
    Box::pin(self.inner.events().map(MultiplexEvent::Parent))
  }
}

impl<S: Sender> Sender for Multiplex<S> {
  type Outbound = S::Outbound;

  fn send(&self, value: <Self as Sender>::Outbound) -> BoxFuture<'static, Result<(), SendError>> {
    self.inner.send(value)
  }

  fn send_scoped(
    &self,
    value: Self::Outbound,
    cleanup: SendCleanup,
  ) -> BoxFuture<'static, Result<SendCleanup, SendError>> {
    self.inner.send_scoped(value, cleanup)
  }

  fn try_send(&self, value: <Self as Sender>::Outbound) -> Result<(), SendError> {
    self.inner.try_send(value)
  }
}

impl<S: Duplex> Duplex for Multiplex<S> {
  fn shutdown(&self) {
    self.inner.shutdown();
  }
}
