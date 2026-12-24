use super::Client;
use crate::{
  relay::{
    PoolDriverError, PooledRelay, RelayFactory, RelayPool, RelayPoolError, TypedRelaySocket,
  },
  store::EventStore,
  streams::Capacity,
};
use std::{error::Error, fmt};
use tokio::task::{JoinError, JoinHandle};

/// Setup failed before either driver started. The caller can reuse the store.
#[derive(Debug)]
#[non_exhaustive]
pub struct OpenError<E> {
  /// The relay or pool error.
  pub reason: RelayPoolError<E>,
  /// The original store, including its active watches.
  pub store: Box<EventStore>,
}

impl<E: fmt::Display> fmt::Display for OpenError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.reason.fmt(f)
  }
}

impl<E: Error + 'static> Error for OpenError<E> {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    Some(&self.reason)
  }
}

/// Owns the client and pool tasks. Call [`Self::shutdown`] after success or
/// failure. Dropping the session aborts both tasks, even during shutdown.
/// Cancellation cannot confirm cleanup or recover the store.
#[must_use]
pub struct ReadSession<F: RelayFactory> {
  client: Client<F::Socket>,
  pool: RelayPool<F>,
  owner: JoinHandle<EventStore>,
  network: JoinHandle<Result<(), PoolDriverError>>,
}

/// Both tasks have ended. Inspect shutdown even if the read failed.
#[must_use]
#[non_exhaustive]
pub struct SessionEnd {
  /// Available unless the store task failed, including on pool failure.
  pub store: Option<EventStore>,
  /// The failures of either or both drivers.
  pub shutdown: Result<(), ShutdownError>,
}

/// All driver failures observed while joining a [`ReadSession`].
#[derive(Debug)]
#[non_exhaustive]
pub struct ShutdownError {
  /// Store task panicked or was cancelled.
  pub store: Option<JoinError>,
  /// Pool task panicked or was cancelled.
  pub network: Option<JoinError>,
  /// Pool returned a child driver failure.
  pub pool: Option<PoolDriverError>,
}

impl fmt::Display for ShutdownError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(
      match (
        self.store.is_some(),
        self.network.is_some() || self.pool.is_some(),
      ) {
        (true, true) => "store and relay drivers failed during shutdown",
        (true, false) => "store driver failed during shutdown",
        _ => "relay driver failed during shutdown",
      },
    )
  }
}

impl Error for ShutdownError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self
      .store
      .as_ref()
      .or(self.network.as_ref())
      .map(|e| e as _)
      .or_else(|| self.pool.as_ref().map(|e| e as _))
  }
}

impl<F, S> ReadSession<F>
where
  F: RelayFactory<Socket = S>,
  S: TypedRelaySocket,
  S::ParentEvent: Sync,
{
  /// Validate the first relay with the supplied factory and default pool
  /// settings before spawning either task. Local reads start no network I/O.
  /// On failure [`OpenError`] returns the supplied store unchanged.
  /// See [`Client::open`] for the read budget and clock.
  ///
  /// # Panics
  /// Requires a running Tokio runtime.
  pub fn open(
    factory: F,
    url: &str,
    store: EventStore,
    max_reads: Capacity,
    now: impl Fn() -> u64 + Send + 'static,
  ) -> Result<(Self, PooledRelay<S>), OpenError<F::Error>> {
    let setup = RelayPool::new(factory, Default::default())
      .map_err(RelayPoolError::Config)
      .and_then(|(pool, network)| {
        let relay = pool.relay(url)?;
        Ok((pool, network, relay))
      });
    let (pool, network, relay) = match setup {
      Ok(parts) => parts,
      Err(reason) => {
        return Err(OpenError {
          reason,
          store: Box::new(store),
        });
      }
    };
    let (client, driver) = Client::open(store, max_reads, now);
    let session = Self {
      client,
      pool,
      owner: tokio::spawn(driver),
      network: tokio::spawn(network),
    };
    Ok((session, relay))
  }

  /// Shared handle for local, finite and live reads.
  pub fn client(&self) -> &Client<S> {
    &self.client
  }

  /// Look up additional relays through the same factory.
  pub fn pool(&self) -> &RelayPool<F> {
    &self.pool
  }

  /// Stop client and relay operations, including those held by clones, and
  /// join both tasks. Existing profile and insert watches follow the returned store.
  pub async fn shutdown(mut self) -> SessionEnd {
    self.client.shutdown();
    self.pool.shutdown();
    let (store, network) = tokio::join!(&mut self.owner, &mut self.network);
    let (store, error) = match store {
      Ok(store) => (Some(store), None),
      Err(error) => (None, Some(error)),
    };
    let (network, pool) = match network {
      Ok(result) => (None, result.err()),
      Err(error) => (Some(error), None),
    };
    let shutdown = if error.is_none() && network.is_none() && pool.is_none() {
      Ok(())
    } else {
      Err(ShutdownError {
        store: error,
        network,
        pool,
      })
    };
    SessionEnd { store, shutdown }
  }
}

impl<F: RelayFactory> Drop for ReadSession<F> {
  fn drop(&mut self) {
    self.owner.abort();
    self.network.abort();
  }
}
