//! Host-controlled signing and publication for one public account.
use crate::{
  Event, VerifiedEvent,
  event::{SignError, sign_with},
  relay::{
    PoolConfig, PoolConfigError, PublishError, RelayFactory, RelayIdentity, TypedRelaySocket,
  },
  streams::{Capacity, DriverError, Shutdown, deadline_after},
};
use futures_util::{StreamExt, future::join_all};
use nostr::{event::UnsignedEvent, key::PublicKey};
use std::{collections::HashSet, fmt};

/// A public identity and shared cancellation signal. Holds no key material
/// or grants. Use a new session after revocation or restart.
#[derive(Clone, Debug)]
pub struct AccountSession {
  author: PublicKey,
  limit: Capacity,
  stop: Shutdown,
}

/// A refused publication plan. No relay operation has started.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum PlanError {
  Empty,
  TooMany,
  Duplicate,
  Config(PoolConfigError),
  WrongAccount,
}

impl fmt::Display for PlanError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::Empty => "publication requires a relay",
      Self::TooMany => "publication exceeds the relay budget",
      Self::Duplicate => "repeated publication destination",
      Self::Config(error) => return error.fmt(f),
      Self::WrongAccount => "event belongs to another account",
    })
  }
}

impl std::error::Error for PlanError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Config(error) => Some(error),
      _ => None,
    }
  }
}

/// Outcome at one destination. Acknowledgement text is untrusted relay data.
#[derive(Debug)]
#[non_exhaustive]
pub enum Attempt<P, E> {
  /// Inert relay construction failed before any network demand.
  Setup(E),
  /// No operation started for this destination.
  Denied,
  Accepted(String),
  Rejected(String),
  /// Transport ruled out delivery.
  Unsent(PublishError<P>),
  /// No definitive outcome. None means cancellation or an exhausted view.
  /// Never infer permission to resend.
  Unknown(Option<PublishError<P>>),
}

/// One destination's outcome, even if its driver later fails to retire.
#[derive(Debug)]
pub struct Publication<P, E> {
  pub outcome: Attempt<P, E>,
  pub retirement: Result<(), DriverError>,
}

impl AccountSession {
  /// Bind a public account and a maximum number of relays per call.
  pub fn new(author: PublicKey, limit: Capacity) -> Self {
    Self {
      author,
      limit,
      stop: Shutdown::new(),
    }
  }

  /// Stop this session and all its clones. Cannot recall an external signer
  /// invocation or bytes already handed to the transport. Cancel active host
  /// resources separately and await their retirement.
  pub fn revoke(&self) {
    self.stop.shutdown();
  }

  /// Request the exact draft through the host's signer. Recheck approval
  /// when the reply arrives. Cancellation drops the pending signer future.
  pub async fn sign<E>(
    &self,
    draft: &UnsignedEvent,
    allowed: impl Fn(&UnsignedEvent) -> bool,
    signer: impl AsyncFnOnce(&UnsignedEvent) -> Result<Event, E>,
  ) -> Result<VerifiedEvent, SignError<E>> {
    tokio::select! {
      biased;
      _ = self.stop.cancelled() => Err(SignError::Denied),
      result = sign_with(draft, |value| {
        value.pubkey == self.author && allowed(value) && !self.stop.is_shutdown()
      }, signer) => result,
    }
  }

  /// Attempt the exact event once per approved destination, in parallel.
  /// Results follow input order. The host must supply a factory that creates
  /// a fresh, isolated relay and driver per attempt. Reused sessions can
  /// confuse late acknowledgements with replies to an identical event.
  ///
  /// The host owns durable claims and grant lifetime. Record intent before
  /// polling. This call drives each relay inline without retries, then signals
  /// shutdown and waits up to the configured WebSocket close timeout for
  /// each driver. A stalled driver is dropped and reported separately from
  /// any acknowledgement. The factory must keep driver polls nonblocking
  /// and own its resources until the driver finishes or is dropped.
  /// `allowed` checks permission at callback time, before relay construction.
  /// It is not rechecked while publication awaits.
  /// If permission changes afterward, the host must revoke the session and
  /// await this call to collect outcomes and driver retirement errors.
  /// Dropping the call leaves any dispatched publication uncertain.
  pub async fn publish_once<F: RelayFactory>(
    &self,
    event: &VerifiedEvent,
    relays: &[RelayIdentity],
    factory: &F,
    config: &PoolConfig,
    allowed: impl Fn(&VerifiedEvent, &RelayIdentity) -> bool,
  ) -> Result<Vec<Publication<<F::Socket as TypedRelaySocket>::ParentEvent, F::Error>>, PlanError>
  {
    if event.as_event().pubkey != self.author.to_hex() {
      return Err(PlanError::WrongAccount);
    }
    config.validate().map_err(PlanError::Config)?;
    if relays.is_empty() {
      return Err(PlanError::Empty);
    }
    if relays.len() > self.limit.get() {
      return Err(PlanError::TooMany);
    }
    let mut seen = HashSet::new();
    if relays.iter().any(|r| !seen.insert(r)) {
      return Err(PlanError::Duplicate);
    }
    let allowed = &allowed;
    let config = config.clone().with_retry_attempts(0);
    let config = &config;
    let sends = relays.iter().map(|identity| async move {
      let idle = |outcome| Publication {
        outcome,
        retirement: Ok(()),
      };
      if self.stop.is_shutdown() || !allowed(event, identity) {
        return idle(Attempt::Denied);
      }
      // The callback itself may revoke this session.
      if self.stop.is_shutdown() {
        return idle(Attempt::Denied);
      }
      let (relay, mut driver) = match factory.create(identity, config) {
        Ok(pair) => pair,
        Err(error) => return idle(Attempt::Setup(error)),
      };
      let mut operation = relay
        .publish_with_timeout(
          event.as_event().clone(),
          config.relay_config().publish_timeout,
        )
        .activate();
      let reply = tokio::select! {
        biased;
        _ = self.stop.cancelled() => None,
        reply = operation.next() => reply,
        retirement = &mut driver => return Publication {
          outcome: Attempt::Unknown(None),
          retirement,
        },
      };
      drop(operation);
      relay.shutdown();
      let outcome = match reply {
        Some(Ok(ack)) if ack.accepted => Attempt::Accepted(ack.message),
        Some(Ok(ack)) => Attempt::Rejected(ack.message),
        Some(Err(e @ (PublishError::Admission(_) | PublishError::CapabilityMissing(_)))) => {
          Attempt::Unsent(e)
        }
        Some(Err(e)) => Attempt::Unknown(Some(e)),
        None => Attempt::Unknown(None),
      };
      let deadline = deadline_after(config.connection_config().websocket.close_timeout);
      let retirement = tokio::time::timeout_at(deadline, driver)
        .await
        .unwrap_or_else(|_| {
          Err(DriverError(
            "publication driver retirement timed out".into(),
          ))
        });
      Publication {
        outcome,
        retirement,
      }
    });
    Ok(join_all(sends).await)
  }
}
