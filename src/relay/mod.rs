//! NIP-01 client protocol composition and NIP-45 COUNT payload validation.
//!
//! Operation factories are inert until an activated operation is first polled.
//! Live subscriptions keep running after EOSE; finite requests complete at EOSE.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use applecider::Filter;
//! use applecider::relay::{Nip01Codec, Relay, RequestEvent, SubscriptionEvent};
//! use applecider::transport::{ConnectionConfig, managed_socket};
//! use std::time::Duration;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let (socket, driver) = managed_socket("wss://relay.example.com", ConnectionConfig::default())?;
//! let driver = tokio::spawn(driver);
//! let relay = Relay::new(Nip01Codec::new(socket));
//!
//! // A finite request ends after EOSE, CLOSED, an error or its timeout.
//! let mut finite = relay
//!   .request_with_timeout(vec![Filter::default()], Duration::from_secs(5))
//!   .activate();
//! while let Some(value) = finite.next().await {
//!   let _value: Result<RequestEvent, _> = value;
//! }
//!
//! // A live subscription continues after EOSE, so bound the wait.
//! let mut live = relay.subscribe(vec![Filter::default()]).activate();
//! let _ = tokio::time::timeout(Duration::from_secs(10), async {
//!   while let Some(value) = live.next().await {
//!     let _value: Result<SubscriptionEvent, _> = value;
//!   }
//! })
//! .await;
//!
//! // Dropping the live view attempts best-effort CLOSE and releases demand.
//! drop(live);
//! relay.shutdown();
//! driver.await??;
//! # Ok(())
//! # }
//! ```
//!
//! Convenience publishing performs one attempt. Explicit generic retry remains
//! possible, but an indeterminate post-admission loss may replay an EVENT that
//! the relay already stored.
//!
//! ```no_run
//! use futures_util::StreamExt;
//! use applecider::Event;
//! use applecider::relay::{Nip01Codec, PublishAck, PublishError, Relay};
//! use applecider::streams::OperationSpec;
//! use applecider::transport::{ConnectionConfig, ManagedSocketEvent, managed_socket};
//! use std::time::Duration;
//!
//! # async fn example(event: Event) -> Result<(), Box<dyn std::error::Error>> {
//! let (socket, driver) = managed_socket("wss://relay.example.com", ConnectionConfig::default())?;
//! let driver = tokio::spawn(driver);
//! let relay = Relay::new(Nip01Codec::new(socket));
//! let safe: OperationSpec<PublishAck, PublishError<ManagedSocketEvent>, ()> =
//!   relay.publish_with_timeout(event.clone(), Duration::from_secs(10));
//! match safe.activate().next().await {
//!   // Acceptance is the relay's claim; it proves no delivery to readers.
//!   Some(Ok(PublishAck { accepted: true, .. })) => {}
//!   // An explicit rejection, distinct from a transport failure.
//!   Some(Ok(PublishAck { accepted: false, message })) => eprintln!("rejected: {message}"),
//!   // Admission failure, timeout, or an indeterminate post-admission loss.
//!   Some(Err(error)) => eprintln!("publish failed: {error}"),
//!   None => {}
//! }
//!
//! // Advanced opt-in: retry preserves emitted values and may duplicate work.
//! let risky = relay.publish_attempt(event).retry(1, |error| {
//!   matches!(error, PublishError::Indeterminate { .. })
//! });
//! let _outcome = risky.activate().next().await;
//!
//! relay.shutdown();
//! driver.await??;
//! # Ok(())
//! # }
//! ```

mod count;
pub mod group;
pub mod identity;
pub mod pool;
pub mod protocol;

pub use count::{RelayCountResponse, RelayCountResponseError};
pub use group::{
  DynamicRelayGroup, GroupConfig, GroupConfigError, GroupOperationError, GroupRelayError,
  GroupRequestCondition, GroupRequestOptions, RelayGroup, RelayTagged, WebSocketRelayGroup,
  all_conditions, all_current_relays_settled, any_condition, complete_after_first_eose,
};
pub use identity::{RelayIdentity, RelayIdentityError};
pub use pool::{
  PoolConfig, PoolConfigError, PoolDriver, PoolDriverError, PoolRemoval, PoolTermination,
  PooledRelay, PooledRelayError, ReadRelayError, ReadRelayFactory, RelayFactory, RelayPool,
  RelayPoolError, WebSocketPool, WebSocketRelayFactory, WebSocketRelayFactoryError,
};

pub use protocol::{
  ClientMessage, DecodedRelayMessage, Nip01Codec, Nip01DecodeError, Nip01EncodeError, ParentSignal,
  PublishAck, PublishError, PublishIndeterminateCause, RawRelaySocket, Relay, RelayCapabilities,
  RelayCapability, RelayConfig, RelayDiagnostic, RelayDiagnosticSource, RelayEvent, RelayMessage,
  RelayMessageMetadata, RelayMessageSource, RelayOperationError, RelaySendError, ReqAdmissionError,
  ReqEvent, ReqMode, RequestEvent, SubscriptionEvent, TypedRelaySocket, decode_client_message,
  decode_relay_message, decode_relay_message_with_event_bytes, decode_relay_message_with_metadata,
};

mod wire;
