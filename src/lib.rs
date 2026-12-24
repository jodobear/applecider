//! Build a Nostr feed with [`sdk::WebSocketClient`]. Start with the [local
//! timeline and network examples](sdk). Run `cargo run --locked --example recovery`
//! in the repository to see a slow reader recover a page over loopback.
//!
//! For network reads, [`sdk::ReadSession`] runs both drivers. The [history
//! example](sdk) shows how to join them after success or failure. For manual
//! control, use [`relay::WebSocketPool`] and [`sdk::WebSocketClient`].
//!
//! For local imports, convert each [`Event`] to a [`VerifiedEvent`] before
//! inserting it into an [`EventStore`](store::EventStore). Use
//! [`profile`](store::EventStore::profile) for the winner and
//! [`seen_on`](store::EventStore::seen_on) for its sources. To discover other
//! candidate relays, check sightings across [retained versions](store::EventStore::profiles_of).
//!
//! For single-owner reads with explicit reconnect policy, see [`client::follow_into`].
//! For lower-level operations, [`relay`] layers NIP-01 over [`transport`] and
//! [`streams`]. [`relay::RelayGroup`] tags results by relay.
//! [`relay::DynamicRelayGroup`] tracks changing membership.

#![forbid(unsafe_code)]

pub mod article;
pub mod client;
pub mod content;
/// Core Nostr event and filter value types.
pub mod event;
#[cfg(test)]
mod fixtures;
#[cfg(feature = "nip19")]
pub mod pointer;
pub mod profile;
/// NIP-01 client protocol and operations.
pub mod relay;
pub mod sdk;
pub mod store;
pub mod streams;
/// Protocol-neutral connection and socket building blocks.
pub mod transport;

pub use event::{
  Event, Filter, ReplaceKey, VerifiedEvent, VerifyError, VerifyErrorKind, candidate_wins,
  compare_events_newest_first,
};
pub use streams::{Driver, Source, StreamError};
