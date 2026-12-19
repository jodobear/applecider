//! Composable asynchronous streams for communicating with Nostr relays.
//!
//! [`streams`] holds the base read-only and duplex stream contracts every
//! other layer is written against. [`transport`] implements them over real
//! full-duplex connections. [`relay`] adds NIP-01 messages and typed,
//! first-poll-lazy client operation factories. Protocol-specific types remain
//! under their canonical module.
//!
//! Fixed relay groups are built with [`relay::RelayGroup`]; they keep every
//! per-relay result attached to its [`relay::RelayIdentity`] and require the
//! application to spawn or await the pool driver it owns.
//! [`relay::DynamicRelayGroup`] adds a replay-latest membership source while
//! retaining one operation-local child tree per consumer.

#![forbid(unsafe_code)]

pub mod article;
pub mod client;
pub mod content;
/// Core Nostr event and filter value types.
pub mod event;
#[cfg(test)]
mod fixtures;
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
