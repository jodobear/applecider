//! Public identity for rust-nostr callers that require a signer.

use nostr::event::{Event, SignEvent, UnsignedEvent};
use nostr::key::{GetPublicKey, PublicKey};
use std::convert::Infallible;
use std::fmt;

/// Supplies a public key to a rust-nostr event builder without signing authority.
///
/// Use a plain public key for reads. Use this adapter when a caller also
/// requires [`SignEvent`]. Every signing request returns [`SigningDenied`]
/// without prompting or contacting a service.
#[derive(Debug, Clone, Copy)]
pub struct ReadOnlySigner(pub PublicKey);

/// A read-only identity cannot sign events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SigningDenied;

impl fmt::Display for SigningDenied {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("read-only identity cannot sign events")
  }
}

impl std::error::Error for SigningDenied {}

impl GetPublicKey for ReadOnlySigner {
  type Error = Infallible;

  fn get_public_key(&self) -> Result<PublicKey, Self::Error> {
    Ok(self.0)
  }
}

impl SignEvent for ReadOnlySigner {
  type Error = SigningDenied;

  fn sign_event(&self, _: UnsignedEvent) -> Result<Event, SigningDenied> {
    Err(SigningDenied)
  }
}
