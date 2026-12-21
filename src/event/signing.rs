//! Drafts and host-authorized signing. No key storage or publication.

use super::{Event, VerifiedEvent, VerifyErrorKind};
use nostr::event::{Kind, UnsignedEvent};
use nostr::key::PublicKey;
use nostr::types::Timestamp;
use std::fmt;

/// Creates a kind-1 draft with verbatim text, no tags and an explicit Unix time.
/// Add any tags before requesting approval. For other kinds use
/// [`UnsignedEvent::new`] or [`crate::profile::ProfileContent::into_draft`].
#[must_use]
pub fn note_draft(author: PublicKey, created_at: u64, content: impl Into<String>) -> UnsignedEvent {
  UnsignedEvent::new(
    author,
    Timestamp::from_secs(created_at),
    Kind::TextNote,
    [],
    content,
  )
}

/// Why a host signing request produced no usable event.
#[derive(Debug)]
#[non_exhaustive]
pub enum SignError<E> {
  /// The public key is invalid or a supplied ID disagrees with the draft.
  InvalidDraft,
  /// The host withheld or revoked approval.
  Denied,
  /// The external signer failed.
  Signer(E),
  /// The signer returned different fields or a different author.
  Mismatch,
  /// The reply failed event verification.
  Invalid(VerifyErrorKind),
}

impl<E: fmt::Display> fmt::Display for SignError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidDraft => f.write_str("invalid draft key or event ID"),
      Self::Denied => f.write_str("signing permission denied"),
      Self::Signer(_) => f.write_str("external signer failed"),
      Self::Mismatch => f.write_str("signer changed the approved draft"),
      Self::Invalid(kind) => kind.fmt(f),
    }
  }
}

impl<E: std::error::Error + 'static> std::error::Error for SignError<E> {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Signer(error) => Some(error),
      _ => None,
    }
  }
}

/// Checks a host grant before requesting one signature and again on reply.
///
/// Bind `allowed` to the current account, signer, job and grant lifetime.
/// Check approval for the exact draft each time. The host owns response
/// correlation, deadlines and any child processes. Dropping this future
/// drops the pending signer future. It cannot recall an external request.
/// Recheck publication authority separately before sending.
///
/// No signer call occurs before polling, on invalid input or on initial denial.
/// Only a verified reply with identical signed fields can succeed.
pub async fn sign_with<E>(
  draft: &UnsignedEvent,
  allowed: impl Fn(&UnsignedEvent) -> bool,
  sign: impl AsyncFnOnce(&UnsignedEvent) -> Result<Event, E>,
) -> Result<VerifiedEvent, SignError<E>> {
  if draft.pubkey.xonly().is_err() || draft.verify_id().is_err() {
    return Err(SignError::InvalidDraft);
  }
  if !allowed(draft) {
    return Err(SignError::Denied);
  }
  let reply = sign(draft).await.map_err(SignError::Signer)?;
  if !allowed(draft) {
    return Err(SignError::Denied);
  }
  if reply.pubkey != draft.pubkey.to_hex()
    || reply.created_at != draft.created_at.as_secs()
    || reply.kind != u64::from(draft.kind.as_u16())
    || reply.content != draft.content
    || !draft
      .tags
      .iter()
      .map(|tag| tag.as_slice())
      .eq(reply.tags.iter())
  {
    return Err(SignError::Mismatch);
  }
  VerifiedEvent::try_from(reply).map_err(|error| SignError::Invalid(error.kind()))
}
