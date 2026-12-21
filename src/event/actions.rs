//! Offline reactions and reposts of a verified event.
use super::{Event, VerifiedEvent};
use crate::relay::RelayIdentity;
use nostr::{
  event::{Kind, Tag, UnsignedEvent},
  key::PublicKey,
  types::Timestamp,
};
use std::fmt;

/// Why a target cannot be referenced in a draft.
#[derive(Debug)]
#[non_exhaustive]
pub enum TargetError {
  /// A d tag has no value, or several d tags claim the coordinate.
  AmbiguousIdentifier,
  /// Repost content could not be encoded.
  Encoding(serde_json::Error),
}

impl fmt::Display for TargetError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::AmbiguousIdentifier => f.write_str("invalid or repeated address identifier"),
      Self::Encoding(_) => f.write_str("could not encode repost target"),
    }
  }
}

impl std::error::Error for TargetError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Encoding(error) => Some(error),
      Self::AmbiguousIdentifier => None,
    }
  }
}

pub(crate) fn address_identifier(event: &Event) -> Result<&str, TargetError> {
  let mut tags = event.tags.iter().filter(|tag| tag[0] == "d");
  match (tags.next(), tags.next()) {
    (None, _) => Ok(""),
    (Some(tag), None) if tag.len() >= 2 => Ok(&tag[1]),
    _ => Err(TargetError::AmbiguousIdentifier),
  }
}

fn target_tags(
  event: &Event,
  repost_hint: Option<&RelayIdentity>,
) -> Result<Vec<Tag>, TargetError> {
  let mut reference = Tag::parse(["e", &event.id]).expect("nonempty event tag");
  if let Some(hint) = repost_hint {
    reference.push(hint.as_str());
  }
  let mut tags = vec![
    reference,
    Tag::parse(["p", &event.pubkey]).expect("nonempty author tag"),
  ];
  let addressable = Kind::from_u16(event.kind as u16).is_addressable();
  if addressable || (repost_hint.is_some() && event.replace_key().is_some()) {
    let d = if addressable {
      address_identifier(event)?
    } else {
      ""
    };
    let coordinate = format!("{}:{}:{d}", event.kind, event.pubkey);
    tags.push(Tag::parse(["a", &coordinate]).expect("nonempty coordinate tag"));
  }
  if repost_hint.is_none() || event.kind != 1 {
    tags.push(Tag::parse(["k", &event.kind.to_string()]).expect("nonempty kind tag"));
  }
  Ok(tags)
}

/// Builds a kind-7 reaction to this exact verified version.
/// Preserves text verbatim. Addressable targets also include the coordinate.
/// A malformed or repeated d tag on an addressable target returns an error.
pub fn reaction_draft(
  author: PublicKey,
  created_at: u64,
  target: &VerifiedEvent,
  content: impl Into<String>,
) -> Result<UnsignedEvent, TargetError> {
  Ok(UnsignedEvent::new(
    author,
    Timestamp::from_secs(created_at),
    Kind::Reaction,
    target_tags(target.as_event(), None)?,
    content,
  ))
}

/// Builds a kind-6 repost of a note or a kind-16 repost of another kind.
///
/// The host supplies a public relay hint for the target. No connection is
/// opened. Content embeds the complete signed event unless a protection tag
/// is present. Invalid address identifiers and encoding failures return errors.
pub fn repost_draft(
  author: PublicKey,
  created_at: u64,
  target: &VerifiedEvent,
  hint: &RelayIdentity,
) -> Result<UnsignedEvent, TargetError> {
  let event = target.as_event();
  let tags = target_tags(event, Some(hint))?;
  let content = if event.tags.iter().any(|tag| tag[0] == "-") {
    String::new()
  } else {
    serde_json::to_string(event).map_err(TargetError::Encoding)?
  };
  let kind = if event.kind == 1 {
    Kind::Repost
  } else {
    Kind::GenericRepost
  };
  Ok(UnsignedEvent::new(
    author,
    Timestamp::from_secs(created_at),
    kind,
    tags,
    content,
  ))
}
