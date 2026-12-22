//! Marked kind-1 replies. Relay hints never select destinations.

use super::{VerifiedEvent, is_lower_hex, note_draft};
use nostr::{
  event::{Tag, UnsignedEvent},
  key::PublicKey,
};
use std::{collections::HashSet, fmt};

/// Signed claims about a note's ancestors. IDs alone do not verify those events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoteAncestry<'a> {
  pub root: &'a str,
  pub parent: &'a str,
}

/// For a direct reply, pass the same verified note in both fields.
#[derive(Debug, Clone, Copy)]
pub struct ReplyTarget<'a> {
  pub root: &'a VerifiedEvent,
  pub parent: &'a VerifiedEvent,
}

/// Why a note cannot be classified or used for a reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReplyError {
  NotNote,
  InvalidAncestry,
  WrongRoot,
  InvalidMention,
}

impl fmt::Display for ReplyError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::NotNote => "expected a kind-1 note",
      Self::InvalidAncestry => "invalid or ambiguous note ancestry",
      Self::WrongRoot => "reply target does not match the selected thread root",
      Self::InvalidMention => "invalid mention public key",
    })
  }
}

impl std::error::Error for ReplyError {}

/// Classifies a verified kind-1 note by its marked e tags.
///
/// A single root or reply marker denotes a direct reply. Quotes and explicit
/// mentions alone return `Ok(None)`. Rejects unmarked, malformed, unknown or
/// repeated ancestry markers. Does not resolve IDs or trust optional hints.
/// To check a chain against supplied events, use [`super::resolve_note_thread`].
pub fn note_ancestry(note: &VerifiedEvent) -> Result<Option<NoteAncestry<'_>>, ReplyError> {
  let event = note.as_event();
  if event.kind != 1 {
    return Err(ReplyError::NotNote);
  }
  let mut root = None;
  let mut parent = None;
  for tag in &event.tags {
    if tag[0] != "e" {
      continue;
    }
    let slot = match tag.get(3).map(String::as_str) {
      Some("mention") => continue,
      Some("root") => &mut root,
      Some("reply") => &mut parent,
      _ => return Err(ReplyError::InvalidAncestry),
    };
    let id = tag[1].as_str();
    if !is_lower_hex(id, 64) || slot.replace(id).is_some() {
      return Err(ReplyError::InvalidAncestry);
    }
  }
  Ok(match (root, parent) {
    (None, None) => None,
    (Some(root), Some(parent)) => Some(NoteAncestry { root, parent }),
    (Some(id), None) | (None, Some(id)) => Some(NoteAncestry {
      root: id,
      parent: id,
    }),
  })
}

/// Builds a kind-1 reply for approval with [`super::sign_with`].
///
/// Requires a top-level root. A different parent must name that root in
/// its [`note_ancestry`]. This checks the signed claim, not intervening events.
/// Both markers include verified authors and empty relay hints. Notification
/// tags name root author, parent author and explicit mentions once, in order.
/// No other parent tags propagate. Invalid mention keys fail before signing.
pub fn reply_draft(
  author: PublicKey,
  created_at: u64,
  content: impl Into<String>,
  target: ReplyTarget<'_>,
  mentions: &[PublicKey],
) -> Result<UnsignedEvent, ReplyError> {
  let root = target.root.as_event();
  let parent = target.parent.as_event();
  if note_ancestry(target.root)?.is_some()
    || (parent.id != root.id
      && note_ancestry(target.parent)?.is_none_or(|refs| refs.root != root.id))
  {
    return Err(ReplyError::WrongRoot);
  }

  let mut draft = note_draft(author, created_at, content);
  for (note, marker) in [(root, "root"), (parent, "reply")] {
    draft
      .tags
      .push(Tag::parse(["e", &note.id, "", marker, &note.pubkey]).expect("nonempty event tag"));
  }
  let mut seen = HashSet::new();
  for key in [&root.pubkey, &parent.pubkey] {
    if seen.insert(key.clone()) {
      draft
        .tags
        .push(Tag::parse(["p", key]).expect("nonempty author tag"));
    }
  }
  for key in mentions {
    key.xonly().map_err(|_| ReplyError::InvalidMention)?;
    if seen.insert(key.to_hex()) {
      draft.tags.push(Tag::public_key(*key));
    }
  }
  Ok(draft)
}
