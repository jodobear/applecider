//! Checked conversion from untrusted wire events into [`VerifiedEvent`].
//!
//! Verification uses rust-nostr's `nostr` crate. It checks field encodings and
//! ranges, recomputes the NIP-01 event ID and verifies the BIP-340 signature.
//! It does not check a request filter: a caller expecting particular events
//! still applies [`Filter::matches`](super::Filter::matches).

use super::Event;
use nostr::event::{EventId, Kind, Signature, Tag};
use nostr::key::PublicKey;
use nostr::types::Timestamp;
use std::fmt;

/// A Nostr event whose encoding, ID and signature have been checked.
///
/// The checked [`TryFrom<Event>`] conversion is the only constructor, and the
/// wrapped event cannot be mutated. Read it with [`VerifiedEvent::as_event`]
/// or take it back with [`VerifiedEvent::into_event`]. Signed fields stay
/// exactly as received, including tag order, duplicate tags, empty tag values,
/// unknown tag names, unknown kinds and content.
///
/// There is no unchecked deserialization into this type:
///
/// ```compile_fail
/// use rustic_applesauce::event::VerifiedEvent;
///
/// let _: VerifiedEvent = serde_json::from_str("{}").unwrap();
/// ```
#[derive(Debug, Clone)]
pub struct VerifiedEvent {
  event: Event,
}

impl VerifiedEvent {
  /// Returns the verified wire event.
  pub fn as_event(&self) -> &Event {
    &self.event
  }

  /// Returns the verified wire event, which is no longer marked as checked.
  pub fn into_event(self) -> Event {
    self.event
  }
}

impl TryFrom<Event> for VerifiedEvent {
  type Error = VerifyError;

  /// Checks `event` and wraps it when its ID and signature are valid.
  fn try_from(event: Event) -> Result<Self, Self::Error> {
    let checked = to_nostr(&event)?;
    if !checked.verify_id() {
      return Err(VerifyError::IdMismatch);
    }
    if !checked.verify_signature() {
      return Err(VerifyError::InvalidSignature);
    }
    Ok(Self { event })
  }
}

/// Copies `event` into rust-nostr's representation after checking encodings
/// and ranges that the wire type cannot express.
fn to_nostr(event: &Event) -> Result<nostr::event::Event, VerifyError> {
  // One accepted spelling per ID and key keeps string comparisons in filters
  // and deduplication consistent with the verified bytes.
  let id = Some(&event.id)
    .filter(|id| is_lower_hex(id, 64))
    .and_then(|id| EventId::from_hex(id).ok())
    .ok_or(VerifyError::MalformedId)?;
  let pubkey = Some(&event.pubkey)
    .filter(|pubkey| is_lower_hex(pubkey, 64))
    .and_then(|pubkey| PublicKey::from_hex(pubkey).ok())
    .filter(|pubkey| pubkey.xonly().is_ok())
    .ok_or(VerifyError::MalformedPubkey)?;
  let sig = Some(&event.sig)
    .filter(|sig| is_lower_hex(sig, 128))
    .and_then(|sig| Signature::from_hex(sig).ok())
    .ok_or(VerifyError::MalformedSig)?;
  let kind = u16::try_from(event.kind).map_err(|_| VerifyError::KindOutOfRange)?;
  let tags = event
    .tags
    .iter()
    .enumerate()
    .map(|(index, tag)| {
      // rust-nostr rejects only tags without a name.
      Tag::parse(tag.iter().cloned()).map_err(|_| VerifyError::EmptyTag { index })
    })
    .collect::<Result<Vec<_>, _>>()?;
  Ok(nostr::event::Event::new(
    id,
    pubkey,
    Timestamp::from(event.created_at),
    Kind::from_u16(kind),
    tags,
    event.content.clone(),
    sig,
  ))
}

fn is_lower_hex(value: &str, len: usize) -> bool {
  value.len() == len
    && value
      .bytes()
      .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Why an [`Event`] failed verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum VerifyError {
  /// `id` is not 64 lowercase hexadecimal characters.
  MalformedId,
  /// `pubkey` is not 64 lowercase hexadecimal characters naming a valid
  /// x-only public key.
  MalformedPubkey,
  /// `sig` is not 128 lowercase hexadecimal characters.
  MalformedSig,
  /// `kind` exceeds the NIP-01 range `0..=65535`.
  KindOutOfRange,
  /// The tag at `index` has no elements, so it has no name.
  EmptyTag {
    /// Position of the empty tag in `tags`.
    index: usize,
  },
  /// `id` differs from the hash of the event's signed fields.
  IdMismatch,
  /// `sig` is not a valid signature of `id` by `pubkey`.
  InvalidSignature,
}

impl fmt::Display for VerifyError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::MalformedId => f.write_str("event id is not 64 lowercase hex characters"),
      Self::MalformedPubkey => f.write_str("event pubkey is not a lowercase hex x-only public key"),
      Self::MalformedSig => f.write_str("event sig is not 128 lowercase hex characters"),
      Self::KindOutOfRange => f.write_str("event kind exceeds 65535"),
      Self::EmptyTag { index } => write!(f, "event tag {index} is empty"),
      Self::IdMismatch => f.write_str("event id does not match its signed fields"),
      Self::InvalidSignature => f.write_str("event signature is invalid"),
    }
  }
}

impl std::error::Error for VerifyError {}

#[cfg(test)]
mod tests {
  use super::{VerifiedEvent, VerifyError};
  use crate::event::Event;

  /// Signed by a third party. Copied from rust-nostr's test suite.
  const NETWORK_NOTE: &str = r##"{"id":"c8acc12a232ea6caedfaaf0c52148635de6ffd312c3f432c6eca11720c102e54","pubkey":"27154fb873badf69c3ea83a0da6e65d6a150d2bf8f7320fc3314248d74645c64","created_at":1687070234,"kind":1,"tags":[["t","joininbox"],["t","joinmarket"],["p","aac07d95089ce6adf08b9156d43c1a4ab594c6130b7dcb12ec199008c5819a2f"]],"content":"#JoininBox is a minimalistic, security focused Linux environment for #JoinMarket with a terminal based graphical menu.\n\nnostr:npub14tq8m9ggnnn2muytj9tdg0q6f26ef3snpd7ukyhvrxgq33vpnghs8shy62 👍🧡\n\nhttps://www.nobsbitcoin.com/joininbox-v0-8-0/","sig":"e27062b1b7187ffa0b521dab23fff6c6b62c00fd1b029e28368d7d070dfb225f7e598e3b1c6b1e2335b286ec3702492bce152035105b934f594cd7323d84f0ee"}"##;

  /// Signed with a published test key. Covers unknown tag names, empty tag
  /// values, a name-only tag, duplicate tags and escaped content.
  const UNUSUAL_TAGS: &str = r##"{"id":"9ccafd06b3a7a935ef61dcfdde36de009d083536b3bf296aa149676243493014","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":1700000000,"kind":1,"tags":[["e","c8acc12a232ea6caedfaaf0c52148635de6ffd312c3f432c6eca11720c102e54","","root"],["client-x","value","","extra"],["x"],["t","dup"],["t","dup"],["p",""]],"content":"héllo \"nostr\"\n🌰\t\\ done","sig":"d193fe86340926b0f27cdd4c48e8799874f1dbb43b906438d17d046b9b6dcc59f3a07dafa0216ea71ca1f55f6a1d4fd56d93755b804a8e6683561bab10aafcc0"}"##;

  /// Signed with the same test key at the largest NIP-01 kind.
  const MAX_KIND: &str = r##"{"id":"3da61be633494aed4dbcf1ad47c83162b4a11d28f179e462e10a83c3644b9886","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":1700000001,"kind":65535,"tags":[],"content":"","sig":"a895a5a7cf542664f2296d26cc2354621d78801db0aa27002fff7dc0a568490fccc669be971c8e00150a93c7d7c8298b90485e10d8b074aefca4203b62d90b63"}"##;

  fn parse(json: &str) -> Event {
    serde_json::from_str(json).unwrap()
  }

  /// Recomputes the NIP-01 ID so a tampered event passes the ID check.
  fn rehash(event: &mut Event) {
    let pubkey = nostr::key::PublicKey::from_hex(&event.pubkey).unwrap();
    let tags = event
      .tags
      .iter()
      .map(|tag| nostr::event::Tag::parse(tag.iter().cloned()).unwrap())
      .collect();
    event.id = nostr::event::EventId::compute(
      &pubkey,
      &event.created_at.into(),
      &nostr::event::Kind::from_u16(event.kind.try_into().unwrap()),
      &nostr::event::Tags::from_list(tags),
      &event.content,
    )
    .to_hex();
  }

  #[test]
  fn signed_fixtures_are_accepted_unchanged() {
    for json in [NETWORK_NOTE, UNUSUAL_TAGS, MAX_KIND] {
      let verified = VerifiedEvent::try_from(parse(json)).unwrap();
      assert_eq!(serde_json::to_string(verified.as_event()).unwrap(), json);
    }
  }

  type Tamper = fn(&mut Event);

  /// Applies `tamper` to a valid event and returns the verification error.
  fn rejection(tamper: Tamper) -> VerifyError {
    let mut event = parse(UNUSUAL_TAGS);
    tamper(&mut event);
    VerifiedEvent::try_from(event).unwrap_err()
  }

  #[test]
  fn tampered_fields_fail_the_id_check() {
    let cases: [(&str, Tamper); 7] = [
      ("author", |e| e.pubkey = parse(NETWORK_NOTE).pubkey),
      ("id", |e| e.id.replace_range(..1, "0")),
      ("content", |e| e.content.push('!')),
      ("created_at", |e| e.created_at += 1),
      ("kind", |e| e.kind = 2),
      ("tag value", |e| e.tags[3][1] = "other".into()),
      ("tag order", |e| e.tags.swap(0, 1)),
    ];
    for (name, tamper) in cases {
      assert_eq!(rejection(tamper), VerifyError::IdMismatch, "{name}");
    }
  }

  #[test]
  fn tampered_signature_or_rehashed_fields_fail_the_signature_check() {
    let cases: [(&str, Tamper); 4] = [
      ("signature bit", |e| e.sig.replace_range(..1, "f")),
      ("signature from another event", |e| {
        e.sig = parse(NETWORK_NOTE).sig
      }),
      ("rehashed content", |e| {
        e.content.push('!');
        rehash(e);
      }),
      ("rehashed author", |e| {
        e.pubkey = parse(NETWORK_NOTE).pubkey;
        rehash(e);
      }),
    ];
    for (name, tamper) in cases {
      assert_eq!(rejection(tamper), VerifyError::InvalidSignature, "{name}");
    }
  }

  #[test]
  fn malformed_encodings_and_ranges_are_rejected() {
    let cases: [(&str, Tamper, VerifyError); 9] = [
      (
        "uppercase id",
        |e| e.id.make_ascii_uppercase(),
        VerifyError::MalformedId,
      ),
      ("short id", |e| e.id.truncate(62), VerifyError::MalformedId),
      (
        "uppercase pubkey",
        |e| e.pubkey.make_ascii_uppercase(),
        VerifyError::MalformedPubkey,
      ),
      // No curve point has this x-coordinate, which exceeds the field size.
      (
        "pubkey off curve",
        |e| e.pubkey = "f".repeat(64),
        VerifyError::MalformedPubkey,
      ),
      (
        "uppercase sig",
        |e| e.sig.make_ascii_uppercase(),
        VerifyError::MalformedSig,
      ),
      (
        "long sig",
        |e| e.sig.push_str("00"),
        VerifyError::MalformedSig,
      ),
      // Truncating this kind to 16 bits would yield the signed kind 1.
      (
        "kind wraps to 1",
        |e| e.kind = 65_537,
        VerifyError::KindOutOfRange,
      ),
      (
        "largest kind",
        |e| e.kind = u64::MAX,
        VerifyError::KindOutOfRange,
      ),
      (
        "empty tag",
        |e| e.tags.insert(2, Vec::new()),
        VerifyError::EmptyTag { index: 2 },
      ),
    ];
    for (name, tamper, expected) in cases {
      assert_eq!(rejection(tamper), expected, "{name}");
    }
  }
}
