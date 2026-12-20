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
use std::sync::Arc;

/// A Nostr event whose encoding, ID and signature have been checked.
///
/// The checked [`TryFrom<Event>`] conversion is the public constructor. The
/// wrapped event cannot be mutated. Read it with [`VerifiedEvent::as_event`]
/// or take it back with [`VerifiedEvent::into_event`]. Its fields are
/// unchanged from the input [`Event`], including tag order, duplicate tags,
/// empty tag values, unknown tag names, unknown kinds and content.
///
/// Clones share one allocation, so a store can index the same event in
/// several places without copying it.
///
/// There is no unchecked deserialization into this type:
///
/// ```compile_fail
/// use applecider::event::VerifiedEvent;
///
/// let _: VerifiedEvent = serde_json::from_str("{}").unwrap();
/// ```
#[derive(Debug, Clone)]
pub struct VerifiedEvent {
  event: Arc<Event>,
}

impl VerifiedEvent {
  /// Returns the verified wire event.
  pub fn as_event(&self) -> &Event {
    &self.event
  }

  /// Returns the verified wire event, which is no longer marked as checked.
  ///
  /// Copies the event only when a clone of this value still shares it.
  pub fn into_event(self) -> Event {
    Arc::unwrap_or_clone(self.event)
  }
}

impl TryFrom<Event> for VerifiedEvent {
  type Error = VerifyError;

  /// Checks `event` and wraps it when its ID and signature are valid.
  ///
  /// On failure, the error returns `event` unchanged.
  fn try_from(event: Event) -> Result<Self, Self::Error> {
    Self::verify(event, None)
  }
}

impl VerifiedEvent {
  #[expect(
    clippy::result_large_err,
    reason = "Match TryFrom and return the rejected event without an extra allocation"
  )]
  pub(crate) fn verify(event: Event, author: Option<&Self>) -> Result<Self, VerifyError> {
    let header = match Header::parse(&event, author) {
      Ok(header) => header,
      Err(kind) => return Err(VerifyError { kind, event }),
    };
    let (outcome, event) = header.verify(event);
    match outcome {
      Ok(()) => Ok(Self {
        event: Arc::new(event),
      }),
      Err(kind) => Err(VerifyError { kind, event }),
    }
  }
}

/// Typed fields whose encodings and ranges the wire type cannot express.
struct Header {
  id: EventId,
  pubkey: PublicKey,
  kind: Kind,
  sig: Signature,
}

impl Header {
  fn parse(event: &Event, author: Option<&VerifiedEvent>) -> Result<Self, VerifyErrorKind> {
    // One accepted spelling per ID and key keeps string comparisons in filters
    // and deduplication consistent with the verified bytes.
    let id = Some(&event.id)
      .filter(|id| is_lower_hex(id, 64))
      .and_then(|id| EventId::from_hex(id).ok())
      .ok_or(VerifyErrorKind::MalformedId)?;
    let pubkey = Some(&event.pubkey)
      .filter(|pubkey| is_lower_hex(pubkey, 64))
      .and_then(|pubkey| PublicKey::from_hex(pubkey).ok())
      // An exact retained key already passed the curve check. rust-nostr still
      // verifies the incoming event's own ID and signature on every delivery.
      .filter(|key| {
        author.is_some_and(|row| row.as_event().pubkey == event.pubkey) || key.xonly().is_ok()
      })
      .ok_or(VerifyErrorKind::MalformedPubkey)?;
    let sig = Some(&event.sig)
      .filter(|sig| is_lower_hex(sig, 128))
      .and_then(|sig| Signature::from_hex(sig).ok())
      .ok_or(VerifyErrorKind::MalformedSig)?;
    let kind = u16::try_from(event.kind).map_err(|_| VerifyErrorKind::KindOutOfRange)?;
    if let Some(index) = event.tags.iter().position(Vec::is_empty) {
      return Err(VerifyErrorKind::EmptyTag { index });
    }
    Ok(Self {
      id,
      pubkey,
      kind: Kind::from_u16(kind),
      sig,
    })
  }

  /// Recomputes the ID and checks the signature, returning `event` unchanged.
  ///
  /// Tags and content move into rust-nostr's event and back out, so large
  /// events are not copied.
  fn verify(self, event: Event) -> (Result<(), VerifyErrorKind>, Event) {
    let Event {
      id,
      pubkey,
      created_at,
      kind,
      tags,
      content,
      sig,
    } = event;
    let tags = tags
      .into_iter()
      .map(|tag| Tag::parse(tag).expect("Header::parse rejects empty tags"));
    let checked = nostr::event::Event::new(
      self.id,
      self.pubkey,
      Timestamp::from(created_at),
      self.kind,
      tags,
      content,
      self.sig,
    );
    let outcome = if !checked.verify_id() {
      Err(VerifyErrorKind::IdMismatch)
    } else if !checked.verify_signature() {
      Err(VerifyErrorKind::InvalidSignature)
    } else {
      Ok(())
    };
    let event = Event {
      id,
      pubkey,
      created_at,
      kind,
      tags: checked.tags.into_iter().map(Tag::to_vec).collect(),
      content: checked.content,
      sig,
    };
    (outcome, event)
  }
}

pub(crate) fn is_lower_hex(value: &str, len: usize) -> bool {
  value.len() == len
    && value
      .bytes()
      .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A failed [`VerifiedEvent`] conversion, holding the rejected event.
#[derive(Debug, Clone)]
pub struct VerifyError {
  kind: VerifyErrorKind,
  event: Event,
}

impl VerifyError {
  /// Returns the check that failed.
  pub fn kind(&self) -> VerifyErrorKind {
    self.kind
  }

  /// Returns the rejected event, unchanged from the conversion input.
  pub fn event(&self) -> &Event {
    &self.event
  }

  /// Returns the rejected event, unchanged from the conversion input.
  pub fn into_event(self) -> Event {
    self.event
  }
}

impl fmt::Display for VerifyError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.kind.fmt(f)
  }
}

impl std::error::Error for VerifyError {}

/// The check an [`Event`] failed during verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum VerifyErrorKind {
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

impl fmt::Display for VerifyErrorKind {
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

#[cfg(test)]
mod tests {
  use super::{VerifiedEvent, VerifyErrorKind};
  use crate::event::Event;
  // The WASM probe runs these tests in a browser.
  #[cfg(target_arch = "wasm32")]
  use wasm_bindgen_test::wasm_bindgen_test as test;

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

  #[test]
  fn clones_share_the_event_until_taken_back() {
    let verified = VerifiedEvent::try_from(parse(UNUSUAL_TAGS)).unwrap();
    let clone = verified.clone();
    assert!(std::ptr::eq(verified.as_event(), clone.as_event()));

    let taken = clone.into_event();
    assert_eq!(serde_json::to_string(&taken).unwrap(), UNUSUAL_TAGS);
    assert_eq!(verified.into_event().id, taken.id);
  }

  type Tamper = fn(&mut Event);

  /// Applies `tamper` to a valid event and returns the failed check.
  fn rejection(tamper: Tamper) -> VerifyErrorKind {
    let mut event = parse(UNUSUAL_TAGS);
    tamper(&mut event);
    VerifiedEvent::try_from(event).unwrap_err().kind()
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
      assert_eq!(rejection(tamper), VerifyErrorKind::IdMismatch, "{name}");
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
      assert_eq!(
        rejection(tamper),
        VerifyErrorKind::InvalidSignature,
        "{name}"
      );
    }
  }

  #[test]
  fn retained_author_does_not_vouch_for_incoming_events() {
    let author = VerifiedEvent::try_from(parse(UNUSUAL_TAGS)).unwrap();
    let cases: [(Tamper, VerifyErrorKind); 3] = [
      (|e| e.content.push('!'), VerifyErrorKind::IdMismatch),
      (
        |e| e.sig = parse(UNUSUAL_TAGS).sig,
        VerifyErrorKind::InvalidSignature,
      ),
      (
        |e| {
          e.pubkey = "f".repeat(64);
          e.sig.clear();
        },
        VerifyErrorKind::MalformedPubkey,
      ),
    ];
    for (tamper, expected) in cases {
      let mut event = parse(MAX_KIND);
      tamper(&mut event);
      let error = VerifiedEvent::verify(event, Some(&author)).unwrap_err();
      assert_eq!(error.kind(), expected);
    }
    VerifiedEvent::verify(parse(MAX_KIND), Some(&author)).unwrap();
  }

  #[test]
  fn malformed_encodings_and_ranges_are_rejected() {
    let cases: [(&str, Tamper, VerifyErrorKind); 12] = [
      (
        "uppercase id",
        |e| e.id.make_ascii_uppercase(),
        VerifyErrorKind::MalformedId,
      ),
      (
        "short id",
        |e| e.id.truncate(62),
        VerifyErrorKind::MalformedId,
      ),
      (
        "non-hex id",
        |e| e.id.replace_range(..1, "g"),
        VerifyErrorKind::MalformedId,
      ),
      (
        "non-hex pubkey",
        |e| e.pubkey.replace_range(..1, "g"),
        VerifyErrorKind::MalformedPubkey,
      ),
      (
        "non-hex sig",
        |e| e.sig.replace_range(..1, "g"),
        VerifyErrorKind::MalformedSig,
      ),
      (
        "uppercase pubkey",
        |e| e.pubkey.make_ascii_uppercase(),
        VerifyErrorKind::MalformedPubkey,
      ),
      // No curve point has this x-coordinate, which exceeds the field size.
      (
        "pubkey off curve",
        |e| e.pubkey = "f".repeat(64),
        VerifyErrorKind::MalformedPubkey,
      ),
      (
        "uppercase sig",
        |e| e.sig.make_ascii_uppercase(),
        VerifyErrorKind::MalformedSig,
      ),
      (
        "long sig",
        |e| e.sig.push_str("00"),
        VerifyErrorKind::MalformedSig,
      ),
      // Truncating this kind to 16 bits would yield the signed kind 1.
      (
        "kind wraps to 1",
        |e| e.kind = 65_537,
        VerifyErrorKind::KindOutOfRange,
      ),
      (
        "largest kind",
        |e| e.kind = u64::MAX,
        VerifyErrorKind::KindOutOfRange,
      ),
      (
        "empty tag",
        |e| e.tags.insert(2, Vec::new()),
        VerifyErrorKind::EmptyTag { index: 2 },
      ),
    ];
    for (name, tamper, expected) in cases {
      assert_eq!(rejection(tamper), expected, "{name}");
    }
  }

  #[test]
  fn rejected_event_is_returned_unchanged() {
    let cases: [Tamper; 3] = [
      |e| e.tags.push(Vec::new()),
      |e| e.content.push('!'),
      |e| e.sig.replace_range(..1, "f"),
    ];
    for tamper in cases {
      let mut event = parse(UNUSUAL_TAGS);
      tamper(&mut event);
      let expected = serde_json::to_string(&event).unwrap();
      let error = VerifiedEvent::try_from(event).unwrap_err();
      assert_eq!(
        serde_json::to_string(&error.into_event()).unwrap(),
        expected
      );
    }
  }
}
