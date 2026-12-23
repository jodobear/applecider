//! Offline NIP-19 lookup targets. Enable the `nip19` feature.
//!
//! Hints are untrusted text. The caller chooses permitted kinds and destinations.
//! Check each verified result, even when the relay received an exact filter.
//! Decode the original JSON object directly into [`Event`](crate::Event).
//! An intermediate `serde_json::Value` can hide duplicate event fields.
//!
//! ```
//! use applecider::{Event, VerifiedEvent, pointer::decode};
//!
//! let pointer = decode("nevent1qqs0pnxur8lzawhpw09yr6myhqdwhxdhkc286w35fmk6pmn25nalkns32202q")?;
//! let filter = pointer.target.filter();
//! assert_eq!(filter.ids.as_ref().unwrap().len(), 1);
//! # let fixtures: std::collections::HashMap<String, Event> = serde_json::from_str(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/dev/behavior/reference/events.json")))?;
//! # let event_json = serde_json::to_string(&fixtures["OLD_41"])?;
//! # let duplicate = event_json.replacen('{', r#"{"kind":1,"#, 1);
//! # assert!(serde_json::from_str::<Event>(&duplicate).is_err());
//! let event: Event = serde_json::from_str(&event_json)?;
//! let candidate = VerifiedEvent::try_from(event)?;
//! assert!(pointer.target.matches(&candidate));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use crate::{Filter, VerifiedEvent, event::address_identifier};
use bech32::{Bech32, primitives::decode::CheckedHrpstring};
use nostr::{event::EventId, key::PublicKey};
use std::fmt;

/// A decoded public pointer. Parsing never opens a connection or updates a store.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Pointer {
  /// Identity constraints supplied by the sender.
  pub target: Target,
  /// Type 1 fields in input order, including repeats. No URL validation or grants.
  pub relay_hints: Vec<String>,
  /// Allows a host to reject extensions it does not understand.
  pub has_unknown_fields: bool,
}

/// Exact event or named address, with all supplied identity fields preserved.
#[derive(Debug, PartialEq, Eq)]
pub enum Target {
  /// An event pointer may constrain the author, kind or both.
  Event {
    id: EventId,
    author: Option<PublicKey>,
    kind: Option<u32>,
  },
  /// A named address requires all three fields.
  Address {
    identifier: String,
    author: PublicKey,
    kind: u32,
  },
}

impl Target {
  /// Build the wire filter without consulting relay hints. An empty address
  /// identifier requires an explicit `["d", ""]` tag. An absent tag does
  /// not match this filter, even if the store groups both addresses together.
  pub fn filter(&self) -> Filter {
    match self {
      Self::Event { id, author, kind } => Filter {
        ids: Some(vec![id.to_hex()]),
        authors: author.map(|key| vec![key.to_hex()]),
        kinds: kind.map(|k| vec![u64::from(k)]),
        ..Default::default()
      },
      Self::Address {
        identifier,
        author,
        kind,
      } => Filter {
        authors: Some(vec![author.to_hex()]),
        kinds: Some(vec![u64::from(*kind)]),
        tags: [("#d".into(), vec![identifier.clone()])].into(),
        ..Default::default()
      },
    }
  }

  /// Check every constraint. A relay filter can match any `d` tag, so also
  /// reject malformed or multiple identifiers on a named result.
  pub fn matches(&self, candidate: &VerifiedEvent) -> bool {
    let event = candidate.as_event();
    self.filter().matches(event)
      && match self {
        Self::Event { .. } => true,
        Self::Address { identifier, .. } => {
          address_identifier(event).is_ok_and(|value| value == identifier)
        }
      }
  }
}

/// Invalid pointer data. Diagnostics omit the original input.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecodeError {
  Encoding,
  Prefix,
  Truncated,
  Duplicate(u8),
  Identifier,
  EventId,
  Author,
  Kind,
  RelayHint,
}

impl fmt::Display for DecodeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::Encoding => "invalid Bech32 encoding or padding",
      Self::Prefix => "expected naddr or nevent",
      Self::Truncated => "truncated pointer field",
      Self::Duplicate(tag) => return write!(f, "repeated pointer field {tag}"),
      Self::Identifier => "missing or invalid UTF-8 identifier",
      Self::EventId => "expected a 32-byte event ID",
      Self::Author => "expected a 32-byte public key",
      Self::Kind => "expected a four-byte event kind",
      Self::RelayHint => "invalid UTF-8 relay hint",
    })
  }
}

impl std::error::Error for DecodeError {}

/// Decode a checksummed `nevent` or `naddr` offline. Uppercase Bech32 is
/// accepted. Unknown fields are reported but do not affect the target.
/// Missing, repeated or malformed identity fields fail the entire lookup.
pub fn decode(input: &str) -> Result<Pointer, DecodeError> {
  let checked = CheckedHrpstring::new::<Bech32>(input).map_err(|_| DecodeError::Encoding)?;
  let prefix = checked.hrp();
  let named = prefix.as_str().eq_ignore_ascii_case("naddr");
  if !named && !prefix.as_str().eq_ignore_ascii_case("nevent") {
    return Err(DecodeError::Prefix);
  }
  // The same zero-padding rule applies to conversions from whole bytes.
  checked
    .validate_segwit_padding()
    .map_err(|_| DecodeError::Encoding)?;
  let bytes: Vec<_> = checked.byte_iter().collect();
  let mut rest = bytes.as_slice();
  let mut fields = [None; 4];
  let mut relay_hints = Vec::new();
  let mut has_unknown_fields = false;
  while !rest.is_empty() {
    let [tag, size, tail @ ..] = rest else {
      return Err(DecodeError::Truncated);
    };
    let (value, next) = tail
      .split_at_checked(usize::from(*size))
      .ok_or(DecodeError::Truncated)?;
    rest = next;
    match *tag {
      0 | 2 | 3 => {
        if fields[usize::from(*tag)].replace(value).is_some() {
          return Err(DecodeError::Duplicate(*tag));
        }
      }
      1 => relay_hints.push(
        str::from_utf8(value)
          .map_err(|_| DecodeError::RelayHint)?
          .to_owned(),
      ),
      _ => has_unknown_fields = true,
    }
  }
  let [value, _, author, kind] = fields;
  let author = author
    .map(|raw| {
      let key = PublicKey::from_slice(raw).map_err(|_| DecodeError::Author)?;
      key.xonly().map_err(|_| DecodeError::Author)?;
      Ok(key)
    })
    .transpose()?;
  let kind = kind
    .map(|raw| {
      raw
        .try_into()
        .map(u32::from_be_bytes)
        .map_err(|_| DecodeError::Kind)
    })
    .transpose()?;
  let target = if named {
    Target::Address {
      identifier: str::from_utf8(value.ok_or(DecodeError::Identifier)?)
        .map_err(|_| DecodeError::Identifier)?
        .to_owned(),
      author: author.ok_or(DecodeError::Author)?,
      kind: kind.ok_or(DecodeError::Kind)?,
    }
  } else {
    Target::Event {
      id: EventId::from_slice(value.ok_or(DecodeError::EventId)?)
        .map_err(|_| DecodeError::EventId)?,
      author,
      kind,
    }
  };
  Ok(Pointer {
    target,
    relay_hints,
    has_unknown_fields,
  })
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::fixtures::{ALICE, OLD_41, signed, verified};
  use bech32::Hrp;
  use serde_json::json;

  fn encode(prefix: &str, fields: &[(u8, &[u8])]) -> String {
    let mut bytes = Vec::new();
    for &(tag, value) in fields {
      bytes.extend([tag, u8::try_from(value.len()).unwrap()]);
      bytes.extend(value);
    }
    bech32::encode::<Bech32>(Hrp::parse(prefix).unwrap(), &bytes).unwrap()
  }

  #[test]
  fn address_preserves_the_literal_identifier_and_ordered_hints() {
    let author = PublicKey::from_hex(ALICE).unwrap();
    for identifier in ["draft", " draft:雪 ", ""] {
      let input = encode(
        "naddr",
        &[
          (2, author.as_bytes()),
          (1, b"wss://one.example/"),
          (0, identifier.as_bytes()),
          (1, b"untrusted"),
          (3, &[0, 0, 117, 71]),
          (1, b"wss://one.example/"),
          (42, b"extension"),
        ],
      );
      let pointer = decode(&input).unwrap();
      assert_eq!(decode(&input.to_ascii_uppercase()).unwrap(), pointer);
      assert!(pointer.has_unknown_fields);
      assert_eq!(
        pointer.relay_hints,
        ["wss://one.example/", "untrusted", "wss://one.example/"]
      );
      assert_eq!(
        serde_json::to_value(pointer.target.filter()).unwrap(),
        json!({"authors":[ALICE],"kinds":[30023],"#d":[identifier]})
      );
    }
  }

  #[test]
  fn address_requires_one_unambiguous_identifier_on_the_verified_result() {
    let make = |tags: &[&[&str]]| signed(1, 30023, 80, tags, "");
    let good = make(&[&["d", "draft"]]);
    let author = PublicKey::from_hex(&good.as_event().pubkey).unwrap();
    let target = decode(&encode(
      "naddr",
      &[
        (0, b"draft"),
        (2, author.as_bytes()),
        (3, &30023u32.to_be_bytes()),
      ],
    ))
    .unwrap()
    .target;
    assert!(target.matches(&good));
    let conflict = make(&[&["d", "other"], &["d", "draft"]]);
    assert!(target.filter().matches(conflict.as_event()));
    assert!(!target.matches(&conflict));
    assert!(!target.matches(&make(&[&["d", "other"]])));
    let empty = Target::Address {
      identifier: String::new(),
      author,
      kind: 30023,
    };
    assert!(empty.matches(&make(&[&["d", ""]])));
    assert!(!empty.matches(&make(&[])));
  }

  #[test]
  fn event_lookup_never_loses_an_optional_constraint() {
    let old = verified(OLD_41);
    let id = EventId::from_hex(&old.as_event().id).unwrap();
    let author = PublicKey::from_hex(ALICE).unwrap();
    let bare = decode(&encode("nevent", &[(0, id.as_bytes())])).unwrap();
    assert_eq!(
      serde_json::to_value(bare.target.filter()).unwrap(),
      json!({"ids":[id.to_hex()]})
    );
    assert!(!bare.has_unknown_fields);
    assert!(bare.target.matches(&old));
    assert!(!bare.target.matches(&verified(crate::fixtures::LOW_42)));
    let constrained = |key: &PublicKey, kind: u32| {
      decode(&encode(
        "nevent",
        &[
          (0, id.as_bytes()),
          (2, key.as_bytes()),
          (3, &kind.to_be_bytes()),
        ],
      ))
      .unwrap()
      .target
    };
    assert!(constrained(&author, 0).matches(&old));
    assert!(!constrained(&author, 1).matches(&old));
    let other = PublicKey::from_hex(&signed(3, 0, 41, &[], "").as_event().pubkey).unwrap();
    assert!(!constrained(&other, 0).matches(&old));
    assert_eq!(
      serde_json::to_value(constrained(&author, 65536).filter()).unwrap(),
      json!({"ids":[id.to_hex()],"authors":[ALICE],"kinds":[65536]})
    );
  }

  #[test]
  fn valid_checksum_does_not_excuse_nonzero_padding() {
    use bech32::{ByteIterExt, Fe32, Fe32IterExt};
    let hrp = Hrp::parse("nevent").unwrap();
    let mut bytes = vec![0, 32];
    bytes.extend([0; 32]);
    let mut words: Vec<_> = bytes.into_iter().bytes_to_fes().collect();
    // One low bit changes only padding, leaving the decoded ID intact.
    assert_eq!(words.pop(), Some(Fe32::Q));
    words.push(Fe32::P);
    let bad: String = words
      .into_iter()
      .with_checksum::<Bech32>(&hrp)
      .chars()
      .collect();
    assert!(CheckedHrpstring::new::<Bech32>(&bad).is_ok());
    assert_eq!(decode(&bad), Err(DecodeError::Encoding));
  }

  #[test]
  fn malformed_pointers_fail_without_echoing_the_input() {
    let id = [1; 32];
    let author = PublicKey::from_hex(ALICE).unwrap();
    let key = author.as_bytes();
    let kind = 30023u32.to_be_bytes();
    let short = "nevent1qqs0pnxur8lzawhpw09yr6myhqdwhxdhkc286w35fmk6pmn25nalknszqd3xzeqnvyh4v";
    for (input, expected) in [
      (short.into(), DecodeError::Author),
      (
        encode("nevent", &[(0, &id), (2, &[0xff; 32])]),
        DecodeError::Author,
      ),
      (format!("{short}x"), DecodeError::Encoding),
      (encode("npub", &[(0, &id)]), DecodeError::Prefix),
      (encode("nevent", &[(0, &id[..31])]), DecodeError::EventId),
      (
        encode("nevent", &[(0, &id), (1, &[255])]),
        DecodeError::RelayHint,
      ),
      (
        encode("nevent", &[(0, &id), (3, &kind[..3])]),
        DecodeError::Kind,
      ),
      (
        encode("nevent", &[(0, &id), (2, key), (2, key)]),
        DecodeError::Duplicate(2),
      ),
      (
        encode("nevent", &[(0, &id), (3, &kind), (3, &kind)]),
        DecodeError::Duplicate(3),
      ),
      (
        encode("nevent", &[(0, &id), (0, &id)]),
        DecodeError::Duplicate(0),
      ),
      (
        encode("naddr", &[(0, b"draft"), (0, b"x"), (2, key), (3, &kind)]),
        DecodeError::Duplicate(0),
      ),
      (
        encode("naddr", &[(0, &[255]), (2, key), (3, &kind)]),
        DecodeError::Identifier,
      ),
      (
        encode("naddr", &[(2, key), (3, &kind)]),
        DecodeError::Identifier,
      ),
      (
        encode("naddr", &[(0, b"draft"), (3, &kind)]),
        DecodeError::Author,
      ),
      (
        encode("naddr", &[(0, b"draft"), (2, key)]),
        DecodeError::Kind,
      ),
      (
        bech32::encode::<Bech32>(Hrp::parse("nevent").unwrap(), &[0, 32, 1]).unwrap(),
        DecodeError::Truncated,
      ),
    ] {
      let error = decode(&input).unwrap_err();
      assert_eq!(error, expected);
      assert!(!error.to_string().is_empty());
      assert!(!error.to_string().contains(&input));
    }
  }
}
