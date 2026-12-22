//! Nostr event values, filter values, and their pure matching helpers.
//!
//! [`VerifiedEvent`] marks an event whose ID and signature have been checked.

mod actions;
mod readonly;
mod reply;
mod signing;
mod thread;
mod verified;

pub(crate) use actions::address_identifier;
pub use actions::{TargetError, reaction_draft, repost_draft};
pub use readonly::{ReadOnlySigner, SigningDenied};
pub use reply::{NoteAncestry, ReplyError, ReplyTarget, note_ancestry, reply_draft};
pub use signing::{SignError, note_draft, sign_with};
pub use thread::{ThreadPosition, resolve_note_thread};
pub(crate) use verified::is_lower_hex;
pub use verified::{VerifiedEvent, VerifyError, VerifyErrorKind};

use serde::{Deserialize, Serialize};
use std::cmp::{Ordering, Reverse};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize)]
/// A Nostr event in wire format. Decoding alone does not verify its ID or signature;
/// [`VerifiedEvent::try_from`] checks both. Deserialization requires an object
/// with each known field exactly once. Unknown extensions are validated and ignored.
pub struct Event {
  pub id: String,
  pub pubkey: String,
  pub created_at: u64,
  pub kind: u64,
  pub tags: Vec<Vec<String>>,
  pub content: String,
  pub sig: String,
}

impl<'de> Deserialize<'de> for Event {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    use serde::de::{Error, MapAccess, Visitor};
    struct Object;
    impl<'de> Visitor<'de> for Object {
      type Value = Event;
      fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("an event object")
      }
      fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Event, A::Error> {
        let (mut id, mut pubkey, mut created_at, mut kind, mut tags, mut content, mut sig) =
          (None, None, None, None, None, None, None);
        macro_rules! field {
          ($slot:ident) => {{
            if $slot.is_some() {
              return Err(A::Error::duplicate_field(stringify!($slot)));
            }
            $slot = Some(map.next_value()?);
          }};
        }
        while let Some(key) = map.next_key::<String>()? {
          match key.as_str() {
            "id" => field!(id),
            "pubkey" => field!(pubkey),
            "created_at" => field!(created_at),
            "kind" => field!(kind),
            "tags" => field!(tags),
            "content" => field!(content),
            "sig" => field!(sig),
            _ => {
              // Validate extension strings too; IgnoredAny accepts lone surrogates.
              map.next_value::<serde_json::Value>()?;
            }
          }
        }
        Ok(Event {
          id: id.ok_or_else(|| A::Error::missing_field("id"))?,
          pubkey: pubkey.ok_or_else(|| A::Error::missing_field("pubkey"))?,
          created_at: created_at.ok_or_else(|| A::Error::missing_field("created_at"))?,
          kind: kind.ok_or_else(|| A::Error::missing_field("kind"))?,
          tags: tags.ok_or_else(|| A::Error::missing_field("tags"))?,
          content: content.ok_or_else(|| A::Error::missing_field("content"))?,
          sig: sig.ok_or_else(|| A::Error::missing_field("sig"))?,
        })
      }
    }
    deserializer.deserialize_map(Object)
  }
}

/// Identifies one replaceable event slot as `(kind, pubkey, d_tag)`.
///
/// The `d_tag` is empty for replaceable kinds that are not addressable.
pub type ReplaceKey = (u64, String, String);

/// Orders events newest-first with the NIP-01 lower-ID tie break.
pub fn compare_events_newest_first(a: &Event, b: &Event) -> Ordering {
  replacement_rank(a).cmp(&replacement_rank(b))
}

/// Returns `event`'s place in NIP-01 replacement order: the lower rank wins.
pub(crate) fn replacement_rank(event: &Event) -> (Reverse<u64>, &str) {
  (Reverse(event.created_at), &event.id)
}

/// Returns whether `candidate` wins the NIP-01 replacement ordering.
pub fn candidate_wins(candidate: &Event, current: &Event) -> bool {
  compare_events_newest_first(candidate, current).is_lt()
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
/// A NIP-01 filter with NIP-91 AND tags used to select events.
///
/// Each decoded field name may occur only once per filter. For compatibility,
/// a single `null` for any of the six optional fields means omission. Tag
/// selectors require string arrays. Decode JSON directly into this type
/// to catch duplicates before a JSON map discards them.
///
/// Fields within one filter are combined with logical AND. Values within
/// `ids`, `authors` and `kinds` are combined with logical OR. A NIP-91 `&t`
/// key requires every listed value; an empty `&t` list adds no constraint.
/// An absent tag selector adds no constraint. An explicitly empty NIP-01
/// `#t` list matches nothing. A nonempty `#t` list requires any of its values
/// not also listed under `&t`; when all are covered, it adds no constraint.
/// Unsupported keys, including bare `#` or `&`, make the filter invalid.
/// Relay operations reject invalid filters; direct matching returns false.
pub struct Filter {
  /// Exact event IDs accepted by this filter.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub ids: Option<Vec<String>>,
  /// Exact author public keys accepted by this filter.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub authors: Option<Vec<String>>,
  /// Event kinds accepted by this filter.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub kinds: Option<Vec<u64>>,
  /// Earliest accepted `created_at` timestamp, inclusive.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub since: Option<u64>,
  /// Latest accepted `created_at` timestamp, inclusive.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub until: Option<u64>,
  /// Relay history hint: the most recent stored events to return initially.
  #[serde(skip_serializing_if = "Option::is_none")]
  pub limit: Option<usize>,
  /// NIP-01 and NIP-91 constraints keyed by `#<tag-name>` or `&<tag-name>`.
  #[serde(flatten, deserialize_with = "deserialize_tags")]
  pub tags: HashMap<String, Vec<String>>,
}

// Serde checks duplicate named fields. Check the remaining selectors before
// collecting them into a map that would keep only the last value.
fn deserialize_tags<'de, D: serde::Deserializer<'de>>(
  deserializer: D,
) -> Result<HashMap<String, Vec<String>>, D::Error> {
  use serde::de::{Error, MapAccess, Visitor};

  struct Tags;
  impl<'de> Visitor<'de> for Tags {
    type Value = HashMap<String, Vec<String>>;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
      f.write_str("unique filter selectors with string arrays")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
      let mut tags = HashMap::new();
      while let Some((key, values)) = map.next_entry()? {
        if tags.insert(key, values).is_some() {
          return Err(A::Error::custom("duplicate filter selector"));
        }
      }
      Ok(tags)
    }
  }
  deserializer.deserialize_map(Tags)
}

impl Filter {
  /// Returns the unsupported selector key, if any. Field names cannot be tags.
  pub(crate) fn unsupported_tag_key(&self) -> Option<&str> {
    self.tags.keys().find_map(|key| {
      let valid = key
        .strip_prefix(['#', '&'])
        .is_some_and(|name| !name.is_empty());
      (!valid).then_some(key.as_str())
    })
  }

  /// Returns whether `event` satisfies every constraint in this filter.
  ///
  /// `limit` does not affect matching. Timeline queries apply it after matching.
  pub fn matches(&self, event: &Event) -> bool {
    if self
      .ids
      .as_ref()
      .is_some_and(|ids| !ids.contains(&event.id))
    {
      return false;
    }
    self.matches_after_id(event)
  }

  // The caller must establish ID membership first, either here or by
  // looking up a selected ID in the store's exact-key map.
  pub(crate) fn matches_after_id(&self, event: &Event) -> bool {
    if self
      .authors
      .as_ref()
      .is_some_and(|authors| !authors.contains(&event.pubkey))
    {
      return false;
    }
    self.matches_after_id_and_author(event)
  }

  // The timeline's selected author ranges establish membership without a
  // second linear search. This path still checks kind, time and tags.
  pub(crate) fn matches_after_id_and_author(&self, event: &Event) -> bool {
    if self
      .kinds
      .as_ref()
      .is_some_and(|kinds| !kinds.contains(&event.kind))
    {
      return false;
    }
    if self.since.is_some_and(|since| event.created_at < since) {
      return false;
    }
    if self.until.is_some_and(|until| event.created_at > until) {
      return false;
    }

    self.tags.is_empty() || self.matches_tags(event)
  }

  fn matches_tags(&self, event: &Event) -> bool {
    if self.unsupported_tag_key().is_some() {
      return false;
    }
    for (key, values) in self.tags.iter().filter(|(key, _)| key.starts_with('&')) {
      if values.is_empty() {
        continue;
      }
      let name = &key[1..];
      if !values.iter().all(|value| event.has_tag_value(name, value)) {
        return false;
      }
    }

    for (key, values) in self.tags.iter().filter(|(key, _)| key.starts_with('#')) {
      if values.is_empty() {
        return false;
      }
      let name = &key[1..];
      let and_values = self.tags.iter().find_map(|(key, values)| {
        key
          .strip_prefix('&')
          .filter(|and_name| *and_name == name)
          .map(|_| values)
      });
      let mut values = values
        .iter()
        .filter(|value| !and_values.is_some_and(|and_values| and_values.contains(value)));
      let Some(first) = values.next() else {
        continue;
      };
      if !event.has_tag_value(name, first) && !values.any(|value| event.has_tag_value(name, value))
      {
        return false;
      }
    }

    true
  }

  /// Returns a relay-compatible copy of this NIP-91 filter.
  ///
  /// Every `&tag` value is also added to its corresponding `#tag` list. Relays
  /// without NIP-91 can then return a broader OR result which clients can
  /// post-filter locally with [`Filter::matches`]. Explicitly empty `#tag`
  /// lists stay empty, preserving their match-nothing constraint. Keep the
  /// original filter for local verification of relay results.
  pub fn with_nip91_compatibility(&self) -> Self {
    let mut compatible = self.clone();
    for (key, values) in self.tags.iter().filter(|(key, _)| key.starts_with('&')) {
      if values.is_empty() {
        continue;
      }
      let or_key = format!("#{}", &key[1..]);
      if self.tags.get(&or_key).is_some_and(Vec::is_empty) {
        continue;
      }
      let or_values = compatible.tags.entry(or_key).or_default();
      for value in values {
        if !or_values.contains(value) {
          or_values.push(value.clone());
        }
      }
    }
    compatible
  }
}

impl Event {
  /// Iterates values of tags named `name` in the original order.
  ///
  /// Tags without a value are skipped. Empty values and duplicates are kept.
  pub fn tag_values<'a>(&'a self, name: &str) -> impl Iterator<Item = &'a str> {
    self
      .tags
      .iter()
      .filter_map(move |tag| match tag.as_slice() {
        [key, value, ..] if key == name => Some(value.as_str()),
        _ => None,
      })
  }

  /// Returns whether this event contains `value` in a tag named `name`.
  pub fn has_tag_value(&self, name: &str, value: &str) -> bool {
    self.tag_values(name).any(|tag_value| tag_value == value)
  }

  /// Returns the slot this event replaces, or `None` for append-only events.
  ///
  /// This supports kinds `0`, `3`, `10000..20000`, and addressable kinds
  /// `30000..40000`. Addressable event keys include their `d` tag value.
  pub fn replace_key(&self) -> Option<ReplaceKey> {
    let k = self.kind;
    if k == 0 || k == 3 || (10_000..20_000).contains(&k) {
      Some((k, self.pubkey.clone(), String::new()))
    } else if (30_000..40_000).contains(&k) {
      let d = self
        .tags
        .iter()
        .find(|t| t.first().is_some_and(|n| n == "d"))
        .and_then(|t| t.get(1))
        .cloned()
        .unwrap_or_default();
      Some((k, self.pubkey.clone(), d))
    } else {
      None
    }
  }

  /// Returns at most `n` content characters with newlines replaced by spaces.
  ///
  /// This counts Unicode characters rather than bytes, so truncation cannot
  /// split a UTF-8 code point.
  pub fn snippet(&self, n: usize) -> String {
    self
      .content
      .chars()
      .take(n)
      .collect::<String>()
      .replace('\n', " ")
  }
}

#[cfg(test)]
mod tests {
  use super::{Event, Filter};
  use std::collections::HashMap;

  fn event() -> Event {
    Event {
      id: "event-id".into(),
      pubkey: "author".into(),
      created_at: 100,
      kind: 1,
      tags: vec![vec!["p".into(), "mentioned".into()]],
      content: "hello".into(),
      sig: "signature".into(),
    }
  }

  #[test]
  fn filter_matches_all_constraints() {
    let filter = Filter {
      authors: Some(vec!["author".into()]),
      kinds: Some(vec![1]),
      since: Some(50),
      until: Some(150),
      tags: HashMap::from([("#p".into(), vec!["mentioned".into()])]),
      ..Filter::default()
    };

    assert!(filter.matches(&event()));
  }

  #[test]
  fn filter_rejects_when_one_constraint_fails() {
    let filter = Filter {
      kinds: Some(vec![0]),
      tags: HashMap::from([("#p".into(), vec!["mentioned".into()])]),
      ..Filter::default()
    };

    assert!(!filter.matches(&event()));
  }

  #[test]
  fn empty_tag_list_matches_nothing() {
    let event = event();
    for json in [
      r##"{"#e":[]}"##,
      r##"{"#p":[]}"##,
      r##"{"#e":[],"#p":["mentioned"]}"##,
      r##"{"#p":[],"&p":["mentioned"]}"##,
    ] {
      let filter: Filter = serde_json::from_str(json).unwrap();
      assert!(!filter.matches(&event), "{json}");
    }
  }

  #[test]
  fn invalid_selector_cannot_match() {
    let event = event();
    let typo: Filter = serde_json::from_str(r#"{"author":["alice"]}"#).unwrap();
    assert!(!typo.matches(&event));
    for key in [
      "authors", "ids", "kinds", "since", "until", "limit", "#", "&", "search",
    ] {
      let filter = Filter {
        tags: HashMap::from([(key.into(), vec![])]),
        ..Filter::default()
      };
      assert!(!filter.matches(&event), "{key}");
    }
    for key in ["#long-name", "&long-name", "#é", "&é"] {
      let mut event = event.clone();
      event.tags.push(vec![key[1..].into(), "v".into()]);
      let filter = Filter {
        tags: HashMap::from([(key.into(), vec!["v".into()])]),
        ..Filter::default()
      };
      assert!(filter.matches(&event), "{key}");
    }
  }

  #[test]
  fn absent_and_nonempty_tag_selectors_keep_their_constraints() {
    let event = event();
    for (json, expected) in [
      (r#"{}"#, true),
      (r##"{"#p":["mentioned"]}"##, true),
      (r##"{"#p":["other","mentioned"]}"##, true),
      (r##"{"#p":["other"]}"##, false),
    ] {
      let filter: Filter = serde_json::from_str(json).unwrap();
      assert_eq!(filter.matches(&event), expected, "{json}");
    }
  }

  #[test]
  fn control_empty_author_and_time_bounds() {
    let event = event();
    for (json, expected) in [
      (r#"{"ids":[]}"#, false),
      (r#"{"authors":[]}"#, false),
      (r#"{"kinds":[]}"#, false),
      (r#"{"until":0}"#, false),
      (r#"{"since":100,"until":100}"#, true),
      (r#"{"limit":0}"#, true),
    ] {
      let filter: Filter = serde_json::from_str(json).unwrap();
      assert_eq!(filter.matches(&event), expected, "{json}");
    }
  }

  #[test]
  fn nip91_empty_and_list_preserves_matching_after_compatibility() {
    let event = event();
    for (json, expected) in [
      (r#"{"&p":[]}"#, true),
      (r##"{"&p":["mentioned"],"#p":[]}"##, false),
      (r##"{"&p":[],"#p":["mentioned"]}"##, true),
      (r##"{"&p":[],"#p":[]}"##, false),
    ] {
      let filter: Filter = serde_json::from_str(json).unwrap();
      assert_eq!(filter.matches(&event), expected, "{json}");
      assert_eq!(
        filter.with_nip91_compatibility().matches(&event),
        expected,
        "{json}"
      );
    }
  }

  #[test]
  fn nip91_compatibility_preserves_match_sets_and_bounds() {
    for (json, expected) in [
      (r#"{}"#, [true, true, true]),
      (r##"{"#p":[],"&p":["mentioned"]}"##, [false, false, false]),
      (r#"{"&p":["mentioned"]}"#, [false, true, true]),
      (
        r##"{"#p":["mentioned"],"&p":["mentioned"]}"##,
        [false, true, true],
      ),
      (
        r##"{"#p":["mentioned","other"],"&p":["mentioned"]}"##,
        [false, false, true],
      ),
    ] {
      let filter: Filter = serde_json::from_str(json).unwrap();
      let converted = filter.with_nip91_compatibility();
      for (tags, expected) in [vec![], vec!["mentioned"], vec!["mentioned", "other"]]
        .into_iter()
        .zip(expected)
      {
        let mut event = event();
        event.tags = tags
          .into_iter()
          .map(|value| vec!["p".into(), value.into()])
          .collect();
        for filter in [&filter, &converted] {
          assert_eq!(filter.matches(&event), expected, "{filter:?}");
          let bounded = Filter {
            since: Some(event.created_at),
            until: Some(event.created_at),
            limit: Some(0),
            ..filter.clone()
          };
          assert_eq!(bounded.matches(&event), expected);
          assert!(
            !Filter {
              since: Some(event.created_at + 1),
              ..bounded.clone()
            }
            .matches(&event)
          );
          assert!(
            !Filter {
              until: Some(event.created_at - 1),
              ..bounded
            }
            .matches(&event)
          );
        }
      }
    }
  }

  #[test]
  fn nip91_requires_every_and_value_and_remaining_or_value() {
    let mut event = event();
    event.tags.extend([
      vec!["t".into(), "meme".into()],
      vec!["t".into(), "cat".into()],
      vec!["t".into(), "black".into()],
    ]);
    let filter = Filter {
      tags: HashMap::from([
        ("&t".into(), vec!["meme".into(), "cat".into()]),
        (
          "#t".into(),
          vec!["meme".into(), "cat".into(), "black".into(), "white".into()],
        ),
      ]),
      ..Filter::default()
    };

    assert!(filter.matches(&event));
    event
      .tags
      .retain(|tag| tag.get(1).is_none_or(|value| value != "black"));
    assert!(!filter.matches(&event));
  }

  #[test]
  fn nip91_ignores_or_condition_when_and_removes_every_value() {
    let mut event = event();
    event.tags.push(vec!["t".into(), "meme".into()]);
    let filter = Filter {
      tags: HashMap::from([
        ("&t".into(), vec!["meme".into()]),
        ("#t".into(), vec!["meme".into()]),
      ]),
      ..Filter::default()
    };

    assert!(filter.matches(&event));
  }

  #[test]
  fn nip91_compatibility_copies_and_values_into_or_values() {
    let filter = Filter {
      tags: HashMap::from([
        ("&t".into(), vec!["meme".into(), "cat".into()]),
        ("#t".into(), vec!["black".into()]),
      ]),
      ..Filter::default()
    };

    let compatible = filter.with_nip91_compatibility();
    assert_eq!(compatible.tags["#t"], ["black", "meme", "cat"]);
  }
}
