//! Kind-0 profile rules: the current profile per author and its content view.
//!
//! Authentication and interpretation stay separate. [`ProfileSlot`] accepts
//! only [`VerifiedEvent`]s and selects the current one by NIP-01 replacement
//! order. [`ProfileContent::parse`] reads that event's JSON afterwards, so a
//! signed event with unreadable content stays current and reports
//! [`ProfileError`] rather than a verification failure.

use crate::event::{ReplaceKey, VerifiedEvent, candidate_wins, is_lower_hex};
use serde_json::{Map, Value};
use std::fmt;

/// Metadata fields parsed from a kind-0 event's content.
///
/// Every field is kept, including unknown ones. Accessors return `None` for a
/// field that is absent or not a string. They read one field and its
/// deprecated alias only; falling back from `display_name` to `name` is the
/// caller's presentation choice. Names are the author's own claims: a display
/// name grants no authority.
#[derive(Debug, Clone, PartialEq)]
pub struct ProfileContent {
  fields: Map<String, Value>,
}

impl ProfileContent {
  /// Parses kind-0 content, which must be a JSON object.
  pub fn parse(content: &str) -> Result<Self, ProfileError> {
    match serde_json::from_str(content).map_err(ProfileError::InvalidJson)? {
      Value::Object(fields) => Ok(Self { fields }),
      _ => Err(ProfileError::NotObject),
    }
  }

  /// Returns field `key` when it holds a string.
  pub fn string(&self, key: &str) -> Option<&str> {
    self.fields.get(key).and_then(Value::as_str)
  }

  /// Returns the NIP-01 `name` field.
  pub fn name(&self) -> Option<&str> {
    self.string("name")
  }

  /// Returns the NIP-24 `display_name` field, or its deprecated `displayName`
  /// alias.
  pub fn display_name(&self) -> Option<&str> {
    self
      .string("display_name")
      .or_else(|| self.string("displayName"))
  }

  /// Returns the NIP-01 `about` field.
  pub fn about(&self) -> Option<&str> {
    self.string("about")
  }

  /// Returns the NIP-01 `picture` field, or the `image` field that
  /// Applesauce also reads.
  pub fn picture(&self) -> Option<&str> {
    self.string("picture").or_else(|| self.string("image"))
  }

  /// Returns every parsed field, including unknown ones.
  ///
  /// The map is `serde_json`'s type, so `serde_json` features enabled anywhere
  /// in the build, such as `preserve_order`, change its iteration order.
  pub fn fields(&self) -> &Map<String, Value> {
    &self.fields
  }
}

/// Why kind-0 content could not be read as a profile.
#[derive(Debug)]
#[non_exhaustive]
pub enum ProfileError {
  /// The content is not valid JSON. The source is `serde_json`'s error type.
  InvalidJson(serde_json::Error),
  /// The content is valid JSON but not an object.
  NotObject,
}

impl fmt::Display for ProfileError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidJson(_) => f.write_str("profile content is not valid JSON"),
      Self::NotObject => f.write_str("profile content is not a JSON object"),
    }
  }
}

impl std::error::Error for ProfileError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::InvalidJson(error) => Some(error),
      Self::NotObject => None,
    }
  }
}

/// The current kind-0 profile event for one author.
///
/// A newer `created_at` wins and the lower ID breaks a tie, so every arrival
/// order of the same events ends with the same current event. The slot is the
/// author's [`ReplaceKey`] for kind 0, so a `d` tag does not create another.
///
/// An event stays current even when its content is unreadable;
/// [`ProfileSlot::content`] then returns the error. A caller that wants to
/// keep showing an older readable profile can retain the losing event that
/// every [`ProfileUpdate`] except a first fill returns, and mark it stale.
#[derive(Debug, Clone)]
pub struct ProfileSlot {
  key: ReplaceKey,
  current: Option<VerifiedEvent>,
}

impl ProfileSlot {
  /// Creates an empty slot for the author with lowercase hex key `pubkey`.
  ///
  /// Returns [`PubkeyError`] for any other spelling, which no verified event
  /// could match.
  pub fn new(pubkey: impl Into<String>) -> Result<Self, PubkeyError> {
    let pubkey = pubkey.into();
    if !is_lower_hex(&pubkey, 64) {
      return Err(PubkeyError);
    }
    Ok(Self {
      key: (0, pubkey, String::new()),
      current: None,
    })
  }

  /// Returns the author's public key.
  pub fn pubkey(&self) -> &str {
    &self.key.1
  }

  /// Returns the current profile event, if any.
  pub fn current(&self) -> Option<&VerifiedEvent> {
    self.current.as_ref()
  }

  /// Parses the current event's content, or returns `None` for an empty slot.
  ///
  /// Each call parses the JSON again; keep the result rather than calling this
  /// per render.
  pub fn content(&self) -> Option<Result<ProfileContent, ProfileError>> {
    self
      .current
      .as_ref()
      .map(|event| ProfileContent::parse(&event.as_event().content))
  }

  /// Offers `event` as this author's profile.
  #[must_use = "Unchanged and NotThisSlot return the offered event"]
  pub fn offer(&mut self, event: VerifiedEvent) -> ProfileUpdate {
    if event.as_event().replace_key().as_ref() != Some(&self.key) {
      return ProfileUpdate::NotThisSlot(event);
    }
    match &self.current {
      Some(current) if !candidate_wins(event.as_event(), current.as_event()) => {
        ProfileUpdate::Unchanged(event)
      }
      _ => ProfileUpdate::Replaced {
        previous: self.current.replace(event),
      },
    }
  }
}

/// The outcome of [`ProfileSlot::offer`].
#[derive(Debug, Clone)]
pub enum ProfileUpdate {
  /// The offered event became current, displacing `previous`.
  Replaced {
    /// The event that was current before, if any.
    previous: Option<VerifiedEvent>,
  },
  /// The current event is newer, wins the ID tie-break, or is the same event;
  /// the offered event is returned.
  Unchanged(VerifiedEvent),
  /// The offered event is not a kind-0 event by this author; it is returned.
  NotThisSlot(VerifiedEvent),
}

/// A slot pubkey that is not 64 lowercase hex characters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PubkeyError;

impl fmt::Display for PubkeyError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("profile pubkey is not 64 lowercase hex characters")
  }
}

impl std::error::Error for PubkeyError {}

#[cfg(test)]
mod tests {
  use super::{ProfileContent, ProfileError, ProfileSlot, ProfileUpdate, PubkeyError};
  use crate::event::{Event, VerifiedEvent, VerifyErrorKind};
  use serde_json::json;

  // Alice's events are signed with a published test key. LOW_42 and HIGH_42
  // share a timestamp; LOW_42 has the lower ID.
  const ALICE: &str = "385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd";
  const OLD_41: &str = r#"{"id":"f0ccdc19fe2ebae173ca41eb64b81aeb99b7b6147d3a344eeda0ee6aa4fbfb4e","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":41,"kind":0,"tags":[],"content":"{\"name\":\"alice-old\"}","sig":"efd8e92d523c86751044f3355733f81ac908f27db4ad7df9f466a67c090e9631049943116bcd536c853df3e59c429ac4288b5e470ecfaffe3b7fb756218cee46"}"#;
  const LOW_42: &str = r#"{"id":"40d1c9dfc06b5bbf51c4f2f1fd0f016b3fe17a5c5db22b8a375e8c89f70c980e","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":42,"kind":0,"tags":[],"content":"{\"name\":\"alice-x\"}","sig":"15e19d4a0b6e9f1f5858bb815f52a351de7b746d1e6ccfd1faf48db245c2327b85796c50997f0109db01a72ae5928dc6b05cec48ecf034de4714c7b467193b45"}"#;
  const HIGH_42: &str = r#"{"id":"d75ab1571cec5a82e1374d5778409569425827c7b4185a7e46535d8e98255c80","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":42,"kind":0,"tags":[],"content":"{\"name\":\"alice-y\"}","sig":"ba74673158670c1c80f124ace2da4a6979f9c16e2b95d9d2384625ec354ee79de5689dabfbf1c568869d29e45bebfe89e61d11274bdd9df3708c1fcff8b8af00"}"#;
  const BROKEN_43: &str = r#"{"id":"5a95a8ef9becef7b4b834bf93f1513492a3089a143bbb3f7dd8bb1e9fabe39d2","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":43,"kind":0,"tags":[],"content":"{\"name\":\"alice-broken\"","sig":"068553737e600b1aae4c91eb4a7bffd50dd5b7fc61d16a439414aadfbff19ad2ae6a5eefe0ce9927137d0507702bafd99b0f4bacda510fee11dc90e3184372e2"}"#;
  const STRAY_D_44: &str = r#"{"id":"9b1c59c1bc0b7dfc94ddb524819d4e01f62ff824ee7c323a99899bff453c1673","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":44,"kind":0,"tags":[["d","stray"]],"content":"{\"name\":\"alice-d\"}","sig":"4fccc05ebba91c78e0dc46133b6d73885837e0f6e43e52ac0e5f48e85cc1fb68412289dba4261cfdcec67af1abe9176ab2ae931e8728e7dc3243a7975492cac1"}"#;
  const NOTE_60: &str = r#"{"id":"e70d4db4b3711c26dbed7b7c10dd2710c490b02a8cd4c82f88d4508f117fbd08","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":60,"kind":1,"tags":[],"content":"not a profile","sig":"ce7ce8f2eeec8e95a682144bffef3389627977548e73f8eebe603b21e0b3d2224ac86f6b5c73c9d3ab8fa00deb26d7c100f27287307033460659dc1188e4fecc"}"#;
  /// Signed with a second fixed test key.
  const BOB_50: &str = r#"{"id":"ff336987f2aa5ebe231ca27552fe8eacc17d0f5fac7968601694a77ebf061095","pubkey":"17162c921dc4d2518f9a101db33695df1afb56ab82f5ff3e5da6eec3ca5cd917","created_at":50,"kind":0,"tags":[],"content":"{\"name\":\"bob\"}","sig":"1676ddf33b27fba6caaf37f1c9d5d1227800dcc191fef0898a224dd26dfff24eec8ef8803c9a5262958452e00f2ef8f0015d4c28b68f2974bedd126d3854b3dd"}"#;

  fn event(json: &str) -> Event {
    serde_json::from_str(json).unwrap()
  }

  fn verified(json: &str) -> VerifiedEvent {
    VerifiedEvent::try_from(event(json)).unwrap()
  }

  fn current_id(slot: &ProfileSlot) -> &str {
    &slot.current().unwrap().as_event().id
  }

  fn id(json: &str) -> String {
    event(json).id
  }

  /// Returns every ordering of `items`.
  fn permutations<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
      return vec![items.to_vec()];
    }
    let mut all = Vec::new();
    for index in 0..items.len() {
      let mut rest = items.to_vec();
      let first = rest.remove(index);
      for mut tail in permutations(&rest) {
        tail.insert(0, first.clone());
        all.push(tail);
      }
    }
    all
  }

  #[test]
  fn content_keeps_unknown_fields_and_ignores_wrong_types() {
    let content = ProfileContent::parse(
      r#"{"name":42,"display_name":"Al","about":"hi","picture":null,"custom":{"x":[1]}}"#,
    )
    .unwrap();

    assert_eq!(content.name(), None);
    assert_eq!(content.display_name(), Some("Al"));
    assert_eq!(content.about(), Some("hi"));
    assert_eq!(content.picture(), None);
    assert_eq!(content.fields().len(), 5);
    assert_eq!(content.fields()["custom"], json!({"x": [1]}));
  }

  #[test]
  fn accessors_fall_back_to_aliases_only_when_the_field_is_unusable() {
    let aliases = r#"{"displayName":"Al","image":"a.png","name":"al"}"#;
    let content = ProfileContent::parse(aliases).unwrap();
    assert_eq!(content.display_name(), Some("Al"));
    assert_eq!(content.picture(), Some("a.png"));

    let both = r#"{"display_name":"A","displayName":"B","picture":"p","image":"i"}"#;
    let content = ProfileContent::parse(both).unwrap();
    assert_eq!(content.display_name(), Some("A"));
    assert_eq!(content.picture(), Some("p"));
  }

  #[test]
  fn unreadable_content_is_a_typed_error() {
    for text in [r#"{"name":"x""#, "", "not json"] {
      let error = ProfileContent::parse(text).unwrap_err();
      assert!(matches!(error, ProfileError::InvalidJson(_)), "{text:?}");
    }
    for text in ["[]", r#""x""#, "null", "42"] {
      let error = ProfileContent::parse(text).unwrap_err();
      assert!(matches!(error, ProfileError::NotObject), "{text:?}");
    }
  }

  #[test]
  fn every_arrival_order_selects_newest_then_lowest_id() {
    for (fixtures, winner) in [
      (vec![OLD_41, HIGH_42, LOW_42], LOW_42),
      (
        vec![OLD_41, HIGH_42, LOW_42, BROKEN_43, STRAY_D_44],
        STRAY_D_44,
      ),
    ] {
      let events: Vec<_> = fixtures.into_iter().map(verified).collect();
      for order in permutations(&events) {
        let ids: Vec<_> = order.iter().map(|e| e.as_event().id.clone()).collect();
        let mut slot = ProfileSlot::new(ALICE).unwrap();
        for event in order {
          let _ = slot.offer(event);
        }
        assert_eq!(current_id(&slot), id(winner), "{ids:?}");
      }
    }
  }

  #[test]
  fn offer_reports_displaced_and_ignored_events() {
    let mut slot = ProfileSlot::new(ALICE).unwrap();
    let previous_id = |update: ProfileUpdate| match update {
      ProfileUpdate::Replaced { previous } => previous.map(|event| event.into_event().id),
      other => panic!("expected replacement, got {other:?}"),
    };

    assert_eq!(previous_id(slot.offer(verified(OLD_41))), None);
    assert_eq!(previous_id(slot.offer(verified(HIGH_42))), Some(id(OLD_41)));
    assert_eq!(previous_id(slot.offer(verified(LOW_42))), Some(id(HIGH_42)));
    for json in [HIGH_42, OLD_41, LOW_42] {
      match slot.offer(verified(json)) {
        ProfileUpdate::Unchanged(returned) => assert_eq!(returned.as_event().id, id(json)),
        other => panic!("expected Unchanged, got {other:?}"),
      }
    }
    assert_eq!(current_id(&slot), id(LOW_42));
  }

  #[test]
  fn slot_rejects_pubkeys_no_verified_event_can_match() {
    for pubkey in [&ALICE.to_uppercase(), &ALICE[1..], "npub1alice", ""] {
      assert_eq!(
        ProfileSlot::new(pubkey).unwrap_err(),
        PubkeyError,
        "{pubkey}"
      );
    }
    assert_eq!(ProfileSlot::new(ALICE).unwrap().pubkey(), ALICE);
  }

  #[test]
  fn other_authors_and_kinds_cannot_enter_the_slot() {
    let mut slot = ProfileSlot::new(ALICE).unwrap();
    let _ = slot.offer(verified(OLD_41));
    for json in [BOB_50, NOTE_60] {
      match slot.offer(verified(json)) {
        ProfileUpdate::NotThisSlot(returned) => assert_eq!(returned.as_event().id, id(json)),
        other => panic!("expected NotThisSlot, got {other:?}"),
      }
    }
    assert_eq!(current_id(&slot), id(OLD_41));
  }

  #[test]
  fn unreadable_winner_stays_current_and_old_profile_returns_in_either_order() {
    for order in [[OLD_41, BROKEN_43], [BROKEN_43, OLD_41]] {
      let mut slot = ProfileSlot::new(ALICE).unwrap();
      let _ = slot.offer(verified(order[0]));
      let stale = match slot.offer(verified(order[1])) {
        ProfileUpdate::Replaced {
          previous: Some(event),
        }
        | ProfileUpdate::Unchanged(event) => event,
        other => panic!("expected a returned event, got {other:?}"),
      };

      assert_eq!(current_id(&slot), id(BROKEN_43));
      assert!(matches!(
        slot.content(),
        Some(Err(ProfileError::InvalidJson(_)))
      ));
      let stale = ProfileContent::parse(&stale.as_event().content).unwrap();
      assert_eq!(stale.name(), Some("alice-old"));
    }
  }

  #[test]
  fn repaired_unreadable_content_fails_verification() {
    let mut repaired = event(BROKEN_43);
    repaired.content = r#"{"name":"alice-broken"}"#.into();
    let error = VerifiedEvent::try_from(repaired).unwrap_err();
    assert_eq!(error.kind(), VerifyErrorKind::IdMismatch);
  }
}
