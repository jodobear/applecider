//! Kind-0 profile rules: the current profile per author and its content view.
//!
//! Authentication and interpretation stay separate. [`ProfileContent::parse`]
//! reads a profile event's JSON after the event has been verified, so a signed
//! event with unreadable content reports [`ProfileError`] rather than a
//! verification failure.

use serde_json::{Map, Value};
use std::fmt;

/// Metadata fields parsed from a kind-0 event's content.
///
/// Every field is kept, including unknown ones. Accessors return `None` for a
/// field that is absent or not a string. Names are the author's own claims: a
/// display name grants no authority.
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

  /// Returns the NIP-24 `display_name` field.
  pub fn display_name(&self) -> Option<&str> {
    self.string("display_name")
  }

  /// Returns the NIP-01 `about` field.
  pub fn about(&self) -> Option<&str> {
    self.string("about")
  }

  /// Returns the NIP-01 `picture` field.
  pub fn picture(&self) -> Option<&str> {
    self.string("picture")
  }

  /// Returns every parsed field, including unknown ones.
  pub fn fields(&self) -> &Map<String, Value> {
    &self.fields
  }
}

/// Why kind-0 content could not be read as a profile.
#[derive(Debug)]
#[non_exhaustive]
pub enum ProfileError {
  /// The content is not valid JSON.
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

#[cfg(test)]
mod tests {
  use super::{ProfileContent, ProfileError};
  use serde_json::json;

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
}
