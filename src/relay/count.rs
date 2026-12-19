//! Validation for NIP-45 COUNT response payloads.

use serde::Serialize;
use serde_json::{Map, Value};
use std::fmt;

const MAX_SAFE_COUNT: f64 = 9_007_199_254_740_991.0;
const HLL_HEX_LENGTH: usize = 512;

/// Validated JSON payload of a NIP-45 COUNT response.
///
/// The count and any sketch are the responding relay's claims. A sketch is
/// retained as lowercase hex. Serialization preserves extra fields from the relay.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct RelayCountResponse {
  count: u64,
  #[serde(skip_serializing_if = "Option::is_none")]
  approximate: Option<bool>,
  #[serde(skip_serializing_if = "Option::is_none")]
  hll: Option<String>,
  #[serde(flatten)]
  extra: Map<String, Value>,
}

impl RelayCountResponse {
  /// The nonnegative count, limited to the JSON safe integer range.
  pub fn count(&self) -> u64 {
    self.count
  }

  /// The relay's approximation flag, if provided.
  pub fn approximate(&self) -> Option<bool> {
    self.approximate
  }

  /// The relay's optional 256-register sketch as lowercase hex.
  pub fn hll(&self) -> Option<&str> {
    self.hll.as_deref()
  }
}

/// A malformed NIP-45 COUNT response payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RelayCountResponseError {
  ExpectedObject,
  InvalidCount,
  InvalidApproximate,
  InvalidHll,
}

impl fmt::Display for RelayCountResponseError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::ExpectedObject => "COUNT response must be an object",
      Self::InvalidCount => "COUNT response count must be a nonnegative safe integer",
      Self::InvalidApproximate => "COUNT response approximate must be boolean",
      Self::InvalidHll => "COUNT response hll must contain 512 hex characters",
    })
  }
}

impl std::error::Error for RelayCountResponseError {}

impl TryFrom<Value> for RelayCountResponse {
  type Error = RelayCountResponseError;

  /// Validates the object carried inside a COUNT response frame.
  fn try_from(value: Value) -> Result<Self, Self::Error> {
    let Value::Object(mut extra) = value else {
      return Err(RelayCountResponseError::ExpectedObject);
    };
    let count = extra
      .remove("count")
      .and_then(|value| value.as_f64())
      .filter(|value| (0.0..=MAX_SAFE_COUNT).contains(value) && value.fract() == 0.0)
      .ok_or(RelayCountResponseError::InvalidCount)? as u64;
    let approximate = match extra.remove("approximate") {
      Some(Value::Bool(value)) => Some(value),
      None => None,
      _ => return Err(RelayCountResponseError::InvalidApproximate),
    };
    let hll = match extra.remove("hll") {
      Some(Value::String(mut value))
        if value.len() == HLL_HEX_LENGTH && value.bytes().all(|byte| byte.is_ascii_hexdigit()) =>
      {
        value.make_ascii_lowercase();
        Some(value)
      }
      None => None,
      _ => return Err(RelayCountResponseError::InvalidHll),
    };

    Ok(Self {
      count,
      approximate,
      hll,
      extra,
    })
  }
}
