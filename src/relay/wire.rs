//! Runtime-independent NIP-01 JSON encoding and decoding.

use crate::event::{Event, Filter};
use serde::de::{Deserializer, SeqAccess, Visitor};
use serde_json::{Value, json};
use std::fmt;

#[derive(Clone, Debug)]
/// Typed NIP-01 message sent from a client to a relay.
pub enum ClientMessage {
  Req { id: String, filters: Vec<Filter> },
  Close { id: String },
  Event(Event),
}

impl ClientMessage {
  /// Serializes this message as a compact NIP-01 JSON array.
  ///
  /// REQ and CLOSE subscription IDs must contain 1..=64 Unicode scalar values.
  /// Invalid IDs or REQ filters return [`Nip01EncodeError`]. Client EVENT has no
  /// subscription ID; its event fields remain unverified.
  pub fn to_json(&self) -> Result<String, Nip01EncodeError> {
    match self {
      Self::Req { id, .. } | Self::Close { id } if !valid_subscription_id(id) => {
        return Err(Nip01EncodeError(SUBSCRIPTION_ID_ERROR.into()));
      }
      _ => {}
    }
    let value = match self {
      Self::Req { id, filters } => {
        validate_req_filters(filters)?;
        let mut values = vec![json!("REQ"), json!(id)];
        for filter in filters {
          values.push(serde_json::to_value(filter).map_err(Nip01EncodeError::from)?);
        }
        Value::Array(values)
      }
      Self::Close { id } => json!(["CLOSE", id]),
      Self::Event(event) => json!(["EVENT", event]),
    };
    serde_json::to_string(&value).map_err(Nip01EncodeError::from)
  }
}

const SUBSCRIPTION_ID_ERROR: &str = "subscription id must contain between 1 and 64 characters";

fn valid_subscription_id(id: &str) -> bool {
  !id.is_empty() && id.chars().count() <= 64
}

pub(super) fn validate_req_filters(filters: &[Filter]) -> Result<(), Nip01EncodeError> {
  if filters.is_empty() {
    return Err(Nip01EncodeError("REQ requires at least one filter".into()));
  }
  for filter in filters {
    if let Some(key) = filter.unsupported_tag_key() {
      return Err(Nip01EncodeError(format!(
        "unsupported filter selector {key:?}"
      )));
    }
  }
  Ok(())
}

struct Frame {
  values: Vec<Value>,
  event: Option<Event>,
  filters: Vec<Filter>,
}

enum Sender {
  Client,
  Relay,
}

// Decode EVENT objects and REQ filters before a JSON map can discard duplicates.
impl<'de> Visitor<'de> for Sender {
  type Value = Frame;
  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a NIP-01 message array")
  }
  fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
    let mut values = Vec::new();
    let mut event = None;
    let mut filters = Vec::new();
    loop {
      let label = values.first().and_then(Value::as_str);
      match (&self, label, values.len()) {
        (Sender::Client, Some("REQ"), 2) => {
          while let Some(filter) = seq.next_element::<Filter>()? {
            filters.push(filter);
          }
          break;
        }
        (Sender::Client, Some("EVENT"), 1) | (Sender::Relay, Some("EVENT"), 2) => {
          event = seq.next_element::<Event>()?;
          if event.is_none() {
            break;
          }
          values.push(Value::Null);
        }
        _ => match seq.next_element::<Value>()? {
          Some(value) => values.push(value),
          None => break,
        },
      }
    }
    Ok(Frame {
      values,
      event,
      filters,
    })
  }
}

fn decode_frame(raw: &str, sender: Sender) -> Result<Frame, serde_json::Error> {
  let mut deserializer = serde_json::Deserializer::from_str(raw);
  let frame = deserializer.deserialize_seq(sender)?;
  deserializer.end()?;
  Ok(frame)
}

/// Parses and structurally validates one client-to-relay JSON message.
///
/// REQ rejects repeated field names within any one [`Filter`]. Use separate
/// filters for alternatives.
pub fn decode_client_message(raw: &str) -> Result<ClientMessage, Nip01DecodeError> {
  fn failure(raw: &str, error: impl Into<String>) -> Nip01DecodeError {
    Nip01DecodeError {
      raw: raw.to_owned(),
      error: error.into(),
    }
  }

  let Frame {
    values,
    event,
    filters,
  } = decode_frame(raw, Sender::Client).map_err(|error| failure(raw, error.to_string()))?;
  let label = values
    .first()
    .and_then(Value::as_str)
    .ok_or_else(|| failure(raw, "client message has no string label"))?;
  let id_at = |index: usize| {
    let id = values
      .get(index)
      .and_then(Value::as_str)
      .ok_or_else(|| failure(raw, format!("{label} field {index} is not a string")))?;
    if !valid_subscription_id(id) {
      return Err(failure(raw, SUBSCRIPTION_ID_ERROR));
    }
    Ok(id.to_owned())
  };

  match label {
    "REQ" => {
      let id = id_at(1)?;
      validate_req_filters(&filters).map_err(|error| failure(raw, error.to_string()))?;
      Ok(ClientMessage::Req { id, filters })
    }
    "CLOSE" => {
      if values.len() != 2 {
        return Err(failure(raw, "CLOSE requires exactly one subscription id"));
      }
      Ok(ClientMessage::Close { id: id_at(1)? })
    }
    "EVENT" => {
      if values.len() != 2 {
        return Err(failure(raw, "EVENT requires exactly one event object"));
      }
      let event = event.ok_or_else(|| failure(raw, "EVENT requires an event object"))?;
      Ok(ClientMessage::Event(event))
    }
    other => Err(failure(raw, format!("unsupported client message {other}"))),
  }
}

#[derive(Clone, Debug)]
/// Typed NIP-01 message sent from a relay to a client.
pub enum RelayMessage {
  Event {
    id: String,
    event: Event,
  },
  Ok {
    event_id: String,
    accepted: bool,
    message: String,
  },
  Eose {
    id: String,
  },
  Closed {
    id: String,
    message: String,
  },
  Notice(String),
}

/// Optional relay reply data, interpreted only in the context of its message.
///
/// Metadata grants no authority to retry, authenticate, or contact another relay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayMessageMetadata {
  /// Draft NIP-67 hints for this subscription's stored-event response.
  /// Unknown strings are retained; callers must ignore their meaning.
  EoseHints(Vec<String>),
  /// NIP-01 OK/CLOSED parameters, kept verbatim for the message prefix to interpret.
  /// A rate-limit delay is advisory; this codec never schedules retries.
  Params(String),
}

/// A core reply plus its optional metadata, with correlation in [`Self::message`].
#[derive(Clone, Debug)]
pub struct DecodedRelayMessage {
  /// The existing NIP-01 message, without optional suffix fields.
  pub message: RelayMessage,
  /// `None` when absent. An explicit empty hint array or parameter stays present.
  pub metadata: Option<RelayMessageMetadata>,
}

impl RelayMessage {
  /// Serializes this message as a compact NIP-01 JSON array.
  ///
  /// EVENT, EOSE and CLOSED subscription IDs must contain 1..=64 Unicode scalar
  /// values, or this returns [`Nip01EncodeError`]. OK event IDs use a separate
  /// field and do not inherit this subscription-ID check.
  pub fn to_json(&self) -> Result<String, Nip01EncodeError> {
    match self {
      Self::Event { id, .. } | Self::Eose { id } | Self::Closed { id, .. }
        if !valid_subscription_id(id) =>
      {
        return Err(Nip01EncodeError(SUBSCRIPTION_ID_ERROR.into()));
      }
      _ => {}
    }
    let value = match self {
      Self::Event { id, event } => json!(["EVENT", id, event]),
      Self::Ok {
        event_id,
        accepted,
        message,
      } => json!(["OK", event_id, accepted, message]),
      Self::Eose { id } => json!(["EOSE", id]),
      Self::Closed { id, message } => json!(["CLOSED", id, message]),
      Self::Notice(message) => json!(["NOTICE", message]),
    };
    serde_json::to_string(&value).map_err(Nip01EncodeError::from)
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failure to serialize a typed NIP-01 message.
pub struct Nip01EncodeError(pub String);

impl From<serde_json::Error> for Nip01EncodeError {
  fn from(error: serde_json::Error) -> Self {
    Self(error.to_string())
  }
}

impl fmt::Display for Nip01EncodeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl std::error::Error for Nip01EncodeError {}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Failed NIP-01 parse together with the original unconsumed text.
pub struct Nip01DecodeError {
  /// Original frame contents.
  pub raw: String,
  /// Human-readable structural or JSON error.
  pub error: String,
}

impl fmt::Display for Nip01DecodeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "failed to decode NIP-01 message: {}", self.error)
  }
}

impl std::error::Error for Nip01DecodeError {}

/// Parses one relay-to-client NIP-01 JSON message.
///
/// Validates supported suffixes, then discards their metadata. Use
/// [`decode_relay_message_with_metadata`] when the optional data is needed.
pub fn decode_relay_message(raw: &str) -> Result<RelayMessage, Nip01DecodeError> {
  decode_relay_message_with_metadata(raw).map(|decoded| decoded.message)
}

/// Decodes one reply and measures the original EVENT object, if present.
///
/// The count includes both braces, internal whitespace and ignored fields in
/// UTF-8 bytes. It excludes the subscription ID, envelope and outer whitespace.
/// As with [`decode_relay_message`], the event remains unverified. This does
/// not bound transport or parsing costs. Count refusals separately from EOSE.
///
/// ```
/// use applecider::relay::{RelayMessage, decode_relay_message_with_event_bytes};
///
/// // Short, unverified fields for this decoding example.
/// let object = r#"{"id":"","pubkey":"","created_at":0,"kind":1,"tags":[],"content":"é","sig":""}"#;
/// let raw = format!(r#"["EVENT","ref", {object} ]"#);
/// let (reply, bytes) = decode_relay_message_with_event_bytes(&raw)?;
/// assert!(matches!(reply, RelayMessage::Event { id, .. } if id == "ref"));
/// assert_eq!(bytes, Some(object.len()));
/// # Ok::<(), applecider::relay::Nip01DecodeError>(())
/// ```
pub fn decode_relay_message_with_event_bytes(
  raw: &str,
) -> Result<(RelayMessage, Option<usize>), Nip01DecodeError> {
  let message = decode_relay_message(raw)?;
  let bytes = match message {
    RelayMessage::Event { .. } => Some(event_bytes(raw).ok_or_else(|| Nip01DecodeError {
      raw: raw.to_owned(),
      error: "missing EVENT object boundaries".into(),
    })?),
    _ => None,
  };
  Ok((message, bytes))
}

// The validated EVENT label cannot contain a comma. Skip the JSON ID with
// serde because it can contain commas, braces and escaped quotes. The object
// is the last field, so the outer braces delimit it even with nested values.
pub(super) fn event_bytes(raw: &str) -> Option<usize> {
  let (_, fields) = raw.split_once(',')?;
  let mut id = serde_json::Deserializer::from_str(fields).into_iter::<serde::de::IgnoredAny>();
  id.next()?.ok()?;
  let tail = &fields[id.byte_offset()..];
  let start = tail.find('{')?;
  let end = tail.rfind('}')?;
  tail.get(start..=end).map(str::len)
}

/// Decodes one JSON relay message while retaining supported optional suffixes.
///
/// Accepts NIP-01 string parameters on OK/CLOSED and draft NIP-67 string-array
/// hints on EOSE. Unknown hints and parameter values are retained without
/// interpretation. Required fields and suffix types remain checked; additional
/// fields beyond these supported forms return [`Nip01DecodeError`].
///
/// ```
/// use applecider::relay::{RelayMessageMetadata, decode_relay_message_with_metadata};
///
/// let reply = decode_relay_message_with_metadata(
///   r#"["CLOSED","req","rate-limited: later","2500"]"#,
/// )?;
/// assert_eq!(reply.metadata, Some(RelayMessageMetadata::Params("2500".into())));
/// # Ok::<(), applecider::relay::Nip01DecodeError>(())
/// ```
pub fn decode_relay_message_with_metadata(
  raw: &str,
) -> Result<DecodedRelayMessage, Nip01DecodeError> {
  fn failure(raw: &str, error: impl Into<String>) -> Nip01DecodeError {
    Nip01DecodeError {
      raw: raw.to_owned(),
      error: error.into(),
    }
  }

  let Frame { values, event, .. } =
    decode_frame(raw, Sender::Relay).map_err(|error| failure(raw, error.to_string()))?;
  let label = values
    .first()
    .and_then(Value::as_str)
    .ok_or_else(|| failure(raw, "relay message has no string label"))?;
  let string_at = |index: usize| {
    values
      .get(index)
      .and_then(Value::as_str)
      .map(str::to_owned)
      .ok_or_else(|| failure(raw, format!("{label} field {index} is not a string")))
  };
  let subscription_id_at = |index: usize| {
    let id = string_at(index)?;
    if !valid_subscription_id(&id) {
      return Err(failure(raw, SUBSCRIPTION_ID_ERROR));
    }
    Ok(id)
  };

  let params_at = |index| {
    values
      .get(index)
      .map(|_| string_at(index).map(RelayMessageMetadata::Params))
      .transpose()
  };
  let mut metadata = None;
  let message = match label {
    "EVENT" => {
      if values.len() != 3 {
        return Err(failure(
          raw,
          "EVENT requires exactly a subscription id and event",
        ));
      }
      let id = subscription_id_at(1)?;
      let event = event.ok_or_else(|| failure(raw, "EVENT requires an event object"))?;
      Ok(RelayMessage::Event { id, event })
    }
    "OK" if matches!(values.len(), 4 | 5) => {
      let message = RelayMessage::Ok {
        event_id: string_at(1)?,
        accepted: values
          .get(2)
          .and_then(Value::as_bool)
          .ok_or_else(|| failure(raw, "OK field 2 is not a boolean"))?,
        message: string_at(3)?,
      };
      metadata = params_at(4)?;
      Ok(message)
    }
    "EOSE" if matches!(values.len(), 2 | 3) => {
      let id = subscription_id_at(1)?;
      if let Some(value) = values.get(2) {
        let hints = value
          .as_array()
          .ok_or_else(|| failure(raw, "EOSE hints must be an array of strings"))?
          .iter()
          .map(|hint| {
            hint
              .as_str()
              .map(str::to_owned)
              .ok_or_else(|| failure(raw, "EOSE hints must be an array of strings"))
          })
          .collect::<Result<_, _>>()?;
        metadata = Some(RelayMessageMetadata::EoseHints(hints));
      }
      Ok(RelayMessage::Eose { id })
    }
    "CLOSED" if matches!(values.len(), 3 | 4) => {
      let message = RelayMessage::Closed {
        id: subscription_id_at(1)?,
        message: string_at(2)?,
      };
      metadata = params_at(3)?;
      Ok(message)
    }
    "NOTICE" if values.len() == 2 => Ok(RelayMessage::Notice(string_at(1)?)),
    "OK" | "EOSE" | "CLOSED" | "NOTICE" => Err(failure(
      raw,
      format!("{label} has an invalid number of fields"),
    )),
    other => Err(failure(raw, format!("unsupported relay message {other}"))),
  }?;
  Ok(DecodedRelayMessage { message, metadata })
}
