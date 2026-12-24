//! Typed NIP-01 messages, client codec, and operation streams.

use crate::event::{Event, Filter};
use crate::streams::{
  BoxStream, Duplex, Multiplex, MultiplexParent, OperationSpec, SendCleanup, SendError, Source,
  Step, StreamError,
};
use crate::transport::connection::{
  ConnectionEvent, ManagedSocket, ManagedSocketEvent, SocketFrame,
};
use async_stream::stream;
use futures_util::StreamExt;
use futures_util::future::{BoxFuture, Either};
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
#[cfg(test)]
use serde_json::{Value, json};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NEXT_SUBSCRIPTION_ID: AtomicU64 = AtomicU64::new(1);

/// Introspection exposed by a transport parent event to protocol operations.
pub trait ParentSignal {
  fn disconnected(&self) -> bool {
    false
  }

  fn operation_finished(&self, _operation: &str) -> bool {
    false
  }

  /// Returns bounded delivery loss carried by this parent value, if any.
  fn stream_error(&self) -> Option<StreamError> {
    None
  }

  /// Whether this parent value terminates the owning operation tree.
  fn terminal(&self) -> bool {
    self.disconnected()
  }

  /// Whether this value reports explicit cancellation of the owning tree.
  fn cancelled(&self) -> bool {
    false
  }
}

impl<P: ParentSignal> ParentSignal for MultiplexParent<P> {
  fn disconnected(&self) -> bool {
    match self {
      Self::Inner(parent) => parent.disconnected(),
    }
  }

  fn operation_finished(&self, operation: &str) -> bool {
    match self {
      Self::Inner(parent) => parent.operation_finished(operation),
    }
  }

  fn stream_error(&self) -> Option<StreamError> {
    match self {
      Self::Inner(parent) => parent.stream_error(),
    }
  }

  fn terminal(&self) -> bool {
    match self {
      Self::Inner(parent) => parent.terminal(),
    }
  }

  fn cancelled(&self) -> bool {
    match self {
      Self::Inner(parent) => parent.cancelled(),
    }
  }
}

/// Failure before a write or after delivery can no longer be ruled out.
#[derive(Clone, Debug)]
pub enum RelaySendError<P> {
  /// No outbound value could have reached the peer.
  Unsent(SendError),
  /// The peer may have received the value. Preserve the backend cause.
  Indeterminate(P),
}

impl<P: fmt::Debug> fmt::Display for RelaySendError<P> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Unsent(error) => error.fmt(f),
      Self::Indeterminate(cause) => write!(f, "delivery is indeterminate: {cause:?}"),
    }
  }
}
impl<P: fmt::Debug> std::error::Error for RelaySendError<P> {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Unsent(error) => Some(error),
      Self::Indeterminate(_) => None,
    }
  }
}

/// Frame-bearing client socket accepted by the NIP-01 codec.
///
/// [`Source::events`] must register its receiver before returning, so replies
/// to subsequent writes can arrive before the view is polled. Connection
/// demand may remain lazy.
pub trait RawRelaySocket: Duplex<Outbound = SocketFrame> {
  type ParentEvent: Clone + Send + ParentSignal + 'static;

  /// Returns a handle whose sends and event views share one finite session.
  /// Called on first operation poll after validation; must not perform I/O.
  /// Backends without connection sessions may keep the default clone.
  fn operation_socket(&self) -> Self {
    self.clone()
  }

  /// Queues a NIP-01 CLOSE on this session without waiting for delivery.
  /// Managed sockets also try to flush queued CLOSEs at local shutdown.
  fn try_close_request(&self, id: String) -> Result<(), SendError> {
    self.try_send(close_frame(id)?)
  }

  /// Sends one frame, retaining write uncertainty and its typed backend cause.
  /// Report Unsent only when delivery is ruled out; unknown phase is Indeterminate.
  fn send_frame(
    &self,
    frame: SocketFrame,
  ) -> BoxFuture<'static, Result<(), RelaySendError<Self::ParentEvent>>>;

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent>;
}

impl ParentSignal for ManagedSocketEvent {
  fn disconnected(&self) -> bool {
    matches!(self, Self::Connection(ConnectionEvent::Disconnected { .. }))
  }

  fn stream_error(&self) -> Option<StreamError> {
    match self {
      Self::Delivery(error) => Some(error.clone()),
      Self::Connection(_) => None,
    }
  }

  fn terminal(&self) -> bool {
    matches!(
      self,
      Self::Connection(ConnectionEvent::Disconnected { .. } | ConnectionEvent::Cancelled)
    )
  }

  fn cancelled(&self) -> bool {
    matches!(self, Self::Connection(ConnectionEvent::Cancelled))
  }
}

fn close_frame(id: String) -> Result<SocketFrame, SendError> {
  ClientMessage::Close { id }
    .to_json()
    .map(SocketFrame::Text)
    .map_err(|error| SendError::Failed(error.to_string()))
}

impl RawRelaySocket for ManagedSocket {
  type ParentEvent = ManagedSocketEvent;

  fn operation_socket(&self) -> Self {
    self.for_operation()
  }

  fn try_close_request(&self, id: String) -> Result<(), SendError> {
    self.try_cleanup(close_frame(id)?).map_err(SendError::from)
  }

  fn send_frame(
    &self,
    frame: SocketFrame,
  ) -> BoxFuture<'static, Result<(), RelaySendError<Self::ParentEvent>>> {
    let socket = self.clone();
    Box::pin(async move {
      socket
        .send_tracked(frame)
        .await
        .map_err(|failure| match failure {
          crate::transport::connection::WriteFailure::Unsent(cause) => {
            RelaySendError::Unsent(cause.into())
          }
          crate::transport::connection::WriteFailure::Indeterminate(cause) => {
            RelaySendError::Indeterminate(ManagedSocketEvent::Connection(
              crate::transport::connection::terminal_event(cause),
            ))
          }
        })
    })
  }

  fn split_event(event: Self::Event) -> Result<SocketFrame, Self::ParentEvent> {
    match event {
      ManagedSocketEvent::Connection(ConnectionEvent::Frame { frame }) => {
        Ok(frame.as_ref().clone())
      }
      parent => Err(parent),
    }
  }
}

use super::wire::validate_req_filters;
pub use super::wire::*;

#[derive(Clone, Debug)]
/// A decoded relay message or a retained parent-layer value.
pub enum RelayEvent<P> {
  Message(RelayMessage),
  Parent(P),
  DecodeError(Nip01DecodeError),
}

/// Values emitted by one live subscription activation.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum SubscriptionEvent {
  /// An event correlated to this activation's subscription identifier.
  Event(Event),
  /// The relay has finished its stored-event prefix; the subscription stays live.
  Eose,
  /// The relay closed this subscription. The operation completes after this value.
  Closed { message: String },
  /// A `["EVENT", id, event]` frame for this subscription whose event failed
  /// to decode, such as one with a lone surrogate escape. Malformed frames, and
  /// broken frames for other subscriptions, are not reported.
  UndecodableEvent(Nip01DecodeError),
}

/// Values emitted by one finite request activation.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum RequestEvent {
  /// An event correlated to this activation's subscription identifier.
  Event(Event),
  /// The relay completed the stored-event result set.
  Eose,
  /// The relay closed the request with its reason.
  Closed { message: String },
  /// A `["EVENT", id, event]` frame for this request whose event failed to
  /// decode, such as one with a lone surrogate escape. Malformed frames, and
  /// broken frames for other subscriptions, are not reported.
  UndecodableEvent(Nip01DecodeError),
}

impl RequestEvent {
  pub(crate) fn into_subscription(self) -> SubscriptionEvent {
    match self {
      Self::Event(event) => SubscriptionEvent::Event(event),
      Self::Eose => SubscriptionEvent::Eose,
      Self::Closed { message } => SubscriptionEvent::Closed { message },
      Self::UndecodableEvent(error) => SubscriptionEvent::UndecodableEvent(error),
    }
  }
}

pub(super) type MeasuredReply = (RequestEvent, Option<usize>);

pub(super) trait ReqOutput: Send + 'static {
  const MEASURE: bool = false;
  const MODE: ReqMode;
  fn from_reply(reply: RequestEvent, bytes: Option<usize>) -> Self;
}

impl ReqOutput for MeasuredReply {
  const MODE: ReqMode = ReqMode::Request;
  const MEASURE: bool = true;

  fn from_reply(reply: RequestEvent, bytes: Option<usize>) -> Self {
    // Correlation already checked the envelope and object shape. Even a
    // broken event retains its original JSON in the decode error.
    let bytes = match &reply {
      RequestEvent::UndecodableEvent(error) => super::wire::event_bytes(&error.raw),
      _ => bytes,
    };
    (reply, bytes)
  }
}

impl ReqOutput for RequestEvent {
  const MODE: ReqMode = ReqMode::Request;

  fn from_reply(reply: RequestEvent, _: Option<usize>) -> Self {
    reply
  }
}

impl ReqOutput for SubscriptionEvent {
  const MODE: ReqMode = ReqMode::Subscribe;

  fn from_reply(reply: RequestEvent, _: Option<usize>) -> Self {
    reply.into_subscription()
  }
}

/// The relay's acknowledgement for one immutable event identifier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishAck {
  /// Whether the relay reports accepting the event.
  pub accepted: bool,
  /// The relay-controlled acknowledgement message, retained verbatim.
  pub message: String,
}

/// Concrete failure terminating one publish attempt.
#[derive(Clone, Debug)]
pub enum PublishError<P> {
  /// The outbound EVENT could not be admitted by the socket.
  Admission(SendError),
  /// The backend cannot provide correlated NIP-01 acknowledgements.
  CapabilityMissing(RelayCapability),
  /// The bounded reply view lost values after EVENT admission.
  Lagged { missed: u64 },
  /// The owning transport explicitly cancelled the admitted attempt.
  Cancelled(P),
  /// The transport definitively ended this operation before acknowledgement.
  Transport(P),
  /// The admitted EVENT may have been persisted before transport loss.
  Indeterminate { cause: PublishIndeterminateCause<P> },
  /// No correlated acknowledgement arrived before the deadline. Delivery may
  /// already have occurred; this outcome does not authorize a retry.
  Timeout { duration: Duration },
}

/// Concrete reason an admitted publish has an indeterminate outcome.
#[derive(Clone, Debug)]
pub enum PublishIndeterminateCause<P> {
  /// The transport reported disconnection after admission.
  Transport(P),
  /// The bounded reply source ended without a terminal value.
  ReplyViewExhausted,
}

impl<P: fmt::Debug> fmt::Display for PublishError<P> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Admission(error) => write!(f, "publish admission failed: {error}"),
      Self::CapabilityMissing(capability) => {
        write!(f, "relay capability is missing: {capability:?}")
      }
      Self::Lagged { missed } => write!(f, "publish missed {missed} relay values"),
      Self::Cancelled(parent) => write!(f, "publish was cancelled: {parent:?}"),
      Self::Transport(parent) => write!(f, "publish transport terminated: {parent:?}"),
      Self::Indeterminate { cause } => {
        write!(
          f,
          "publish outcome is indeterminate after admission: {cause:?}"
        )
      }
      Self::Timeout { duration } => write!(f, "publish timed out after {duration:?}"),
    }
  }
}

impl<P: fmt::Debug> std::error::Error for PublishError<P> {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::Admission(error) => Some(error),
      _ => None,
    }
  }
}

/// Concrete failure terminating one relay operation.
#[derive(Clone, Debug)]
pub enum RelayOperationError<P> {
  /// The typed request was rejected before transport admission.
  InvalidInput(Nip01EncodeError),
  /// The outbound request could not be admitted by the socket.
  Admission(SendError),
  /// The backend cannot provide a required protocol capability.
  CapabilityMissing(RelayCapability),
  /// The bounded operation view lost relay values.
  Lagged { missed: u64 },
  /// The owning transport emitted a terminal parent value.
  Transport(P),
  /// The operation did not reach its protocol terminal before its deadline.
  Timeout { duration: Duration },
  /// The admitted operation's bounded reply source ended unexpectedly.
  ReplyViewExhausted,
}

/// The decode error for a binary frame that is not UTF-8.
const NOT_UTF8: &str = "binary relay frame is not UTF-8";

/// Returns whether `error` is for a frame shaped `["EVENT", id, {event}]`, so
/// only its event was unreadable. The event is skipped unread, so one with a
/// lone surrogate escape still matches. A binary frame that is not UTF-8 is an
/// encoding fault and never matches.
fn undecodable_event_for(error: &Nip01DecodeError, id: &str) -> bool {
  struct Frame<'a>(&'a str);

  impl<'de> Visitor<'de> for Frame<'_> {
    type Value = bool;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("a relay message array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<bool, A::Error> {
      if seq.next_element::<String>()?.as_deref() != Some("EVENT")
        || seq.next_element::<String>()?.as_deref() != Some(self.0)
      {
        return Ok(false);
      }
      // The deserializer rejects any element after the event.
      Ok(seq.next_element_seed(Object)?.is_some())
    }
  }

  /// Skips a JSON object without reading its contents.
  struct Object;

  impl<'de> DeserializeSeed<'de> for Object {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
      deserializer.deserialize_map(self)
    }
  }

  impl<'de> Visitor<'de> for Object {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str("an event object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
      while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
      Ok(())
    }
  }

  if error.error == NOT_UTF8 {
    return false;
  }
  let mut frame = serde_json::Deserializer::from_str(&error.raw);
  frame.deserialize_seq(Frame(id)).unwrap_or(false) && frame.end().is_ok()
}

/// A nonfatal relay-wide diagnostic emitted independently of operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayDiagnostic {
  /// An uncorrelated NIP-01 notice from the relay.
  Notice { message: String },
  /// A malformed or structurally invalid relay frame.
  Decode(Nip01DecodeError),
}

/// Cloneable source of decoded, non-diagnostic relay messages.
#[derive(Clone)]
pub struct RelayMessageSource<S> {
  socket: S,
}

impl<S: TypedRelaySocket> Source for RelayMessageSource<S> {
  type Event = RelayMessage;

  fn events(&self) -> BoxStream<Self::Event> {
    Box::pin(self.socket.relay_events().filter_map(|event| async move {
      match event {
        RelayEvent::Message(message @ RelayMessage::Notice(_)) => {
          let _ = message;
          None
        }
        RelayEvent::Message(message) => Some(message),
        RelayEvent::Parent(_) | RelayEvent::DecodeError(_) => None,
      }
    }))
  }
}

/// Cloneable source of relay-wide notices and decode failures.
#[derive(Clone)]
pub struct RelayDiagnosticSource<S> {
  socket: S,
}

impl<S: TypedRelaySocket> Source for RelayDiagnosticSource<S> {
  type Event = RelayDiagnostic;

  fn events(&self) -> BoxStream<Self::Event> {
    Box::pin(self.socket.relay_events().filter_map(|event| async move {
      match event {
        RelayEvent::Message(RelayMessage::Notice(message)) => {
          Some(RelayDiagnostic::Notice { message })
        }
        RelayEvent::DecodeError(error) => Some(RelayDiagnostic::Decode(error)),
        RelayEvent::Message(_) | RelayEvent::Parent(_) => None,
      }
    }))
  }
}

impl<P: fmt::Debug> fmt::Display for RelayOperationError<P> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidInput(error) => write!(f, "invalid request input: {error}"),
      Self::Admission(error) => write!(f, "request admission failed: {error}"),
      Self::CapabilityMissing(capability) => {
        write!(f, "relay capability is missing: {capability:?}")
      }
      Self::Lagged { missed } => write!(f, "subscription missed {missed} relay values"),
      Self::Transport(parent) => write!(f, "transport terminated: {parent:?}"),
      Self::Timeout { duration } => write!(f, "operation timed out after {duration:?}"),
      Self::ReplyViewExhausted => write!(f, "admitted operation reply view was exhausted"),
    }
  }
}

impl<P: fmt::Debug> std::error::Error for RelayOperationError<P> {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::InvalidInput(error) => Some(error),
      Self::Admission(error) => Some(error),
      _ => None,
    }
  }
}

/// Failure to admit a typed NIP-01 `REQ`.
#[derive(Clone, Debug)]
pub enum ReqAdmissionError {
  /// The request was invalid and no transport send was attempted.
  InvalidInput(Nip01EncodeError),
  /// The encoded request could not be admitted by the transport.
  Transport(SendError),
}

impl fmt::Display for ReqAdmissionError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidInput(error) => write!(f, "invalid REQ input: {error}"),
      Self::Transport(error) => write!(f, "REQ transport admission failed: {error}"),
    }
  }
}

impl std::error::Error for ReqAdmissionError {
  fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
    match self {
      Self::InvalidInput(error) => Some(error),
      Self::Transport(error) => Some(error),
    }
  }
}

#[derive(Clone)]
/// Client-side NIP-01 codec layered over a raw frame socket.
///
/// Typed replies and operations use the core-message projection, without optional
/// metadata. Frame-level callers can use [`decode_relay_message_with_metadata`].
pub struct Nip01Codec<S> {
  inner: S,
  read_only: bool,
}

impl<S> Nip01Codec<S> {
  /// Wraps a raw socket without starting any work.
  pub fn new(inner: S) -> Self {
    Self {
      inner,
      read_only: false,
    }
  }

  pub(super) fn read_only(inner: S) -> Self {
    Self {
      inner,
      read_only: true,
    }
  }

  /// Returns the raw socket beneath this codec.
  pub fn inner(&self) -> &S {
    &self.inner
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Whether an operation ends at EOSE or continues with live events.
pub enum ReqMode {
  Subscribe,
  Request,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Individual protocol behavior that a typed backend may or may not provide.
pub enum RelayCapability {
  Eose,
  ClosedReason,
  PublishAck,
  MultipleFilters,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Capability declaration used by operation and serving adapters.
pub struct RelayCapabilities {
  pub eose: bool,
  pub closed_reason: bool,
  pub publish_ack: bool,
  pub multiple_filters: bool,
}

impl RelayCapabilities {
  /// Capabilities provided by a normal NIP-01 wire connection.
  pub const WIRE: Self = Self {
    eose: true,
    closed_reason: true,
    publish_ack: true,
    multiple_filters: true,
  };
}

/// A socket that already exchanges typed NIP-01 messages.
pub trait TypedRelaySocket: Clone + Send + Sync + 'static {
  /// Backend-specific values retained beside decoded relay replies.
  type ParentEvent: Clone + Send + ParentSignal + 'static;

  /// Binds one operation's sends and reply views to the same finite session.
  /// Called on first operation poll after validation; must not perform I/O.
  /// Backends without connection sessions may keep the default clone.
  fn operation_socket(&self) -> Self {
    self.clone()
  }

  /// Opens a new view over typed replies and parent values.
  ///
  /// Register its receiver before returning. Subsequent writes may produce
  /// replies before the view is first polled.
  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>>;

  /// Registers one reply view as in [`Self::relay_events`]. Supply the
  /// original UTF-8 object length for EVENT messages when available, using
  /// [`decode_relay_message_with_event_bytes`] counting rules. Return `None`
  /// for other items or unknown lengths. Never estimate by re-encoding.
  fn relay_events_with_event_bytes(
    &self,
  ) -> BoxStream<(RelayEvent<Self::ParentEvent>, Option<usize>)> {
    Box::pin(self.relay_events().map(|event| (event, None)))
  }

  /// Starts a subscription or finite request under an explicit operation ID.
  /// Carry the unarmed cleanup through admission. Arm before the request can
  /// reach the backend; retain it through acknowledgement and return it on
  /// success. Cancellation must either suppress the request or drop its armed
  /// cleanup, even if the caller never consumes the successful result.
  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
    cleanup: crate::streams::SendCleanup,
  ) -> BoxFuture<'static, Result<crate::streams::SendCleanup, ReqAdmissionError>>;
  /// Cancels the named subscription without waiting.
  fn close_req(&self, id: String) -> Result<(), SendError>;
  /// Publishes an event, retaining delivery uncertainty and typed backend cause.
  /// Unsent requires proof that no write reached the peer. Unknown phase must
  /// be Indeterminate. Successful write does not imply relay acceptance.
  fn send_event(
    &self,
    event: Event,
  ) -> BoxFuture<'static, Result<(), crate::relay::RelaySendError<Self::ParentEvent>>>;
  /// Describes which NIP-01 terminal signals this backend can prove.
  fn capabilities(&self) -> RelayCapabilities;
  /// Permanently stops this backend.
  fn shutdown(&self);
}

type ReplyDecoder = fn(&str) -> Result<(RelayMessage, Option<usize>), Nip01DecodeError>;

impl<S: RawRelaySocket> Nip01Codec<S> {
  /// Opens a [`TypedRelaySocket::relay_events`] view with the original UTF-8
  /// object size beside each [`RelayMessage::Event`]. All other items carry
  /// `None`. See [`decode_relay_message_with_event_bytes`] for counting rules.
  ///
  /// Register before sending REQ on the same [`TypedRelaySocket::operation_socket`].
  /// This view includes replies for all IDs. The caller handles correlation,
  /// verification, byte budgets and CLOSE. Dropping the view releases its demand.
  pub fn relay_events_with_event_bytes(
    &self,
  ) -> BoxStream<(RelayEvent<S::ParentEvent>, Option<usize>)> {
    Box::pin(self.decoded_events(decode_relay_message_with_event_bytes))
  }

  fn decoded_events(
    &self,
    decode: ReplyDecoder,
  ) -> impl futures_util::Stream<Item = (RelayEvent<S::ParentEvent>, Option<usize>)> + use<S> {
    self.inner.events().map(move |event| {
      let raw = match S::split_event(event) {
        Ok(SocketFrame::Text(raw)) => raw,
        Ok(SocketFrame::Binary(bytes)) => match String::from_utf8(bytes) {
          Ok(raw) => raw,
          Err(error) => {
            let error = Nip01DecodeError {
              raw: String::from_utf8_lossy(error.as_bytes()).into_owned(),
              error: NOT_UTF8.into(),
            };
            return (RelayEvent::DecodeError(error), None);
          }
        },
        Err(parent) => return (RelayEvent::Parent(parent), None),
      };
      match decode(&raw) {
        Ok((message, bytes)) => (RelayEvent::Message(message), bytes),
        Err(error) => (RelayEvent::DecodeError(error), None),
      }
    })
  }
}

impl<S: RawRelaySocket> TypedRelaySocket for Nip01Codec<S> {
  type ParentEvent = S::ParentEvent;

  fn operation_socket(&self) -> Self {
    Self {
      inner: self.inner.operation_socket(),
      read_only: self.read_only,
    }
  }

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    let replies = self.decoded_events(|raw| decode_relay_message(raw).map(|reply| (reply, None)));
    Box::pin(replies.map(|(reply, _)| reply))
  }

  fn relay_events_with_event_bytes(
    &self,
  ) -> BoxStream<(RelayEvent<Self::ParentEvent>, Option<usize>)> {
    Nip01Codec::relay_events_with_event_bytes(self)
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    _mode: ReqMode,
    cleanup: crate::streams::SendCleanup,
  ) -> BoxFuture<'static, Result<crate::streams::SendCleanup, ReqAdmissionError>> {
    let socket = self.inner.clone();
    Box::pin(async move {
      validate_req_filters(&filters).map_err(ReqAdmissionError::InvalidInput)?;
      let raw = ClientMessage::Req { id, filters }
        .to_json()
        .map_err(ReqAdmissionError::InvalidInput)?;
      socket
        .send_scoped(SocketFrame::Text(raw), cleanup)
        .await
        .map_err(ReqAdmissionError::Transport)
    })
  }

  fn close_req(&self, id: String) -> Result<(), SendError> {
    self.inner.try_close_request(id)
  }

  fn send_event(
    &self,
    event: Event,
  ) -> BoxFuture<'static, Result<(), crate::relay::RelaySendError<Self::ParentEvent>>> {
    if self.read_only {
      return Box::pin(std::future::ready(Err(RelaySendError::Unsent(
        SendError::Failed("read-only relay".into()),
      ))));
    }
    let socket = self.inner.clone();
    Box::pin(async move {
      let raw = ClientMessage::Event(event)
        .to_json()
        .map_err(|error| RelaySendError::Unsent(SendError::Failed(error.to_string())))?;
      socket.send_frame(SocketFrame::Text(raw)).await
    })
  }

  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities {
      publish_ack: !self.read_only,
      ..RelayCapabilities::WIRE
    }
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

fn multiplex_reply<P>(event: RelayEvent<P>) -> RelayEvent<MultiplexParent<P>> {
  match event {
    RelayEvent::Message(message) => RelayEvent::Message(message),
    RelayEvent::Parent(parent) => RelayEvent::Parent(MultiplexParent::Inner(parent)),
    RelayEvent::DecodeError(error) => RelayEvent::DecodeError(error),
  }
}

impl<S: TypedRelaySocket> TypedRelaySocket for Multiplex<S> {
  type ParentEvent = MultiplexParent<S::ParentEvent>;

  fn operation_socket(&self) -> Self {
    Self::new(self.inner().operation_socket())
  }

  fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
    Box::pin(self.inner().relay_events().map(multiplex_reply))
  }

  fn relay_events_with_event_bytes(
    &self,
  ) -> BoxStream<(RelayEvent<Self::ParentEvent>, Option<usize>)> {
    Box::pin(
      self
        .inner()
        .relay_events_with_event_bytes()
        .map(|(event, bytes)| (multiplex_reply(event), bytes)),
    )
  }

  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
    cleanup: crate::streams::SendCleanup,
  ) -> BoxFuture<'static, Result<crate::streams::SendCleanup, ReqAdmissionError>> {
    self.inner().send_req(id, filters, mode, cleanup)
  }

  fn close_req(&self, id: String) -> Result<(), SendError> {
    self.inner().close_req(id)
  }

  fn send_event(
    &self,
    event: Event,
  ) -> BoxFuture<'static, Result<(), crate::relay::RelaySendError<Self::ParentEvent>>> {
    let send = self.inner().send_event(event);
    Box::pin(async move {
      send.await.map_err(|error| match error {
        RelaySendError::Unsent(error) => RelaySendError::Unsent(error),
        RelaySendError::Indeterminate(parent) => {
          RelaySendError::Indeterminate(MultiplexParent::Inner(parent))
        }
      })
    })
  }

  fn capabilities(&self) -> RelayCapabilities {
    self.inner().capabilities()
  }

  fn shutdown(&self) {
    TypedRelaySocket::shutdown(self.inner());
  }
}

#[derive(Clone, Debug)]
/// Values produced by [`Relay::req`]. See [`RequestEvent`] for [`Relay::request`].
pub enum ReqEvent<P> {
  /// The request was invalid and no activation resources were allocated.
  InvalidInput(Nip01EncodeError),
  Parent(P),
  Opened {
    id: String,
  },
  Event(Event),
  Eose,
  Closed(String),
  Notice(String),
  DecodeError(Nip01DecodeError),
  CapabilityMissing(RelayCapability),
  Error(String),
  Completed,
}

#[derive(Clone, Debug)]
/// Legacy publication events. [`Relay::publish`] yields [`PublishAck`] or [`PublishError`].
pub enum PublishEvent<P> {
  Parent(P),
  Sent { event_id: String },
  Ok { accepted: bool, message: String },
  Notice(String),
  DecodeError(Nip01DecodeError),
  CapabilityMissing(RelayCapability),
  Error(String),
  Completed,
}

#[derive(Clone)]
/// Functional NIP-01 operation layer over a typed relay socket.
pub struct Relay<S> {
  socket: S,
  config: RelayConfig,
}

/// Default deadlines applied by the relay convenience operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RelayConfig {
  /// Whole-operation deadline for a finite request.
  pub request_timeout: Duration,
  /// Deadline for a publish acknowledgement.
  pub publish_timeout: Duration,
}

impl Default for RelayConfig {
  fn default() -> Self {
    Self {
      request_timeout: Duration::from_secs(30),
      publish_timeout: Duration::from_secs(15),
    }
  }
}

impl RelayConfig {
  /// Replaces the finite request deadline.
  ///
  /// # Panics
  ///
  /// Panics when `timeout` is zero.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
    assert!(!timeout.is_zero(), "request timeout must be non-zero");
    self.request_timeout = timeout;
    self
  }

  /// Replaces the publish acknowledgement deadline.
  ///
  /// # Panics
  ///
  /// Panics when `timeout` is zero.
  #[must_use = "use the returned value to retain this setting"]
  pub fn with_publish_timeout(mut self, timeout: Duration) -> Self {
    assert!(!timeout.is_zero(), "publish timeout must be non-zero");
    self.publish_timeout = timeout;
    self
  }
}

impl<S> Relay<S> {
  /// Creates a relay over the supplied typed socket stack.
  pub fn new(socket: S) -> Self {
    Self {
      socket,
      config: RelayConfig::default(),
    }
  }

  /// Creates a relay with explicit operation defaults.
  ///
  /// # Panics
  ///
  /// Panics when either configured timeout is zero.
  pub fn with_config(socket: S, config: RelayConfig) -> Self {
    assert!(
      !config.request_timeout.is_zero(),
      "request timeout must be non-zero"
    );
    assert!(
      !config.publish_timeout.is_zero(),
      "publish timeout must be non-zero"
    );
    Self { socket, config }
  }

  /// Returns the typed socket beneath this operation layer.
  pub fn socket(&self) -> &S {
    &self.socket
  }
}

impl<S: TypedRelaySocket> Relay<S> {
  /// Returns the capabilities declared by the backend.
  pub fn capabilities(&self) -> RelayCapabilities {
    self.socket.capabilities()
  }

  /// Returns an inert, cloneable source of decoded correlated relay messages.
  pub fn messages(&self) -> RelayMessageSource<S> {
    RelayMessageSource {
      socket: self.socket.clone(),
    }
  }

  /// Returns an inert, cloneable source of relay-wide diagnostics.
  pub fn diagnostics(&self) -> RelayDiagnosticSource<S> {
    RelayDiagnosticSource {
      socket: self.socket.clone(),
    }
  }

  /// Creates an inert, reusable live-subscription factory.
  ///
  /// Each activation opens its own bounded routing view and allocates a fresh
  /// subscription identifier on first poll. It sends one `REQ` and remains
  /// atomic to the transport session that admitted that request.
  /// Dropping an admitted operation releases its demand and attempts a
  /// best-effort `CLOSE` on that session. A full queue or ended session can
  /// prevent sending it; dropping does not wait for a flush or acknowledgement.
  pub fn subscribe(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<SubscriptionEvent, RelayOperationError<S::ParentEvent>, ()> {
    self.request_attempt(filters)
  }

  /// Opens a live subscription stream.
  pub fn req(&self, filters: Vec<Filter>) -> BoxStream<ReqEvent<S::ParentEvent>> {
    self.req_with_mode(filters, ReqMode::Subscribe)
  }

  /// Creates an inert finite request using the relay's default deadline.
  pub fn request(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<RequestEvent, RelayOperationError<S::ParentEvent>, ()> {
    self.request_with_timeout(filters, self.config.request_timeout)
  }

  /// Creates an inert finite request with a per-operation deadline override.
  ///
  /// Dropping an admitted request attempts best-effort `CLOSE` on its original
  /// session, as for [`subscribe`](Self::subscribe).
  ///
  /// # Panics
  ///
  /// Panics when `timeout` is zero, before constructing the specification.
  pub fn request_with_timeout(
    &self,
    filters: Vec<Filter>,
    timeout: Duration,
  ) -> OperationSpec<RequestEvent, RelayOperationError<S::ParentEvent>, ()> {
    self.finite_request(filters, timeout)
  }

  pub(super) fn finite_request<T: ReqOutput>(
    &self,
    filters: Vec<Filter>,
    timeout: Duration,
  ) -> OperationSpec<T, RelayOperationError<S::ParentEvent>, ()> {
    assert!(!timeout.is_zero(), "request timeout must be non-zero");
    self
      .request_attempt(filters)
      .timeout(timeout, RelayOperationError::Timeout { duration: timeout })
  }

  fn request_attempt<T: ReqOutput>(
    &self,
    filters: Vec<Filter>,
  ) -> OperationSpec<T, RelayOperationError<S::ParentEvent>, ()> {
    let socket = self.socket.clone();
    OperationSpec::from_steps(move || {
      validate_req_filters(&filters).map_err(RelayOperationError::InvalidInput)?;
      let capabilities = socket.capabilities();
      if filters.len() > 1 && !capabilities.multiple_filters {
        return Err(RelayOperationError::CapabilityMissing(
          RelayCapability::MultipleFilters,
        ));
      }
      if !capabilities.eose {
        return Err(RelayOperationError::CapabilityMissing(
          RelayCapability::Eose,
        ));
      }
      if !capabilities.closed_reason {
        return Err(RelayOperationError::CapabilityMissing(
          RelayCapability::ClosedReason,
        ));
      }

      let operation_id = format!(
        "rust-streams:{}",
        NEXT_SUBSCRIPTION_ID.fetch_add(1, Ordering::Relaxed)
      );
      let socket = socket.operation_socket();
      // A backend can reply synchronously inside send_req.
      let mut events = if T::MEASURE {
        Either::Left(socket.relay_events_with_event_bytes())
      } else {
        Either::Right(socket.relay_events().map(|event| (event, None)))
      };
      let cleanup = request_cleanup(socket.clone(), operation_id.clone());
      let filters = filters.clone();
      let steps = stream! {
        let admission = socket.send_req(operation_id.clone(), filters, T::MODE, cleanup);
        let mut cleanup = match admission.await {
          Ok(cleanup) => cleanup,
          Err(error) => {
            let error = match error {
              ReqAdmissionError::InvalidInput(error) => RelayOperationError::InvalidInput(error),
              ReqAdmissionError::Transport(error) => RelayOperationError::Admission(error),
            };
            yield Step::Last(Err(error));
            return;
          }
        };

        let last = loop {
          let Some((incoming, bytes)) = events.next().await else {
            if T::MODE == ReqMode::Request {
              cleanup.attempt();
            }
            break Err(RelayOperationError::ReplyViewExhausted);
          };
          let reply = match incoming {
            RelayEvent::Parent(parent) => {
              if let Some(error) = parent.stream_error() {
                let StreamError::Lagged { missed } = error;
                break Err(RelayOperationError::Lagged { missed });
              }
              if parent.terminal() || parent.operation_finished(&operation_id) {
                cleanup.disarm();
                break Err(RelayOperationError::Transport(parent));
              }
              continue;
            }
            RelayEvent::Message(RelayMessage::Event { id, event }) if id == operation_id => {
              RequestEvent::Event(event)
            }
            RelayEvent::Message(RelayMessage::Eose { id }) if id == operation_id => {
              match T::MODE {
                ReqMode::Request => {
                  cleanup.attempt();
                  break Ok(RequestEvent::Eose);
                }
                ReqMode::Subscribe => RequestEvent::Eose,
              }
            }
            RelayEvent::Message(RelayMessage::Closed { id, message }) if id == operation_id => {
              cleanup.disarm();
              break Ok(RequestEvent::Closed { message });
            }
            RelayEvent::DecodeError(error) if undecodable_event_for(&error, &operation_id) => {
              RequestEvent::UndecodableEvent(error)
            }
            RelayEvent::DecodeError(_) | RelayEvent::Message(_) => continue,
          };
          yield Step::More(Ok(T::from_reply(reply, bytes)));
        };
        // Last drops the armed guard on lag or live exhaustion before delivery.
        yield Step::Last(last.map(|reply| T::from_reply(reply, None)));
      };
      Ok(((), Box::pin(steps)))
    })
  }

  fn req_with_mode(
    &self,
    filters: Vec<Filter>,
    mode: ReqMode,
  ) -> BoxStream<ReqEvent<S::ParentEvent>> {
    let socket = self.socket.clone();
    let capabilities = socket.capabilities();
    Box::pin(stream! {
      if let Err(error) = validate_req_filters(&filters) {
        yield ReqEvent::InvalidInput(error);
        return;
      }
      let id = format!(
        "rust-streams:{}",
        NEXT_SUBSCRIPTION_ID.fetch_add(1, Ordering::Relaxed)
      );
      if filters.len() > 1 && !capabilities.multiple_filters {
        yield ReqEvent::CapabilityMissing(RelayCapability::MultipleFilters);
        return;
      }
      let socket = socket.operation_socket();
      let cleanup = request_cleanup(socket.clone(), id.clone());
      if !capabilities.eose {
        yield ReqEvent::CapabilityMissing(RelayCapability::Eose);
      }
      if !capabilities.closed_reason {
        yield ReqEvent::CapabilityMissing(RelayCapability::ClosedReason);
      }

      let mut events = socket.relay_events();
      let mut cleanup = match socket.send_req(id.clone(), filters.clone(), mode, cleanup).await {
        Ok(cleanup) => cleanup,
        Err(ReqAdmissionError::InvalidInput(error)) => {
          yield ReqEvent::InvalidInput(error);
          return;
        }
        Err(ReqAdmissionError::Transport(error)) => {
          yield ReqEvent::Error(error.to_string());
          return;
        }
      };
      yield ReqEvent::Opened { id: id.clone() };

      while let Some(event) = events.next().await {
        match event {
          RelayEvent::Parent(parent) => {
            let finished = parent.operation_finished(&id);
            let disconnected = parent.disconnected();
            if finished || disconnected { cleanup.disarm(); }
            yield ReqEvent::Parent(parent);
            if finished || disconnected {
              yield ReqEvent::Completed;
              return;
            }
          }
          RelayEvent::DecodeError(error) => yield ReqEvent::DecodeError(error),
          RelayEvent::Message(RelayMessage::Event { id: message_id, event }) if message_id == id => {
            yield ReqEvent::Event(event);
          }
          RelayEvent::Message(RelayMessage::Eose { id: message_id }) if message_id == id => {
            if mode == ReqMode::Request {
              cleanup.attempt();
            }
            yield ReqEvent::Eose;
            if mode == ReqMode::Request {
              yield ReqEvent::Completed;
              return;
            }
          }
          RelayEvent::Message(RelayMessage::Closed { id: message_id, message }) if message_id == id => {
            cleanup.disarm();
            yield ReqEvent::Closed(message);
            yield ReqEvent::Completed;
            return;
          }
          RelayEvent::Message(RelayMessage::Notice(message)) => yield ReqEvent::Notice(message),
          RelayEvent::Message(_) => {}
        }
      }
      yield ReqEvent::Error("admitted operation reply view was exhausted".into());
    })
  }

  #[cfg(test)]
  fn legacy_request(&self, filters: Vec<Filter>) -> BoxStream<ReqEvent<S::ParentEvent>> {
    self.req_with_mode(filters, ReqMode::Request)
  }

  /// Creates a one-attempt publication factory using the default deadline.
  ///
  /// This convenience never retries. A transport loss after admission is
  /// indeterminate because the relay may already have persisted the event.
  pub fn publish(
    &self,
    event: Event,
  ) -> OperationSpec<PublishAck, PublishError<S::ParentEvent>, ()> {
    self.publish_with_timeout(event, self.config.publish_timeout)
  }

  /// Creates a one-attempt publication factory with a deadline override.
  ///
  /// Timeout or dropping after admission does not establish whether the relay
  /// received the event, and does not authorize replay.
  ///
  /// # Panics
  ///
  /// Panics when `timeout` is zero, before constructing the specification.
  pub fn publish_with_timeout(
    &self,
    event: Event,
    timeout: Duration,
  ) -> OperationSpec<PublishAck, PublishError<S::ParentEvent>, ()> {
    assert!(!timeout.is_zero(), "publish timeout must be non-zero");
    self
      .publish_attempt(event)
      .timeout(timeout, PublishError::Timeout { duration: timeout })
  }

  /// Creates the atomic, deadline-free publish attempt used for explicit composition.
  ///
  /// The attempt ends with its first acknowledgement or error. A timeout
  /// wrapped around this attempt cannot expire after that result.
  /// Applying generic retry to this factory is intentionally possible, but may
  /// replay an EVENT whose prior admitted attempt has an indeterminate outcome.
  pub fn publish_attempt(
    &self,
    event: Event,
  ) -> OperationSpec<PublishAck, PublishError<S::ParentEvent>, ()> {
    let socket = self.socket.clone();
    OperationSpec::from_steps(move || {
      if !socket.capabilities().publish_ack {
        return Err(PublishError::CapabilityMissing(RelayCapability::PublishAck));
      }
      let event = event.clone();
      let event_id = event.id.clone();
      let socket = socket.operation_socket();
      let mut events = socket.relay_events();
      let operation_socket = socket.clone();
      let ack = async move {
        operation_socket
          .send_event(event)
          .await
          .map_err(|error| match error {
            RelaySendError::Unsent(error) => PublishError::Admission(error),
            RelaySendError::Indeterminate(parent) => PublishError::Indeterminate {
              cause: PublishIndeterminateCause::Transport(parent),
            },
          })?;

        while let Some(incoming) = events.next().await {
          match incoming {
            RelayEvent::Parent(parent) if parent.stream_error().is_some() => {
              let missed = match parent.stream_error() {
                Some(StreamError::Lagged { missed }) => missed,
                None => unreachable!("guard established a stream error"),
              };
              return Err(PublishError::Lagged { missed });
            }
            RelayEvent::Parent(parent) if parent.cancelled() => {
              return Err(PublishError::Cancelled(parent));
            }
            RelayEvent::Parent(parent) if parent.disconnected() => {
              return Err(PublishError::Indeterminate {
                cause: PublishIndeterminateCause::Transport(parent),
              });
            }
            RelayEvent::Parent(parent)
              if parent.terminal() || parent.operation_finished(&event_id) =>
            {
              return Err(PublishError::Transport(parent));
            }
            RelayEvent::Message(RelayMessage::Ok {
              event_id: incoming_id,
              accepted,
              message,
            }) if incoming_id == event_id => {
              return Ok(PublishAck { accepted, message });
            }
            RelayEvent::DecodeError(_) | RelayEvent::Message(_) | RelayEvent::Parent(_) => {}
          }
        }
        Err(PublishError::Indeterminate {
          cause: PublishIndeterminateCause::ReplyViewExhausted,
        })
      };
      Ok((
        (),
        Box::pin(futures_util::stream::once(ack).map(Step::Last)),
      ))
    })
  }

  /// Opens the legacy publication event stream.
  #[cfg(test)]
  fn legacy_publish(&self, event: Event) -> BoxStream<PublishEvent<S::ParentEvent>> {
    let socket = self.socket.clone();
    let capabilities = socket.capabilities();
    let event_id = event.id.clone();
    Box::pin(stream! {
      if !capabilities.publish_ack {
        yield PublishEvent::CapabilityMissing(RelayCapability::PublishAck);
      }
      let socket = socket.operation_socket();
      let mut events = socket.relay_events();
      match socket.send_event(event.clone()).await {
        Ok(()) => yield PublishEvent::Sent { event_id: event_id.clone() },
        Err(RelaySendError::Unsent(error)) => { yield PublishEvent::Error(error.to_string()); return; }
        Err(RelaySendError::Indeterminate(parent)) => {
          yield PublishEvent::Parent(parent);
          yield PublishEvent::Error("publication may have reached the peer".into());
          return;
        }
      }

      while let Some(incoming) = events.next().await {
        match incoming {
          RelayEvent::Parent(parent) => {
            let disconnected = parent.disconnected();
            let finished = parent.operation_finished(&event_id);
            yield PublishEvent::Parent(parent);
            if disconnected {
              yield PublishEvent::Error("connection lost before publish acknowledgement".into());
              return;
            }
            if finished {
              yield PublishEvent::Completed;
              return;
            }
          }
          RelayEvent::DecodeError(error) => yield PublishEvent::DecodeError(error),
          RelayEvent::Message(RelayMessage::Ok { event_id: incoming_id, accepted, message }) if incoming_id == event_id => {
            yield PublishEvent::Ok { accepted, message };
            yield PublishEvent::Completed;
            return;
          }
          RelayEvent::Message(RelayMessage::Notice(message)) => yield PublishEvent::Notice(message),
          RelayEvent::Message(_) => {}
        }
      }
    })
  }

  /// Permanently stops the underlying backend.
  pub fn shutdown(&self) {
    self.socket.shutdown();
  }
}

fn request_cleanup<S: TypedRelaySocket>(socket: S, id: String) -> SendCleanup {
  SendCleanup::new(move || {
    // Bounded best-effort cleanup stays on the operation's original session.
    let _ = socket.close_req(id);
  })
}

// Compile as downstream callers. One forbidden use per example so a missing
// name cannot hide another that became public.
#[cfg(doctest)]
mod session_api {
  //! Pool generations identify entries. Socket operations own their sessions.
  //!
  //! ```
  //! use applecider::relay::{ParentSignal, PooledRelay, RawRelaySocket, TypedRelaySocket};
  //! use applecider::transport::{ConnectionState, connection};
  //!
  //! fn check<P: ParentSignal, R: RawRelaySocket, T: TypedRelaySocket>(
  //!     parent: &P, relay: &PooledRelay<T>,
  //! ) {
  //!     let _: bool = parent.disconnected();
  //!     let _: u64 = relay.generation();
  //!     let _ = (R::send_frame, T::send_req, T::send_event);
  //! }
  //! let state: connection::ConnectionState = ConnectionState::Open;
  //! assert!(state.is_open());
  //! ```
  //!
  //! ```compile_fail
  //! fn check<P: applecider::relay::ParentSignal>() { let _ = P::open_generation; }
  //! ```
  //!
  //! ```compile_fail
  //! fn check<P: applecider::relay::ParentSignal>() { let _ = P::disconnected_generation; }
  //! ```
  //!
  //! ```compile_fail
  //! fn check<R: applecider::relay::RawRelaySocket>() { let _ = R::events_with_open_generation; }
  //! ```
  //!
  //! ```compile_fail
  //! fn check<R: applecider::relay::RawRelaySocket>() { let _ = R::send_at_epoch; }
  //! ```
  //!
  //! ```compile_fail
  //! fn check<T: applecider::relay::TypedRelaySocket>() { let _ = T::relay_events_with_open_generation; }
  //! ```
  //!
  //! ```compile_fail
  //! fn check<T: applecider::relay::TypedRelaySocket>() { let _ = T::send_req_for_generation; }
  //! ```
  //!
  //! ```compile_fail
  //! fn check<T: applecider::relay::TypedRelaySocket>() { let _ = T::send_event_for_generation; }
  //! ```
  //!
  //! ```compile_fail
  //! let _ = applecider::transport::ConnectionState::Open.session_id();
  //! ```
  //!
  //! ```compile_fail
  //! type Id = applecider::transport::connection::SessionId;
  //! ```
  //!
  //! ```compile_fail
  //! type Id = applecider::transport::SessionId;
  //! ```
}

#[cfg(test)]
mod tests {
  use super::*;
  use futures_util::{FutureExt, Stream, StreamExt};
  use std::collections::VecDeque;
  use std::pin::Pin;
  use std::sync::atomic::AtomicBool;
  use std::sync::{Arc, Mutex};
  use tokio::sync::mpsc;

  #[test]
  fn only_event_frames_for_the_subscription_with_a_broken_event_count() {
    let broken = |raw: &str| Nip01DecodeError {
      raw: raw.into(),
      error: "invalid event".into(),
    };
    for raw in [
      r#"["EVENT","s",{"content":"\ud800"}]"#,
      r#" [ "EVENT" , "s" , {"kind":"1"} ] "#,
      r#"["\u0045VENT","s",{"content":"\ud800"}]"#,
    ] {
      assert!(undecodable_event_for(&broken(raw), "s"), "{raw}");
    }
    for raw in [
      r#"["EVENT","s",{}]x"#,
      r#"["EVENT","s",{}]["EVENT","s",{}]"#,
      r#"["EVENT","s",null]"#,
      r#"["EVENT","s","event"]"#,
      r#"["COUNT","s",{"count":1}]"#,
      r#"["EVENT","s"]"#,
      r#"["EVENT","s",{},{"extra":1}]"#,
      r#"["EVENT","s",{"content":"\ud800"}"#,
      r#"["EVENT"]"#,
      r#"["EVENT",5,{}]"#,
      r#"["EVENT","\ud800",{}]"#,
      "[\"EVENT\",",
      r#"["EVENT","other",{"content":"\ud800"}]"#,
      r#"["EVENT","other",{"kind":"1"}]"#,
      r#"["AUTH","c"]"#,
      r#"["EVENTS","s"]"#,
      "\u{a0}[\"EVENT\",",
      "EVENT",
      "not json",
      "",
    ] {
      assert!(!undecodable_event_for(&broken(raw), "s"), "{raw}");
    }
    let not_utf8 = Nip01DecodeError {
      raw: "[\"EVENT\",\"s\",{\"content\":\"\u{fffd}\"}]".into(),
      error: NOT_UTF8.into(),
    };
    assert!(!undecodable_event_for(&not_utf8, "s"));
  }

  #[derive(Clone, Debug, PartialEq)]
  enum TreeEvent {
    Opened,
    Disconnected,
    Cancelled,
    Lagged,
    TerminalLag,
    Finished(String),
  }

  impl ParentSignal for TreeEvent {
    fn stream_error(&self) -> Option<crate::streams::StreamError> {
      matches!(self, Self::Lagged | Self::TerminalLag)
        .then_some(crate::streams::StreamError::Lagged { missed: 3 })
    }

    fn disconnected(&self) -> bool {
      matches!(self, Self::Disconnected)
    }

    fn operation_finished(&self, operation: &str) -> bool {
      matches!(self, Self::Finished(id) if id == operation)
    }

    fn terminal(&self) -> bool {
      matches!(
        self,
        Self::Disconnected | Self::Cancelled | Self::TerminalLag
      )
    }

    fn cancelled(&self) -> bool {
      matches!(self, Self::Cancelled)
    }
  }

  #[derive(Debug, PartialEq, Eq)]
  enum SocketCall {
    Capabilities,
    Bind,
    View,
    Send(ReqMode),
    Close,
    Release,
  }

  struct ReplyView(Arc<Mutex<Vec<SocketCall>>>);

  impl Drop for ReplyView {
    fn drop(&mut self) {
      self.0.lock().unwrap().push(SocketCall::Release);
    }
  }

  #[derive(Clone, Copy, PartialEq)]
  enum AdmissionFault {
    Invalid,
    BeforeWrite,
    AfterWrite,
  }

  #[derive(Clone)]
  struct FiniteSocket {
    capabilities: RelayCapabilities,
    calls: Arc<Mutex<Vec<SocketCall>>>,
    events: Arc<Mutex<VecDeque<mpsc::Receiver<RelayEvent<TreeEvent>>>>>,
    sends: Arc<Mutex<Vec<String>>>,
    close_ids: Arc<Mutex<Vec<String>>>,
    admission: Option<AdmissionFault>,
    fail_publish: Arc<AtomicBool>,
    published: Arc<Mutex<Vec<String>>>,
    close_failure: Arc<AtomicU64>,
    shutdown_calls: Arc<AtomicU64>,
    view_calls: Arc<AtomicU64>,
  }

  impl FiniteSocket {
    fn take_calls(&self) -> Vec<SocketCall> {
      std::mem::take(&mut *self.calls.lock().unwrap())
    }
  }

  impl TypedRelaySocket for FiniteSocket {
    type ParentEvent = TreeEvent;

    fn operation_socket(&self) -> Self {
      self.calls.lock().unwrap().push(SocketCall::Bind);
      self.clone()
    }

    fn relay_events(&self) -> BoxStream<RelayEvent<Self::ParentEvent>> {
      self.view_calls.fetch_add(1, Ordering::Relaxed);
      let mut receiver = self.events.lock().unwrap().pop_front().unwrap();
      self.calls.lock().unwrap().push(SocketCall::View);
      let view = ReplyView(self.calls.clone());
      Box::pin(stream! {
        let _view = view;
        while let Some(event) = receiver.recv().await {
          yield event;
        }
      })
    }

    fn send_req(
      &self,
      id: String,
      filters: Vec<Filter>,
      mode: ReqMode,
      mut cleanup: crate::streams::SendCleanup,
    ) -> BoxFuture<'static, Result<crate::streams::SendCleanup, ReqAdmissionError>> {
      self.calls.lock().unwrap().push(SocketCall::Send(mode));
      let sends = self.sends.clone();
      let fault = self.admission;
      Box::pin(async move {
        validate_req_filters(&filters).map_err(ReqAdmissionError::InvalidInput)?;
        if fault == Some(AdmissionFault::Invalid) {
          return Err(ReqAdmissionError::InvalidInput(Nip01EncodeError(
            "backend".into(),
          )));
        }
        if fault == Some(AdmissionFault::BeforeWrite) {
          return Err(ReqAdmissionError::Transport(SendError::Stopped));
        }
        cleanup.arm();
        sends.lock().unwrap().push(id);
        if fault == Some(AdmissionFault::AfterWrite) {
          return Err(ReqAdmissionError::Transport(SendError::Stopped));
        }
        Ok(cleanup)
      })
    }

    fn close_req(&self, id: String) -> Result<(), SendError> {
      self.calls.lock().unwrap().push(SocketCall::Close);
      self.close_ids.lock().unwrap().push(id);
      match self.close_failure.load(Ordering::Relaxed) {
        1 => Err(SendError::Failed("outbound queue saturated".into())),
        2 => Err(SendError::Stopped),
        _ => Ok(()),
      }
    }
    fn send_event(
      &self,
      event: Event,
    ) -> BoxFuture<'static, Result<(), crate::relay::RelaySendError<Self::ParentEvent>>> {
      let fail_publish = self.fail_publish.clone();
      let published = self.published.clone();
      Box::pin(async move {
        if fail_publish.load(Ordering::Relaxed) {
          return Err(crate::relay::RelaySendError::Unsent(SendError::Stopped));
        }
        published.lock().unwrap().push(event.id);
        Ok(())
      })
    }
    fn capabilities(&self) -> RelayCapabilities {
      self.calls.lock().unwrap().push(SocketCall::Capabilities);
      self.capabilities
    }
    fn shutdown(&self) {
      self.shutdown_calls.fetch_add(1, Ordering::Relaxed);
    }
  }

  fn finite_socket() -> (FiniteSocket, mpsc::Sender<RelayEvent<TreeEvent>>) {
    let (socket, mut senders) = finite_socket_with_streams(1);
    (socket, senders.pop().unwrap())
  }

  fn finite_socket_with_streams(
    count: usize,
  ) -> (FiniteSocket, Vec<mpsc::Sender<RelayEvent<TreeEvent>>>) {
    let mut senders = Vec::with_capacity(count);
    let mut receivers = VecDeque::with_capacity(count);
    for _ in 0..count {
      let (tx, rx) = mpsc::channel(8);
      senders.push(tx);
      receivers.push_back(rx);
    }
    (
      FiniteSocket {
        capabilities: RelayCapabilities::WIRE,
        calls: Arc::default(),
        events: Arc::new(Mutex::new(receivers)),
        sends: Arc::new(Mutex::new(Vec::new())),
        close_ids: Arc::new(Mutex::new(Vec::new())),
        admission: None,
        fail_publish: Arc::new(AtomicBool::new(false)),
        published: Arc::new(Mutex::new(Vec::new())),
        close_failure: Arc::new(AtomicU64::new(0)),
        shutdown_calls: Arc::new(AtomicU64::new(0)),
        view_calls: Arc::new(AtomicU64::new(0)),
      },
      senders,
    )
  }

  fn event(id: &str) -> Event {
    Event {
      id: id.into(),
      pubkey: "author".into(),
      created_at: 1,
      kind: 1,
      tags: Vec::new(),
      content: String::new(),
      sig: "signature".into(),
    }
  }

  fn subscription_ids() -> Vec<(String, bool)> {
    vec![
      (String::new(), false),
      ("x".into(), true),
      ("🦀".into(), true),
      ("x".repeat(64), true),
      ("🦀".repeat(64), true),
      ("x".repeat(65), false),
      ("🦀".repeat(65), false),
      ("e\u{301}".repeat(32), true),
      (format!("{}e", "e\u{301}".repeat(32)), false),
    ]
  }

  #[test]
  fn outgoing_client_subscription_ids_match_wire_contract() {
    let mut accepted = Vec::new();
    for (id, valid) in subscription_ids() {
      for (message, expected) in [
        (
          ClientMessage::Req {
            id: id.clone(),
            filters: vec![Filter::default()],
          },
          json!(["REQ", id, {}]),
        ),
        (
          ClientMessage::Close { id: id.clone() },
          json!(["CLOSE", id]),
        ),
      ] {
        let encoded = message.to_json();
        if valid {
          let wire = encoded.unwrap();
          assert_eq!(wire, expected.to_string());
          assert_eq!(
            decode_client_message(&wire).unwrap().to_json().unwrap(),
            wire
          );
        } else {
          match encoded {
            Ok(wire) => accepted.push(wire),
            Err(error) => assert_eq!(
              error.0,
              "subscription id must contain between 1 and 64 characters"
            ),
          }
        }
      }
    }
    assert!(
      accepted.is_empty(),
      "encoded invalid subscription IDs: {accepted:?}"
    );
  }

  #[test]
  fn incoming_client_subscription_ids_match_wire_contract() {
    for (id, valid) in subscription_ids() {
      for frame in [json!(["REQ", id, {}]), json!(["CLOSE", id])] {
        let wire = frame.to_string();
        match decode_client_message(&wire) {
          Ok(message) => {
            assert!(valid, "accepted {wire}");
            assert_eq!(message.to_json().unwrap(), wire);
          }
          Err(error) => {
            assert!(!valid, "rejected {wire}");
            assert_eq!(error.raw, wire);
            assert_eq!(
              error.error,
              "subscription id must contain between 1 and 64 characters"
            );
          }
        }
      }
    }
  }

  #[test]
  fn outgoing_relay_subscription_ids_match_wire_contract() {
    let mut accepted = Vec::new();
    for (id, valid) in subscription_ids() {
      for (message, expected) in [
        (
          RelayMessage::Event {
            id: id.clone(),
            event: event("event-id"),
          },
          json!(["EVENT", id, event("event-id")]),
        ),
        (RelayMessage::Eose { id: id.clone() }, json!(["EOSE", id])),
        (
          RelayMessage::Closed {
            id: id.clone(),
            message: "closed".into(),
          },
          json!(["CLOSED", id, "closed"]),
        ),
      ] {
        let encoded = message.to_json();
        if valid {
          let wire = encoded.unwrap();
          assert_eq!(wire, expected.to_string());
          assert_eq!(
            decode_relay_message(&wire).unwrap().to_json().unwrap(),
            wire
          );
        } else {
          match encoded {
            Ok(wire) => accepted.push(wire),
            Err(error) => assert_eq!(
              error.0,
              "subscription id must contain between 1 and 64 characters"
            ),
          }
        }
      }
    }
    assert!(
      accepted.is_empty(),
      "encoded invalid subscription IDs: {accepted:?}"
    );
  }

  #[test]
  fn incoming_relay_subscription_ids_match_wire_contract() {
    for (id, valid) in subscription_ids() {
      for frame in [
        json!(["EVENT", id, event("event-id")]),
        json!(["EOSE", id]),
        json!(["CLOSED", id, "closed"]),
      ] {
        let wire = frame.to_string();
        match decode_relay_message(&wire) {
          Ok(message) => {
            assert!(valid, "accepted {wire}");
            assert_eq!(message.to_json().unwrap(), wire);
          }
          Err(error) => {
            assert!(!valid, "rejected {wire}");
            assert_eq!(error.raw, wire);
            assert_eq!(
              error.error,
              "subscription id must contain between 1 and 64 characters"
            );
          }
        }
      }
    }
  }

  #[test]
  fn subscription_ids_do_not_restrict_ok_or_client_event_ids() {
    for id in [String::new(), "🦀".repeat(65)] {
      let reply = RelayMessage::Ok {
        event_id: id.clone(),
        accepted: true,
        message: "saved".into(),
      };
      let wire = reply.to_json().unwrap();
      assert_eq!(wire, json!(["OK", id, true, "saved"]).to_string());
      assert!(
        matches!(decode_relay_message(&wire).unwrap(), RelayMessage::Ok { event_id, .. } if event_id == id)
      );
      let wire = ClientMessage::Event(event(&id)).to_json().unwrap();
      assert_eq!(wire, json!(["EVENT", event(&id)]).to_string());
      assert!(
        matches!(decode_client_message(&wire).unwrap(), ClientMessage::Event(event) if event.id == id)
      );
    }
  }

  async fn activate_until_pending<T: Unpin, E: Unpin, L: Unpin>(
    operation: &mut crate::streams::Operation<T, E, L>,
  ) {
    futures_util::future::poll_fn(|cx| {
      assert!(Pin::new(&mut *operation).poll_next(cx).is_pending());
      std::task::Poll::Ready(())
    })
    .await;
  }

  #[tokio::test(start_paused = true)]
  async fn finite_activations_retire_only_their_own_view_even_when_close_fails() {
    use SocketCall::*;
    let (socket, events) = finite_socket_with_streams(2);
    let spec = Relay::new(socket.clone()).request(vec![Filter::default()]);
    drop(spec.activate());
    let mut first = spec.activate();
    let mut second = spec.activate();
    assert!(socket.take_calls().is_empty());
    for op in [&mut first, &mut second] {
      activate_until_pending(op).await;
      assert_eq!(
        socket.take_calls(),
        [Capabilities, Bind, View, Send(ReqMode::Request)]
      );
    }
    let ids = socket.sends.lock().unwrap().clone();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
    socket.close_failure.store(1, Ordering::Relaxed);
    events[0]
      .try_send(RelayEvent::Message(RelayMessage::Eose {
        id: ids[0].clone(),
      }))
      .unwrap();
    assert!(matches!(first.next().await, Some(Ok(RequestEvent::Eose))));
    assert_eq!(socket.take_calls(), [Close, Release]);
    assert_eq!(*socket.close_ids.lock().unwrap(), ids[..1]);
    assert!(events[0].is_closed());
    assert!(!events[1].is_closed());
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
    events[1]
      .try_send(RelayEvent::Message(RelayMessage::Closed {
        id: ids[1].clone(),
        message: "blocked".into(),
      }))
      .unwrap();
    assert!(
      matches!(second.next().await, Some(Ok(RequestEvent::Closed { message })) if message == "blocked")
    );
    assert!(events[1].is_closed());
    tokio::time::advance(2 * RelayConfig::default().request_timeout).await;
    assert!(first.next().await.is_none());
    assert!(second.next().await.is_none());
    assert_eq!(*socket.close_ids.lock().unwrap(), ids[..1]);
  }

  fn failing_reads(
    socket: &FiniteSocket,
    filters: Vec<Filter>,
  ) -> [BoxStream<RelayOperationError<TreeEvent>>; 2] {
    let relay = Relay::new(socket.clone());
    [
      relay
        .request(filters.clone())
        .activate()
        .map(Result::unwrap_err)
        .boxed(),
      relay
        .subscribe(filters)
        .activate()
        .map(Result::unwrap_err)
        .boxed(),
    ]
  }

  #[tokio::test(start_paused = true)]
  async fn missing_capabilities_reject_both_reads_before_binding() {
    use RelayCapability::*;
    for (count, eose, expected) in [
      (2, false, MultipleFilters),
      (1, false, Eose),
      (1, true, ClosedReason),
    ] {
      let (mut socket, _) = finite_socket();
      socket.capabilities = RelayCapabilities {
        multiple_filters: false,
        eose,
        closed_reason: false,
        ..RelayCapabilities::WIRE
      };
      for mut op in failing_reads(&socket, vec![Filter::default(); count]) {
        assert!(
          matches!(op.next().await, Some(RelayOperationError::CapabilityMissing(actual)) if actual == expected)
        );
        assert!(op.next().await.is_none());
      }
      assert_eq!(
        socket.take_calls(),
        [SocketCall::Capabilities, SocketCall::Capabilities]
      );
    }
  }

  #[tokio::test(start_paused = true)]
  async fn failed_read_admission_releases_view_and_closes_only_after_arming() {
    use AdmissionFault::*;
    for fault in [Invalid, BeforeWrite, AfterWrite] {
      let (mut socket, events) = finite_socket_with_streams(2);
      socket.admission = Some(fault);
      for (mut op, sender) in failing_reads(&socket, vec![Filter::default()])
        .into_iter()
        .zip(events)
      {
        let error = op.next().await.unwrap();
        if fault == Invalid {
          assert!(
            matches!(error, RelayOperationError::InvalidInput(Nip01EncodeError(msg)) if msg == "backend")
          );
        } else {
          assert!(matches!(
            error,
            RelayOperationError::Admission(SendError::Stopped)
          ));
        }
        assert!(sender.is_closed());
        assert!(op.next().await.is_none());
      }
      let sent = socket.sends.lock().unwrap();
      assert_eq!(sent.len(), if fault == AfterWrite { 2 } else { 0 });
      assert_eq!(*socket.close_ids.lock().unwrap(), *sent);
    }
  }

  #[tokio::test(start_paused = true)]
  async fn queued_eose_cannot_finish_an_elapsed_request() {
    let (socket, events) = finite_socket();
    let span = Duration::from_secs(2);
    let mut op = Relay::new(socket.clone())
      .request_with_timeout(vec![Filter::default()], span)
      .activate();
    activate_until_pending(&mut op).await;
    let id = socket.sends.lock().unwrap()[0].clone();
    events
      .try_send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .unwrap();
    tokio::time::advance(2 * span).await;
    assert!(
      matches!(op.next().await,Some(Err(RelayOperationError::Timeout { duration })) if duration==span)
    );
    assert!(events.is_closed());
    assert_eq!(*socket.close_ids.lock().unwrap(), [id]);
    assert!(op.next().await.is_none());
  }

  #[tokio::test(start_paused = true)]
  async fn terminal_read_parents_disarm_close_unless_lag_takes_precedence() {
    let signals: [fn(String) -> TreeEvent; 3] = [
      |_| TreeEvent::Cancelled,
      TreeEvent::Finished,
      |_| TreeEvent::TerminalLag,
    ];
    for signal in signals {
      let (socket, events) = finite_socket_with_streams(2);
      for (mut op, sender) in failing_reads(&socket, vec![Filter::default()])
        .into_iter()
        .zip(events)
      {
        assert!(op.next().now_or_never().is_none());
        let id = socket.sends.lock().unwrap().last().unwrap().clone();
        let parent = signal(id.clone());
        sender
          .try_send(RelayEvent::Parent(TreeEvent::Finished("other".into())))
          .unwrap();
        sender.try_send(RelayEvent::Parent(parent.clone())).unwrap();
        socket.take_calls();
        let error = tokio::time::timeout(Duration::from_secs(1), op.next())
          .await
          .expect("matching parent must terminate the read")
          .expect("terminal parent must deliver an error");
        if parent == TreeEvent::TerminalLag {
          assert_eq!(
            socket.take_calls(),
            [SocketCall::Close, SocketCall::Release]
          );
          assert!(matches!(error, RelayOperationError::Lagged { missed: 3 }));
          assert_eq!(std::mem::take(&mut *socket.close_ids.lock().unwrap()), [id]);
        } else {
          assert!(matches!(error, RelayOperationError::Transport(actual) if actual == parent));
          assert!(socket.close_ids.lock().unwrap().is_empty());
        }
        assert!(sender.is_closed());
        assert!(op.next().await.is_none());
      }
    }
  }

  #[tokio::test]
  async fn live_subscription_traces_inert_factory_to_exact_cleanup() {
    use SocketCall::*;
    let (socket, events) = finite_socket();
    let relay = Relay::new(socket.clone());
    let spec = relay.subscribe(vec![Filter::default()]);
    let clone = spec.clone();
    drop(spec.clone().activate());
    assert!(socket.take_calls().is_empty());
    assert!(socket.sends.lock().unwrap().is_empty());
    assert_eq!(socket.view_calls.load(Ordering::Relaxed), 0);

    let mut subscription = clone.activate();
    activate_until_pending(&mut subscription).await;
    assert_eq!(
      socket.take_calls(),
      [Capabilities, Bind, View, Send(ReqMode::Subscribe)]
    );
    let id = socket.sends.lock().unwrap()[0].clone();
    assert_eq!(socket.view_calls.load(Ordering::Relaxed), 1);

    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();
    assert!(matches!(
      subscription.next().await,
      Some(Ok(SubscriptionEvent::Eose))
    ));
    assert!(!events.is_closed());
    assert!(socket.close_ids.lock().unwrap().is_empty());
    events
      .send(RelayEvent::Message(RelayMessage::Closed {
        id: id.clone(),
        message: "blocked".into(),
      }))
      .await
      .unwrap();
    assert!(matches!(
      subscription.next().await,
      Some(Ok(SubscriptionEvent::Closed { message })) if message == "blocked"
    ));
    assert!(events.is_closed());
    assert!(subscription.next().await.is_none());
    assert!(socket.close_ids.lock().unwrap().is_empty());
  }

  #[tokio::test]
  async fn concurrent_subscription_activations_route_independently() {
    exercise_concurrent_subscriptions(false).await;
  }

  #[tokio::test]
  async fn failed_subscription_close_preserves_sibling_progress() {
    exercise_concurrent_subscriptions(true).await;
  }

  async fn exercise_concurrent_subscriptions(fail_close: bool) {
    let (socket, senders) = finite_socket_with_streams(2);
    let spec = Relay::new(socket.clone()).subscribe(vec![Filter::default()]);
    let mut first = spec.activate();
    let mut second = spec.activate();
    activate_until_pending(&mut first).await;
    activate_until_pending(&mut second).await;
    let ids = socket.sends.lock().unwrap().clone();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);

    senders[0]
      .send(RelayEvent::Message(RelayMessage::Event {
        id: ids[1].clone(),
        event: event("wrong"),
      }))
      .await
      .unwrap();
    senders[0]
      .send(RelayEvent::Message(RelayMessage::Event {
        id: ids[0].clone(),
        event: event("first"),
      }))
      .await
      .unwrap();
    senders[1]
      .send(RelayEvent::Message(RelayMessage::Event {
        id: ids[1].clone(),
        event: event("second"),
      }))
      .await
      .unwrap();

    assert!(matches!(
      first.next().await,
      Some(Ok(SubscriptionEvent::Event(Event { id, .. }))) if id == "first"
    ));
    assert!(matches!(
      second.next().await,
      Some(Ok(SubscriptionEvent::Event(Event { id, .. }))) if id == "second"
    ));
    socket.take_calls();
    if fail_close {
      socket.close_failure.store(1, Ordering::Relaxed);
    }
    drop(first);
    if fail_close {
      assert_eq!(
        socket.take_calls(),
        [SocketCall::Close, SocketCall::Release]
      );
      assert!(senders[0].is_closed());
      assert!(!senders[1].is_closed());
      assert_eq!(*socket.close_ids.lock().unwrap(), ids[..1]);
      senders[1]
        .try_send(RelayEvent::Message(RelayMessage::Eose {
          id: ids[1].clone(),
        }))
        .unwrap();
      assert!(matches!(
        second.next().await,
        Some(Ok(SubscriptionEvent::Eose))
      ));
    }
    drop(second);
    let close_ids = socket.close_ids.lock().unwrap().clone();
    assert_eq!(close_ids.len(), 2);
    assert!(close_ids.contains(&ids[0]));
    assert!(close_ids.contains(&ids[1]));
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
  }

  #[tokio::test(start_paused = true)]
  async fn measured_request_uses_one_view_and_preserves_unknown_size() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(Multiplex::new(socket.clone()))
      .finite_request::<MeasuredReply>(vec![Filter::default()], Duration::from_secs(1))
      .activate();
    activate_until_pending(&mut request).await;
    assert_eq!(socket.view_calls.load(Ordering::Relaxed), 1);
    let id = socket.sends.lock().unwrap()[0].clone();
    let broken = r#"{"content":"\ud800","extra":"é"}"#;
    for target in ["other", &id] {
      let raw = format!(r#"["EVENT","{target}", {broken} ]"#);
      let error = decode_relay_message(&raw).unwrap_err();
      events.try_send(RelayEvent::DecodeError(error)).unwrap();
    }
    events
      .try_send(RelayEvent::Message(RelayMessage::Event {
        id: id.clone(),
        event: event("unknown"),
      }))
      .unwrap();
    events
      .try_send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .unwrap();
    assert!(matches!(request.next().await,
      Some(Ok((RequestEvent::UndecodableEvent(_), Some(n)))) if n == broken.len()));
    assert!(matches!(
      request.next().await,
      Some(Ok((RequestEvent::Event(_), None)))
    ));
    assert!(matches!(
      request.next().await,
      Some(Ok((RequestEvent::Eose, None)))
    ));
    assert!(events.is_closed());
    assert_eq!(*socket.close_ids.lock().unwrap(), [id]);
  }

  #[tokio::test]
  async fn finite_request_eose_closes_and_completes() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone())
      .request(vec![Filter::default()])
      .activate();
    activate_until_pending(&mut request).await;
    let id = socket.sends.lock().unwrap()[0].clone();
    events
      .send(RelayEvent::Message(RelayMessage::Event {
        id: id.clone(),
        event: event("match"),
      }))
      .await
      .unwrap();
    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();

    assert!(matches!(
      request.next().await,
      Some(Ok(RequestEvent::Event(Event { id, .. }))) if id == "match"
    ));
    assert!(matches!(request.next().await, Some(Ok(RequestEvent::Eose))));
    assert!(request.next().await.is_none());
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
  }

  #[tokio::test(start_paused = true)]
  async fn request_deadline_covers_events_until_eose() {
    assert_eq!(
      RelayConfig::default().request_timeout,
      Duration::from_secs(30)
    );
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone())
      .request_with_timeout(vec![Filter::default()], Duration::from_secs(10))
      .activate();
    activate_until_pending(&mut request).await;
    let id = socket.sends.lock().unwrap()[0].clone();
    tokio::time::advance(Duration::from_secs(7)).await;
    events
      .send(RelayEvent::Message(RelayMessage::Event {
        id,
        event: event("late"),
      }))
      .await
      .unwrap();
    assert!(matches!(
      request.next().await,
      Some(Ok(RequestEvent::Event(_)))
    ));
    assert!(request.next().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(matches!(
      request.next().await,
      Some(Err(RelayOperationError::Timeout { duration })) if duration == Duration::from_secs(10)
    ));
    assert!(request.next().await.is_none());
    assert_eq!(socket.close_ids.lock().unwrap().len(), 1);
  }

  #[tokio::test(start_paused = true)]
  async fn retried_request_gets_fresh_complete_state() {
    let (socket, senders) = finite_socket_with_streams(2);
    let relay = Relay::with_config(
      socket.clone(),
      RelayConfig::default().with_request_timeout(Duration::from_secs(5)),
    );
    let spec = relay.request(vec![Filter::default()]).retry(1, |error| {
      matches!(error, RelayOperationError::Timeout { .. })
    });
    let mut request = spec.activate();
    activate_until_pending(&mut request).await;
    let first_id = socket.sends.lock().unwrap()[0].clone();
    senders[0]
      .send(RelayEvent::Message(RelayMessage::Event {
        id: first_id.clone(),
        event: event("first"),
      }))
      .await
      .unwrap();
    assert!(matches!(
      request.next().await,
      Some(Ok(RequestEvent::Event(Event { id, .. }))) if id == "first"
    ));
    assert!(request.next().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(request.next().now_or_never().is_none());
    tokio::task::yield_now().await;
    let ids = socket.sends.lock().unwrap().clone();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
    assert_eq!(socket.view_calls.load(Ordering::Relaxed), 2);
    senders[1]
      .send(RelayEvent::Message(RelayMessage::Eose { id: first_id }))
      .await
      .unwrap();
    assert!(request.next().now_or_never().is_none());
    senders[1]
      .send(RelayEvent::Message(RelayMessage::Event {
        id: ids[1].clone(),
        event: event("second"),
      }))
      .await
      .unwrap();
    senders[1]
      .send(RelayEvent::Message(RelayMessage::Eose {
        id: ids[1].clone(),
      }))
      .await
      .unwrap();
    assert!(matches!(
      request.next().await,
      Some(Ok(RequestEvent::Event(Event { id, .. }))) if id == "second"
    ));
    assert!(matches!(request.next().await, Some(Ok(RequestEvent::Eose))));
    assert!(request.next().await.is_none());
    assert_eq!(socket.close_ids.lock().unwrap().len(), 2);
  }

  #[tokio::test]
  async fn concurrent_publish_acknowledgements_route_by_event_id() {
    let (socket, senders) = finite_socket_with_streams(2);
    let relay = Relay::new(socket.clone());
    let mut first = relay.publish(event("first-id")).activate();
    let mut second = relay.publish(event("second-id")).activate();
    activate_until_pending(&mut first).await;
    activate_until_pending(&mut second).await;

    senders[0]
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "second-id".into(),
        accepted: false,
        message: "belongs elsewhere".into(),
      }))
      .await
      .unwrap();
    senders[0]
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "first-id".into(),
        accepted: true,
        message: "stored".into(),
      }))
      .await
      .unwrap();
    senders[1]
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "second-id".into(),
        accepted: false,
        message: "blocked".into(),
      }))
      .await
      .unwrap();

    assert!(matches!(
      first.next().await,
      Some(Ok(PublishAck { accepted: true, message })) if message == "stored"
    ));
    assert!(first.next().await.is_none());
    assert!(matches!(
      second.next().await,
      Some(Ok(PublishAck { accepted: false, message })) if message == "blocked"
    ));
    assert!(second.next().await.is_none());
    assert_eq!(
      socket.published.lock().unwrap().as_slice(),
      &["first-id", "second-id"]
    );
  }

  #[tokio::test(start_paused = true)]
  async fn publish_failure_phase_is_typed_and_indeterminate_after_admission() {
    assert_eq!(
      RelayConfig::default().publish_timeout,
      Duration::from_secs(15)
    );

    let (admission_socket, _events) = finite_socket();
    admission_socket.fail_publish.store(true, Ordering::Relaxed);
    let mut admission = Relay::new(admission_socket)
      .publish(event("admission"))
      .activate();
    assert!(matches!(
      admission.next().await,
      Some(Err(PublishError::Admission(SendError::Stopped)))
    ));

    let (timeout_socket, _events) = finite_socket();
    let mut timeout = Relay::new(timeout_socket)
      .publish_with_timeout(event("timeout"), Duration::from_secs(3))
      .activate();
    activate_until_pending(&mut timeout).await;
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(matches!(
      timeout.next().await,
      Some(Err(PublishError::Timeout { duration })) if duration == Duration::from_secs(3)
    ));

    let (cancel_socket, cancel_events) = finite_socket();
    let mut cancelled = Relay::new(cancel_socket)
      .publish(event("cancelled"))
      .activate();
    activate_until_pending(&mut cancelled).await;
    cancel_events
      .send(RelayEvent::Parent(TreeEvent::Cancelled))
      .await
      .unwrap();
    assert!(matches!(
      cancelled.next().await,
      Some(Err(PublishError::Cancelled(TreeEvent::Cancelled)))
    ));

    let (finished_socket, finished_events) = finite_socket();
    let mut finished = Relay::new(finished_socket)
      .publish(event("finished"))
      .activate();
    activate_until_pending(&mut finished).await;
    finished_events
      .send(RelayEvent::Parent(TreeEvent::Finished("finished".into())))
      .await
      .unwrap();
    assert!(matches!(
      finished.next().await,
      Some(Err(PublishError::Transport(TreeEvent::Finished(id)))) if id == "finished"
    ));

    let (lag_socket, lag_events) = finite_socket();
    let mut lag = Relay::new(lag_socket).publish(event("lag")).activate();
    activate_until_pending(&mut lag).await;
    lag_events
      .send(RelayEvent::Parent(TreeEvent::Lagged))
      .await
      .unwrap();
    assert!(matches!(
      lag.next().await,
      Some(Err(PublishError::Lagged { missed: 3 }))
    ));
    assert!(lag_events.is_closed());

    let (lost_socket, lost_events) = finite_socket();
    let mut lost = Relay::new(lost_socket).publish(event("lost")).activate();
    activate_until_pending(&mut lost).await;
    lost_events
      .send(RelayEvent::Parent(TreeEvent::Disconnected))
      .await
      .unwrap();
    assert!(matches!(
      lost.next().await,
      Some(Err(PublishError::Indeterminate {
        cause: PublishIndeterminateCause::Transport(TreeEvent::Disconnected)
      }))
    ));

    tokio::time::advance(2 * RelayConfig::default().publish_timeout).await;
    for mut operation in [admission, timeout, cancelled, finished, lag, lost] {
      assert!(operation.next().await.is_none());
      assert!(operation.next().await.is_none());
    }
  }

  #[tokio::test]
  async fn convenience_publish_never_replays_but_explicit_retry_can() {
    let (single_socket, single_events) = finite_socket();
    let mut single = Relay::new(single_socket.clone())
      .publish(event("single"))
      .activate();
    activate_until_pending(&mut single).await;
    single_events
      .send(RelayEvent::Parent(TreeEvent::Disconnected))
      .await
      .unwrap();
    assert!(matches!(
      single.next().await,
      Some(Err(PublishError::Indeterminate { .. }))
    ));
    assert!(single.next().await.is_none());
    assert_eq!(single_socket.published.lock().unwrap().len(), 1);

    let (retry_socket, retry_events) = finite_socket_with_streams(2);
    let retry_spec = Relay::new(retry_socket.clone())
      .publish_attempt(event("explicit"))
      .retry(1, |error| {
        matches!(error, PublishError::Indeterminate { .. })
      });
    let mut retried = retry_spec.activate();
    activate_until_pending(&mut retried).await;
    retry_events[0]
      .send(RelayEvent::Parent(TreeEvent::Disconnected))
      .await
      .unwrap();
    assert!(retried.next().now_or_never().is_none());
    tokio::task::yield_now().await;
    assert_eq!(retry_socket.published.lock().unwrap().len(), 2);
    retry_events[1]
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "explicit".into(),
        accepted: true,
        message: "stored, perhaps twice".into(),
      }))
      .await
      .unwrap();
    assert!(matches!(
      retried.next().await,
      Some(Ok(PublishAck { accepted: true, .. }))
    ));
    assert!(retried.next().await.is_none());
  }

  #[tokio::test]
  async fn retry_rebuilds_disposed_session_tree_without_generation_ids() {
    let (first, first_events) = finite_socket();
    let mut request = Relay::new(first.clone()).legacy_request(vec![Filter::default()]);
    assert!(matches!(
      request.next().await,
      Some(ReqEvent::Opened { .. })
    ));
    first_events
      .send(RelayEvent::Parent(TreeEvent::Opened))
      .await
      .unwrap();
    first_events
      .send(RelayEvent::Message(RelayMessage::Notice("frame".into())))
      .await
      .unwrap();
    first_events
      .send(RelayEvent::Parent(TreeEvent::Disconnected))
      .await
      .unwrap();
    assert!(matches!(
      request.next().await,
      Some(ReqEvent::Parent(TreeEvent::Opened))
    ));
    assert!(matches!(request.next().await, Some(ReqEvent::Notice(_))));
    assert!(matches!(
      request.next().await,
      Some(ReqEvent::Parent(TreeEvent::Disconnected))
    ));
    assert!(matches!(request.next().await, Some(ReqEvent::Completed)));
    assert_eq!(first.sends.lock().unwrap().len(), 1);

    let (replacement, replacement_events) = finite_socket();
    let mut retried = Relay::new(replacement.clone()).legacy_request(vec![Filter::default()]);
    assert!(matches!(
      retried.next().await,
      Some(ReqEvent::Opened { .. })
    ));
    let sent_id = replacement.sends.lock().unwrap()[0].clone();
    replacement_events
      .send(RelayEvent::Message(RelayMessage::Eose {
        id: sent_id.clone(),
      }))
      .await
      .unwrap();
    assert!(matches!(retried.next().await, Some(ReqEvent::Eose)));
    assert!(matches!(retried.next().await, Some(ReqEvent::Completed)));
    assert_eq!(replacement.sends.lock().unwrap().len(), 1);
    assert!(first.close_ids.lock().unwrap().is_empty());
    assert_eq!(replacement.close_ids.lock().unwrap().as_slice(), &[sent_id]);
  }

  #[tokio::test]
  async fn finite_request_eose_sends_close_before_completion() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone()).legacy_request(vec![Filter::default()]);
    let id = match request.next().await {
      Some(ReqEvent::Opened { id }) => id,
      other => panic!("expected request admission, got {other:?}"),
    };
    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();

    assert!(matches!(request.next().await, Some(ReqEvent::Eose)));
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
    assert!(matches!(request.next().await, Some(ReqEvent::Completed)));
    assert!(request.next().await.is_none());
    assert_eq!(socket.close_ids.lock().unwrap().len(), 1);
  }

  #[tokio::test]
  async fn admitted_request_drop_sends_one_close() {
    let (socket, _events) = finite_socket();
    let mut request = Relay::new(socket.clone()).req(vec![Filter::default()]);
    let id = match request.next().await {
      Some(ReqEvent::Opened { id }) => id,
      other => panic!("expected request admission, got {other:?}"),
    };
    drop(request);
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
  }

  #[tokio::test]
  async fn pre_admission_request_drop_sends_no_close() {
    let (mut socket, _events) = finite_socket();
    socket.admission = Some(AdmissionFault::BeforeWrite);
    let mut request = Relay::new(socket.clone()).legacy_request(vec![Filter::default()]);
    assert!(matches!(request.next().await, Some(ReqEvent::Error(_))));
    drop(request);
    assert!(socket.close_ids.lock().unwrap().is_empty());
  }

  #[tokio::test]
  async fn live_request_eose_remains_open_until_drop() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone()).req(vec![Filter::default()]);
    let id = match request.next().await {
      Some(ReqEvent::Opened { id }) => id,
      other => panic!("expected request admission, got {other:?}"),
    };
    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();
    assert!(matches!(request.next().await, Some(ReqEvent::Eose)));
    assert!(socket.close_ids.lock().unwrap().is_empty());
    drop(request);
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
  }

  #[tokio::test]
  async fn saturated_request_cleanup_never_shuts_down_shared_socket() {
    let (socket, mut event_senders) = finite_socket_with_streams(2);
    let publication_events = event_senders.pop().unwrap();
    let _request_events = event_senders.pop().unwrap();
    let relay = Relay::new(socket.clone());
    let mut request = relay.legacy_request(vec![Filter::default()]);
    let request_id = match request.next().await {
      Some(ReqEvent::Opened { id }) => id,
      other => panic!("expected request admission, got {other:?}"),
    };
    let event = event("unrelated");
    let mut publication = relay.legacy_publish(event);
    assert!(matches!(
      publication.next().await,
      Some(PublishEvent::Sent { .. })
    ));

    socket.close_failure.store(1, Ordering::Relaxed);
    drop(request);
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[request_id]);
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);

    publication_events
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "unrelated".into(),
        accepted: true,
        message: "saved".into(),
      }))
      .await
      .unwrap();
    assert!(matches!(
      publication.next().await,
      Some(PublishEvent::Ok { accepted: true, .. })
    ));
    assert!(matches!(
      publication.next().await,
      Some(PublishEvent::Completed)
    ));
  }

  #[tokio::test]
  async fn saturated_eose_cleanup_completes_without_socket_shutdown() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone()).legacy_request(vec![Filter::default()]);
    let id = match request.next().await {
      Some(ReqEvent::Opened { id }) => id,
      other => panic!("expected request admission, got {other:?}"),
    };
    socket.close_failure.store(1, Ordering::Relaxed);
    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();
    assert!(matches!(request.next().await, Some(ReqEvent::Eose)));
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
    assert!(matches!(request.next().await, Some(ReqEvent::Completed)));
    assert!(request.next().await.is_none());
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
  }

  #[tokio::test]
  async fn stopped_driver_cleanup_is_local_and_non_panicking() {
    let (socket, _events) = finite_socket_with_streams(2);
    let mut request = Relay::new(socket.clone()).legacy_request(vec![Filter::default()]);
    let id = match request.next().await {
      Some(ReqEvent::Opened { id }) => id,
      other => panic!("expected request admission, got {other:?}"),
    };
    socket.close_failure.store(2, Ordering::Relaxed);
    drop(request);
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);

    socket.close_failure.store(0, Ordering::Relaxed);
    let mut unrelated = Relay::new(socket.clone()).legacy_request(vec![Filter::default()]);
    assert!(matches!(
      unrelated.next().await,
      Some(ReqEvent::Opened { .. })
    ));
    assert_eq!(socket.shutdown_calls.load(Ordering::Relaxed), 0);
  }

  #[tokio::test]
  async fn terminal_publication_cannot_consume_replacement_acknowledgement() {
    let (first, first_events) = finite_socket();
    let mut publication = Relay::new(first).legacy_publish(event("shared-id"));
    assert!(matches!(
      publication.next().await,
      Some(PublishEvent::Sent { .. })
    ));
    first_events
      .send(RelayEvent::Parent(TreeEvent::Disconnected))
      .await
      .unwrap();
    assert!(matches!(
      publication.next().await,
      Some(PublishEvent::Parent(TreeEvent::Disconnected))
    ));
    assert!(matches!(
      publication.next().await,
      Some(PublishEvent::Error(_))
    ));
    assert!(publication.next().await.is_none());

    let (replacement, replacement_events) = finite_socket();
    let mut retried = Relay::new(replacement).legacy_publish(event("shared-id"));
    assert!(matches!(
      retried.next().await,
      Some(PublishEvent::Sent { .. })
    ));
    replacement_events
      .send(RelayEvent::Message(RelayMessage::Ok {
        event_id: "shared-id".into(),
        accepted: true,
        message: "saved".into(),
      }))
      .await
      .unwrap();
    assert!(matches!(
      retried.next().await,
      Some(PublishEvent::Ok { accepted: true, .. })
    ));
    assert!(matches!(
      retried.next().await,
      Some(PublishEvent::Completed)
    ));
  }

  #[test]
  fn malformed_frames_and_routing_shapes_remain_typed() {
    let malformed = decode_relay_message("not-json").unwrap_err();
    assert_eq!(malformed.raw, "not-json");

    let event = Event {
      id: "event-id".into(),
      pubkey: "author".into(),
      created_at: 1,
      kind: 1,
      tags: Vec::new(),
      content: String::new(),
      sig: "signature".into(),
    };
    let routed = decode_relay_message(&json!(["EVENT", "wanted", event]).to_string()).unwrap();
    assert!(matches!(routed, RelayMessage::Event { id, .. } if id == "wanted"));
    let acknowledgement = decode_relay_message(r#"["OK","event-id",true,"saved"]"#).unwrap();
    assert!(matches!(
      acknowledgement,
      RelayMessage::Ok { event_id, accepted: true, .. } if event_id == "event-id"
    ));
  }

  #[test]
  fn supported_reply_suffixes_preserve_core_messages() {
    for (raw, expected) in [
      (
        r#"["EOSE","req",["finish","future-hint"]]"#,
        json!(["EOSE", "req"]),
      ),
      (
        r#"["OK","event-id",false,"rate-limited: later","1000"]"#,
        json!(["OK", "event-id", false, "rate-limited: later"]),
      ),
      (
        r#"["CLOSED","req","rate-limited: later","2500"]"#,
        json!(["CLOSED", "req", "rate-limited: later"]),
      ),
    ] {
      let message = decode_relay_message(raw).unwrap();
      assert_eq!(
        serde_json::from_str::<Value>(&message.to_json().unwrap()).unwrap(),
        expected
      );
    }
  }

  #[test]
  fn malformed_reply_suffixes_remain_diagnostic() {
    for raw in [
      r#"["EOSE","req",null]"#,
      r#"["EOSE","req","finish"]"#,
      r#"["EOSE","req",["finish",1]]"#,
      r#"["EOSE","req",[],"extra"]"#,
      r#"["EOSE","",["finish"]]"#,
      r#"["OK","event-id",false,"rate-limited: later",1000]"#,
      r#"["OK","event-id",false,"rate-limited: later",null]"#,
      r#"["OK","event-id",1,"rate-limited: later","1000"]"#,
      r#"["OK","event-id",false,"rate-limited: later","1000","extra"]"#,
      r#"["CLOSED","req","rate-limited: later",{}]"#,
      r#"["CLOSED","req",false,"2500"]"#,
      r#"["CLOSED","req","rate-limited: later","2500","extra"]"#,
    ] {
      let error = decode_relay_message(raw).unwrap_err();
      assert_eq!(error.raw, raw);
      assert!(!error.error.is_empty());
    }
  }

  #[test]
  fn reply_metadata_stays_attached_to_its_message() {
    let decoded =
      decode_relay_message_with_metadata(r#"["EOSE","req",["finish","auth","future-hint"]]"#)
        .unwrap();
    assert!(matches!(decoded.message, RelayMessage::Eose { id } if id == "req"));
    assert_eq!(
      decoded.metadata,
      Some(RelayMessageMetadata::EoseHints(vec![
        "finish".into(),
        "auth".into(),
        "future-hint".into()
      ]))
    );

    for (raw, expected) in [
      (
        r#"["OK","event-id",false,"rate-limited: later","1000"]"#,
        "1000",
      ),
      (r#"["CLOSED","req","rate-limited: later","2500"]"#, "2500"),
      (
        r#"["OK","event-id",true,"future: accepted","opaque-value"]"#,
        "opaque-value",
      ),
    ] {
      let decoded = decode_relay_message_with_metadata(raw).unwrap();
      assert_eq!(
        decoded.metadata,
        Some(RelayMessageMetadata::Params(expected.into()))
      );
      assert_eq!(
        decoded.message.to_json().unwrap(),
        decode_relay_message(raw).unwrap().to_json().unwrap()
      );
    }
  }

  #[test]
  fn absent_reply_metadata_differs_from_explicit_empty_metadata() {
    for raw in [
      r#"["EOSE","req"]"#,
      r#"["OK","event-id",true,""]"#,
      r#"["CLOSED","req","error: stopped"]"#,
    ] {
      assert_eq!(
        decode_relay_message_with_metadata(raw).unwrap().metadata,
        None
      );
    }
    assert_eq!(
      decode_relay_message_with_metadata(r#"["EOSE","req",[]]"#)
        .unwrap()
        .metadata,
      Some(RelayMessageMetadata::EoseHints(vec![]))
    );
    assert_eq!(
      decode_relay_message_with_metadata(r#"["OK","event-id",true,"",""]"#)
        .unwrap()
        .metadata,
      Some(RelayMessageMetadata::Params(String::new()))
    );
  }

  #[test]
  fn codec_rejects_every_invalid_phase_three_shape() {
    let too_long = "x".repeat(65);
    for raw in [
      "null".to_owned(),
      "[]".to_owned(),
      r#"[1]"#.to_owned(),
      r#"["REQ","id"]"#.to_owned(),
      r#"["REQ","id",false]"#.to_owned(),
      r#"["CLOSE","id","extra"]"#.to_owned(),
      r#"["EVENT",false]"#.to_owned(),
      r#"["REQ","",{}]"#.to_owned(),
      json!(["REQ", too_long, {}]).to_string(),
    ] {
      assert!(
        decode_client_message(&raw).is_err(),
        "accepted client: {raw}"
      );
    }

    let too_long = "x".repeat(65);
    for raw in [
      "null".to_owned(),
      "[]".to_owned(),
      r#"[1]"#.to_owned(),
      r#"["EVENT","id"]"#.to_owned(),
      r#"["EVENT","id",false]"#.to_owned(),
      r#"["OK","event",1,"saved"]"#.to_owned(),
      r#"["EOSE",1]"#.to_owned(),
      r#"["CLOSED","id"]"#.to_owned(),
      r#"["NOTICE",false]"#.to_owned(),
      r#"["EOSE",""]"#.to_owned(),
      json!(["CLOSED", too_long, "reason"]).to_string(),
    ] {
      assert_eq!(decode_relay_message(&raw).unwrap_err().raw, raw);
    }

    assert!(decode_client_message(r#"["REQ","x",{}]"#).is_ok());
    assert!(decode_client_message(&json!(["CLOSE", "x".repeat(64)]).to_string()).is_ok());
    assert!(decode_relay_message(r#"["EOSE","x"]"#).is_ok());
    assert!(decode_relay_message(&json!(["EOSE", "x".repeat(64)]).to_string()).is_ok());
  }

  #[tokio::test]
  async fn relay_diagnostics_are_emitted_once_not_per_operation() {
    let (socket, senders) = finite_socket_with_streams(2);
    let relay = Relay::new(socket.clone());
    let mut diagnostics = relay.diagnostics().events();
    let mut subscription = relay.subscribe(vec![Filter::default()]).activate();
    activate_until_pending(&mut subscription).await;

    for sender in &senders {
      sender
        .send(RelayEvent::Message(RelayMessage::Notice(
          "maintenance".into(),
        )))
        .await
        .unwrap();
      sender
        .send(RelayEvent::DecodeError(Nip01DecodeError {
          raw: "broken".into(),
          error: "invalid JSON".into(),
        }))
        .await
        .unwrap();
    }

    assert_eq!(
      diagnostics.next().await,
      Some(RelayDiagnostic::Notice {
        message: "maintenance".into()
      })
    );
    assert!(matches!(
      diagnostics.next().await,
      Some(RelayDiagnostic::Decode(Nip01DecodeError { raw, .. })) if raw == "broken"
    ));
    assert!(
      futures_util::future::poll_fn(|cx| {
        assert!(Pin::new(&mut subscription).poll_next(cx).is_pending());
        std::task::Poll::Ready(true)
      })
      .await
    );
  }

  fn invalid_filter_lists() -> Vec<Vec<Filter>> {
    let mut lists = vec![Vec::new()];
    for key in ["author", "authors", "#", "&", "search"] {
      let filter = Filter {
        tags: std::collections::HashMap::from([(key.into(), vec!["alice".into()])]),
        ..Filter::default()
      };
      lists.push(vec![filter.clone()]);
      lists.push(vec![Filter::default(), filter]);
    }
    lists
  }

  #[test]
  fn malformed_req_filters_reject_encoding_and_decoding() {
    for filters in invalid_filter_lists() {
      assert!(
        (ClientMessage::Req {
          id: "bad".into(),
          filters
        })
        .to_json()
        .is_err()
      );
    }
    for raw in [
      r#"["REQ","s",{"author":["alice"]}]"#,
      r##"["REQ","s",{}, {"#":[]}]"##,
      r#"["REQ","s",{"&":[]}]"#,
    ] {
      assert!(decode_client_message(raw).is_err(), "{raw}");
    }
  }

  #[tokio::test(start_paused = true)]
  async fn public_invalid_filter_operations_fail_before_activation() {
    for filters in invalid_filter_lists() {
      let (socket, _events) = finite_socket();
      let relay = Relay::new(socket.clone());

      let mut subscription = relay.subscribe(filters.clone()).activate();
      assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), subscription.next())
          .await
          .expect("invalid subscription must terminate"),
        Some(Err(RelayOperationError::InvalidInput(Nip01EncodeError(_))))
      ));
      assert!(subscription.next().await.is_none());

      let mut request = relay.request(filters).activate();
      assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), request.next())
          .await
          .expect("invalid request must terminate"),
        Some(Err(RelayOperationError::InvalidInput(Nip01EncodeError(_))))
      ));
      assert!(request.next().await.is_none());
      assert!(socket.take_calls().is_empty());
      assert_eq!(socket.view_calls.load(Ordering::Relaxed), 0);
      assert!(socket.sends.lock().unwrap().is_empty());
      assert!(socket.close_ids.lock().unwrap().is_empty());
    }
  }

  #[tokio::test(start_paused = true)]
  async fn legacy_req_invalid_filters_is_typed_and_inert() {
    for filters in invalid_filter_lists() {
      let (socket, _events) = finite_socket();
      let mut request = Relay::new(socket.clone()).req(filters);
      assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), request.next())
          .await
          .expect("invalid request must terminate"),
        Some(ReqEvent::InvalidInput(Nip01EncodeError(_)))
      ));
      assert!(request.next().await.is_none());
      assert_eq!(socket.view_calls.load(Ordering::Relaxed), 0);
      assert!(socket.sends.lock().unwrap().is_empty());
      assert!(socket.close_ids.lock().unwrap().is_empty());
    }
  }

  #[tokio::test]
  async fn typed_socket_send_req_rejects_invalid_filters_before_transport() {
    for filters in invalid_filter_lists() {
      let (socket, _events) = finite_socket();
      let direct = socket
        .send_req(
          "direct".into(),
          filters.clone(),
          ReqMode::Request,
          SendCleanup::new(|| {}),
        )
        .await;
      assert!(matches!(
        direct,
        Err(ReqAdmissionError::InvalidInput(Nip01EncodeError(_)))
      ));
      let multiplex = Multiplex::new(socket.clone())
        .send_req(
          "multiplex".into(),
          filters,
          ReqMode::Request,
          SendCleanup::new(|| {}),
        )
        .await;
      assert!(matches!(
        multiplex,
        Err(ReqAdmissionError::InvalidInput(Nip01EncodeError(_)))
      ));
      assert!(socket.sends.lock().unwrap().is_empty());
    }
  }

  #[test]
  fn client_req_rejects_zero_filters() {
    let result = (ClientMessage::Req {
      id: "empty".into(),
      filters: Vec::new(),
    })
    .to_json();
    assert!(matches!(result, Err(Nip01EncodeError(_))));
    assert_eq!(
      ClientMessage::Req {
        id: "valid".into(),
        filters: vec![Filter::default()],
      }
      .to_json()
      .unwrap(),
      r#"["REQ","valid",{}]"#
    );
  }

  #[tokio::test]
  async fn public_request_cleans_up_before_eose_is_observed() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone())
      .request(vec![Filter::default()])
      .activate();
    activate_until_pending(&mut request).await;
    let id = socket.sends.lock().unwrap()[0].clone();
    events
      .send(RelayEvent::Message(RelayMessage::Eose { id: id.clone() }))
      .await
      .unwrap();
    assert!(matches!(request.next().await, Some(Ok(RequestEvent::Eose))));
    assert_eq!(socket.close_ids.lock().unwrap().as_slice(), &[id]);
    assert!(events.is_closed());
  }

  #[tokio::test(start_paused = true)]
  async fn terminal_request_and_publish_failures_survive_delayed_poll() {
    let span = Duration::from_secs(2);
    for disconnect in [false, true] {
      let (socket, events) = finite_socket();
      let mut request = Relay::new(socket.clone())
        .request_with_timeout(vec![Filter::default()], span)
        .activate();
      activate_until_pending(&mut request).await;
      if disconnect {
        events
          .send(RelayEvent::Parent(TreeEvent::Disconnected))
          .await
          .unwrap();
      }
      drop(events);
      let first = request.next().await.unwrap().unwrap_err();
      assert!(matches!(
        (disconnect, first),
        (
          true,
          RelayOperationError::Transport(TreeEvent::Disconnected)
        ) | (false, RelayOperationError::ReplyViewExhausted)
      ));
      assert_eq!(
        socket.close_ids.lock().unwrap().len(),
        usize::from(!disconnect)
      );
      tokio::time::advance(2 * span).await;
      assert!(request.next().await.is_none());
      assert!(request.next().await.is_none());
    }

    let (socket, events) = finite_socket();
    let mut publish = Relay::new(socket)
      .publish_with_timeout(event("exhausted"), span)
      .activate();
    activate_until_pending(&mut publish).await;
    drop(events);
    assert!(matches!(
      publish.next().await,
      Some(Err(PublishError::Indeterminate {
        cause: PublishIndeterminateCause::ReplyViewExhausted
      }))
    ));
    tokio::time::advance(2 * span).await;
    assert!(publish.next().await.is_none());
    assert!(publish.next().await.is_none());
  }

  #[tokio::test(start_paused = true)]
  async fn observed_ack_releases_view_but_tap_waits_for_eof_or_drop() {
    for poll_eof in [false, true] {
      let (socket, events) = finite_socket();
      let callbacks = Arc::new(Mutex::new(Vec::new()));
      let complete = callbacks.clone();
      let cancel = callbacks.clone();
      let mut op = Relay::new(socket)
        .publish(event("tap"))
        .tap(
          |_| {},
          move || complete.lock().unwrap().push("complete"),
          move || cancel.lock().unwrap().push("cancel"),
        )
        .activate();
      activate_until_pending(&mut op).await;
      events
        .send(RelayEvent::Message(RelayMessage::Ok {
          event_id: "tap".into(),
          accepted: true,
          message: String::new(),
        }))
        .await
        .unwrap();
      assert!(op.next().await.unwrap().unwrap().accepted);
      assert!(events.is_closed());
      assert!(callbacks.lock().unwrap().is_empty());
      if poll_eof {
        tokio::time::advance(2 * RelayConfig::default().publish_timeout).await;
        assert!(op.next().await.is_none());
      }
      drop(op);
      assert_eq!(
        callbacks.lock().unwrap().as_slice(),
        [if poll_eof { "complete" } else { "cancel" }]
      );
    }
  }

  #[tokio::test]
  async fn admitted_subscribe_exhaustion_is_typed_terminal() {
    let (socket, events) = finite_socket();
    let mut subscription = Relay::new(socket.clone())
      .subscribe(vec![Filter::default()])
      .activate();
    activate_until_pending(&mut subscription).await;
    socket.take_calls();
    drop(events);
    assert!(matches!(
      subscription.next().await,
      Some(Err(RelayOperationError::ReplyViewExhausted))
    ));
    assert_eq!(
      socket.take_calls(),
      [SocketCall::Release, SocketCall::Close]
    );
    assert_eq!(socket.close_ids.lock().unwrap().len(), 1);
    assert!(subscription.next().await.is_none());
  }

  #[tokio::test]
  async fn admitted_request_exhaustion_is_typed_terminal() {
    let (socket, events) = finite_socket();
    let mut request = Relay::new(socket.clone())
      .request(vec![Filter::default()])
      .activate();
    activate_until_pending(&mut request).await;
    socket.take_calls();
    drop(events);
    assert!(matches!(
      request.next().await,
      Some(Err(RelayOperationError::ReplyViewExhausted))
    ));
    assert_eq!(
      socket.take_calls(),
      [SocketCall::Release, SocketCall::Close]
    );
    assert_eq!(socket.close_ids.lock().unwrap().len(), 1);
    assert!(request.next().await.is_none());
  }

  #[tokio::test]
  async fn admitted_publish_exhaustion_is_indeterminate() {
    let (socket, events) = finite_socket();
    let mut publish = Relay::new(socket)
      .publish_attempt(event("exhausted"))
      .activate();
    activate_until_pending(&mut publish).await;
    drop(events);
    assert!(matches!(
      publish.next().await,
      Some(Err(PublishError::Indeterminate {
        cause: PublishIndeterminateCause::ReplyViewExhausted
      }))
    ));
    assert!(publish.next().await.is_none());
  }

  #[test]
  fn core_tests_have_no_always_false_cfg_gates() {
    for (name, source) in [
      ("relay", include_str!("protocol.rs")),
      ("transport", include_str!("../transport/connection.rs")),
      ("exports", include_str!("../transport/mod.rs")),
    ] {
      assert!(
        !source.contains(&["#[cfg(", "any())]"].concat()),
        "always-false core test gate remains in {name}"
      );
    }
  }
}
