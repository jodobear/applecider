// Only the connector and peer are scripted. Socket, driver, codec and relay are real.
use applecider::{
  Event, Filter,
  relay::{
    Nip01Codec, PoolConfig, PublishError, PublishIndeterminateCause, Relay, RelayFactory,
    RelayIdentity, RelayMessage, RelayMessageMetadata, RelayPool, RequestEvent, SubscriptionEvent,
    decode_relay_message_with_metadata,
  },
  transport::{
    BoxTransport, ConnectionConfig, ConnectionError, ConnectionEvent, ManagedSocket, SocketDriver,
    SocketEvents, SocketFrame, TransportConnector, managed_socket_with_connector,
  },
};
use futures_util::{FutureExt, Sink, Stream, StreamExt, future::BoxFuture};
use serde_json::{Value, json};
use std::{
  collections::VecDeque,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll},
  time::Duration,
};
use tokio::time::{Sleep, timeout};

#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::event::{Event, VerifiedEvent};
}

const LIMIT: Duration = Duration::from_secs(2);

#[path = "relay_replies/backfill.rs"]
mod backfill;
#[path = "relay_replies/bounded.rs"]
mod bounded;
#[path = "relay_replies/decoder.rs"]
mod decoder;

#[tokio::test]
async fn invalid_subscription_ids_never_reach_managed_transport() {
  use applecider::relay::{ReqAdmissionError, ReqMode, TypedRelaySocket};
  use applecider::streams::{SendCleanup, SendError};

  timeout(LIMIT, async {
    let commands = Arc::new(Mutex::new(Vec::new()));
    let (socket, driver) = scripted_socket(Duration::ZERO, Reply::Eose, Some(commands.clone()));
    let driver = tokio::spawn(driver);
    let codec = Nip01Codec::new(socket.clone());
    for id in [String::new(), "🦀".repeat(65)] {
      let request = codec
        .send_req(
          id.clone(),
          vec![Filter::default()],
          ReqMode::Request,
          SendCleanup::new(|| {}),
        )
        .await;
      assert!(matches!(request, Err(ReqAdmissionError::InvalidInput(_))));
      assert!(matches!(codec.close_req(id), Err(SendError::Failed(_))));
    }
    // A successful later write is a FIFO barrier for any earlier command.
    let _cleanup = codec
      .send_req(
        "valid".into(),
        vec![Filter::default()],
        ReqMode::Request,
        SendCleanup::new(|| {}),
      )
      .await
      .unwrap();
    assert_eq!(*commands.lock().unwrap(), vec![json!(["REQ", "valid", {}])]);
    socket.shutdown();
    driver.await.unwrap().unwrap();
  })
  .await
  .unwrap();
}

struct Script {
  delay: Duration,
  reply: Reply,
  commands: Option<Arc<Mutex<Vec<Value>>>>,
}

#[derive(Clone, Copy, Debug)]
enum Reply {
  Candidates {
    objects: fn() -> Vec<String>,
    eose: bool,
  },
  EventBytes,
  Eose,
  EventToSiblingOnClose,
  InvalidEvents,
  EoseHints,
  Event,
  Closed,
  ClosedParams,
  AckSecondPublish,
  AcceptedPublish,
  RejectedPublish,
  EoseThenEof,
  DropPublish,
  FailFlush,
  FailReady,
}

impl TransportConnector for Script {
  fn connect(&self, _: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    let peer = Peer {
      replies: VecDeque::new(),
      delay: self.delay,
      timer: None,
      kind: self.reply,
      ended: false,
      commands: self.commands.clone(),
    };
    Box::pin(async move { Ok(Box::pin(peer) as BoxTransport) })
  }
}

struct Peer {
  replies: VecDeque<SocketFrame>,
  delay: Duration,
  timer: Option<Pin<Box<Sleep>>>,
  kind: Reply,
  ended: bool,
  commands: Option<Arc<Mutex<Vec<Value>>>>,
}

impl Stream for Peer {
  type Item = Result<SocketFrame, ConnectionError>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    if self.ended {
      return Poll::Ready(None);
    }
    if let Some(timer) = self.timer.as_mut() {
      if timer.as_mut().poll(cx).is_pending() {
        return Poll::Pending;
      }
      self.timer = None;
    }
    match self.replies.pop_front() {
      Some(frame) => {
        self.ended = matches!(self.kind, Reply::EoseThenEof);
        Poll::Ready(Some(Ok(frame)))
      }
      None => Poll::Pending,
    }
  }
}

impl Sink<SocketFrame> for Peer {
  type Error = ConnectionError;

  fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    if matches!(self.kind, Reply::FailReady) {
      return Poll::Ready(Err(ConnectionError::Write(
        "scripted readiness failure".into(),
      )));
    }
    Poll::Ready(Ok(()))
  }

  fn start_send(mut self: Pin<&mut Self>, frame: SocketFrame) -> Result<(), Self::Error> {
    let SocketFrame::Text(raw) = frame else {
      panic!("expected text");
    };
    let message: Value = serde_json::from_str(&raw).unwrap();
    if let Some(commands) = &self.commands {
      commands.lock().unwrap().push(message.clone());
    }
    let reply = match message[0].as_str().unwrap() {
      "REQ" => match self.kind {
        Reply::Candidates { objects, eose } => {
          let id = &message[1];
          for object in objects() {
            let raw = format!(r#"["EVENT",{id},  {object} ]"#);
            self.replies.push_back(SocketFrame::Text(raw));
          }
          if !eose {
            return Ok(());
          }
          json!(["EOSE", id])
        }
        Reply::EventBytes => {
          let id = &message[1];
          let old: Value = serde_json::from_str(fixtures::OLD_41).unwrap();
          if id == "ref" {
            let pretty = serde_json::to_string_pretty(&old).unwrap();
            let raw = format!(r#"["EVENT",{id},{pretty}]"#);
            self
              .replies
              .push_back(SocketFrame::Binary(raw.into_bytes()));
          } else if id == "sibling" {
            let raw = format!(r#"["EVENT",{id},   {old}  ]"#);
            self.replies.push_back(SocketFrame::Text(raw));
          }
          json!(["EOSE", id])
        }
        Reply::InvalidEvents => {
          let id = &message[1];
          let duplicate = format!("{{\"kind\":0,{}", &fixtures::OLD_41[1..]);
          for raw in [
            format!(r#"["EVENT",{id},{duplicate}]"#),
            format!(r#"["EVENT",{id},{{"content":"\ud800"}}]"#),
            format!(r#"["EVENT","elsewhere",{duplicate}]"#),
            format!(r#"["EVENT",{id},null]"#),
            format!(r#"["EVENT",{id},[]]"#),
            format!(r#"["EVENT",{id},{{}},42]"#),
            format!(r#"["EVENT",{id},{{}}]trailing"#),
          ] {
            self.replies.push_back(SocketFrame::Text(raw));
          }
          json!(["EOSE", id])
        }
        Reply::Eose | Reply::EoseThenEof | Reply::EventToSiblingOnClose => {
          json!(["EOSE", message[1]])
        }
        Reply::EoseHints => json!(["EOSE", message[1], ["finish", "future-hint"]]),
        Reply::Event => json!(["EVENT", message[1], event()]),
        Reply::Closed => json!(["CLOSED", message[1], "scripted closure"]),
        Reply::ClosedParams => json!(["CLOSED", message[1], "rate-limited: later", "2500"]),
        Reply::DropPublish
        | Reply::FailFlush
        | Reply::FailReady
        | Reply::AckSecondPublish
        | Reply::AcceptedPublish
        | Reply::RejectedPublish => {
          panic!("expected publication")
        }
      },
      "EVENT" => {
        if matches!(self.kind, Reply::AckSecondPublish)
          && self
            .commands
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .iter()
            .filter(|cmd| cmd[0] == "EVENT")
            .count()
            == 1
        {
          return Ok(());
        }
        if matches!(self.kind, Reply::FailFlush) {
          return Ok(());
        }
        if matches!(self.kind, Reply::DropPublish) {
          self.ended = true;
          return Ok(());
        }
        if matches!(self.kind, Reply::RejectedPublish) {
          json!(["OK", message[1]["id"], false, "rate-limited: later", "1000"])
        } else {
          json!(["OK", message[1]["id"], true, ""])
        }
      }
      "EOF" => {
        self.ended = true;
        return Ok(());
      }
      "CLOSE" => {
        if matches!(self.kind, Reply::EventToSiblingOnClose) {
          let commands = self.commands.as_ref().unwrap().lock().unwrap();
          let requests: Vec<_> = commands.iter().filter(|f| f[0] == "REQ").collect();
          if requests.len() == 2 && message[1] == requests[1][1] {
            let reply = json!(["EVENT", requests[0][1], event()]);
            drop(commands);
            self.replies.push_back(SocketFrame::Text(reply.to_string()));
          }
        }
        return Ok(());
      }
      other => panic!("unexpected command {other}"),
    };
    self.replies.push_back(SocketFrame::Text(reply.to_string()));
    if message[0] == "REQ" && matches!(self.kind, Reply::EoseHints) {
      self.replies.push_back(SocketFrame::Text(
        json!(["EVENT", message[1], event()]).to_string(),
      ));
    }
    if !self.delay.is_zero() {
      self.timer = Some(Box::pin(tokio::time::sleep(self.delay)));
    }
    Ok(())
  }

  fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    if matches!(self.kind, Reply::FailFlush) {
      return Poll::Ready(Err(ConnectionError::Write("scripted flush failure".into())));
    }
    Poll::Ready(Ok(()))
  }

  fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }
}

fn socket(delay: Duration) -> (ManagedSocket, SocketDriver) {
  socket_with_reply(delay, Reply::Eose)
}

fn socket_with_reply(delay: Duration, reply: Reply) -> (ManagedSocket, SocketDriver) {
  scripted_socket(delay, reply, None)
}

fn scripted_socket(
  delay: Duration,
  reply: Reply,
  commands: Option<Arc<Mutex<Vec<Value>>>>,
) -> (ManagedSocket, SocketDriver) {
  managed_socket_with_connector(
    "wss://example.test",
    ConnectionConfig::default(),
    Arc::new(Script {
      delay,
      reply,
      commands,
    }),
  )
  .unwrap()
}

fn event() -> Event {
  Event {
    id: "fixture-event".into(),
    pubkey: "fixture-author".into(),
    created_at: 42,
    kind: 1,
    tags: vec![],
    content: "fixture".into(),
    sig: "unverified-fixture-signature".into(),
  }
}

async fn observed_reply(observer: &mut SocketEvents) -> Value {
  timeout(LIMIT, async {
    loop {
      if let ConnectionEvent::Frame { frame } = observer.next().await.unwrap().unwrap() {
        let SocketFrame::Text(raw) = &*frame else {
          panic!("expected text reply");
        };
        return serde_json::from_str(raw).unwrap();
      }
    }
  })
  .await
  .expect("driver never received the scripted reply")
}

#[tokio::test]
async fn event_bytes_distinguish_refusal_from_empty_and_keep_sibling_delivery() {
  use applecider::{
    VerifiedEvent,
    relay::{RelayEvent, ReqMode, TypedRelaySocket},
    streams::SendCleanup,
    transport::ManagedSocketEvent,
  };

  timeout(LIMIT, async {
    let commands = Arc::new(Mutex::new(Vec::new()));
    let (socket, driver) =
      scripted_socket(Duration::ZERO, Reply::EventBytes, Some(commands.clone()));
    let driver = tokio::spawn(driver);
    let codec = Nip01Codec::new(socket).operation_socket();
    let mut replies = codec.relay_events_with_event_bytes();
    let mut guards = Vec::new();
    for id in ["ref", "sibling", "empty"] {
      let session = codec.clone();
      let cleanup = SendCleanup::new(move || session.close_req(id.into()).unwrap());
      guards.push(
        codec
          .send_req(
            id.into(),
            vec![Filter::default()],
            ReqMode::Request,
            cleanup,
          )
          .await
          .unwrap(),
      );
    }
    let mut guards = guards.into_iter();
    for (expected, counts) in [("ref", (0, 1)), ("sibling", (1, 0)), ("empty", (0, 0))] {
      let mut accepted = 0;
      let mut refused = 0;
      loop {
        match replies.next().await.unwrap() {
          (RelayEvent::Parent(ManagedSocketEvent::Connection(ConnectionEvent::Opened)), None) => {}
          (RelayEvent::Message(RelayMessage::Event { id, event }), Some(bytes)) => {
            assert_eq!(id, expected);
            assert_eq!(bytes, if id == "ref" { 387 } else { 358 });
            if bytes > 370 {
              refused += 1;
            } else {
              VerifiedEvent::try_from(event).unwrap();
              accepted += 1;
            }
          }
          (RelayEvent::Message(RelayMessage::Eose { id }), None) => {
            assert_eq!(id, expected);
            assert_eq!((accepted, refused), counts);
            guards.next().unwrap().attempt();
            break;
          }
          other => panic!("unexpected reply {other:?}"),
        }
      }
    }
    drop(replies);
    codec.shutdown();
    driver.await.unwrap().unwrap();
    assert_eq!(
      *commands.lock().unwrap(),
      [
        json!(["REQ", "ref", {}]),
        json!(["REQ", "sibling", {}]),
        json!(["REQ", "empty", {}]),
        json!(["CLOSE", "ref"]),
        json!(["CLOSE", "sibling"]),
        json!(["CLOSE", "empty"]),
      ]
    );
  })
  .await
  .unwrap();
}

#[tokio::test(start_paused = true)]
async fn invalid_event_objects_count_once_but_malformed_envelopes_do_not() {
  let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::InvalidEvents);
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut request = relay.request(vec![Filter::default()]).activate();
  let items = timeout(LIMIT, async {
    let mut items = Vec::new();
    while let Some(item) = request.next().await {
      items.push(item.unwrap());
    }
    items
  })
  .await
  .expect("invalid-frame request stalled");
  assert_eq!(items.len(), 3);
  assert!(matches!(items[0], RequestEvent::UndecodableEvent(_)));
  assert!(matches!(items[1], RequestEvent::UndecodableEvent(_)));
  assert!(matches!(items[2], RequestEvent::Eose));
  if let RequestEvent::UndecodableEvent(error) = &items[0] {
    assert!(error.raw.contains(r#""kind":0,"id""#));
    assert!(error.error.contains("duplicate field"));
  }
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[test]
fn filter_rejects_repeated_fields_directly_and_in_any_req_branch() {
  use applecider::relay::decode_client_message;

  for raw in [
    r#"{"authors":[],"authors":null}"#,
    r#"{"ids":null,"ids":[]}"#,
    r#"{"kinds":[],"kinds":[1]}"#,
    r#"{"kinds":[1],"\u006binds":[]}"#,
    r#"{"since":0,"since":0}"#,
    r#"{"until":0,"until":null}"#,
    r#"{"limit":0,"limit":null}"#,
    r##"{"#t":[],"#t":["x"]}"##,
    r#"{"&t":["x"],"\u0026t":[]}"#,
    r#"{"author":[],"author":[]}"#,
  ] {
    assert!(serde_json::from_str::<Filter>(raw).is_err(), "{raw}");
    for frame in [
      format!(r#"["REQ","s",{raw}]"#),
      format!(r#"["REQ","s",{{}},{raw}]"#),
    ] {
      assert_eq!(decode_client_message(&frame).unwrap_err().raw, frame);
    }
  }
}

#[test]
fn filter_nulls_omit_only_standard_fields_and_keys_can_recur_across_filters() {
  use applecider::relay::decode_client_message;

  let nulls = r#"{"ids":null,"authors":null,"kinds":null,"since":null,"until":null,"limit":null}"#;
  let filter: Filter = serde_json::from_str(nulls).unwrap();
  assert!(filter.matches(&event()));
  assert_eq!(serde_json::to_value(filter).unwrap(), json!({}));
  let frame =
    format!(r##"["REQ","s",{nulls},{{"#t":[],"&t":[]}},{{"#t":["x"],"limit":0,"until":0}}]"##);
  let wire = decode_client_message(&frame).unwrap().to_json().unwrap();
  assert_eq!(
    serde_json::from_str::<Value>(&wire).unwrap(),
    json!(["REQ","s",{},{"#t":[],"&t":[]},{"#t":["x"],"limit":0,"until":0}])
  );
  for raw in [r##"{"#t":null}"##, r#"{"&t":null}"#] {
    assert!(serde_json::from_str::<Filter>(raw).is_err());
    assert!(decode_client_message(&format!(r#"["REQ","s",{raw}]"#)).is_err());
  }
}

#[test]
fn event_shape_is_consistent_across_ingress() {
  use applecider::{
    VerifiedEvent,
    relay::{ClientMessage, decode_client_message, decode_relay_message},
  };
  let original = fixtures::OLD_41;
  let value: Value = serde_json::from_str(original).unwrap();
  let fields = [
    "id",
    "pubkey",
    "created_at",
    "kind",
    "tags",
    "content",
    "sig",
  ];
  let mut invalid =
    vec![Value::Array(fields.iter().map(|key| value[key].clone()).collect()).to_string()];
  for key in fields {
    invalid.push(format!("{{\"{key}\":{},{}", value[key], &original[1..]));
  }
  for raw in invalid {
    assert!(serde_json::from_str::<Event>(&raw).is_err(), "direct {raw}");
    assert!(
      decode_client_message(&format!(r#"["EVENT",{raw}]"#)).is_err(),
      "client {raw}"
    );
    let frame = format!(r#"["EVENT","s",{raw}]"#);
    assert_eq!(decode_relay_message(&frame).unwrap_err().raw, frame);
  }
  let checked = VerifiedEvent::try_from(serde_json::from_str::<Event>(original).unwrap()).unwrap();
  let client = ClientMessage::Event(checked.as_event().clone())
    .to_json()
    .unwrap();
  let ClientMessage::Event(decoded) = decode_client_message(&client).unwrap() else {
    panic!("EVENT")
  };
  assert_eq!(serde_json::to_value(decoded).unwrap(), value);
  let relay = RelayMessage::Event {
    id: "s".into(),
    event: checked.as_event().clone(),
  }
  .to_json()
  .unwrap();
  assert!(matches!(
    decode_relay_message(&relay),
    Ok(RelayMessage::Event { .. })
  ));
}

#[test]
fn event_extensions_preserve_signed_values_but_reject_invalid_unicode() {
  let original = fixtures::OLD_41;
  let valid = format!(
    r#"{{"extension":{{"nested":["é",1,true,null]}},{}"#,
    &original[1..]
  );
  let event: Event = serde_json::from_str(&valid).unwrap();
  applecider::VerifiedEvent::try_from(event.clone()).unwrap();
  assert_eq!(
    serde_json::to_value(event).unwrap(),
    serde_json::from_str::<Value>(original).unwrap()
  );
  for raw in [
    format!(r#"{{"extension":"\ud800",{}"#, &original[1..]),
    original.replace("alice-old", r"\ud800"),
    format!("{original} trailing"),
  ] {
    assert!(serde_json::from_str::<Event>(&raw).is_err());
    assert!(applecider::relay::decode_client_message(&format!(r#"["EVENT",{raw}]"#)).is_err());
    assert!(applecider::relay::decode_relay_message(&format!(r#"["EVENT","s",{raw}]"#)).is_err());
  }
  let mut value: Event = serde_json::from_str(original).unwrap();
  value.content = "é\\\"\n\u{0}".into();
  value.tags = vec![
    vec!["p".into(), "é".into(), "".into()],
    vec!["t".into(), "z".into()],
    vec!["p".into(), "a".into()],
  ];
  let expected = serde_json::to_value(&value).unwrap();
  let client = applecider::relay::ClientMessage::Event(value.clone())
    .to_json()
    .unwrap();
  let applecider::relay::ClientMessage::Event(decoded) =
    applecider::relay::decode_client_message(&client).unwrap()
  else {
    panic!("EVENT")
  };
  assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
  let relay = RelayMessage::Event {
    id: "s".into(),
    event: value,
  }
  .to_json()
  .unwrap();
  let RelayMessage::Event { event: decoded, .. } =
    applecider::relay::decode_relay_message(&relay).unwrap()
  else {
    panic!("EVENT")
  };
  assert_eq!(serde_json::to_value(decoded).unwrap(), expected);
}

#[tokio::test(start_paused = true)]
async fn codec_validates_selectors_before_send_and_preserves_compatible_wire_filter() {
  use applecider::{
    relay::{ReqAdmissionError, ReqMode, TypedRelaySocket},
    streams::SendCleanup,
  };
  let commands = Arc::new(Mutex::new(Vec::new()));
  let (socket, driver) = scripted_socket(Duration::ZERO, Reply::Eose, Some(commands.clone()));
  let driver = tokio::spawn(driver);
  let mut observer = socket.subscribe();
  observer.wait_open().await.unwrap();
  let codec = Nip01Codec::new(socket.clone());
  for key in ["author", "authors", "#", "&", "search"] {
    let invalid = Filter {
      tags: [(key.into(), vec!["alice".into()])].into(),
      ..Filter::default()
    };
    let result = timeout(
      LIMIT,
      codec.send_req(
        "invalid".into(),
        vec![Filter::default(), invalid],
        ReqMode::Request,
        SendCleanup::new(|| {}),
      ),
    )
    .await
    .expect("codec validation stalled");
    assert!(matches!(result, Err(ReqAdmissionError::InvalidInput(_))));
    assert!(commands.lock().unwrap().is_empty());
  }
  let original: Filter = serde_json::from_value(json!({
    "#p": [], "&p": ["mentioned"], "#long-name": ["a"], "&é": ["b"], "limit": 0,
  }))
  .unwrap();
  let compatible = original.with_nip91_compatibility();
  let cleanup = timeout(
    LIMIT,
    codec.send_req(
      "valid".into(),
      vec![compatible.clone()],
      ReqMode::Subscribe,
      SendCleanup::new(|| {}),
    ),
  )
  .await
  .expect("valid send stalled")
  .unwrap();
  assert_eq!(
    observed_reply(&mut observer).await,
    json!(["EOSE", "valid"])
  );
  assert_eq!(
    *commands.lock().unwrap(),
    vec![json!(["REQ", "valid", compatible])]
  );
  let sent = commands.lock().unwrap()[0][2].clone();
  assert_eq!(sent["#p"], json!([]));
  assert_eq!(sent["&p"], json!(["mentioned"]));
  assert_eq!(sent["#long-name"], json!(["a"]));
  assert_eq!(sent["&é"], json!(["b"]));
  assert_eq!(sent["#é"], json!(["b"]));
  drop(cleanup);
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn immediate_eose_reaches_the_request_that_triggered_it() {
  let (socket, driver) = socket(Duration::ZERO);
  let driver = tokio::spawn(driver);
  let mut observer = socket.subscribe();
  observer.wait_open().await.unwrap();
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut request = relay
    .request_with_timeout(vec![Filter::default()], LIMIT)
    .activate();
  assert!(request.next().now_or_never().is_none());
  // Let the driver receive EOSE before the initiating operation resumes.
  assert_eq!(observed_reply(&mut observer).await[0], "EOSE");
  let outcome = request.next().await;
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert!(
    matches!(outcome, Some(Ok(RequestEvent::Eose))),
    "got {outcome:?}"
  );
}

#[tokio::test(start_paused = true)]
async fn immediate_ok_reaches_the_publisher() {
  let (socket, driver) = socket(Duration::ZERO);
  let driver = tokio::spawn(driver);
  let mut observer = socket.subscribe();
  observer.wait_open().await.unwrap();
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut publish = relay.publish_with_timeout(event(), LIMIT).activate();
  assert!(publish.next().now_or_never().is_none());
  assert_eq!(observed_reply(&mut observer).await[0], "OK");
  let outcome = publish.next().await;
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert!(
    matches!(&outcome, Some(Ok(ack)) if ack.accepted),
    "got {outcome:?}"
  );
}

#[tokio::test(start_paused = true)]
async fn immediate_event_and_closed_reach_the_request() {
  for reply in [Reply::Event, Reply::Closed] {
    let (socket, driver) = socket_with_reply(Duration::ZERO, reply);
    let driver = tokio::spawn(driver);
    let mut observer = socket.subscribe();
    observer.wait_open().await.unwrap();
    let relay = Relay::new(Nip01Codec::new(socket.clone()));
    let mut request = relay
      .request_with_timeout(vec![Filter::default()], LIMIT)
      .activate();
    assert!(request.next().now_or_never().is_none());
    observed_reply(&mut observer).await;
    let outcome = request.next().await;
    match reply {
      Reply::Event => {
        assert!(
          matches!(outcome, Some(Ok(RequestEvent::Event(value))) if json!(value) == json!(event()))
        )
      }
      Reply::Closed => {
        assert!(
          matches!(outcome, Some(Ok(RequestEvent::Closed { message })) if message == "scripted closure")
        );
        assert!(request.next().await.is_none());
      }
      _ => unreachable!(),
    }
    drop(request);
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn immediate_replies_reach_the_live_subscription() {
  for reply in [Reply::Eose, Reply::Event, Reply::Closed] {
    let (socket, driver) = socket_with_reply(Duration::ZERO, reply);
    let driver = tokio::spawn(driver);
    let mut observer = socket.subscribe();
    observer.wait_open().await.unwrap();
    let relay = Relay::new(Nip01Codec::new(socket.clone()));
    let mut subscription = relay.subscribe(vec![Filter::default()]).activate();
    assert!(subscription.next().now_or_never().is_none());
    observed_reply(&mut observer).await;
    let outcome = timeout(LIMIT, subscription.next()).await.unwrap();
    match reply {
      Reply::Event => {
        assert!(
          matches!(outcome, Some(Ok(SubscriptionEvent::Event(value))) if json!(value) == json!(event()))
        )
      }
      Reply::Closed => {
        assert!(
          matches!(outcome, Some(Ok(SubscriptionEvent::Closed { message })) if message == "scripted closure")
        );
        assert!(subscription.next().await.is_none());
      }
      Reply::Eose => {
        assert!(matches!(outcome, Some(Ok(SubscriptionEvent::Eose))));
        assert!(subscription.next().now_or_never().is_none());
      }
      _ => unreachable!(),
    }
    drop(subscription);
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn control_deferred_eose_reaches_a_finite_request() {
  let (socket, driver) = socket(Duration::from_millis(50));
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut request = relay
    .request_with_timeout(vec![Filter::default()], LIMIT)
    .activate();
  assert!(matches!(request.next().await, Some(Ok(RequestEvent::Eose))));
  assert!(request.next().await.is_none());
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn dropping_one_subscription_preserves_another_subscriptions_buffered_reply() {
  let (socket, driver) = socket(Duration::ZERO);
  let driver = tokio::spawn(driver);
  let mut observer = socket.subscribe();
  observer.wait_open().await.unwrap();
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut first = relay.subscribe(vec![Filter::default()]).activate();
  assert!(first.next().now_or_never().is_none());
  let first_reply = observed_reply(&mut observer).await;
  assert!(matches!(
    first.next().await,
    Some(Ok(SubscriptionEvent::Eose))
  ));

  let mut second = relay.subscribe(vec![Filter::default()]).activate();
  assert!(second.next().now_or_never().is_none());
  let second_reply = observed_reply(&mut observer).await;
  assert_ne!(first_reply[1], second_reply[1]);
  drop(first);
  assert!(matches!(
    second.next().await,
    Some(Ok(SubscriptionEvent::Eose))
  ));
  assert!(second.next().now_or_never().is_none());

  // The same socket still admits unrelated work after the first CLOSE.
  let mut publish = relay.publish_with_timeout(event(), LIMIT).activate();
  assert!(matches!(publish.next().await, Some(Ok(ack)) if ack.accepted));
  drop(second);
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn extended_eose_completes_request_and_retains_scoped_hints() {
  let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::EoseHints);
  let driver = tokio::spawn(driver);
  let mut observer = socket.subscribe();
  observer.wait_open().await.unwrap();
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut request = relay
    .request_with_timeout(vec![Filter::default()], LIMIT)
    .activate();
  assert!(request.next().now_or_never().is_none());
  let reply = observed_reply(&mut observer).await;
  let decoded = decode_relay_message_with_metadata(&reply.to_string()).unwrap();
  assert!(matches!(decoded.message, RelayMessage::Eose { id } if id == reply[1]));
  assert_eq!(
    decoded.metadata,
    Some(RelayMessageMetadata::EoseHints(vec![
      "finish".into(),
      "future-hint".into()
    ]))
  );
  assert!(matches!(request.next().await, Some(Ok(RequestEvent::Eose))));
  assert!(request.next().await.is_none());
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn finish_hint_does_not_stop_live_events() {
  let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::EoseHints);
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut subscription = relay.subscribe(vec![Filter::default()]).activate();
  assert!(matches!(
    timeout(LIMIT, subscription.next()).await.unwrap(),
    Some(Ok(SubscriptionEvent::Eose))
  ));
  assert!(
    matches!(timeout(LIMIT, subscription.next()).await.unwrap(), Some(Ok(SubscriptionEvent::Event(value))) if value.id == event().id)
  );
  drop(subscription);
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn extended_closed_ends_finite_and_live_operations() {
  let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::ClosedParams);
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut request = relay
    .request_with_timeout(vec![Filter::default()], LIMIT)
    .activate();
  assert!(
    matches!(request.next().await, Some(Ok(RequestEvent::Closed { message })) if message == "rate-limited: later")
  );
  assert!(request.next().await.is_none());
  let mut subscription = relay.subscribe(vec![Filter::default()]).activate();
  assert!(
    matches!(timeout(LIMIT, subscription.next()).await.unwrap(), Some(Ok(SubscriptionEvent::Closed { message })) if message == "rate-limited: later")
  );
  assert!(subscription.next().await.is_none());
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn extended_ok_reports_publish_rejection() {
  let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::RejectedPublish);
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut publish = relay.publish_with_timeout(event(), LIMIT).activate();
  assert!(
    matches!(publish.next().await, Some(Ok(ack)) if !ack.accepted && ack.message == "rate-limited: later")
  );
  assert!(publish.next().await.is_none());
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

struct RefusedConnector;

impl TransportConnector for RefusedConnector {
  fn connect(&self, _: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    Box::pin(async { Err(ConnectionError::Connect("scripted refusal".into())) })
  }
}

#[tokio::test(start_paused = true)]
async fn live_subscription_reports_an_immediate_connect_failure() {
  let (socket, driver) = managed_socket_with_connector(
    "wss://example.test",
    ConnectionConfig::default(),
    Arc::new(RefusedConnector),
  )
  .unwrap();
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut subscription = relay.subscribe(vec![Filter::default()]).activate();
  let outcome = timeout(LIMIT, subscription.next()).await;
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert!(matches!(outcome, Ok(Some(Err(_)))), "got {outcome:?}");
  assert!(subscription.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn live_watch_terminates_or_reports_a_clean_peer_end() {
  let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::EoseThenEof);
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut subscription = relay.subscribe(vec![Filter::default()]).activate();
  assert!(matches!(
    timeout(LIMIT, subscription.next()).await,
    Ok(Some(Ok(SubscriptionEvent::Eose)))
  ));
  let outcome = timeout(LIMIT, subscription.next()).await;
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert!(
    matches!(outcome, Ok(None | Some(Err(_)))),
    "got {outcome:?}"
  );
  assert!(subscription.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn admitted_publication_stays_indeterminate_after_clean_peer_end() {
  let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::DropPublish);
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut publish = relay.publish_attempt(event()).activate();
  let outcome = timeout(LIMIT, publish.next()).await;
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert!(
    matches!(
      outcome,
      Ok(Some(Err(PublishError::Indeterminate {
        cause: PublishIndeterminateCause::Transport(_)
      })))
    ),
    "got {outcome:?}"
  );
  assert!(publish.next().await.is_none());
}

struct CountingFactory {
  reply: Reply,
  commands: Arc<Mutex<Vec<Value>>>,
}

impl RelayFactory for CountingFactory {
  type Socket = Nip01Codec<ManagedSocket>;
  type Error = applecider::transport::ManagedSocketSetupError;

  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, applecider::streams::Driver), Self::Error> {
    let (socket, driver) = managed_socket_with_connector(
      identity.as_str(),
      config.connection_config().clone(),
      Arc::new(Script {
        delay: Duration::ZERO,
        reply: self.reply,
        commands: Some(self.commands.clone()),
      }),
    )?;
    Ok((
      Relay::new(Nip01Codec::new(socket)),
      Box::pin(async move {
        driver
          .await
          .map_err(|error| applecider::streams::DriverError(error.to_string()))
      }),
    ))
  }
}

#[tokio::test(start_paused = true)]
async fn pooled_closed_at_capacity_one_never_retries() {
  pooled_terminal_reply(Reply::Closed).await;
}

#[tokio::test(start_paused = true)]
async fn pooled_eose_at_capacity_one_never_retries() {
  pooled_terminal_reply(Reply::Eose).await;
}

#[tokio::test(start_paused = true)]
async fn pooled_accepted_ok_at_capacity_one_never_retries() {
  pooled_terminal_reply(Reply::AcceptedPublish).await;
}

#[tokio::test(start_paused = true)]
async fn pooled_rejected_ok_at_capacity_one_never_retries() {
  pooled_terminal_reply(Reply::RejectedPublish).await;
}

async fn pooled_terminal_reply(reply: Reply) {
  let commands = Arc::new(Mutex::new(Vec::new()));
  let (pool, driver) = RelayPool::new(
    CountingFactory {
      reply,
      commands: commands.clone(),
    },
    PoolConfig::default()
      .with_operation_capacity(1)
      .with_retry_attempts(1),
  )
  .unwrap();
  let relay = pool.relay("wss://example.test/").unwrap();
  let driver = tokio::spawn(driver);
  if matches!(reply, Reply::AcceptedPublish | Reply::RejectedPublish) {
    let mut publish = relay.publish_with_timeout(event(), LIMIT).activate();
    let ack = timeout(LIMIT, publish.next()).await.unwrap();
    assert!(
      matches!(&ack, Some(Ok(ack)) if
          ack.accepted == !matches!(reply, Reply::RejectedPublish)
          && ack.message == if ack.accepted { "" } else { "rate-limited: later" }),
      "{ack:?}"
    );
    assert!(timeout(LIMIT, publish.next()).await.unwrap().is_none());
  } else {
    let mut request = relay
      .request_with_timeout(vec![Filter::default()], LIMIT)
      .activate();
    let outcome = timeout(LIMIT, request.next()).await.unwrap();
    match reply {
      Reply::Closed => assert!(
        matches!(&outcome, Some(Ok(RequestEvent::Closed { message })) if message == "scripted closure"),
        "{outcome:?}"
      ),
      Reply::Eose => assert!(
        matches!(&outcome, Some(Ok(RequestEvent::Eose))),
        "{outcome:?}"
      ),
      _ => unreachable!(),
    }
    assert!(timeout(LIMIT, request.next()).await.unwrap().is_none());
  }
  tokio::time::advance(2 * LIMIT).await;
  pool.shutdown();
  driver.await.unwrap().unwrap();
  let commands = commands.lock().unwrap();
  let starts = commands
    .iter()
    .filter(|cmd| cmd[0] == "REQ" || cmd[0] == "EVENT")
    .count();
  assert_eq!(starts, 1, "{reply:?}: {commands:?}");
}

#[tokio::test(start_paused = true)]
async fn drop_after_peer_reply_closes_only_own_request() {
  for mode in 0..3 {
    let commands = Arc::new(Mutex::new(Vec::new()));
    let (socket, driver) = scripted_socket(Duration::ZERO, Reply::Eose, Some(commands.clone()));
    let driver = tokio::spawn(driver);
    let mut observer = socket.subscribe();
    observer.wait_open().await.unwrap();
    let relay = Relay::new(Nip01Codec::new(socket.clone()));
    let mut sibling = relay.subscribe(vec![Filter::default()]).activate();
    assert!(sibling.next().now_or_never().is_none());
    let sibling_id = observed_reply(&mut observer).await[1].clone();
    assert!(matches!(
      sibling.next().await,
      Some(Ok(SubscriptionEvent::Eose))
    ));
    let mut original: applecider::streams::BoxStream<()> = match mode {
      0 => Box::pin(
        relay
          .subscribe(vec![Filter::default()])
          .activate()
          .map(|_| ()),
      ),
      1 => Box::pin(
        relay
          .request(vec![Filter::default()])
          .activate()
          .map(|_| ()),
      ),
      _ => Box::pin(relay.req(vec![Filter::default()]).map(|_| ())),
    };
    assert!(original.next().now_or_never().is_none());
    let own_id = observed_reply(&mut observer).await[1].clone();
    // Prove REQ's success acknowledgement has reached its receiver, while the
    // original operation remains unpolled and cannot consume that result.
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    lease
      .send(SocketFrame::Text(
        json!(["CLOSE", "before-drop"]).to_string(),
      ))
      .await
      .unwrap();
    drop(original);
    // Drain cleanup through a second acknowledged FIFO barrier.
    lease
      .send(SocketFrame::Text(json!(["CLOSE", "barrier"]).to_string()))
      .await
      .unwrap();
    let frames = commands.lock().unwrap().clone();
    assert_eq!(
      frames
        .iter()
        .filter(|f| f[0] == "CLOSE" && f[1] == own_id)
        .count(),
      1,
      "{frames:?}"
    );
    assert!(!frames.iter().any(|f| f[0] == "CLOSE" && f[1] == sibling_id));
    assert!(sibling.next().now_or_never().is_none());
    drop(sibling);
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn request_timeout_cleans_admitted_request_and_unpolled_requests_stay_silent() {
  use applecider::transport::ConnectionState;

  let commands = Arc::new(Mutex::new(Vec::new()));
  let (socket, mut driver) = scripted_socket(2 * LIMIT, Reply::Eose, Some(commands.clone()));
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let unpolled = relay.request(vec![Filter::default()]).activate();
  assert!((&mut driver).now_or_never().is_none());
  assert!(matches!(socket.current_state(), ConnectionState::Dormant));
  assert!(commands.lock().unwrap().is_empty());
  drop(unpolled);

  // The same driver poll opens the scripted connection with real demand.
  let lease = socket.lease();
  assert!((&mut driver).now_or_never().is_none());
  assert!(matches!(socket.current_state(), ConnectionState::Open));
  let driver = tokio::spawn(driver);
  lease.wait_open().await.unwrap();
  drop(relay.subscribe(vec![Filter::default()]).activate());
  let mut rejected = relay.request(Vec::new()).activate();
  assert!(matches!(rejected.next().await, Some(Err(_))));
  let mut request = relay
    .request_with_timeout(vec![Filter::default()], LIMIT)
    .activate();
  assert!(request.next().now_or_never().is_none());
  // Explicit send acknowledgement places the barrier behind REQ.
  lease
    .send(SocketFrame::Text(
      json!(["CLOSE", "before-timeout"]).to_string(),
    ))
    .await
    .unwrap();
  tokio::time::advance(LIMIT).await;
  assert!(matches!(
    request.next().await,
    Some(Err(applecider::relay::RelayOperationError::Timeout { .. }))
  ));
  drop(request);
  lease
    .send(SocketFrame::Text(
      json!(["CLOSE", "after-timeout"]).to_string(),
    ))
    .await
    .unwrap();
  let frames = commands.lock().unwrap().clone();
  assert_eq!(frames.len(), 4, "{frames:?}");
  assert_eq!(frames[0][0], "REQ");
  assert_eq!(frames[2], json!(["CLOSE", frames[0][1]]));
  drop(frames);
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn pooled_cancellation_closes_only_cancelled_subscription() {
  let commands = Arc::new(Mutex::new(Vec::new()));
  let (pool, driver) = RelayPool::new(
    CountingFactory {
      reply: Reply::EventToSiblingOnClose,
      commands: commands.clone(),
    },
    PoolConfig::default(),
  )
  .unwrap();
  let driver = tokio::spawn(driver);
  let relay = pool.relay("wss://example.test/").unwrap();
  let mut sibling = relay.subscribe(vec![Filter::default()]).activate();
  assert!(matches!(
    timeout(LIMIT, sibling.next()).await.unwrap(),
    Some(Ok(SubscriptionEvent::Eose))
  ));
  let mut own = relay.subscribe(vec![Filter::default()]).activate();
  assert!(matches!(
    timeout(LIMIT, own.next()).await.unwrap(),
    Some(Ok(SubscriptionEvent::Eose))
  ));
  let own_id = commands.lock().unwrap()[1][1].clone();
  drop(own);
  // The peer sends this EVENT only after receiving the cancelled operation's
  // CLOSE. Its delivery proves the sibling still receives through the real
  // manager/codec/pool, and acts as the cancellation barrier.
  let continued = timeout(LIMIT, sibling.next())
    .await
    .unwrap()
    .unwrap()
    .unwrap();
  let SubscriptionEvent::Event(continued) = continued else {
    panic!("expected sibling EVENT")
  };
  assert_eq!(continued.id, event().id);
  let frames = commands.lock().unwrap().clone();
  assert_eq!(frames.iter().filter(|f| f[0] == "REQ").count(), 2);
  assert_eq!(
    frames
      .iter()
      .filter(|f| f[0] == "CLOSE" && f[1] == own_id)
      .count(),
    1,
    "{frames:?}"
  );
  assert!(
    !frames
      .iter()
      .any(|f| f[0] == "CLOSE" && f[1] == frames[0][1])
  );
  assert!(sibling.next().now_or_never().is_none());
  let sibling_id = frames[0][1].clone();
  drop(sibling);
  // Shutdown may cancel queued best-effort cleanup. Observe the sibling's
  // CLOSE first, with a timer that can advance under paused Tokio time.
  timeout(LIMIT, async {
    loop {
      if commands
        .lock()
        .unwrap()
        .iter()
        .any(|f| f[0] == "CLOSE" && f[1] == sibling_id)
      {
        break;
      }
      tokio::time::sleep(Duration::from_millis(1)).await;
    }
  })
  .await
  .expect("sibling CLOSE never reached peer");
  pool.shutdown();
  timeout(LIMIT, driver).await.unwrap().unwrap().unwrap();
  let frames = commands.lock().unwrap();
  for id in [own_id, frames[0][1].clone()] {
    assert_eq!(
      frames
        .iter()
        .filter(|f| f[0] == "CLOSE" && f[1] == id)
        .count(),
      1,
      "{frames:?}"
    );
  }
}

#[tokio::test(start_paused = true)]
async fn dropped_old_ack_cannot_close_request_on_replacement_session() {
  let commands = Arc::new(Mutex::new(Vec::new()));
  let (socket, driver) = scripted_socket(Duration::ZERO, Reply::Eose, Some(commands.clone()));
  let driver = tokio::spawn(driver);
  let mut observer = socket.subscribe();
  observer.wait_open().await.unwrap();
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut old = relay.subscribe(vec![Filter::default()]).activate();
  assert!(old.next().now_or_never().is_none());
  let old_id = observed_reply(&mut observer).await[1].clone();
  socket
    .try_send(SocketFrame::Text(json!(["EOF"]).to_string()))
    .unwrap();
  assert!(matches!(
    observer.next().await,
    Some(Ok(ConnectionEvent::Disconnected { .. }))
  ));
  let mut fresh = relay.subscribe(vec![Filter::default()]).activate();
  assert!(matches!(
    fresh.next().await,
    Some(Ok(SubscriptionEvent::Eose))
  ));
  drop(old);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  lease
    .send(SocketFrame::Text(json!(["CLOSE", "barrier"]).to_string()))
    .await
    .unwrap();
  let frames = commands.lock().unwrap().clone();
  assert_eq!(frames.len(), 4, "{frames:?}");
  assert!(!frames.iter().any(|f| f[0] == "CLOSE" && f[1] == old_id));
  assert!(fresh.next().now_or_never().is_none());
  drop(fresh);
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn failed_flush_after_event_is_indeterminate() {
  let commands = Arc::new(Mutex::new(Vec::new()));
  let (socket, driver) = scripted_socket(Duration::ZERO, Reply::FailFlush, Some(commands.clone()));
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let result = relay.publish_attempt(event()).activate().next().await;
  assert!(
    matches!(
      result,
      Some(Err(PublishError::Indeterminate {
        cause: PublishIndeterminateCause::Transport(applecider::transport::ManagedSocketEvent::Connection(ConnectionEvent::Disconnected { ref cause, .. }))
      })) if **cause == ConnectionError::Write("scripted flush failure".into())
    ),
    "{result:?}"
  );
  assert_eq!(
    commands.lock().unwrap().as_slice(),
    &[json!(["EVENT", event()])]
  );
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn readiness_failure_before_event_is_admission() {
  let commands = Arc::new(Mutex::new(Vec::new()));
  let (socket, driver) = scripted_socket(Duration::ZERO, Reply::FailReady, Some(commands.clone()));
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let result = relay.publish_attempt(event()).activate().next().await;
  assert!(
    matches!(result, Some(Err(PublishError::Admission(_)))),
    "{result:?}"
  );
  assert!(commands.lock().unwrap().is_empty());
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn multiplex_preserves_failed_flush_transport_cause() {
  let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::FailFlush);
  let driver = tokio::spawn(driver);
  let relay = Relay::new(applecider::streams::Multiplex::new(Nip01Codec::new(
    socket.clone(),
  )));
  let result = relay.publish_attempt(event()).activate().next().await;
  assert!(
    matches!(result, Some(Err(PublishError::Indeterminate { cause: PublishIndeterminateCause::Transport(applecider::streams::MultiplexParent::Inner(applecider::transport::ManagedSocketEvent::Connection(ConnectionEvent::Disconnected { cause, .. }))) })) if *cause == ConnectionError::Write("scripted flush failure".into()))
  );
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn pooled_flush_failure_replays_only_under_explicit_policy() {
  for retries in [0, 1] {
    let commands = Arc::new(Mutex::new(Vec::new()));
    let (pool, driver) = RelayPool::new(
      CountingFactory {
        reply: Reply::FailFlush,
        commands: commands.clone(),
      },
      PoolConfig::default(),
    )
    .unwrap();
    let driver = tokio::spawn(driver);
    let relay = pool.relay("wss://example.test/").unwrap();
    assert_eq!(relay.retry_attempts(), 0);
    let relay = relay.with_retry_attempts(retries);
    let mut publish = relay.publish_with_timeout(event(), LIMIT).activate();
    assert!(matches!(publish.next().await,
      Some(Err(applecider::relay::PooledRelayError::Relay(PublishError::Indeterminate {
        cause: PublishIndeterminateCause::Transport(applecider::transport::ManagedSocketEvent::Connection(ConnectionEvent::Disconnected { cause, .. }))
      }))) if *cause == ConnectionError::Write("scripted flush failure".into())
    ));
    assert!(publish.next().await.is_none());
    assert_eq!(
      commands
        .lock()
        .unwrap()
        .iter()
        .filter(|f| f[0] == "EVENT")
        .count(),
      1 + retries
    );
    pool.shutdown();
    driver.await.unwrap().unwrap();
  }
}

async fn check_completion<T: std::fmt::Debug, E: std::fmt::Debug>(
  mut op: applecider::streams::Operation<T, E, ()>,
  delayed: bool,
  check: impl FnOnce(T),
) {
  check(timeout(LIMIT, op.next()).await.unwrap().unwrap().unwrap());
  if delayed {
    tokio::time::advance(2 * LIMIT).await;
  }
  for _ in 0..2 {
    let next = timeout(LIMIT, op.next()).await.unwrap();
    assert!(next.is_none(), "expected EOF, got {next:?}");
  }
}

#[derive(Clone, Copy)]
enum Path {
  Direct,
  Pooled,
  Retry,
  ExplicitRetry,
  WrappedPool(usize),
}

async fn completion_reply(reply: Reply, delayed: bool, path: Path) {
  use std::sync::atomic::{AtomicUsize, Ordering};
  let commands = Arc::new(Mutex::new(Vec::new()));
  let publication = matches!(reply, Reply::AcceptedPublish | Reply::RejectedPublish);
  let ack = |first: applecider::relay::PublishAck| {
    assert_eq!(first.accepted, !matches!(reply, Reply::RejectedPublish));
    assert_eq!(
      first.message,
      if first.accepted {
        ""
      } else {
        "rate-limited: later"
      }
    );
  };
  let end = |first| {
    assert!(
      matches!((&reply, &first), (Reply::Eose, RequestEvent::Eose))
        || matches!((&reply, &first), (Reply::Closed, RequestEvent::Closed { message }) if message == "scripted closure")
    )
  };
  if matches!(path, Path::Pooled | Path::WrappedPool(_)) {
    let (pool, driver) = RelayPool::new(
      CountingFactory {
        reply,
        commands: commands.clone(),
      },
      PoolConfig::default()
        .with_operation_capacity(1)
        .with_retry_attempts(match path {
          Path::WrappedPool(n) => n,
          _ => 1,
        }),
    )
    .unwrap();
    let driver = tokio::spawn(driver);
    let relay = pool.relay("wss://example.test/").unwrap();
    if publication {
      use applecider::relay::PooledRelayError;
      let spec = relay.publish_with_timeout(event(), LIMIT);
      let calls = Arc::new(AtomicUsize::new(0));
      let count = calls.clone();
      let spec = if matches!(path, Path::WrappedPool(_)) {
        spec
          .timeout(
            LIMIT,
            PooledRelayError::Relay(PublishError::Timeout { duration: LIMIT }),
          )
          .retry(1, move |error| {
            count.fetch_add(1, Ordering::SeqCst);
            matches!(error, PooledRelayError::Relay(PublishError::Timeout { .. }))
          })
      } else {
        spec
      };
      check_completion(spec.activate(), delayed, ack).await;
      assert_eq!(calls.load(Ordering::SeqCst), 0);
    } else {
      check_completion(
        relay
          .request_with_timeout(vec![Filter::default()], LIMIT)
          .activate(),
        delayed,
        end,
      )
      .await;
    }
    pool.shutdown();
    driver.await.unwrap().unwrap();
  } else {
    let (socket, driver) = scripted_socket(Duration::ZERO, reply, Some(commands.clone()));
    let driver = tokio::spawn(driver);
    let lease = socket.lease();
    lease.wait_open().await.unwrap();
    let relay = Relay::new(Nip01Codec::new(socket.clone()));
    if publication {
      let calls = Arc::new(AtomicUsize::new(0));
      let count = calls.clone();
      let spec = if matches!(path, Path::ExplicitRetry) {
        relay
          .publish_attempt(event())
          .timeout(LIMIT, PublishError::Timeout { duration: LIMIT })
      } else {
        relay.publish_with_timeout(event(), LIMIT)
      };
      let spec = if matches!(path, Path::Retry | Path::ExplicitRetry) {
        spec.retry(1, move |error| {
          count.fetch_add(1, Ordering::SeqCst);
          matches!(error, PublishError::Timeout { .. })
        })
      } else {
        spec
      };
      check_completion(spec.activate(), delayed, ack).await;
      assert_eq!(calls.load(Ordering::SeqCst), 0);
    } else {
      check_completion(
        relay
          .request_with_timeout(vec![Filter::default()], LIMIT)
          .activate(),
        delayed,
        end,
      )
      .await;
    }
    lease
      .send(SocketFrame::Text(
        json!(["CLOSE", "completion-barrier"]).to_string(),
      ))
      .await
      .unwrap();
    if !publication {
      let frames = commands.lock().unwrap();
      let req = frames.iter().find(|frame| frame[0] == "REQ").unwrap();
      assert_eq!(
        frames
          .iter()
          .filter(|frame| **frame == json!(["CLOSE", req[1]]))
          .count(),
        usize::from(matches!(reply, Reply::Eose)),
        "{frames:?}"
      );
    }
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }
  let frames = commands.lock().unwrap();
  assert_eq!(
    frames
      .iter()
      .filter(|frame| frame[0] == "REQ" || frame[0] == "EVENT")
      .count(),
    1,
    "{frames:?}"
  );
}

macro_rules! completion_case {
  ($name:ident, $reply:ident, $delayed:expr, $path:ident) => {
    #[tokio::test(start_paused = true)]
    async fn $name() {
      completion_reply(Reply::$reply, $delayed, Path::$path).await;
    }
  };
}
completion_case!(completion_direct_eose_immediate, Eose, false, Direct);
completion_case!(completion_direct_eose_delayed, Eose, true, Direct);
completion_case!(completion_direct_closed_immediate, Closed, false, Direct);
completion_case!(completion_direct_closed_delayed, Closed, true, Direct);
completion_case!(
  completion_direct_accepted_immediate,
  AcceptedPublish,
  false,
  Direct
);
completion_case!(
  completion_direct_accepted_delayed,
  AcceptedPublish,
  true,
  Direct
);
completion_case!(
  completion_direct_rejected_immediate,
  RejectedPublish,
  false,
  Direct
);
completion_case!(
  completion_direct_rejected_delayed,
  RejectedPublish,
  true,
  Direct
);
completion_case!(completion_pooled_eose_delayed, Eose, true, Pooled);
completion_case!(completion_pooled_closed_delayed, Closed, true, Pooled);
completion_case!(
  completion_pooled_accepted_delayed,
  AcceptedPublish,
  true,
  Pooled
);
completion_case!(
  completion_pooled_rejected_delayed,
  RejectedPublish,
  true,
  Pooled
);
completion_case!(
  completion_retry_after_ack_immediate,
  AcceptedPublish,
  false,
  Retry
);
completion_case!(
  completion_retry_after_ack_delayed,
  AcceptedPublish,
  true,
  Retry
);
completion_case!(
  completion_retry_after_rejected_immediate,
  RejectedPublish,
  false,
  Retry
);
completion_case!(
  completion_retry_after_rejected_delayed,
  RejectedPublish,
  true,
  Retry
);
completion_case!(
  completion_explicit_retry_after_accepted_immediate,
  AcceptedPublish,
  false,
  ExplicitRetry
);
completion_case!(
  completion_explicit_retry_after_accepted_delayed,
  AcceptedPublish,
  true,
  ExplicitRetry
);
completion_case!(
  completion_explicit_retry_after_rejected_immediate,
  RejectedPublish,
  false,
  ExplicitRetry
);
completion_case!(
  completion_explicit_retry_after_rejected_delayed,
  RejectedPublish,
  true,
  ExplicitRetry
);

async fn completion_terminal_error(delayed: bool) {
  let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::FailFlush);
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut op = relay.publish_with_timeout(event(), LIMIT).activate();
  assert!(matches!(
    timeout(LIMIT, op.next()).await.unwrap(),
    Some(Err(PublishError::Indeterminate { .. }))
  ));
  if delayed {
    tokio::time::advance(2 * LIMIT).await;
  }
  let next = timeout(LIMIT, op.next()).await.unwrap();
  let repeated = timeout(LIMIT, op.next()).await.unwrap();
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert!(next.is_none(), "terminal error must be final: {next:?}");
  assert!(repeated.is_none());
}

#[tokio::test(start_paused = true)]
async fn completion_unfinished_event_still_times_out() {
  let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::Event);
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut op = relay
    .request_with_timeout(vec![Filter::default()], LIMIT)
    .activate();
  assert!(matches!(
    timeout(LIMIT, op.next()).await.unwrap(),
    Some(Ok(RequestEvent::Event(_)))
  ));
  tokio::time::advance(2 * LIMIT).await;
  assert!(
    matches!(op.next().await, Some(Err(applecider::relay::RelayOperationError::Timeout { duration })) if duration == LIMIT)
  );
  assert!(op.next().await.is_none());
  socket.shutdown();
  driver.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn completion_genuine_timeout_retry_sends_two_events() {
  let commands = Arc::new(Mutex::new(Vec::new()));
  let (socket, driver) = scripted_socket(2 * LIMIT, Reply::AcceptedPublish, Some(commands.clone()));
  let driver = tokio::spawn(driver);
  let lease = socket.lease();
  lease.wait_open().await.unwrap();
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut op = relay
    .publish_with_timeout(event(), LIMIT)
    .retry(1, |error| matches!(error, PublishError::Timeout { .. }))
    .activate();
  for expected in [1, 2] {
    for _ in 0..64 {
      assert!(op.next().now_or_never().is_none());
      tokio::task::yield_now().await;
      if commands
        .lock()
        .unwrap()
        .iter()
        .filter(|frame| frame[0] == "EVENT")
        .count()
        == expected
      {
        break;
      }
    }
    assert_eq!(
      commands
        .lock()
        .unwrap()
        .iter()
        .filter(|frame| frame[0] == "EVENT")
        .count(),
      expected
    );
    tokio::time::advance(LIMIT).await;
  }
  assert!(
    matches!(op.next().await, Some(Err(PublishError::Timeout { duration })) if duration == LIMIT)
  );
  assert!(op.next().await.is_none());
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert_eq!(
    commands
      .lock()
      .unwrap()
      .iter()
      .filter(|frame| frame[0] == "EVENT")
      .count(),
    2
  );
}

#[tokio::test(start_paused = true)]
async fn completion_terminal_error_immediate_eof() {
  completion_terminal_error(false).await;
}

#[tokio::test(start_paused = true)]
async fn completion_terminal_error_delayed_eof() {
  completion_terminal_error(true).await;
}

#[tokio::test(start_paused = true)]
async fn explicit_retry_after_silence_accepts_second_ack_once() {
  let commands = Arc::new(Mutex::new(Vec::new()));
  let (socket, driver) = scripted_socket(
    Duration::ZERO,
    Reply::AckSecondPublish,
    Some(commands.clone()),
  );
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let mut op = relay
    .publish_attempt(event())
    .timeout(LIMIT, PublishError::Timeout { duration: LIMIT })
    .retry(
      1,
      |error| matches!(error, PublishError::Timeout { duration } if *duration == LIMIT),
    )
    .activate();
  assert!(
    timeout(3 * LIMIT, op.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap()
      .accepted
  );
  tokio::time::advance(2 * LIMIT).await;
  assert!(op.next().await.is_none());
  socket.shutdown();
  driver.await.unwrap().unwrap();
  assert_eq!(
    commands
      .lock()
      .unwrap()
      .iter()
      .filter(|cmd| cmd[0] == "EVENT")
      .count(),
    2
  );
}

#[tokio::test(start_paused = true)]
async fn pooled_ack_survives_outer_timeout_and_retry() {
  for retries in [0, 1] {
    for reply in [Reply::AcceptedPublish, Reply::RejectedPublish] {
      completion_reply(reply, true, Path::WrappedPool(retries)).await;
    }
  }
}

#[tokio::test(start_paused = true)]
async fn wrapped_ack_cannot_trigger_timeout_retry() {
  for reply in [Reply::AcceptedPublish, Reply::RejectedPublish] {
    for wrapper in [
      "tap",
      "retry",
      "repeat0",
      "repeat1",
      "nested",
      "unfinished",
      "drop",
    ] {
      let commands = Arc::new(Mutex::new(Vec::new()));
      let (socket, driver) = scripted_socket(Duration::ZERO, reply, Some(commands.clone()));
      let driver = tokio::spawn(driver);
      let relay = Relay::new(Nip01Codec::new(socket.clone()));
      let callbacks = Arc::new(Mutex::new(Vec::new()));
      let (n, c, x) = (callbacks.clone(), callbacks.clone(), callbacks.clone());
      let attempt = relay.publish_attempt(event());
      let wrapped = match wrapper {
        "retry" => attempt.retry(1, |_| false),
        "repeat0" => attempt.repeat(0),
        "repeat1" => attempt.repeat(1),
        _ => {
          let tapped = attempt.tap(
            move |_| n.lock().unwrap().push("next"),
            move || c.lock().unwrap().push("complete"),
            move || x.lock().unwrap().push("cancel"),
          );
          match wrapper {
            "nested" | "drop" => tapped.retry(1, |_| false).repeat(0).timeout(
              3 * LIMIT,
              PublishError::Timeout {
                duration: 3 * LIMIT,
              },
            ),
            "unfinished" => tapped.repeat(1),
            _ => tapped,
          }
        }
      };
      let spec = wrapped.timeout(LIMIT, PublishError::Timeout { duration: LIMIT });
      let calls = Arc::new(Mutex::new(0));
      let count = calls.clone();
      let spec = if wrapper == "unfinished" {
        spec
      } else {
        spec.retry(1, move |error| {
          *count.lock().unwrap() += 1;
          matches!(error, PublishError::Timeout { .. })
        })
      };
      let mut op = spec.activate();
      let writes = if wrapper == "repeat1" { 2 } else { 1 };
      for _ in 0..writes {
        assert_eq!(
          op.next().await.unwrap().unwrap().accepted,
          matches!(reply, Reply::AcceptedPublish)
        );
      }
      let tapped = matches!(wrapper, "tap" | "nested" | "drop" | "unfinished");
      if tapped {
        let observed = callbacks.lock().unwrap().clone();
        assert_eq!(observed, ["next"]);
      }
      tokio::time::advance(2 * LIMIT).await;
      if wrapper == "unfinished" {
        assert!(
          matches!(op.next().await, Some(Err(PublishError::Timeout { duration })) if duration == LIMIT)
        );
      }
      if wrapper != "drop" {
        assert!(op.next().await.is_none(), "{wrapper}");
        assert!(op.next().await.is_none());
      }
      drop(op);
      if tapped {
        let end = if matches!(wrapper, "drop" | "unfinished") {
          "cancel"
        } else {
          "complete"
        };
        assert_eq!(*callbacks.lock().unwrap(), ["next", end]);
      }
      assert_eq!(*calls.lock().unwrap(), 0);
      socket.shutdown();
      driver.await.unwrap().unwrap();
      assert_eq!(
        commands
          .lock()
          .unwrap()
          .iter()
          .filter(|cmd| cmd[0] == "EVENT")
          .count(),
        writes
      );
    }
  }
}

#[tokio::test(start_paused = true)]
async fn live_closed_ends_deadline_but_eose_keeps_it() {
  use applecider::relay::RelayOperationError;
  for reply in [Reply::Eose, Reply::Closed] {
    let (socket, driver) = socket_with_reply(Duration::ZERO, reply);
    let driver = tokio::spawn(driver);
    let relay = Relay::new(Nip01Codec::new(socket.clone()));
    let mut op = relay
      .subscribe(vec![Filter::default()])
      .timeout(LIMIT, RelayOperationError::Timeout { duration: LIMIT })
      .activate();
    let first = op.next().await.unwrap().unwrap();
    assert!(matches!(
      (reply, first),
      (Reply::Closed, SubscriptionEvent::Closed { .. }) | (Reply::Eose, SubscriptionEvent::Eose)
    ));
    tokio::time::advance(2 * LIMIT).await;
    if matches!(reply, Reply::Eose) {
      assert!(
        matches!(op.next().await, Some(Err(RelayOperationError::Timeout { duration })) if duration == LIMIT)
      );
    }
    assert!(op.next().await.is_none());
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn queued_ack_cannot_beat_elapsed_deadline() {
  for (service_timer, elapsed) in [(true, 2 * LIMIT), (false, 2 * LIMIT), (false, LIMIT)] {
    let (socket, driver) = socket_with_reply(Duration::ZERO, Reply::AcceptedPublish);
    let driver = tokio::spawn(driver);
    let mut observer = socket.subscribe();
    observer.wait_open().await.unwrap();
    let relay = Relay::new(Nip01Codec::new(socket.clone()));
    let mut op = relay.publish_with_timeout(event(), LIMIT).activate();
    let start = tokio::time::Instant::now();
    assert!(op.next().now_or_never().is_none());
    assert_eq!(observed_reply(&mut observer).await[0], "OK");
    let resume = async {
      assert!(start.elapsed() >= elapsed);
      op.next().await
    };
    let advance = tokio::time::advance(elapsed);
    let next = if service_timer {
      advance.await;
      resume.await
    } else {
      tokio::join!(biased; advance, resume).1
    };
    assert!(
      matches!(next, Some(Err(PublishError::Timeout { duration })) if duration == LIMIT),
      "{next:?}"
    );
    assert!(op.next().await.is_none());
    socket.shutdown();
    driver.await.unwrap().unwrap();
  }
}

#[derive(Clone, Copy, Debug)]
enum Resume {
  Immediate,
  AfterTimer,
  BeforeTimer,
}

impl Resume {
  const ALL: [Self; 3] = [Self::Immediate, Self::AfterTimer, Self::BeforeTimer];

  async fn next<S: Stream + Unpin>(self, op: &mut S) -> Option<S::Item> {
    match self {
      Self::Immediate => op.next().await,
      Self::AfterTimer => {
        tokio::time::advance(2 * LIMIT).await;
        op.next().await
      }
      Self::BeforeTimer => {
        let start = tokio::time::Instant::now();
        tokio::join!(biased; tokio::time::advance(2 * LIMIT), async {
          assert!(start.elapsed() >= 2 * LIMIT);
          op.next().await
        })
        .1
      }
    }
  }
}

#[tokio::test(start_paused = true)]
async fn retained_condition_cannot_publish_after_ack_or_cancellation() {
  for reply in [Reply::AcceptedPublish, Reply::RejectedPublish] {
    for cancel in [false, true] {
      for attach_early in [false, true] {
        let commands = Arc::new(Mutex::new(Vec::new()));
        let (socket, driver) = scripted_socket(Duration::ZERO, reply, Some(commands.clone()));
        let driver = tokio::spawn(driver);
        let relay = Relay::new(Nip01Codec::new(socket.clone()));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let mut op = relay
          .publish_attempt(event())
          .complete_when(move |mut view| {
            // A condition can poll before downstream or hand its view to a
            // worker that first polls after the operation has gone away.
            if attach_early {
              assert!(view.next().now_or_never().is_none());
            }
            tx.send(view).unwrap();
            futures_util::stream::pending::<Result<(), _>>()
          })
          .activate();
        assert!(op.next().now_or_never().is_none());
        let mut observer = rx.try_recv().unwrap();
        if !cancel {
          let ack = timeout(LIMIT, op.next()).await.unwrap().unwrap().unwrap();
          assert_eq!(ack.accepted, matches!(reply, Reply::AcceptedPublish));
        }
        drop(op);
        let seen = timeout(LIMIT, observer.next()).await.unwrap();
        socket.shutdown();
        driver.await.unwrap().unwrap();
        let writes = commands
          .lock()
          .unwrap()
          .iter()
          .filter(|c| c[0] == "EVENT")
          .count();
        assert_eq!(
          writes,
          usize::from(!cancel),
          "{reply:?} cancel={cancel} attach_early={attach_early}"
        );
        if attach_early && !cancel {
          assert_eq!(
            seen.unwrap().unwrap().accepted,
            matches!(reply, Reply::AcceptedPublish)
          );
          assert!(timeout(LIMIT, observer.next()).await.unwrap().is_none());
        } else {
          assert!(seen.is_none(), "{seen:?}");
        }
      }
    }
  }
}

#[tokio::test(start_paused = true)]
async fn observed_publication_repeats_only_after_successful_callbacks() {
  use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

  for fail in ["never", "ack", "complete"] {
    let commands = Arc::new(Mutex::new(Vec::new()));
    let (socket, driver) = scripted_socket(
      Duration::ZERO,
      Reply::AcceptedPublish,
      Some(commands.clone()),
    );
    let driver = tokio::spawn(driver);
    let relay = Relay::new(Nip01Codec::new(socket.clone()));
    let starts = Arc::new(AtomicUsize::new(0));
    let count = starts.clone();
    let acks = Arc::new(AtomicUsize::new(0));
    let hits = acks.clone();
    let mut op = relay
      .publish_attempt(event())
      .tap(
        move |ack| {
          assert!(ack.as_ref().unwrap().accepted);
          if hits.fetch_add(1, SeqCst) == 0 && fail == "ack" {
            std::panic::panic_any(fail);
          }
        },
        move || {
          if fail == "complete" {
            std::panic::panic_any(fail);
          }
        },
        || {},
      )
      .complete_when(move |_| {
        count.fetch_add(1, SeqCst);
        futures_util::stream::pending::<Result<(), _>>()
      })
      .repeat(1)
      .activate();
    if fail == "complete" {
      let ack = timeout(LIMIT, op.next()).await.unwrap().unwrap().unwrap();
      assert!(ack.accepted);
    }
    let result = timeout(LIMIT, tokio::spawn(op.collect::<Vec<_>>()))
      .await
      .unwrap();
    socket.shutdown();
    driver.await.unwrap().unwrap();

    let expected = if fail == "never" { 2 } else { 1 };
    let writes = commands
      .lock()
      .unwrap()
      .iter()
      .filter(|c| c[0] == "EVENT")
      .count();
    assert_eq!(writes, expected, "{fail}");
    assert_eq!(starts.load(SeqCst), expected);
    assert_eq!(acks.load(SeqCst), expected);
    if fail == "never" {
      let replies = result.unwrap();
      assert_eq!(replies.len(), 2);
      assert!(replies.into_iter().all(|reply| reply.unwrap().accepted));
    } else {
      let panic = result.unwrap_err().into_panic();
      assert_eq!(panic.downcast_ref::<&str>(), Some(&fail));
    }
  }
}

#[tokio::test(start_paused = true)]
async fn observed_publication_never_retries_after_last_ack() {
  use applecider::streams::ShareError;
  use std::sync::atomic::{AtomicUsize, Ordering};

  for reply in [Reply::AcceptedPublish, Reply::RejectedPublish] {
    for condition in ["empty", "pending", "observe", "signal", "unfinished"] {
      for resume in Resume::ALL {
        let commands = Arc::new(Mutex::new(Vec::new()));
        let (socket, driver) = scripted_socket(Duration::ZERO, reply, Some(commands.clone()));
        let driver = tokio::spawn(driver);
        let relay = Relay::new(Nip01Codec::new(socket.clone()));
        let attempt = relay.publish_attempt(event());
        let signals = Arc::new(AtomicUsize::new(0));
        let hits = signals.clone();
        let observed = match condition {
          "empty" => attempt.complete_when(|_| futures_util::stream::empty::<Result<(), _>>()),
          "pending" => attempt.complete_when(|_| futures_util::stream::pending::<Result<(), _>>()),
          "observe" => attempt.complete_when(|view| view.map(|item| item.map(|_| ()))),
          "signal" => attempt.repeat(1).complete_when(move |view| {
            let hits = hits.clone();
            view.skip(1).map(move |item| {
              item.map(|_| {
                hits.fetch_add(1, Ordering::SeqCst);
              })
            })
          }),
          _ => attempt
            .repeat(1)
            .complete_when(|_| futures_util::stream::pending::<Result<(), _>>()),
        };
        let timed = observed.timeout(
          LIMIT,
          ShareError::Source(PublishError::Timeout { duration: LIMIT }),
        );
        let retries = Arc::new(AtomicUsize::new(0));
        let calls = retries.clone();
        let unfinished = condition == "unfinished" && !matches!(resume, Resume::Immediate);
        let mut op = if unfinished {
          timed
        } else {
          timed.retry(1, move |error| {
            calls.fetch_add(1, Ordering::SeqCst);
            matches!(error, ShareError::Source(PublishError::Timeout { .. }))
          })
        }
        .activate();
        let expected = if condition == "signal" || condition == "unfinished" && !unfinished {
          2
        } else {
          1
        };
        for _ in 0..expected {
          assert_eq!(
            op.next().await.unwrap().unwrap().accepted,
            matches!(reply, Reply::AcceptedPublish)
          );
        }
        assert_eq!(
          signals.load(Ordering::SeqCst),
          usize::from(condition == "signal")
        );
        let next = resume.next(&mut op).await;
        if unfinished {
          assert!(
            matches!(next, Some(Err(ShareError::Source(PublishError::Timeout { duration }))) if duration == LIMIT)
          );
        } else {
          assert!(next.is_none(), "{condition} {resume:?} {next:?}");
        }
        assert!(op.next().await.is_none());
        assert_eq!(retries.load(Ordering::SeqCst), 0);
        socket.shutdown();
        driver.await.unwrap().unwrap();
        let writes = commands
          .lock()
          .unwrap()
          .iter()
          .filter(|cmd| cmd[0] == "EVENT")
          .count();
        // A shared source can start the repeat before downstream resumes.
        if unfinished {
          assert!((1..=2).contains(&writes));
        } else {
          assert_eq!(writes, expected);
        }
      }
    }
  }
}

fn members(closed: bool) -> applecider::streams::OperationSpec<Vec<RelayIdentity>, (), ()> {
  applecider::streams::OperationSpec::new(move || {
    let first =
      futures_util::stream::iter([Ok(vec![RelayIdentity::try_new("wss://a.example").unwrap()])]);
    if closed {
      Ok(((), Box::pin(first)))
    } else {
      Ok(((), Box::pin(first.chain(futures_util::stream::pending()))))
    }
  })
}

#[tokio::test(start_paused = true)]
async fn repeat_checks_observer_failure_after_ack() {
  use applecider::streams::ShareError;
  use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
  for fail in [false, true] {
    for resume in Resume::ALL {
      let commands = Arc::new(Mutex::new(Vec::new()));
      let (socket, driver) = scripted_socket(
        Duration::ZERO,
        Reply::AcceptedPublish,
        Some(commands.clone()),
      );
      let driver = tokio::spawn(driver);
      let relay = Relay::new(Nip01Codec::new(socket.clone()));
      let calls = Arc::new(AtomicUsize::new(0));
      let retries = calls.clone();
      let done = Arc::new(AtomicUsize::new(0));
      let hits = done.clone();
      let mut op = relay
        .publish_attempt(event())
        .tap(
          |_| {},
          move || {
            if hits.fetch_add(1, SeqCst) == 0 && fail {
              panic!("first EOF");
            }
          },
          || {},
        )
        .complete_when(|_| futures_util::stream::pending::<Result<(), _>>())
        .repeat(1)
        .timeout(
          LIMIT,
          ShareError::Source(PublishError::Timeout { duration: LIMIT }),
        )
        .retry(1, move |error| {
          calls.fetch_add(1, SeqCst);
          matches!(error, ShareError::Source(PublishError::Timeout { .. }))
        })
        .activate();
      assert!(
        timeout(LIMIT, op.next())
          .await
          .unwrap()
          .unwrap()
          .unwrap()
          .accepted
      );
      assert_eq!(done.load(SeqCst), 1);

      let result = timeout(
        3 * LIMIT,
        tokio::spawn(async move { resume.next(&mut op).await }),
      )
      .await
      .unwrap();
      socket.shutdown();
      driver.await.unwrap().unwrap();
      let count = commands
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c[0] == "EVENT")
        .count();
      let observed = (count, retries.load(SeqCst));
      if fail {
        assert_eq!(observed, (1, 0), "{resume:?} {result:?}");
        assert_eq!(
          result.unwrap_err().into_panic().downcast_ref::<&str>(),
          Some(&"first EOF")
        );
        assert_eq!(done.load(SeqCst), 1);
      } else {
        // A healthy repeat is unfinished. Only a real deadline may invoke retry.
        assert_eq!(
          observed,
          (2, usize::from(!matches!(resume, Resume::Immediate))),
          "{resume:?}"
        );
        assert!(result.unwrap().unwrap().unwrap().accepted);
      }
    }
  }
}

#[tokio::test(start_paused = true)]
async fn membership_task_failure_after_ack_cannot_republish() {
  use applecider::relay::{DynamicRelayGroup, GroupConfig, GroupOperationError};
  use applecider::streams::OperationSpec;
  use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

  #[derive(Clone, Copy, Debug, PartialEq)]
  enum Failure {
    Membership,
    Share,
    Publication,
  }
  for (observed, failure) in [
    (false, Failure::Membership),
    (true, Failure::Membership),
    (false, Failure::Share),
    (true, Failure::Publication),
  ] {
    for resume in Resume::ALL {
      let commands = Arc::new(Mutex::new(Vec::new()));
      let (pool, driver) = RelayPool::new(
        CountingFactory {
          reply: Reply::AcceptedPublish,
          commands: commands.clone(),
        },
        PoolConfig::default().with_operation_capacity(1),
      )
      .unwrap();
      let driver = tokio::spawn(driver);
      let finish = Arc::new(tokio::sync::Notify::new());
      let release = finish.clone();
      let membership = OperationSpec::<_, (), ()>::new(move || {
        let end = release.clone();
        Ok((
          (),
          Box::pin(async_stream::stream! {
            yield Ok(vec![RelayIdentity::try_new("wss://a.example").unwrap()]);
            end.notified().await;
          }),
        ))
      })
      .tap(
        |_| {},
        move || {
          if failure == Failure::Membership {
            panic!("membership EOF panic")
          }
        },
        || {},
      )
      .complete_when(|_| futures_util::stream::pending::<Result<(), _>>())
      .tap(
        |_| {},
        move || {
          // A successful observer can still be followed by a failed share task.
          if failure == Failure::Share {
            panic!("share EOF panic")
          }
        },
        || {},
      );
      let group = DynamicRelayGroup::new(pool.clone(), membership, GroupConfig::default());
      let calls = Arc::new(AtomicUsize::new(0));
      let retries = calls.clone();
      let publication = group.publish(event());
      let ended = Arc::new(tokio::sync::Notify::new());
      let signal = ended.clone();
      let mut op: applecider::streams::BoxStream<bool> = if observed {
        use applecider::streams::ShareError;
        Box::pin(
          publication
            .tap(
              |_| {},
              move || {
                if failure == Failure::Publication {
                  signal.notify_one();
                  panic!("publication EOF panic")
                }
              },
              || {},
            )
            .complete_when(|_| futures_util::stream::pending::<Result<(), _>>())
            .timeout(
              LIMIT,
              ShareError::Source(GroupOperationError::Timeout { duration: LIMIT }),
            )
            .retry(1, move |error| {
              retries.fetch_add(1, SeqCst);
              matches!(
                error,
                ShareError::Source(GroupOperationError::Timeout { .. })
              )
            })
            .activate()
            .map(|item| item.unwrap().outcome.unwrap().accepted),
        )
      } else {
        Box::pin(
          publication
            .timeout(LIMIT, GroupOperationError::Timeout { duration: LIMIT })
            .retry(1, move |error| {
              retries.fetch_add(1, SeqCst);
              matches!(error, GroupOperationError::Timeout { .. })
            })
            .activate()
            .map(|item| item.unwrap().outcome.unwrap().accepted),
        )
      };
      assert_eq!(op.next().await, Some(true));
      finish.notify_one();
      if failure == Failure::Publication {
        timeout(LIMIT, ended.notified()).await.unwrap();
      } else {
        // Drain both source tasks before crossing the deadline.
        tokio::time::sleep(Duration::from_millis(1)).await;
      }
      let result = timeout(
        3 * LIMIT,
        tokio::spawn(async move { resume.next(&mut op).await }),
      )
      .await
      .unwrap();
      pool.shutdown();
      driver.await.unwrap().unwrap();
      let writes = commands
        .lock()
        .unwrap()
        .iter()
        .filter(|cmd| cmd[0] == "EVENT")
        .count();
      assert_eq!(
        (writes, calls.load(SeqCst)),
        (1, 0),
        "observed={observed} {failure:?} {resume:?} {result:?}"
      );
      assert_eq!(
        result.unwrap_err().into_panic().downcast_ref::<&str>(),
        Some(if failure == Failure::Publication {
          &"publication EOF panic"
        } else {
          &"shared source task exited without a terminal result"
        })
      );
    }
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ack_deadline_during_membership_unwind_cannot_retry() {
  use applecider::relay::{DynamicRelayGroup, GroupConfig, GroupOperationError};
  use applecider::streams::OperationSpec;
  use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    mpsc,
  };

  let commands = Arc::new(Mutex::new(Vec::new()));
  let (pool, driver) = RelayPool::new(
    CountingFactory {
      reply: Reply::AcceptedPublish,
      commands: commands.clone(),
    },
    PoolConfig::default().with_operation_capacity(1),
  )
  .unwrap();
  let driver = tokio::spawn(driver);
  let finish = Arc::new(tokio::sync::Notify::new());
  let release = finish.clone();
  let (entered, unwinding) = mpsc::channel();
  let (resume, wait) = mpsc::channel();
  let wait = Mutex::new(wait);
  let membership = OperationSpec::<_, (), ()>::new(move || {
    let end = release.clone();
    Ok((
      (),
      Box::pin(async_stream::stream! {
        yield Ok(vec![RelayIdentity::try_new("wss://a.example").unwrap()]);
        end.notified().await;
      }),
    ))
  })
  .tap(|_| {}, || panic!("membership EOF panic"), || {})
  .complete_when(|_| futures_util::stream::pending::<Result<(), _>>())
  .tap(
    |_| {},
    || {},
    move || {
      // Freeze the shared task between joining the failed observer and recording
      // its own failure. Never panic in this callback during unwinding.
      if std::thread::panicking() {
        let _ = entered.send(());
        let _ = wait.lock().unwrap().recv_timeout(4 * LIMIT);
      }
    },
  );
  let group = DynamicRelayGroup::new(pool.clone(), membership, GroupConfig::default());
  let calls = Arc::new(AtomicUsize::new(0));
  let retries = calls.clone();
  let mut op = group
    .publish(event())
    .timeout(LIMIT, GroupOperationError::Timeout { duration: LIMIT })
    .retry(1, move |_| {
      retries.fetch_add(1, SeqCst);
      true
    })
    .activate();
  assert!(
    timeout(LIMIT, op.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap()
      .outcome
      .unwrap()
      .accepted
  );
  finish.notify_one();
  unwinding.recv_timeout(LIMIT).unwrap();
  // The test thread owns downstream. Cross the deadline with the worker gated.
  std::thread::sleep(LIMIT);
  let result = std::panic::AssertUnwindSafe(op.next())
    .catch_unwind()
    .now_or_never();
  resume.send(()).unwrap();
  drop(op);
  pool.shutdown();
  timeout(LIMIT, driver).await.unwrap().unwrap().unwrap();
  assert_eq!(calls.load(SeqCst), 0);
  assert_eq!(
    commands
      .lock()
      .unwrap()
      .iter()
      .filter(|cmd| cmd[0] == "EVENT")
      .count(),
    1
  );
  assert_eq!(
    result.unwrap().unwrap_err().downcast_ref::<&str>(),
    Some(&"shared source task exited without a terminal result")
  );
}

#[tokio::test(start_paused = true)]
async fn group_publication_ends_only_after_final_member_and_membership_eof() {
  use applecider::relay::{DynamicRelayGroup, GroupConfig, GroupOperationError, RelayGroup};
  for reply in [Reply::AcceptedPublish, Reply::RejectedPublish] {
    for case in ["one", "two", "partial", "closed", "open"] {
      for resume in Resume::ALL {
        let commands = Arc::new(Mutex::new(Vec::new()));
        let (pool, driver) = RelayPool::new(
          CountingFactory {
            reply,
            commands: commands.clone(),
          },
          PoolConfig::default().with_operation_capacity(1),
        )
        .unwrap();
        let driver = tokio::spawn(driver);
        let count = if matches!(case, "two" | "partial") {
          2
        } else {
          1
        };
        if matches!(case, "open" | "closed") {
          let group = DynamicRelayGroup::new(
            pool.clone(),
            members(case == "closed"),
            GroupConfig::default(),
          );
          let mut op = group
            .publish(event())
            .timeout(LIMIT, GroupOperationError::Timeout { duration: LIMIT })
            .activate();
          assert_eq!(
            op.next().await.unwrap().unwrap().outcome.unwrap().accepted,
            matches!(reply, Reply::AcceptedPublish)
          );
          let next = resume.next(&mut op).await;
          if case == "open" {
            assert!(
              matches!(next, Some(Err(GroupOperationError::Timeout {duration})) if duration == LIMIT)
            );
          } else {
            assert!(next.is_none(), "{resume:?} {next:?}");
          }
          assert!(op.next().await.is_none());
        } else {
          let group = RelayGroup::new(
            pool.clone(),
            ["wss://a.example", "wss://b.example"]
              .into_iter()
              .take(count)
              .map(|s| RelayIdentity::try_new(s).unwrap()),
          )
          .unwrap();
          let partial = case == "partial" && !matches!(resume, Resume::Immediate);
          let timed = group
            .publish(event())
            .timeout(LIMIT, GroupOperationError::Timeout { duration: LIMIT });
          let mut op = if partial {
            timed
          } else {
            timed.retry(1, |_| panic!("unexpected retry predicate"))
          }
          .activate();
          let mut seen = std::collections::BTreeSet::new();
          for _ in 0..if partial { 1 } else { count } {
            let item = op.next().await.unwrap().unwrap();
            assert!(seen.insert(item.relay));
            assert_eq!(
              item.outcome.unwrap().accepted,
              matches!(reply, Reply::AcceptedPublish)
            );
          }
          let next = resume.next(&mut op).await;
          if partial {
            assert!(
              matches!(next, Some(Err(GroupOperationError::Timeout {duration})) if duration == LIMIT)
            );
          } else {
            assert!(next.is_none(), "{case} {resume:?} {next:?}");
          }
          assert!(op.next().await.is_none());
        }
        pool.shutdown();
        driver.await.unwrap().unwrap();
        assert_eq!(
          commands
            .lock()
            .unwrap()
            .iter()
            .filter(|cmd| cmd[0] == "EVENT")
            .count(),
          count
        );
      }
    }
  }
}

#[tokio::test(start_paused = true)]
async fn group_live_closed_ends_but_eose_keeps_deadline() {
  use applecider::relay::{DynamicRelayGroup, GroupConfig, GroupOperationError, RelayGroup};
  async fn check<E, M>(
    spec: applecider::streams::OperationSpec<
      applecider::relay::RelayTagged<SubscriptionEvent, E>,
      GroupOperationError<M>,
      (),
    >,
    reply: Reply,
    resume: Resume,
  ) where
    E: std::fmt::Debug + Send + 'static,
    M: std::fmt::Debug + Clone + Send + 'static,
  {
    let mut op = spec
      .timeout(LIMIT, GroupOperationError::Timeout { duration: LIMIT })
      .activate();
    let first = op.next().await.unwrap().unwrap().outcome.unwrap();
    assert!(matches!(
      (reply, first),
      (Reply::Eose, SubscriptionEvent::Eose) | (Reply::Closed, SubscriptionEvent::Closed { .. })
    ));
    let next = resume.next(&mut op).await;
    if matches!(reply, Reply::Closed) {
      assert!(next.is_none(), "{resume:?} {next:?}");
    } else {
      assert!(
        matches!(next, Some(Err(GroupOperationError::Timeout {duration})) if duration == LIMIT)
      );
    }
    assert!(op.next().await.is_none());
  }

  for reply in [Reply::Eose, Reply::Closed] {
    for resume in Resume::ALL {
      let commands = Arc::new(Mutex::new(Vec::new()));
      let (pool, driver) = RelayPool::new(
        CountingFactory { reply, commands },
        PoolConfig::default().with_operation_capacity(1),
      )
      .unwrap();
      let driver = tokio::spawn(driver);
      let fixed = RelayGroup::new(
        pool.clone(),
        [RelayIdentity::try_new("wss://a.example").unwrap()],
      )
      .unwrap();
      let dynamic = DynamicRelayGroup::new(pool.clone(), members(true), GroupConfig::default());
      check(fixed.subscribe(vec![Filter::default()]), reply, resume).await;
      check(dynamic.subscribe(vec![Filter::default()]), reply, resume).await;
      pool.shutdown();
      driver.await.unwrap().unwrap();
    }
  }
}
// Paused, single-thread runtime. After notify, the worker finishes unwinding
// before the test can resume. Downstream has received no delivery yet.
async fn check_first_delivery(callback: Option<&'static str>, late: bool, wrapped: bool) {
  use applecider::streams::ShareError;
  use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

  let reply = if callback.is_some() {
    Reply::AcceptedPublish
  } else {
    Reply::AckSecondPublish
  };
  let commands = Arc::new(Mutex::new(Vec::new()));
  let (socket, driver) = scripted_socket(Duration::ZERO, reply, Some(commands.clone()));
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let callback_done = Arc::new(tokio::sync::Notify::new());
  let signalled = callback_done.clone();
  let hits = Arc::new(AtomicUsize::new(0));
  let observed = hits.clone();
  let fail_once = move |stage| {
    if callback == Some(stage) && observed.fetch_add(1, SeqCst) == 0 {
      signalled.notify_one();
      std::panic::panic_any(stage);
    }
  };
  let fail_ack = fail_once.clone();
  let calls = Arc::new(AtomicUsize::new(0));
  let retries = calls.clone();
  let attempt = relay
    .publish_attempt(event())
    .tap(
      move |ack| {
        assert!(ack.as_ref().unwrap().accepted);
        fail_ack("ACK");
      },
      move || fail_once("EOF"),
      || {},
    )
    .complete_when(|_| futures_util::stream::pending::<Result<(), _>>());
  let attempt = if wrapped {
    attempt
      .tap(|_| {}, || {}, || {})
      .retry(1, |_| false)
      .repeat(0)
  } else {
    attempt
  };
  let mut op = attempt
    .timeout(
      LIMIT,
      ShareError::Source(PublishError::Timeout { duration: LIMIT }),
    )
    .retry(1, move |error| {
      retries.fetch_add(1, SeqCst);
      matches!(error, ShareError::Source(PublishError::Timeout { .. }))
    })
    .activate();
  assert!(op.next().now_or_never().is_none());
  if callback.is_some() {
    timeout(LIMIT, callback_done.notified()).await.unwrap();
    assert_eq!(hits.load(SeqCst), 1);
    if late {
      tokio::time::advance(2 * LIMIT).await;
    }
  }
  let result = timeout(3 * LIMIT, tokio::spawn(op.collect::<Vec<_>>()))
    .await
    .unwrap();
  socket.shutdown();
  driver.await.unwrap().unwrap();
  let writes = commands
    .lock()
    .unwrap()
    .iter()
    .filter(|cmd| cmd[0] == "EVENT")
    .count();
  let retries = calls.load(SeqCst);
  if let Some(stage) = callback {
    assert_eq!((writes, retries), (1, 0));
    assert_eq!(
      result.unwrap_err().into_panic().downcast_ref::<&str>(),
      Some(&stage)
    );
  } else {
    assert_eq!((writes, retries), (2, 1));
    let acks = result.unwrap();
    assert_eq!(acks.len(), 1);
    assert!(acks[0].as_ref().unwrap().accepted);
  }
}

#[tokio::test(start_paused = true)]
async fn first_delivery_after_ack_panic_across_deadline() {
  check_first_delivery(Some("ACK"), true, false).await;
}

#[tokio::test(start_paused = true)]
async fn first_delivery_after_eof_panic_across_deadline() {
  check_first_delivery(Some("EOF"), true, false).await;
}

#[tokio::test(start_paused = true)]
async fn first_delivery_after_panic_before_deadline() {
  check_first_delivery(Some("ACK"), false, false).await;
  check_first_delivery(Some("EOF"), false, false).await;
}

#[tokio::test(start_paused = true)]
async fn first_delivery_after_genuine_silence() {
  check_first_delivery(None, false, true).await;
}

#[tokio::test(start_paused = true)]
async fn first_delivery_panic_survives_intervening_operators() {
  check_first_delivery(Some("ACK"), true, true).await;
  check_first_delivery(Some("EOF"), true, true).await;
}

#[tokio::test(start_paused = true)]
async fn nested_observer_failure_before_first_delivery_cannot_republish() {
  use applecider::streams::ShareError;
  use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    mpsc,
  };

  let commands = Arc::new(Mutex::new(Vec::new()));
  let (socket, driver) = scripted_socket(
    Duration::ZERO,
    Reply::AcceptedPublish,
    Some(commands.clone()),
  );
  let driver = tokio::spawn(driver);
  let relay = Relay::new(Nip01Codec::new(socket.clone()));
  let (entered, unwinding) = mpsc::channel();
  let (resume, wait) = mpsc::channel();
  let wait = Mutex::new(wait);
  let calls = Arc::new(AtomicUsize::new(0));
  let retries = calls.clone();
  let hits = Arc::new(AtomicUsize::new(0));
  let observed = hits.clone();
  let mut op = relay
    .publish_attempt(event())
    .tap(
      move |ack| {
        assert!(ack.as_ref().unwrap().accepted);
        if observed.fetch_add(1, SeqCst) == 0 {
          panic!("first ACK");
        }
      },
      || {},
      || {},
    )
    .complete_when(|_| futures_util::stream::pending::<Result<(), _>>())
    .tap(
      |_| {},
      || {},
      move || {
        // Inner join consumed the failure. Outer worker is still unwinding.
        if std::thread::panicking() {
          let _ = entered.send(());
          let _ = wait.lock().unwrap().recv_timeout(4 * LIMIT);
        }
      },
    )
    .complete_when(|_| futures_util::stream::pending::<Result<(), _>>())
    .timeout(
      LIMIT,
      ShareError::Source(ShareError::Source(PublishError::Timeout {
        duration: LIMIT,
      })),
    )
    .retry(1, move |error| {
      retries.fetch_add(1, SeqCst);
      matches!(
        error,
        ShareError::Source(ShareError::Source(PublishError::Timeout { .. }))
      )
    })
    .activate();
  let started = tokio::time::Instant::now();
  assert!(op.next().now_or_never().is_none());

  // Poll downstream off-thread while the only runtime worker is gated.
  let runtime = tokio::runtime::Handle::current();
  let (done, result) = tokio::sync::oneshot::channel();
  let reader = std::thread::spawn(move || {
    unwinding.recv_timeout(LIMIT).unwrap();
    let _guard = runtime.enter();
    let _ = tokio::time::advance(2 * LIMIT).now_or_never();
    assert!(started.elapsed() >= 2 * LIMIT);
    let first = std::panic::AssertUnwindSafe(op.next())
      .catch_unwind()
      .now_or_never();
    resume.send(()).unwrap();
    assert!(done.send((op, first)).is_ok());
  });
  let (mut op, first) = result.await.unwrap();
  reader.join().unwrap();
  // If the deadline incorrectly retried, let the second publication finish.
  let result = match first {
    Some(result) => result,
    None => timeout(
      LIMIT,
      std::panic::AssertUnwindSafe(op.next()).catch_unwind(),
    )
    .await
    .unwrap(),
  };
  drop(op);
  socket.shutdown();
  driver.await.unwrap().unwrap();
  let writes = commands
    .lock()
    .unwrap()
    .iter()
    .filter(|cmd| cmd[0] == "EVENT")
    .count();
  let retries = calls.load(SeqCst);
  let acks = hits.load(SeqCst);
  assert_eq!((writes, acks, retries), (1, 1, 0));
  assert_eq!(
    result.unwrap_err().downcast_ref::<&str>(),
    Some(&"shared source task exited without a terminal result")
  );
}
