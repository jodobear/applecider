//! One in-memory socket, one bounded broadcast queue and independent live operations.
//! Compare per-view decoding with two ways to share a decoded reply.

#[path = "managed.rs"]
mod managed;

use super::{
  compare,
  fixtures::{self, ALICE, LOW_42, NOW},
};
use applecider::{
  Event, Filter, Source, VerifiedEvent,
  relay::{
    ClientMessage, Nip01Codec, RawRelaySocket, Relay, RelayCapabilities, RelayEvent, RelayIdentity,
    RelayMessage, RelayOperationError, ReqAdmissionError, ReqMode, SubscriptionEvent,
    TypedRelaySocket, decode_client_message, decode_relay_message,
  },
  store::EventStore,
  streams::{BoxStream, Duplex, SendError, Sender, StreamError},
  transport::{ConnectionEvent, ManagedSocket, ManagedSocketEvent as Parent, SocketFrame},
};
use futures_util::{FutureExt, StreamExt, future::BoxFuture};
use std::{
  hint::black_box,
  sync::{Arc, Mutex, OnceLock},
  time::Instant,
};
use tokio::sync::broadcast;
use tokio_stream::wrappers::{BroadcastStream, errors::BroadcastStreamRecvError};

const CAPACITY: usize = 64;
type Ids = Arc<Mutex<Vec<String>>>;
type Reply = RelayEvent<Parent>;

fn lag(error: BroadcastStreamRecvError) -> Parent {
  let BroadcastStreamRecvError::Lagged(missed) = error;
  Parent::Delivery(StreamError::Lagged { missed })
}

// Capture generated subscription IDs during setup. The real codec splits and
// decodes each incoming frame independently for every subscriber.
#[derive(Clone)]
struct RawSocket {
  frames: broadcast::Sender<Parent>,
  ids: Ids,
  cleanup: Option<Ids>,
}

impl Source for RawSocket {
  type Event = Parent;

  fn events(&self) -> BoxStream<Parent> {
    Box::pin(BroadcastStream::new(self.frames.subscribe()).map(|event| event.unwrap_or_else(lag)))
  }
}

impl Sender for RawSocket {
  type Outbound = SocketFrame;

  fn send(&self, frame: SocketFrame) -> BoxFuture<'static, Result<(), SendError>> {
    let SocketFrame::Text(raw) = frame else {
      panic!("expected text")
    };
    let ClientMessage::Req { id, .. } = decode_client_message(&raw).unwrap() else {
      panic!("expected REQ")
    };
    self.ids.lock().unwrap().push(id);
    Box::pin(async { Ok(()) })
  }

  fn send_scoped(
    &self,
    frame: SocketFrame,
    mut cleanup: applecider::streams::SendCleanup,
  ) -> BoxFuture<'static, Result<applecider::streams::SendCleanup, SendError>> {
    cleanup.arm();
    let send = self.send(frame);
    Box::pin(async move {
      send.await?;
      Ok(cleanup)
    })
  }

  fn try_send(&self, frame: SocketFrame) -> Result<(), SendError> {
    if let Some(cleanup) = &self.cleanup {
      let SocketFrame::Text(text) = frame else {
        panic!("expected text")
      };
      cleanup.lock().unwrap().push(text);
      return Err(SendError::Stopped);
    }
    Ok(()) // No peer to notify on CLOSE.
  }
}

impl Duplex for RawSocket {
  fn shutdown(&self) {}
}

impl RawRelaySocket for RawSocket {
  type ParentEvent = Parent;

  fn send_frame(
    &self,
    frame: SocketFrame,
  ) -> BoxFuture<'static, Result<(), applecider::relay::RelaySendError<Self::ParentEvent>>> {
    let send = self.send(frame);
    Box::pin(async move {
      send
        .await
        .map_err(applecider::relay::RelaySendError::Unsent)
    })
  }

  fn split_event(event: Parent) -> Result<SocketFrame, Parent> {
    ManagedSocket::split_event(event)
  }
}

#[derive(Clone)]
struct DecodedSocket<const ROUTE: bool> {
  replies: broadcast::Sender<Arc<Reply>>,
  ids: Ids,
  subscription: Arc<OnceLock<String>>,
}

impl<const ROUTE: bool> TypedRelaySocket for DecodedSocket<ROUTE> {
  type ParentEvent = Parent;

  fn operation_socket(&self) -> Self {
    Self {
      subscription: Arc::default(),
      ..self.clone()
    }
  }

  fn relay_events(&self) -> BoxStream<Reply> {
    // The view registers before send_req supplies the ID. Keep decode errors
    // visible so Relay can check which subscription a malformed EVENT belongs to.
    let subscription = self.subscription.clone();
    Box::pin(
      BroadcastStream::new(self.replies.subscribe()).filter_map(move |item| {
        let reply = match item {
          Err(error) => Some(RelayEvent::Parent(lag(error))),
          Ok(message) => match message.as_ref() {
            RelayEvent::Message(
              RelayMessage::Event { id, .. }
              | RelayMessage::Eose { id }
              | RelayMessage::Closed { id, .. },
            ) if ROUTE && subscription.get().is_some_and(|own| own != id) => None,
            _ => Some(Arc::unwrap_or_clone(message)),
          },
        };
        std::future::ready(reply)
      }),
    )
  }

  fn send_req(
    &self,
    id: String,
    _: Vec<Filter>,
    _: ReqMode,
    mut cleanup: applecider::streams::SendCleanup,
  ) -> BoxFuture<'static, Result<applecider::streams::SendCleanup, ReqAdmissionError>> {
    cleanup.arm();
    self.subscription.set(id.clone()).unwrap();
    self.ids.lock().unwrap().push(id);
    Box::pin(async move { Ok(cleanup) })
  }

  fn close_req(&self, _: String) -> Result<(), SendError> {
    Ok(())
  }

  fn send_event(
    &self,
    _: Event,
  ) -> BoxFuture<'static, Result<(), applecider::relay::RelaySendError<Self::ParentEvent>>> {
    unreachable!("subscription benchmark")
  }

  fn capabilities(&self) -> RelayCapabilities {
    RelayCapabilities::WIRE
  }

  fn shutdown(&self) {}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
  Profile,
  Tags64,
  Eose,
  Malformed,
  Verified,
}

const CASES: [Case; 5] = [
  Case::Profile,
  Case::Tags64,
  Case::Eose,
  Case::Malformed,
  Case::Verified,
];

fn per_view(case: Case, views: usize, frames: usize) -> f64 {
  let ids = Ids::default();
  let (tx, _) = broadcast::channel(CAPACITY);
  let socket = Nip01Codec::new(RawSocket {
    frames: tx.clone(),
    cleanup: None,
    ids: ids.clone(),
  });
  run(socket, ids, case, views, frames, |raw| {
    tx.send(Parent::Connection(ConnectionEvent::Frame {
      frame: Arc::new(SocketFrame::Text(raw)),
    }))
    .unwrap();
  })
}

fn shared<const ROUTE: bool>(case: Case, views: usize, frames: usize) -> f64 {
  let ids = Ids::default();
  let (tx, _) = broadcast::channel(CAPACITY);
  let socket = DecodedSocket::<ROUTE> {
    replies: tx.clone(),
    ids: ids.clone(),
    subscription: Arc::default(),
  };
  run(socket, ids, case, views, frames, |raw| {
    let reply = match decode_relay_message(&raw) {
      Ok(message) => RelayEvent::Message(message),
      Err(error) => RelayEvent::DecodeError(error),
    };
    tx.send(Arc::new(reply)).unwrap();
  })
}

fn run(
  socket: impl TypedRelaySocket<ParentEvent = Parent>,
  ids: Ids,
  case: Case,
  subscribers: usize,
  frames: usize,
  send: impl Fn(String),
) -> f64 {
  let relay = Relay::new(socket);
  let mut views: Vec<_> = (0..subscribers)
    .map(|_| relay.subscribe(vec![Filter::default()]).activate())
    .collect();
  for view in &mut views {
    assert!(view.next().now_or_never().is_none());
  }
  let ids = ids.lock().unwrap().clone();
  assert_eq!(ids.len(), subscribers);
  let mut fixture = fixtures::event(LOW_42);
  if case == Case::Tags64 {
    // Synthetic tags invalidate the signature. Only Case::Verified enters the store.
    fixture.tags = vec![vec!["p".into(), ALICE.into()]; 64];
  }
  let raws: Vec<_> = ids
    .iter()
    .map(|id| match case {
      Case::Eose => serde_json::to_string(&("EOSE", id)).unwrap(),
      Case::Malformed => format!(r#"["EVENT","{id}",{{"content":"broken"}}]"#),
      _ => serde_json::to_string(&("EVENT", id, &fixture)).unwrap(),
    })
    .collect();

  let source = RelayIdentity::try_new("wss://relay.example").unwrap();
  let mut store = EventStore::new();
  let filter = Filter {
    authors: Some(vec![ALICE.into()]),
    kinds: Some(vec![0]),
    ..Filter::default()
  };
  // Each view gets one reply per batch. Poll again to drain unrelated frames.
  let mut batch = |check: bool| {
    for raw in &raws {
      send(black_box(raw).clone());
    }
    for (view, raw) in views.iter_mut().zip(&raws) {
      let reply = view
        .next()
        .now_or_never()
        .expect("reply ready")
        .unwrap()
        .unwrap();
      if check {
        match (case, &reply) {
          (Case::Eose, SubscriptionEvent::Eose) => {}
          (Case::Malformed, SubscriptionEvent::UndecodableEvent(error)) => {
            assert_eq!(&error.raw, raw)
          }
          (Case::Profile | Case::Tags64 | Case::Verified, SubscriptionEvent::Event(event)) => {
            assert_eq!(
              serde_json::to_value(event).unwrap(),
              serde_json::to_value(&fixture).unwrap()
            )
          }
          _ => panic!("unexpected {reply:?} for {case:?}"),
        }
      }
      if case == Case::Verified {
        let SubscriptionEvent::Event(event) = reply else {
          panic!("expected EVENT")
        };
        assert!(filter.matches(&event));
        let checked = VerifiedEvent::try_from(event).unwrap();
        black_box(store.insert(checked, Some(source.clone()), NOW));
      } else {
        black_box(reply);
      }
      assert!(view.next().now_or_never().is_none());
    }
  };

  batch(true);
  assert!(frames.is_multiple_of(subscribers));
  let start = Instant::now();
  for _ in 0..frames / subscribers {
    batch(false);
  }
  let us = start.elapsed().as_secs_f64() * 1e6 / frames as f64;
  if case == Case::Verified {
    assert_eq!(store.revision(), 1);
  }

  // Check routing, sibling survival and bounded loss outside the timed loop.
  send(r#"["EVENT","different",{}]"#.into());
  send(format!(r#"["EVENT","{}",{{}}]"#, ids[0]));
  let eose = format!(r#"["EOSE","{}"]"#, ids[0]);
  send(eose.clone());
  assert!(matches!(
    views[0].next().now_or_never(),
    Some(Some(Ok(SubscriptionEvent::UndecodableEvent(_))))
  ));
  assert!(matches!(
    views[0].next().now_or_never(),
    Some(Some(Ok(SubscriptionEvent::Eose)))
  ));
  for view in &mut views {
    assert!(view.next().now_or_never().is_none());
  }
  if subscribers > 1 {
    views.pop();
    send(eose);
    assert!(matches!(
      views[0].next().now_or_never(),
      Some(Some(Ok(SubscriptionEvent::Eose)))
    ));
  }
  for _ in 0..CAPACITY + 3 {
    send(r#"["NOTICE","lag"]"#.into());
  }
  assert!(matches!(
    views[0].next().now_or_never(),
    Some(Some(Err(RelayOperationError::Lagged { missed: 3 })))
  ));
  us
}

type Method = fn(Case, usize, usize) -> f64;
const METHODS: [(&str, Method); 3] = [
  ("baseline", per_view),
  ("shared", shared::<false>),
  ("routed", shared::<true>),
];

#[test]
fn custom_backend_receives_one_encoded_close_and_preserves_failure() {
  let cleanup = Ids::default();
  let socket = Nip01Codec::new(RawSocket {
    frames: broadcast::channel(CAPACITY).0,
    ids: Ids::default(),
    cleanup: Some(cleanup.clone()),
  });
  assert!(matches!(
    socket.close_req(r#"a"b"#.into()),
    Err(SendError::Stopped)
  ));
  assert_eq!(*cleanup.lock().unwrap(), [r#"["CLOSE","a\"b"]"#]);
}

#[test]
fn all_methods_route_replies_and_report_lag() {
  for case in CASES {
    for (_, method) in METHODS {
      method(case, 2, 4);
    }
  }
}

#[test]
#[ignore = "manual release benchmark"]
fn shared_decoding() {
  for case in CASES {
    for views in [1, 2, 4, 8, 16] {
      let frames = match case {
        Case::Verified => 512,
        Case::Tags64 => 512 / views.min(4),
        Case::Malformed => 1024 / views.min(4),
        Case::Profile | Case::Eose => 4096 / views.min(4),
      };
      let label = format!("{case:?}, subscriptions={views}, per frame");
      compare(&label, METHODS, |method, _| method(case, views, frames));
    }
  }
}
