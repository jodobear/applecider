//! Benchmark-only decoding task. Its extra queue and demand are part of setup.

use super::{ALICE, LOW_42, NOW, fixtures};
use futures_util::{FutureExt, Sink, Stream, StreamExt, future::BoxFuture};
use rustic_applesauce::{
  Event, Filter, Source,
  relay::{
    ClientMessage, Nip01Codec, RawRelaySocket, Relay, RelayCapabilities, RelayDiagnostic,
    RelayEvent, RelayIdentity, RelayMessage, RelayOperationError, RelaySendError,
    ReqAdmissionError, ReqMode, SubscriptionEvent, TypedRelaySocket, decode_client_message,
  },
  store::EventStore,
  streams::{BoxStream, SendCleanup, SendError, StreamError},
  transport::{
    BoxTransport, ConnectionConfig, ConnectionDriverError, ConnectionError, ManagedSocket,
    ManagedSocketEvent, SocketFrame, TransportConnector, managed_socket_with_connector,
  },
};
use std::{
  hint::black_box,
  pin::Pin,
  sync::{Arc, OnceLock},
  task::{Context, Poll},
  time::{Duration, Instant},
};
use tokio::{
  sync::{broadcast, mpsc, oneshot, watch},
  task::JoinHandle,
  time::timeout,
};
use tokio_stream::wrappers::{BroadcastStream, errors::BroadcastStreamRecvError};

const LIMIT: Duration = Duration::from_secs(5);
const CAPACITY: usize = 64;
type Reply = RelayEvent<ManagedSocketEvent>;
type View = rustic_applesauce::streams::Operation<
  SubscriptionEvent,
  RelayOperationError<ManagedSocketEvent>,
  (),
>;

struct Connector(mpsc::UnboundedSender<PeerControl>);
struct PeerControl {
  frames: mpsc::UnboundedSender<Option<SocketFrame>>,
  commands: mpsc::UnboundedReceiver<ClientMessage>,
}
struct Peer {
  frames: mpsc::UnboundedReceiver<Option<SocketFrame>>,
  immediate: mpsc::UnboundedSender<Option<SocketFrame>>,
  commands: mpsc::UnboundedSender<ClientMessage>,
}

impl TransportConnector for Connector {
  fn connect(&self, _: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    let (tx, frames) = mpsc::unbounded_channel();
    let (commands, rx) = mpsc::unbounded_channel();
    self
      .0
      .send(PeerControl {
        frames: tx.clone(),
        commands: rx,
      })
      .unwrap();
    Box::pin(async move {
      Ok(Box::pin(Peer {
        frames,
        immediate: tx,
        commands,
      }) as BoxTransport)
    })
  }
}

impl Stream for Peer {
  type Item = Result<SocketFrame, ConnectionError>;
  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    self.frames.poll_recv(cx).map(|item| item.flatten().map(Ok))
  }
}

impl Sink<SocketFrame> for Peer {
  type Error = ConnectionError;
  fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }
  fn start_send(self: Pin<&mut Self>, frame: SocketFrame) -> Result<(), Self::Error> {
    let SocketFrame::Text(raw) = frame else {
      panic!("expected text")
    };
    let command = decode_client_message(&raw).unwrap();
    if let ClientMessage::Req { id, .. } = &command {
      self
        .immediate
        .send(Some(SocketFrame::Text(
          serde_json::to_string(&("EOSE", id)).unwrap(),
        )))
        .unwrap();
    }
    self.commands.send(command).unwrap();
    Ok(())
  }
  fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }
  fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }
}

#[derive(Clone)]
struct Socket {
  codec: Nip01Codec<ManagedSocket>,
  decoded: Option<broadcast::Sender<Arc<Reply>>>,
  id: Arc<OnceLock<String>>,
}

impl TypedRelaySocket for Socket {
  type ParentEvent = ManagedSocketEvent;
  fn operation_socket(&self) -> Self {
    Self {
      codec: self.codec.operation_socket(),
      id: Arc::default(),
      decoded: self.decoded.clone(),
    }
  }
  fn relay_events(&self) -> BoxStream<Reply> {
    let Some(decoded) = &self.decoded else {
      return self.codec.relay_events();
    };
    let id = self.id.clone();
    Box::pin(
      BroadcastStream::new(decoded.subscribe()).filter_map(move |item| {
        std::future::ready(match item {
          Err(BroadcastStreamRecvError::Lagged(missed)) => Some(RelayEvent::Parent(
            ManagedSocketEvent::Delivery(StreamError::Lagged { missed }),
          )),
          Ok(reply) => match reply.as_ref() {
            RelayEvent::Message(
              RelayMessage::Event { id: incoming, .. }
              | RelayMessage::Eose { id: incoming }
              | RelayMessage::Closed { id: incoming, .. },
            ) if id.get().is_some_and(|own| own != incoming) => None,
            _ => Some(Arc::unwrap_or_clone(reply)),
          },
        })
      }),
    )
  }
  fn send_req(
    &self,
    id: String,
    filters: Vec<Filter>,
    mode: ReqMode,
    cleanup: SendCleanup,
  ) -> BoxFuture<'static, Result<SendCleanup, ReqAdmissionError>> {
    self.id.set(id.clone()).unwrap();
    self.codec.send_req(id, filters, mode, cleanup)
  }
  fn close_req(&self, id: String) -> Result<(), SendError> {
    self.codec.close_req(id)
  }
  fn send_event(
    &self,
    event: Event,
  ) -> BoxFuture<'static, Result<(), RelaySendError<Self::ParentEvent>>> {
    self.codec.send_event(event)
  }
  fn capabilities(&self) -> RelayCapabilities {
    self.codec.capabilities()
  }
  fn shutdown(&self) {
    self.codec.shutdown()
  }
}

struct Decoder {
  stop: oneshot::Sender<()>,
  task: JoinHandle<()>,
  pause: watch::Sender<bool>,
  paused: watch::Receiver<bool>,
}

fn bind(socket: &ManagedSocket, routed: bool, capacity: usize) -> (Socket, Option<Decoder>) {
  let codec = Nip01Codec::new(RawRelaySocket::operation_socket(socket));
  let (decoded, decoder) = if routed {
    let (tx, _) = broadcast::channel(capacity);
    // Register the manager receiver before any operation can admit REQ.
    let mut source = codec.relay_events();
    let (stop, mut stopped) = oneshot::channel();
    let (pause, mut changed) = watch::channel(false);
    let (ack, paused) = watch::channel(false);
    let replies = tx.clone();
    let task = tokio::spawn(async move {
      loop {
        tokio::select! {
          biased;
          _ = &mut stopped => break,
          _ = changed.changed() => {
            if *changed.borrow_and_update() {
              ack.send_replace(true);
              tokio::select! {
                _ = &mut stopped => break,
                _ = changed.changed() => {},
              }
              ack.send_replace(false);
            }
          }
          reply = source.next() => match reply {
            Some(reply) => { let _ = replies.send(Arc::new(reply)); }
            None => break,
          }
        }
      }
    });
    (
      Some(tx),
      Some(Decoder {
        stop,
        task,
        pause,
        paused,
      }),
    )
  } else {
    (None, None)
  };
  (
    Socket {
      codec,
      decoded,
      id: Arc::default(),
    },
    decoder,
  )
}

async fn stop_decoder(decoder: Option<Decoder>) {
  if let Some(Decoder { stop, task, .. }) = decoder {
    let _ = stop.send(());
    task.await.unwrap();
  }
}

struct Fixture {
  socket: ManagedSocket,
  driver: JoinHandle<Result<(), ConnectionDriverError>>,
  peers: mpsc::UnboundedReceiver<PeerControl>,
}

impl Fixture {
  fn new(capacity: usize) -> Self {
    let (tx, peers) = mpsc::unbounded_channel();
    let config = ConnectionConfig {
      event_capacity: capacity,
      ..ConnectionConfig::default()
    };
    let (socket, driver) =
      managed_socket_with_connector("wss://benchmark.example", config, Arc::new(Connector(tx)))
        .unwrap();
    Self {
      socket,
      driver: tokio::spawn(driver),
      peers,
    }
  }
  async fn finish(self) {
    self.socket.shutdown();
    self.driver.await.unwrap().unwrap();
  }
}

async fn open(socket: &Socket, views: usize) -> Vec<View> {
  let relay = Relay::new(socket.clone());
  let mut result = Vec::new();
  for _ in 0..views {
    let mut view = relay.subscribe(vec![Filter::default()]).activate();
    assert!(matches!(
      view.next().await,
      Some(Ok(SubscriptionEvent::Eose))
    ));
    result.push(view);
  }
  result
}

async fn ids(peer: &mut PeerControl, count: usize) -> Vec<String> {
  let mut result = Vec::new();
  for _ in 0..count {
    let ClientMessage::Req { id, filters } = peer.commands.recv().await.unwrap() else {
      panic!("expected REQ")
    };
    assert_eq!(filters.len(), 1);
    result.push(id);
  }
  result
}

fn inject(peer: &PeerControl, raw: String) {
  peer.frames.send(Some(SocketFrame::Text(raw))).unwrap();
}

#[derive(Clone, Copy, Debug)]
enum Case {
  Verified,
  Malformed,
  Tags64,
}

struct Sample {
  setup_us: f64,
  steady_us: f64,
  teardown_us: f64,
  frames: usize,
}

async fn measure(routed: bool, count: usize, case: Case, batches: usize) -> Sample {
  let setup = Instant::now();
  let mut fixture = Fixture::new(CAPACITY);
  let (socket, decoder) = bind(&fixture.socket, routed, CAPACITY);
  let mut views = open(&socket, count).await;
  let mut peer = fixture.peers.recv().await.unwrap();
  let ids = ids(&mut peer, count).await;
  let mut event = fixtures::event(LOW_42);
  if matches!(case, Case::Tags64) {
    event.tags = vec![vec!["p".into(), ALICE.into()]; 64];
  }
  let raws: Vec<_> = ids
    .iter()
    .map(|id| match case {
      Case::Malformed => format!(r#"["EVENT","{id}",{{"content":"broken"}}]"#),
      _ => serde_json::to_string(&("EVENT", id, &event)).unwrap(),
    })
    .collect();
  let mut store = EventStore::new();
  let filter = Filter {
    authors: Some(vec![ALICE.into()]),
    kinds: Some(vec![0]),
    ..Filter::default()
  };
  let source = RelayIdentity::try_new("wss://benchmark.example").unwrap();
  if matches!(case, Case::Verified) {
    store.insert(fixtures::verified(LOW_42), Some(source.clone()), NOW);
  }
  // Check complete payloads once, outside the delivery timings.
  for raw in &raws {
    inject(&peer, raw.clone());
  }
  for (view, raw) in views.iter_mut().zip(&raws) {
    match (case, view.next().await.unwrap().unwrap()) {
      (Case::Malformed, SubscriptionEvent::UndecodableEvent(error)) => assert_eq!(error.raw, *raw),
      (Case::Verified | Case::Tags64, SubscriptionEvent::Event(received)) => assert_eq!(
        serde_json::to_value(received).unwrap(),
        serde_json::to_value(&event).unwrap()
      ),
      (_, reply) => panic!("unexpected warmup {reply:?}"),
    }
  }
  for view in &mut views {
    assert!(view.next().now_or_never().is_none());
  }
  let setup_us = setup.elapsed().as_secs_f64() * 1e6;
  let steady = Instant::now();
  let mut replies = 0;
  for _ in 0..batches {
    for raw in &raws {
      inject(&peer, black_box(raw).clone());
    }
    for (view, raw) in views.iter_mut().zip(&raws) {
      match (case, view.next().await.unwrap().unwrap()) {
        (Case::Malformed, SubscriptionEvent::UndecodableEvent(error)) => {
          assert_eq!(error.raw, *raw)
        }
        (Case::Verified, SubscriptionEvent::Event(event)) => {
          assert!(filter.matches(&event));
          black_box(store.insert(
            rustic_applesauce::VerifiedEvent::try_from(event).unwrap(),
            Some(source.clone()),
            NOW,
          ));
        }
        (Case::Tags64, SubscriptionEvent::Event(received)) => {
          black_box(received);
        }
        (_, reply) => panic!("unexpected {reply:?}"),
      }
      replies += 1;
    }
    // All frames reached their own views. Charge both paths for processing the
    // remaining unrelated replies before this batch's timing can finish.
    for view in &mut views {
      assert!(view.next().now_or_never().is_none());
    }
  }
  let steady_us = steady.elapsed().as_secs_f64() * 1e6;
  assert_eq!(replies, batches * count);
  if matches!(case, Case::Verified) {
    assert_eq!(store.revision(), 1);
    let entries: Vec<_> = store.entries().collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0.as_event().id, event.id);
    assert_eq!(entries[0].1.iter().collect::<Vec<_>>(), vec![&source]);
  }
  for view in &mut views {
    assert!(view.next().now_or_never().is_none());
  }
  let teardown = Instant::now();
  drop(views);
  for id in ids {
    assert!(
      matches!(peer.commands.recv().await, Some(ClientMessage::Close { id: closed }) if closed == id)
    );
  }
  stop_decoder(decoder).await;
  fixture.finish().await;
  assert!(peer.commands.recv().await.is_none());
  Sample {
    setup_us,
    steady_us,
    teardown_us: teardown.elapsed().as_secs_f64() * 1e6,
    frames: replies,
  }
}

#[tokio::test]
async fn managed_methods_preserve_counts_and_immediate_replies() {
  timeout(LIMIT, async {
    for routed in [false, true] {
      for views in [1, 2, 8] {
        for case in [Case::Verified, Case::Malformed, Case::Tags64] {
          measure(routed, views, case, 2).await;
        }
      }
    }
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn managed_diagnostics_and_cancellation_preserve_siblings() {
  timeout(LIMIT, async {
    for routed in [false, true] {
      let mut fixture = Fixture::new(CAPACITY);
      let (socket, decoder) = bind(&fixture.socket, routed, CAPACITY);
      let relay = Relay::new(socket.clone());
      let mut diagnostics = relay.diagnostics().events();
      let mut views = open(&socket, 2).await;
      let mut peer = fixture.peers.recv().await.unwrap();
      let ids = ids(&mut peer, 2).await;
      inject(&peer, r#"["NOTICE","note"]"#.into());
      assert!(matches!(diagnostics.next().await, Some(RelayDiagnostic::Notice { message }) if message == "note"));
      inject(&peer, "bad".into());
      assert!(matches!(diagnostics.next().await, Some(RelayDiagnostic::Decode(error)) if error == rustic_applesauce::relay::decode_relay_message("bad").unwrap_err()));
      peer.frames.send(Some(SocketFrame::Binary(vec![255]))).unwrap();
      assert!(matches!(diagnostics.next().await, Some(RelayDiagnostic::Decode(error)) if error.raw == "�" && error.error == "binary relay frame is not UTF-8"));
      // Malformed EVENT stays visible to diagnostics and its own operation only.
      let raw = format!(r#"["EVENT","{}",{{}}]"#, ids[1]);
      inject(&peer, raw.clone());
      assert!(matches!(diagnostics.next().await, Some(RelayDiagnostic::Decode(error)) if error.raw == raw));
      assert!(matches!(views[1].next().await, Some(Ok(SubscriptionEvent::UndecodableEvent(error))) if error.raw == raw));
      assert!(views[0].next().now_or_never().is_none());
      let first = views.remove(0);
      drop(first);
      assert!(matches!(peer.commands.recv().await, Some(ClientMessage::Close { id }) if id == ids[0]));
      inject(&peer, serde_json::to_string(&("EVENT", &ids[1], fixtures::event(LOW_42))).unwrap());
      assert!(matches!(views[0].next().await, Some(Ok(SubscriptionEvent::Event(event))) if event.id == fixtures::event(LOW_42).id));
      assert!(peer.commands.try_recv().is_err());
      drop(views);
      assert!(matches!(peer.commands.recv().await, Some(ClientMessage::Close { id }) if id == ids[1]));
      // Finite immediate EOSE uses the same scoped cleanup path.
      let mut request = relay.request(vec![Filter::default()]).activate();
      assert!(matches!(request.next().await, Some(Ok(rustic_applesauce::relay::RequestEvent::Eose))));
      let ClientMessage::Req { id, .. } = peer.commands.recv().await.unwrap() else { panic!("expected REQ") };
      assert!(request.next().await.is_none());
      drop(request);
      assert!(matches!(peer.commands.recv().await, Some(ClientMessage::Close { id: closed }) if closed == id));
      drop(diagnostics);
      stop_decoder(decoder).await;
      fixture.finish().await;
      assert!(peer.commands.recv().await.is_none());
    }
  }).await.unwrap();
}

#[tokio::test]
async fn managed_loss_reports_manager_and_decoded_queue_gaps() {
  timeout(LIMIT, async {
    for routed in [false, true] {
      let mut fixture = Fixture::new(4);
      let (socket, mut decoder) = bind(&fixture.socket, routed, CAPACITY);
      let mut views = open(&socket, 1).await;
      let mut peer = fixture.peers.recv().await.unwrap();
      ids(&mut peer, 1).await;
      // Pause the decoder itself, so loss must originate in the manager queue.
      if let Some(decoder) = &mut decoder {
        decoder.pause.send(true).unwrap();
        decoder.paused.wait_for(|paused| *paused).await.unwrap();
      }
      let mut witness = fixture.socket.events();
      for n in 0..12 {
        inject(&peer, format!(r#"["NOTICE","{n}"]"#));
        loop {
          if matches!(witness.next().await, Some(ManagedSocketEvent::Connection(rustic_applesauce::transport::ConnectionEvent::Frame { .. }))) { break; }
        }
      }
      if let Some(decoder) = &mut decoder { decoder.pause.send(false).unwrap(); }
      assert!(matches!(views[0].next().await, Some(Err(RelayOperationError::Lagged { missed })) if missed > 0));
      drop(views);
      assert!(matches!(peer.commands.recv().await, Some(ClientMessage::Close { .. })));
      drop(witness);
      stop_decoder(decoder).await;
      fixture.finish().await;
    }
    // Keep manager drained through the decoder, stall only the operation receiver.
    let mut fixture = Fixture::new(CAPACITY);
    let (socket, decoder) = bind(&fixture.socket, true, 4);
    let mut views = open(&socket, 1).await;
    let mut peer = fixture.peers.recv().await.unwrap();
    ids(&mut peer, 1).await;
    let mut witness = socket.relay_events();
    for n in 0..12 {
      inject(&peer, format!(r#"["NOTICE","{n}"]"#));
      loop {
        if matches!(witness.next().await, Some(RelayEvent::Message(RelayMessage::Notice(_)))) { break; }
      }
    }
    assert!(matches!(views[0].next().await, Some(Err(RelayOperationError::Lagged { missed })) if missed > 0));
    drop(views);
    assert!(matches!(peer.commands.recv().await, Some(ClientMessage::Close { .. })));
    drop(witness);
    stop_decoder(decoder).await;
    fixture.finish().await;
  }).await.unwrap();
}

#[tokio::test]
async fn managed_old_adapter_cannot_cross_replacement_session() {
  timeout(LIMIT, async {
    for routed in [false, true] {
      let mut fixture = Fixture::new(CAPACITY);
      let (old, old_decoder) = bind(&fixture.socket, routed, CAPACITY);
      let mut old_views = open(&old, 1).await;
      let mut old_peer = fixture.peers.recv().await.unwrap();
      let old_ids = ids(&mut old_peer, 1).await;
      old_peer.frames.send(None).unwrap();
      assert!(matches!(old_views[0].next().await, Some(Err(RelayOperationError::Transport(_)))));
      let (fresh, fresh_decoder) = bind(&fixture.socket, routed, CAPACITY);
      let mut fresh_views = open(&fresh, 1).await;
      let mut fresh_peer = fixture.peers.recv().await.unwrap();
      let fresh_ids = ids(&mut fresh_peer, 1).await;
      assert_ne!(old_ids, fresh_ids);
      let old_probe = old.operation_socket();
      assert!(matches!(old_probe.send_req("old-probe".into(), vec![Filter::default()], ReqMode::Subscribe, SendCleanup::new(|| {})).await, Err(ReqAdmissionError::Transport(_))));
      assert!(old.close_req(old_ids[0].clone()).is_err());
      assert!(old_peer.frames.send(Some(SocketFrame::Text(serde_json::to_string(&("EOSE", &fresh_ids[0])).unwrap()))).is_err());
      inject(&fresh_peer, serde_json::to_string(&("EVENT", &fresh_ids[0], fixtures::event(LOW_42))).unwrap());
      assert!(matches!(fresh_views[0].next().await, Some(Ok(SubscriptionEvent::Event(_)))));
      assert!(old_views[0].next().await.is_none());
      assert!(fresh_peer.commands.try_recv().is_err());
      assert!(fixture.peers.try_recv().is_err());
      drop(old_views);
      drop(fresh_views);
      assert!(matches!(fresh_peer.commands.recv().await, Some(ClientMessage::Close { id }) if id == fresh_ids[0]));
      stop_decoder(old_decoder).await;
      stop_decoder(fresh_decoder).await;
      fixture.finish().await;
      assert!(fresh_peer.commands.recv().await.is_none());
    }
  }).await.unwrap();
}

#[tokio::test]
#[ignore = "manual release benchmark"]
async fn managed_shared_decoding() {
  for case in [Case::Verified, Case::Malformed, Case::Tags64] {
    for views in [1, 2, 8] {
      let mut times = [Vec::new(), Vec::new()];
      for pass in 0..9 {
        for offset in 0..2 {
          let method = (pass + offset) % 2;
          let sample = timeout(LIMIT, measure(method == 1, views, case, 64))
            .await
            .unwrap();
          let us = sample.steady_us / sample.frames as f64;
          println!(
            "managed {case:?} views={views} pass={pass} method={method} frames={} setup_us={:.6} steady_us={:.6} us_per_frame={us:.6} teardown_us={:.6}",
            sample.frames, sample.setup_us, sample.steady_us, sample.teardown_us
          );
          times[method].push(us);
        }
      }
      for (method, samples) in times.iter_mut().enumerate() {
        samples.sort_unstable_by(f64::total_cmp);
        println!(
          "managed {case:?} views={views} method={method} median_us={:.6} min_us={:.6} max_us={:.6} iqr_us={:.6}",
          samples[4],
          samples[0],
          samples[8],
          samples[6] - samples[2]
        );
      }
    }
  }
}
