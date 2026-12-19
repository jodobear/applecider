use super::*;
use std::collections::VecDeque;

struct FakeTransport {
  incoming: mpsc::UnboundedReceiver<Result<SocketFrame, ConnectionError>>,
  outgoing: mpsc::UnboundedSender<SocketFrame>,
  pub(super) closed: Arc<AtomicBool>,
}

impl Stream for FakeTransport {
  type Item = Result<SocketFrame, ConnectionError>;

  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    self.incoming.poll_recv(cx)
  }
}

impl Sink<SocketFrame> for FakeTransport {
  type Error = ConnectionError;

  fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }

  fn start_send(self: Pin<&mut Self>, item: SocketFrame) -> Result<(), Self::Error> {
    self
      .outgoing
      .send(item)
      .map_err(|_| ConnectionError::Write("fake peer dropped".into()))
  }

  fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }

  fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    self.closed.store(true, Ordering::Release);
    Poll::Ready(Ok(()))
  }
}

pub(super) struct FakePeer {
  pub(super) incoming: mpsc::UnboundedSender<Result<SocketFrame, ConnectionError>>,
  pub(super) outgoing: mpsc::UnboundedReceiver<SocketFrame>,
  pub(super) closed: Arc<AtomicBool>,
}

pub(super) fn fake_transport() -> (BoxTransport, FakePeer) {
  let (incoming_tx, incoming_rx) = mpsc::unbounded_channel();
  let (outgoing_tx, outgoing_rx) = mpsc::unbounded_channel();
  let closed = Arc::new(AtomicBool::new(false));
  (
    Box::pin(FakeTransport {
      incoming: incoming_rx,
      outgoing: outgoing_tx,
      closed: closed.clone(),
    }),
    FakePeer {
      incoming: incoming_tx,
      outgoing: outgoing_rx,
      closed,
    },
  )
}

pub(super) struct FakeConnector {
  pub(super) attempts: AtomicUsize,
  transports: Mutex<VecDeque<Result<BoxTransport, ConnectionError>>>,
}

impl FakeConnector {
  pub(super) fn new(transports: Vec<Result<BoxTransport, ConnectionError>>) -> Arc<Self> {
    Arc::new(Self {
      attempts: AtomicUsize::new(0),
      transports: Mutex::new(transports.into()),
    })
  }
}

impl TransportConnector for FakeConnector {
  fn connect(&self, _url: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    self.attempts.fetch_add(1, Ordering::SeqCst);
    let result = self
      .transports
      .lock()
      .unwrap()
      .pop_front()
      .unwrap_or_else(|| Err(ConnectionError::Connect("no scripted transport".into())));
    Box::pin(async move { result })
  }
}

pub(super) async fn wait_for_state(
  socket: &ManagedSocket,
  predicate: impl Fn(&ConnectionState) -> bool,
) -> ConnectionState {
  socket.shared.state.wait_for(predicate).await
}
