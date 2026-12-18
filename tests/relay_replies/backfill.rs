//! Raw protocol delivery only. These unique wire events are intentionally unsigned.

use super::*;
use rustic_applesauce::relay::{PooledRelayError, RelayOperationError};
use tokio::sync::{mpsc, oneshot};

const EVENTS: usize = 1_000;

fn wire_event(index: usize) -> Event {
  Event {
    id: format!("{index:064x}"),
    content: format!("backfill {index}"),
    ..event()
  }
}

struct BackfillFactory {
  gate: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
  commands: mpsc::UnboundedSender<Value>,
  witness: Arc<Mutex<Option<SocketEvents>>>,
  reads: Arc<Mutex<Option<mpsc::UnboundedReceiver<()>>>>,
}

impl RelayFactory for BackfillFactory {
  type Socket = Nip01Codec<ManagedSocket>;
  type Error = rustic_applesauce::transport::ManagedSocketSetupError;

  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, rustic_applesauce::streams::Driver), Self::Error> {
    let connector = BackfillConnector {
      gate: self.gate.clone(),
      reads: self.reads.clone(),
      commands: self.commands.clone(),
    };
    let (socket, driver) = managed_socket_with_connector(
      identity.as_str(),
      config.connection_config().clone(),
      Arc::new(connector),
    )?;
    *self.witness.lock().unwrap() = Some(socket.subscribe());
    Ok((
      Relay::new(Nip01Codec::new(socket)),
      Box::pin(async move {
        driver
          .await
          .map_err(|error| rustic_applesauce::streams::DriverError(error.to_string()))
      }),
    ))
  }
}

struct BackfillConnector {
  reads: Arc<Mutex<Option<mpsc::UnboundedReceiver<()>>>>,
  gate: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
  commands: mpsc::UnboundedSender<Value>,
}

impl TransportConnector for BackfillConnector {
  fn connect(&self, _: Arc<str>) -> BoxFuture<'static, Result<BoxTransport, ConnectionError>> {
    let peer = BackfillPeer {
      reads: self.reads.lock().unwrap().take().unwrap(),
      gate: self.gate.lock().unwrap().take(),
      commands: self.commands.clone(),
      frames: VecDeque::new(),
    };
    Box::pin(async move { Ok(Box::pin(peer) as BoxTransport) })
  }
}

struct BackfillPeer {
  reads: mpsc::UnboundedReceiver<()>,
  gate: Option<oneshot::Receiver<()>>,
  commands: mpsc::UnboundedSender<Value>,
  frames: VecDeque<SocketFrame>,
}

impl Stream for BackfillPeer {
  type Item = Result<SocketFrame, ConnectionError>;
  fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
    if self.frames.is_empty() {
      return Poll::Pending;
    }
    match self.reads.poll_recv(cx) {
      Poll::Ready(Some(())) => Poll::Ready(self.frames.pop_front().map(Ok)),
      Poll::Ready(None) => Poll::Ready(None),
      Poll::Pending => Poll::Pending,
    }
  }
}

impl Sink<SocketFrame> for BackfillPeer {
  type Error = ConnectionError;
  fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }
  fn start_send(mut self: Pin<&mut Self>, frame: SocketFrame) -> Result<(), Self::Error> {
    let SocketFrame::Text(raw) = frame else {
      panic!("expected text")
    };
    let command: Value = serde_json::from_str(&raw).unwrap();
    if command[0] == "REQ" {
      for index in 0..EVENTS {
        self.frames.push_back(SocketFrame::Text(
          json!(["EVENT", command[1], wire_event(index)]).to_string(),
        ));
      }
      self
        .frames
        .push_back(SocketFrame::Text(json!(["EOSE", command[1]]).to_string()));
    } else {
      assert_eq!(command[0], "CLOSE");
    }
    self.commands.send(command).unwrap();
    Ok(())
  }
  fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    if let Some(gate) = self.gate.as_mut() {
      if Pin::new(gate).poll(cx).is_pending() {
        return Poll::Pending;
      }
      self.gate = None;
    }
    Poll::Ready(Ok(()))
  }
  fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }
}

async fn backfill(manager_capacity: usize, operation_capacity: usize) {
  timeout(LIMIT, async {
    let (release, gate) = oneshot::channel();
    let (advance, reads) = mpsc::unbounded_channel();
    let (tx, mut commands) = mpsc::unbounded_channel();
    let witness = Arc::new(Mutex::new(None));
    let config = PoolConfig::default()
      .with_connection_config(ConnectionConfig {
        event_capacity: manager_capacity,
        ..ConnectionConfig::default()
      })
      .with_operation_capacity(operation_capacity);
    let (pool, driver) = RelayPool::new(
      BackfillFactory {
        gate: Arc::new(Mutex::new(Some(gate))),
        commands: tx,
        witness: witness.clone(),
        reads: Arc::new(Mutex::new(Some(reads))),
      },
      config,
    )
    .unwrap();
    let relay = pool.relay("wss://backfill.example").unwrap();
    let mut observer = witness.lock().unwrap().take().unwrap();
    let driver = tokio::spawn(driver);
    let mut request = relay
      .request_with_timeout(vec![Filter::default()], LIMIT)
      .activate();
    assert!(request.next().now_or_never().is_none());
    let req = commands.recv().await.unwrap();
    assert_eq!(req, json!(["REQ", req[1], {}]));
    // REQ flush stays pending. No protocol receiver can advance yet. Drain the
    // real manager witness to prove the entire burst reached the session.
    for index in 0..=EVENTS {
      advance.send(()).unwrap();
      loop {
        let received = observer.next().await.unwrap().unwrap();
        if let ConnectionEvent::Frame { frame } = received {
          let SocketFrame::Text(raw) = frame.as_ref() else {
            panic!("expected text")
          };
          let value: Value = serde_json::from_str(raw).unwrap();
          let expected = if index == EVENTS {
            json!(["EOSE", req[1]])
          } else {
            json!(["EVENT", req[1], wire_event(index)])
          };
          assert_eq!(value, expected);
          break;
        }
      }
    }
    release.send(()).unwrap();
    let mut close_seen = false;
    if manager_capacity >= EVENTS {
      // EOSE cleanup occurs only after all 1000 events have passed through the
      // pooled source. Keep the outer receiver stalled until that actual CLOSE.
      assert_eq!(commands.recv().await.unwrap(), json!(["CLOSE", req[1]]));
      close_seen = true;
    }
    let mut retained = Vec::new();
    let mut eose = 0;
    let mut manager_gaps = Vec::new();
    let mut operation_gaps = Vec::new();
    while let Some(item) = request.next().await {
      match item {
        Ok(RequestEvent::Event(event)) => {
          assert_eq!(eose, 0);
          retained.push(event);
        }
        Ok(RequestEvent::Eose) => eose += 1,
        Err(PooledRelayError::Relay(RelayOperationError::Lagged { missed })) => {
          assert!(retained.is_empty());
          manager_gaps.push(missed);
        }
        Err(PooledRelayError::Lagged { missed }) => {
          assert!(retained.is_empty());
          operation_gaps.push(missed);
        }
        other => panic!("unexpected backfill result {other:?}"),
      }
    }
    if manager_capacity < EVENTS {
      assert_eq!(manager_gaps.len(), 1);
      assert!(manager_gaps[0] >= (EVENTS + 1 - manager_capacity) as u64);
      assert!(operation_gaps.is_empty());
      assert!(retained.is_empty());
      assert_eq!(eose, 0);
    } else {
      assert!(manager_gaps.is_empty());
      let lost = if operation_capacity < EVENTS {
        assert_eq!(operation_gaps.len(), 1);
        assert!(operation_gaps[0] > 0);
        operation_gaps[0] as usize
      } else {
        assert!(operation_gaps.is_empty());
        0
      };
      assert_eq!(eose, 1);
      assert_eq!(lost + retained.len(), EVENTS);
      for (index, actual) in retained.iter().enumerate() {
        assert_eq!(
          serde_json::to_value(actual).unwrap(),
          serde_json::to_value(wire_event(lost + index)).unwrap()
        );
      }
    }
    drop(request);
    if !close_seen {
      assert_eq!(commands.recv().await.unwrap(), json!(["CLOSE", req[1]]));
    }
    drop(observer);
    pool.shutdown();
    driver.await.unwrap().unwrap();
    drop(relay);
    drop(pool);
    assert!(commands.recv().await.is_none());
  })
  .await
  .unwrap();
}

#[tokio::test]
async fn thousand_events_and_eose_fit_both_2048_queues() {
  backfill(2048, 2048).await;
}

#[tokio::test]
async fn stalled_protocol_receiver_reports_manager_backfill_loss() {
  backfill(4, 2048).await;
}

#[tokio::test]
async fn stalled_request_receiver_reports_operation_backfill_loss() {
  backfill(2048, 4).await;
}
