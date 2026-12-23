use applecider::{
  relay::{GroupConfig, PoolConfig},
  streams::ShareConfig,
  transport::ConnectionConfig,
};
use std::time::Duration;

#[test]
fn oversize_config_fails_before_allocation() {
  for capacity in [(1 << 20) + 1, usize::MAX] {
    let connection = ConnectionConfig {
      event_capacity: capacity,
      ..ConnectionConfig::default()
    };
    let pool = PoolConfig::default().with_operation_capacity(capacity);
    let rejected = [
      ShareConfig::try_new(capacity).is_err(),
      connection.validate().is_err(),
      pool.validate().is_err(),
      GroupConfig::try_new(
        capacity,
        usize::MAX,
        Duration::from_secs(1),
        Duration::from_secs(1),
      )
      .is_err(),
    ];
    assert_eq!(rejected, [true; 4], "capacity {capacity}");
  }
}

#[test]
fn channel_bounds_are_distinct_from_retention() {
  use applecider::{
    relay::{GroupConfigError, PoolConfigError, RelayPool, WebSocketRelayFactory},
    store::EventStore,
    streams::{Capacity, CapacityError},
    transport::ConnectionConfigError,
  };
  let max = Capacity::MAX_CHANNEL;
  assert_eq!(max, 1 << 20);
  for capacity in [0, 1, max, max + 1, usize::MAX] {
    let expected = match capacity {
      0 => Err(CapacityError::Zero),
      n if n > max => Err(CapacityError::TooLarge { max }),
      n => Ok(n),
    };
    assert_eq!(Capacity::for_channel(capacity).map(Capacity::get), expected);
    assert_eq!(ShareConfig::try_new(capacity).map(|_| capacity), expected);
    let conn = ConnectionConfig {
      event_capacity: capacity,
      ..ConnectionConfig::default()
    };
    match capacity {
      0 => assert_eq!(
        conn.validate(),
        Err(ConnectionConfigError::ZeroEventCapacity)
      ),
      n if n > max => assert_eq!(
        conn.validate(),
        Err(ConnectionConfigError::TooLarge { max })
      ),
      _ => assert!(conn.validate().is_ok()),
    }
    let config = PoolConfig::default().with_operation_capacity(capacity);
    let group = GroupConfig::try_new(
      capacity,
      usize::MAX,
      Duration::from_secs(1),
      Duration::from_secs(1),
    );
    match capacity {
      0 => {
        assert!(matches!(
          config.validate(),
          Err(PoolConfigError::ZeroOperationCapacity)
        ));
        assert!(matches!(
          group,
          Err(GroupConfigError::ZeroMembershipCapacity)
        ));
      }
      n if n > max => {
        assert!(matches!(config.validate(), Err(PoolConfigError::TooLarge { max: m }) if m == max));
        assert!(matches!(group, Err(GroupConfigError::TooLarge { max: m }) if m == max));
      }
      _ => {
        assert!(config.validate().is_ok());
        assert_eq!(group.unwrap().dedup_capacity().get(), usize::MAX);
      }
    }
  }
  let (pool, _driver) = RelayPool::new(WebSocketRelayFactory, PoolConfig::default()).unwrap();
  let relay = pool.relay("wss://capacity.example/").unwrap();
  for capacity in [0, max + 1, usize::MAX] {
    let error = Capacity::for_channel(capacity).unwrap_err();
    assert_eq!(
      relay.clone().with_operation_capacity(capacity).err(),
      Some(error)
    );
    assert_eq!(EventStore::new().set_change_capacity(capacity), Err(error));
  }
  for capacity in [1, max] {
    assert!(relay.clone().with_operation_capacity(capacity).is_ok());
  }
  assert_eq!(Capacity::new(usize::MAX).unwrap().get(), usize::MAX);
  let mut store = EventStore::new().with_event_capacity(Capacity::new(usize::MAX).unwrap());
  assert!(store.set_change_capacity(1).is_ok());
  assert_eq!(
    CapacityError::TooLarge { max }.to_string(),
    "broadcast capacity must not exceed 1048576"
  );
}

#[tokio::test]
async fn managed_socket_distinguishes_read_limits_from_disconnects() {
  use applecider::transport::{ConnectionError, ConnectionEvent, SocketFrame, managed_socket};
  use futures_util::{SinkExt, StreamExt};
  use tokio::net::TcpListener;
  use tokio_tungstenite::{
    accept_async,
    tungstenite::{
      Message,
      protocol::frame::{
        Frame,
        coding::{Data, OpCode},
      },
    },
  };

  async fn read_disconnect(events: &mut applecider::transport::SocketEvents) {
    let Some(Ok(ConnectionEvent::Disconnected { cause, will_retry })) = events.next().await else {
      panic!("expected disconnect")
    };
    assert!(!will_retry);
    assert!(matches!(*cause, ConnectionError::Read(_)));
  }

  async fn check(frame_limit: usize, message_limit: usize, fragmented: bool, bound: usize) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = ConnectionConfig::default();
    config.backoff.initial_delay = Duration::ZERO;
    config.websocket.max_frame_size = frame_limit;
    config.websocket.max_message_size = message_limit;
    let (socket, driver) =
      managed_socket(format!("ws://{}", listener.local_addr().unwrap()), config).unwrap();
    let mut events = socket.subscribe();
    let mut sibling = socket.subscribe();
    let driver = tokio::spawn(driver);
    let peer = tokio::spawn(async move {
      let mut ws = accept_async(listener.accept().await.unwrap().0)
        .await
        .unwrap();
      for len in [bound, bound + 1] {
        if fragmented {
          for (opcode, size, last) in [(Data::Text, 8, false), (Data::Continue, len - 8, true)] {
            ws.send(Message::Frame(Frame::message(
              vec![b'a'; size],
              OpCode::Data(opcode),
              last,
            )))
            .await
            .unwrap();
          }
        } else {
          ws.send(Message::text("a".repeat(len))).await.unwrap();
        }
      }
      drop(ws);
      // Drop the next connection without a close handshake.
      drop(
        accept_async(listener.accept().await.unwrap().0)
          .await
          .unwrap(),
      );
    });
    for view in [&mut events, &mut sibling] {
      assert!(matches!(
        view.next().await,
        Some(Ok(ConnectionEvent::Opened))
      ));
      let Some(Ok(ConnectionEvent::Frame { frame })) = view.next().await else {
        panic!("missing control")
      };
      assert_eq!(*frame, SocketFrame::Text("a".repeat(bound)));
      assert_eq!(view.read_limit(), None);
      read_disconnect(view).await;
      let limit = view.read_limit().unwrap();
      assert_eq!((limit.size, limit.max_size), (bound + 1, bound));
      assert!(view.next().await.is_none());
    }
    let mut next = socket.subscribe();
    assert!(matches!(
      next.next().await,
      Some(Ok(ConnectionEvent::Opened))
    ));
    read_disconnect(&mut next).await;
    assert_eq!(next.read_limit(), None);
    assert!(next.next().await.is_none());
    assert_eq!(events.read_limit().unwrap().size, bound + 1);
    let mut cancelled = socket.subscribe();
    socket.shutdown();
    assert!(matches!(
      cancelled.next().await,
      Some(Ok(ConnectionEvent::Cancelled))
    ));
    assert_eq!(cancelled.read_limit(), None);
    peer.await.unwrap();
    driver.await.unwrap().unwrap();
  }

  for (frame, message, fragmented, bound) in [
    (16, 32, false, 16),
    (32, 16, false, 16),
    (12, 16, true, 16),
    (32, 19, false, 19),
  ] {
    tokio::time::timeout(
      Duration::from_secs(5),
      check(frame, message, fragmented, bound),
    )
    .await
    .unwrap();
  }
}
