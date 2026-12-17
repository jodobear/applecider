use rustic_applesauce::{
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
  use rustic_applesauce::{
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
