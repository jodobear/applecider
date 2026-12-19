use super::*;
use futures_util::StreamExt;

#[test]
fn public_state_and_send_contract_is_identifier_free() {
  fn observe(socket: &ManagedSocket) {
    let _: BoxStream<ConnectionState> = socket.state();
    let _: BoxStream<BackoffState> = socket.backoff_state();
    let _: Result<(), LeaseSendError> = socket.try_send(SocketFrame::Text(String::new()));
  }
  let _ = observe;
  assert!(ConnectionState::Open.is_open());
  assert!(
    ConnectionState::KeepingAlive {
      until: Instant::now()
    }
    .is_open()
  );
}

#[tokio::test]
async fn passive_observation_does_not_create_demand() {
  let (socket, _driver) =
    managed_socket("wss://example.test", ConnectionConfig::default()).unwrap();
  let mut states = socket.state();
  assert!(matches!(
    states.next().await,
    Some(ConnectionState::Dormant)
  ));
  assert_eq!(socket.shared.demand.load(Ordering::Acquire), 0);
}
