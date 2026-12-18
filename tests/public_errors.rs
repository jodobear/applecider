//! Downstream error inspection without losing typed payloads or context.

use rustic_applesauce::relay::{
  GroupOperationError, GroupRelayError, Nip01EncodeError, PoolConfigError, PoolDriverError,
  PooledRelayError, PublishError, PublishIndeterminateCause, RelayIdentity, RelayIdentityError,
  RelayOperationError, RelayPoolError, ReqAdmissionError, WebSocketRelayFactoryError,
};
use rustic_applesauce::streams::{DriverError, SendError, ShareError};
use rustic_applesauce::transport::{ConnectionConfigError, ManagedSocketSetupError};
use std::convert::Infallible;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug)]
struct MembershipError {
  revision: u64,
}

impl fmt::Display for MembershipError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "membership revision {} rejected", self.revision)
  }
}

impl Error for MembershipError {}

// Backend parent values need Debug, but need not implement Error or Display.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Parent(u8);

fn cause<E: Error + 'static>(error: &dyn Error) -> &E {
  error.source().unwrap().downcast_ref::<E>().unwrap()
}

#[test]
fn public_errors_membership_preserves_detail_and_typed_source() {
  let error = GroupOperationError::Membership(MembershipError { revision: 42 });
  assert_eq!(
    error.to_string(),
    "group membership failed: membership revision 42 rejected"
  );
  assert_eq!(cause::<MembershipError>(&error).revision, 42);

  let shared = GroupOperationError::Membership(ShareError::Source(MembershipError { revision: 7 }));
  let source = cause::<ShareError<MembershipError>>(&shared);
  assert!(matches!(
    source,
    ShareError::Source(MembershipError { revision: 7 })
  ));
  assert!(source.source().is_none()); // ShareError only requires Debug + Display.
  assert_eq!(
    shared.to_string(),
    "group membership failed: membership revision 7 rejected"
  );
  let strings: &dyn Error = &ShareError::Source(String::from("membership stopped"));
  assert_eq!(strings.to_string(), "membership stopped");
}

#[test]
fn public_errors_group_chain_reaches_protocol_input_and_factory_payload() {
  type GroupError = GroupRelayError<MembershipError, RelayOperationError<Parent>>;
  let error: GroupError = GroupRelayError::Operation(PooledRelayError::Relay(
    RelayOperationError::InvalidInput(Nip01EncodeError("invalid filter selector".into())),
  ));
  let pooled = cause::<PooledRelayError<RelayOperationError<Parent>>>(&error);
  let protocol = cause::<RelayOperationError<Parent>>(pooled);
  assert_eq!(
    cause::<Nip01EncodeError>(protocol).0,
    "invalid filter selector"
  );
  assert_eq!(
    error.to_string(),
    "pooled relay operation failed: relay operation failed: invalid request input: invalid filter selector"
  );

  let error: GroupError =
    GroupRelayError::Pool(Arc::new(RelayPoolError::Factory(MembershipError {
      revision: 19,
    })));
  let pool = cause::<RelayPoolError<MembershipError>>(&error);
  assert_eq!(cause::<MembershipError>(pool).revision, 19);
  assert_eq!(
    error.to_string(),
    "pooled relay lookup failed: relay factory failed: membership revision 19 rejected"
  );
}

#[test]
fn public_errors_pool_setup_config_and_driver_keep_causes() {
  let error: RelayPoolError<Infallible> =
    RelayPoolError::Identity(RelayIdentity::try_new("not a relay URL").unwrap_err());
  assert!(matches!(
    cause::<RelayIdentityError>(&error),
    RelayIdentityError::InvalidUrl(_)
  ));
  let error: RelayPoolError<Infallible> = RelayPoolError::Config(PoolConfigError::Connection(
    ConnectionConfigError::ZeroEventCapacity,
  ));
  let config = cause::<PoolConfigError>(&error);
  assert_eq!(
    cause::<ConnectionConfigError>(config),
    &ConnectionConfigError::ZeroEventCapacity
  );
  let error = WebSocketRelayFactoryError::Setup(ManagedSocketSetupError::InvalidConfig(
    ConnectionConfigError::ZeroConnectTimeout,
  ));
  let setup = cause::<ManagedSocketSetupError>(&error);
  assert_eq!(
    cause::<ConnectionConfigError>(setup),
    &ConnectionConfigError::ZeroConnectTimeout
  );
  let error = PoolDriverError::ChildDriver {
    generation: 9,
    error: DriverError("driver stopped".into()),
  };
  assert_eq!(cause::<DriverError>(&error).0, "driver stopped");
  assert_eq!(
    error.to_string(),
    "pool child driver 9 failed: driver stopped"
  );
}

#[test]
fn public_errors_protocol_admission_preserves_send_and_input_causes() {
  let send = SendError::Failed("queue rejected command".into());
  let request = RelayOperationError::<Parent>::Admission(send.clone());
  assert_eq!(cause::<SendError>(&request), &send);
  let publish = PublishError::<Parent>::Admission(send.clone());
  assert_eq!(cause::<SendError>(&publish), &send);
  let admission = ReqAdmissionError::Transport(send.clone());
  assert_eq!(cause::<SendError>(&admission), &send);
  let invalid = ReqAdmissionError::InvalidInput(Nip01EncodeError("empty filters".into()));
  assert_eq!(cause::<Nip01EncodeError>(&invalid).0, "empty filters");
}

#[test]
fn public_errors_leaf_categories_and_nonerror_parents_have_no_source() {
  let timeout: GroupOperationError = GroupOperationError::Timeout {
    duration: Duration::from_secs(2),
  };
  assert!(timeout.source().is_none());
  let capacity: GroupOperationError = GroupOperationError::TooManyMembers {
    capacity: 1,
    actual: 2,
  };
  assert!(capacity.source().is_none());
  let request = RelayOperationError::Transport(Parent(3));
  assert!(request.source().is_none());
  assert!(matches!(request, RelayOperationError::Transport(Parent(3))));
  for publish in [
    PublishError::Transport(Parent(4)),
    PublishError::Cancelled(Parent(5)),
    PublishError::Indeterminate {
      cause: PublishIndeterminateCause::Transport(Parent(6)),
    },
  ] {
    assert!(publish.source().is_none());
  }
  assert!(
    RelayOperationError::<Parent>::ReplyViewExhausted
      .source()
      .is_none()
  );
  assert!(PooledRelayError::<Infallible>::Removed.source().is_none());
  assert!(RelayPoolError::<Infallible>::Shutdown.source().is_none());
  let conflict: RelayPoolError<Infallible> = RelayPoolError::ConfigurationConflict {
    identity: RelayIdentity::try_new("wss://relay.example/private?token=secret").unwrap(),
  };
  assert!(conflict.source().is_none());
  assert_eq!(
    conflict.to_string(),
    "relay already has incompatible physical settings"
  );
}
