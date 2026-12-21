//! One-shot publication with independent caller-controlled grants.
use applecider::{
  event::{SignError, note_draft},
  relay::{
    PoolConfig, PublishError, Relay, RelayConfig, RelayFactory, RelayIdentity,
    WebSocketRelayFactory,
  },
  sdk::{AccountSession, Attempt, PlanError},
  streams::{Capacity, Driver, DriverError},
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{net::TcpListener, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};

#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::{Event, VerifiedEvent};
}
use fixtures::{ALICE, NOTE_60, verified};

fn session(max: usize) -> AccountSession {
  AccountSession::new(ALICE.parse().unwrap(), Capacity::new(max).unwrap())
}

#[tokio::test]
async fn account_and_approval_are_checked_on_both_sides_of_signing() {
  let account = session(1);
  let draft = note_draft(ALICE.parse().unwrap(), 60, "not a profile");
  let other = note_draft(
    fixtures::event(fixtures::BOB_50).pubkey.parse().unwrap(),
    60,
    "not a profile",
  );
  for input in [&other, &draft] {
    let signed = account
      .sign(
        input,
        |_| input.pubkey != draft.pubkey,
        async |_| -> Result<_, ()> { panic!("unapproved signer call") },
      )
      .await;
    assert!(matches!(signed, Err(SignError::Denied)));
  }
  let result = account
    .sign(
      &draft,
      |_| true,
      async |_| Ok::<_, ()>(fixtures::event(NOTE_60)),
    )
    .await
    .unwrap();
  assert_eq!(result.as_event().id, fixtures::id(NOTE_60));
  let sibling = account.clone();
  let denied = account
    .sign(
      &draft,
      |_| true,
      async |_| {
        sibling.revoke();
        Ok::<_, ()>(fixtures::event(NOTE_60))
      },
    )
    .await;
  assert!(matches!(denied, Err(SignError::Denied)));
  assert!(matches!(
    account
      .sign(
        &draft,
        |_| true,
        async |_| -> Result<_, ()> { panic!("revoked signer call") }
      )
      .await,
    Err(SignError::Denied)
  ));
}

async fn serve(listener: &TcpListener, ack: Option<bool>, stop: Option<AccountSession>) {
  let (io, _) = listener.accept().await.unwrap();
  let mut peer = accept_async(io).await.unwrap();
  let text = peer.next().await.unwrap().unwrap().into_text().unwrap();
  let event: Value = serde_json::from_str(NOTE_60).unwrap();
  assert_eq!(
    serde_json::from_str::<Value>(&text).unwrap(),
    json!(["EVENT", event])
  );
  peer
    .send(Message::text(
      json!(["OK", "f".repeat(64), true, "wrong"]).to_string(),
    ))
    .await
    .unwrap();
  if let Some(accepted) = ack {
    peer
      .send(Message::text(
        json!(["OK", event["id"], accepted, "observed"]).to_string(),
      ))
      .await
      .unwrap();
  }
  if let Some(session) = stop {
    session.revoke();
  }
  match peer.next().await {
    None | Some(Ok(Message::Close(_))) => {}
    other => panic!("unexpected second write {other:?}"),
  }
}

fn destination(listener: &TcpListener) -> RelayIdentity {
  RelayIdentity::try_new(format!("ws://{}", listener.local_addr().unwrap())).unwrap()
}

fn config(timeout: Duration) -> PoolConfig {
  PoolConfig::default()
    .with_retry_attempts(2)
    .with_relay_config(RelayConfig {
      publish_timeout: timeout,
      ..RelayConfig::default()
    })
}

#[tokio::test]
async fn independent_peers_preserve_negative_and_uncertain_outcomes_without_resending() {
  let run = async {
    let mut peers = Vec::new();
    for _ in 0..4 {
      peers.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let relays: Vec<_> = peers.iter().map(destination).collect();
    let account = session(4);
    let note = verified(NOTE_60);
    let policy = config(Duration::from_millis(750));
    let publish = account.publish_once(&note, &relays, &WebSocketRelayFactory, &policy, |v, r| {
      v.as_event().id == fixtures::id(NOTE_60) && r != &relays[3]
    });
    let (reports, _, _, _) = tokio::join!(
      publish,
      serve(&peers[0], Some(true), None),
      serve(&peers[1], Some(false), None),
      serve(&peers[2], None, None)
    );
    let results: Vec<_> = reports
      .unwrap()
      .into_iter()
      .map(|row| {
        row.retirement.unwrap();
        row.outcome
      })
      .collect();
    let [
      Attempt::Accepted(yes),
      Attempt::Rejected(no),
      Attempt::Unknown(Some(PublishError::Timeout { duration })),
      Attempt::Denied,
    ] = results.as_slice()
    else {
      panic!("unexpected publication outcomes: {results:?}");
    };
    assert_eq!(yes, "observed");
    assert_eq!(no, "observed");
    assert_eq!(*duration, Duration::from_millis(750));
    for peer in peers {
      assert!(
        timeout(Duration::from_millis(20), peer.accept())
          .await
          .is_err()
      );
    }
  };
  timeout(Duration::from_secs(8), run).await.unwrap();
}

#[tokio::test]
async fn refused_plans_and_revocation_do_not_create_more_contacts() {
  let run = async {
    let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay = destination(&peer);
    let one = std::slice::from_ref(&relay);
    let duplicates = [relay.clone(), relay.clone()];
    let account = session(2);
    let note = verified(NOTE_60);
    let cfg = config(Duration::from_secs(30));
    let factory = WebSocketRelayFactory;
    assert!(matches!(
      account
        .publish_once(&note, &duplicates, &factory, &cfg, |_, _| true)
        .await,
      Err(PlanError::Duplicate)
    ));
    assert!(matches!(
      session(1)
        .publish_once(&note, &duplicates, &factory, &cfg, |_, _| true)
        .await,
      Err(PlanError::TooMany)
    ));
    assert!(matches!(
      account
        .publish_once(&note, &[], &factory, &cfg, |_, _| true)
        .await,
      Err(PlanError::Empty)
    ));
    let config_error = account
      .publish_once(&note, one, &factory, &config(Duration::ZERO), |_, _| true)
      .await
      .unwrap_err();
    assert!(matches!(config_error, PlanError::Config(_)));
    let cause = std::error::Error::source(&config_error).unwrap();
    assert!(!cause.to_string().is_empty());
    assert_eq!(config_error.to_string(), cause.to_string());
    assert!(matches!(
      account
        .publish_once(&verified(fixtures::BOB_50), one, &factory, &cfg, |_, _| {
          true
        })
        .await,
      Err(PlanError::WrongAccount)
    ));
    let fresh = session(1);
    let cancelled = fresh
      .publish_once(&note, one, &factory, &cfg, |_, _| {
        fresh.revoke();
        true
      })
      .await
      .unwrap();
    assert!(matches!(cancelled[0].outcome, Attempt::Denied));
    assert!(
      timeout(Duration::from_millis(20), peer.accept())
        .await
        .is_err()
    );
    let (outcomes, ()) = tokio::join!(
      account.publish_once(&note, one, &factory, &cfg, |_, _| true),
      serve(&peer, None, Some(account.clone()))
    );
    assert!(matches!(
      outcomes.unwrap()[0].outcome,
      Attempt::Unknown(None)
    ));
    for (s, grant) in [(&account, true), (&session(2), false)] {
      let retry = s
        .publish_once(&note, one, &factory, &cfg, |_, _| grant)
        .await
        .unwrap();
      assert!(matches!(retry[0].outcome, Attempt::Denied));
    }
    assert!(
      timeout(Duration::from_millis(20), peer.accept())
        .await
        .is_err()
    );
  };
  timeout(Duration::from_secs(8), run).await.unwrap();
}

#[tokio::test]
async fn concurrent_copies_of_one_event_cannot_share_one_ack() {
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let targets = [destination(&listener)];
  let a = session(1);
  let b = a.clone();
  let note = verified(NOTE_60);
  let cfg = config(Duration::from_secs(2));
  let run = async {
    let (x, y, (), ()) = tokio::join!(
      a.publish_once(&note, &targets, &WebSocketRelayFactory, &cfg, |_, _| true),
      b.publish_once(&note, &targets, &WebSocketRelayFactory, &cfg, |_, _| true),
      serve(&listener, Some(true), None),
      serve(&listener, Some(false), None)
    );
    let x = x.unwrap();
    let y = y.unwrap();
    assert!(matches!(
      (&x[0].outcome, &y[0].outcome),
      (Attempt::Accepted(_), Attempt::Rejected(_)) | (Attempt::Rejected(_), Attempt::Accepted(_))
    ));
    assert!(x[0].retirement.is_ok() && y[0].retirement.is_ok());
  };
  timeout(Duration::from_secs(8), run).await.unwrap();
}

#[tokio::test]
async fn revoking_pending_signing_releases_the_reply_receiver() {
  let account = session(1);
  let draft = note_draft(ALICE.parse().unwrap(), 60, "not a profile");
  let (tx, rx) = tokio::sync::oneshot::channel();
  let (started, active) = tokio::sync::oneshot::channel();
  let sign = account.sign(
    &draft,
    |_| true,
    async move |_| {
      started.send(()).unwrap();
      rx.await
    },
  );
  let stop = async {
    active.await.unwrap();
    account.revoke();
  };
  let (result, ()) = timeout(Duration::from_secs(2), async { tokio::join!(sign, stop) })
    .await
    .unwrap();
  assert!(matches!(result, Err(SignError::Denied)));
  assert!(tx.is_closed());
}

struct FailingFactory {
  setup: RelayIdentity,
  early: RelayIdentity,
  stalled: RelayIdentity,
}

impl RelayFactory for FailingFactory {
  type Socket = <WebSocketRelayFactory as RelayFactory>::Socket;
  type Error = std::io::Error;

  fn create(
    &self,
    identity: &RelayIdentity,
    config: &PoolConfig,
  ) -> Result<(Relay<Self::Socket>, Driver), Self::Error> {
    assert_eq!(config.retry_attempts(), 0);
    if identity == &self.setup {
      return Err(std::io::Error::other("setup"));
    }
    let (relay, driver) = WebSocketRelayFactory.create(identity, config).unwrap();
    let early = identity == &self.early;
    let stalled = identity == &self.stalled;
    Ok((
      relay,
      Box::pin(async move {
        if early {
          return Err(DriverError("early".into()));
        }
        driver.await?;
        if stalled {
          std::future::pending::<()>().await;
        }
        Err(DriverError("retirement".into()))
      }),
    ))
  }
}

#[tokio::test]
async fn setup_and_retirement_errors_preserve_each_known_result() {
  let mut peers = Vec::new();
  for _ in 0..4 {
    peers.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
  }
  let relays: Vec<_> = peers.iter().map(destination).collect();
  let factory = FailingFactory {
    setup: relays[0].clone(),
    early: relays[1].clone(),
    stalled: relays[3].clone(),
  };
  let account = session(4);
  let event = verified(NOTE_60);
  let mut conn = applecider::transport::ConnectionConfig::default();
  conn.websocket.close_timeout = Duration::from_millis(500);
  let policy = config(Duration::from_secs(2)).with_connection_config(conn);
  let publish = account.publish_once(&event, &relays, &factory, &policy, |_, _| true);
  let (result, (), ()) = timeout(Duration::from_secs(5), async {
    tokio::join!(
      publish,
      serve(&peers[2], Some(true), None),
      serve(&peers[3], Some(false), None)
    )
  })
  .await
  .unwrap();
  let rows = result.unwrap();
  assert_eq!(rows.len(), 4);
  assert!(matches!(&rows[3].outcome, Attempt::Rejected(s) if s=="observed"));
  assert_eq!(
    rows[3].retirement.as_ref().unwrap_err().0,
    "publication driver retirement timed out"
  );
  assert!(matches!(&rows[0].outcome, Attempt::Setup(e) if e.to_string()=="setup"));
  assert!(rows[0].retirement.is_ok());
  assert!(matches!(rows[1].outcome, Attempt::Unknown(None)));
  assert_eq!(rows[1].retirement.as_ref().unwrap_err().0, "early");
  assert!(matches!(&rows[2].outcome, Attempt::Accepted(s) if s=="observed"));
  assert_eq!(rows[2].retirement.as_ref().unwrap_err().0, "retirement");
  for peer in peers {
    assert!(
      timeout(Duration::from_millis(20), peer.accept())
        .await
        .is_err()
    );
  }
}

#[tokio::test]
async fn failed_handshake_rules_out_publication() {
  let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let targets = [destination(&peer)];
  let account = session(1);
  let note = verified(NOTE_60);
  let policy = config(Duration::from_secs(2));
  let publish = account.publish_once(&note, &targets, &WebSocketRelayFactory, &policy, |_, _| {
    true
  });
  let (result, ()) = timeout(Duration::from_secs(4), async {
    tokio::join!(publish, async { drop(peer.accept().await.unwrap()) })
  })
  .await
  .unwrap();
  let rows = result.unwrap();
  assert!(matches!(
    rows[0].outcome,
    Attempt::Unsent(PublishError::Admission(_))
  ));
  assert!(rows[0].retirement.is_ok());
  assert!(
    timeout(Duration::from_millis(20), peer.accept())
      .await
      .is_err()
  );
}
