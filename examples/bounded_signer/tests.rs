use super::*;
use applecider::event::SignError;
use futures_util::StreamExt;
use serde_json::{Value, json};
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn host_reply() -> Event {
  let fixtures: std::collections::HashMap<String, Event> =
    serde_json::from_str(include_str!("../../dev/behavior/reference/events.json")).unwrap();
  fixtures["NOTE_60"].clone()
}

fn account() -> AccountSession {
  AccountSession::new(
    host_reply().pubkey.parse().unwrap(),
    Capacity::new(5).unwrap(),
  )
}

#[tokio::test]
async fn loopback_reports_keep_destinations_and_never_resend() {
  tokio::time::timeout(Duration::from_secs(8), demo())
    .await
    .unwrap()
    .unwrap();
}

#[tokio::test]
async fn denial_changed_draft_and_invalid_signature_cannot_publish() {
  let session = account();
  let approved = note_draft(host_reply().pubkey.parse().unwrap(), 60, "not a profile");
  let mut changed = approved.clone();
  changed.content = "changed after review".into();
  for (candidate, grant) in [(&approved, false), (&changed, true)] {
    let result = session
      .sign(
        candidate,
        |value| grant && value == &approved,
        async |_| -> Result<Event, ()> { panic!("denied signer invoked") },
      )
      .await;
    assert!(matches!(result, Err(SignError::Denied)));
  }
  let mismatch = session
    .sign(&changed, |_| true, async |_| Ok::<_, ()>(host_reply()))
    .await;
  assert!(matches!(mismatch, Err(SignError::Mismatch)));
  let invalid = session
    .sign(
      &approved,
      |_| true,
      async |_| {
        let mut event = host_reply();
        event.sig = "0".repeat(128);
        Ok::<_, ()>(event)
      },
    )
    .await;
  assert!(matches!(invalid, Err(SignError::Invalid(_))));
}

#[tokio::test]
async fn switching_accounts_cannot_reuse_draft_approval() {
  let draft = note_draft(host_reply().pubkey.parse().unwrap(), 60, "not a profile");
  let other = Keys::generate();
  let switched = AccountSession::new(other.public_key(), Capacity::new(1).unwrap());
  let result = switched
    .sign(
      &draft,
      |_| true,
      async |_| -> Result<Event, ()> { panic!("wrong account reached signer") },
    )
    .await;
  assert!(matches!(result, Err(SignError::Denied)));
  let result = account()
    .sign(
      &draft,
      |_| true,
      async |_| sign(&other, &note_draft(other.public_key(), 60, "not a profile")).await,
    )
    .await;
  assert!(matches!(result, Err(SignError::Mismatch)));
}

#[tokio::test]
async fn approval_revocation_during_host_reply_rejects_the_reply() {
  let session = account();
  let draft = note_draft(host_reply().pubkey.parse().unwrap(), 60, "not a profile");
  let allowed = std::cell::Cell::new(true);
  let result = session
    .sign(
      &draft,
      |_| allowed.get(),
      async |_| {
        allowed.set(false);
        Ok::<_, ()>(host_reply())
      },
    )
    .await;
  assert!(matches!(result, Err(SignError::Denied)));
}

#[tokio::test]
async fn cancellation_drops_pending_signer_and_revocation_blocks_future_calls() {
  let session = account();
  let draft = note_draft(host_reply().pubkey.parse().unwrap(), 60, "not a profile");
  let (reply, pending) = tokio::sync::oneshot::channel::<Event>();
  let mut signing = Box::pin(session.sign(&draft, |_| true, async move |_| pending.await));
  std::future::poll_fn(|cx| {
    assert!(std::future::Future::poll(signing.as_mut(), cx).is_pending());
    std::task::Poll::Ready(())
  })
  .await;
  drop(signing); // Host must separately cancel any external signer resources.
  assert!(reply.is_closed());
  session.revoke();
  let result = session
    .sign(
      &draft,
      |_| true,
      async |_| -> Result<Event, ()> { panic!("revoked signer invoked") },
    )
    .await;
  assert!(matches!(result, Err(SignError::Denied)));

  let event = applecider::VerifiedEvent::try_from(host_reply()).unwrap();
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let reports = session
    .publish_once(
      &event,
      &[destination(&listener)],
      &WebSocketRelayFactory,
      &policy(),
      |_, _| true,
    )
    .await
    .unwrap();
  assert!(matches!(reports[0].outcome, Attempt::Denied));
  assert!(
    tokio::time::timeout(Duration::from_millis(20), listener.accept())
      .await
      .is_err()
  );
}

#[tokio::test]
async fn revocation_after_dispatch_keeps_delivery_unknown_and_retires_driver() {
  let session = account();
  let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
  let event = applecider::VerifiedEvent::try_from(host_reply()).unwrap();
  let destinations = [destination(&listener)];
  let config = policy();
  let run = async {
    let (reports, ()) = tokio::join!(
      session.publish_once(
        &event,
        &destinations,
        &WebSocketRelayFactory,
        &config,
        |_, _| true
      ),
      async {
        let (io, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(io).await.unwrap();
        let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let wire: Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(wire, json!(["EVENT", host_reply()]));
        session.revoke();
        assert!(matches!(
          ws.next().await,
          None | Some(Ok(Message::Close(_)))
        ));
      }
    );
    let reports = reports.unwrap();
    assert!(matches!(reports[0].outcome, Attempt::Unknown(None)));
    assert!(reports[0].retirement.is_ok());
  };
  tokio::time::timeout(Duration::from_secs(4), run)
    .await
    .unwrap();
}

#[test]
fn failed_diagnostic_write_does_not_hide_later_acknowledgments() {
  use applecider::streams::DriverError;

  let destinations = [
    "ws://127.0.0.1:10001/".parse().unwrap(),
    "ws://127.0.0.1:10002/".parse().unwrap(),
  ];
  let reports: Vec<Publication<(), ()>> = vec![
    Publication {
      outcome: Attempt::Unknown(None),
      retirement: Err(DriverError("cleanup failed".into())),
    },
    Publication {
      outcome: Attempt::Accepted("stored".into()),
      retirement: Ok(()),
    },
  ];
  let mut out = Vec::new();
  let error = report_publications(&destinations, reports, &mut out, &mut [][..]).unwrap_err();
  assert_eq!(error.kind(), std::io::ErrorKind::WriteZero);
  assert_eq!(
    String::from_utf8(out).unwrap(),
    format!(
      "{:?}: delivery unknown\n{:?}: accepted\n",
      destinations[0], destinations[1]
    )
  );
}

#[test]
fn early_retirement_errors_preserve_later_acknowledgments() {
  use applecider::{relay::RelayIdentity, streams::DriverError};

  let destinations: Vec<RelayIdentity> = [
    "ws://127.0.0.1:10001/",
    "ws://127.0.0.1:10002/",
    "ws://127.0.0.1:10003/",
  ]
  .map(|url| url.parse().unwrap())
  .into();
  let reports: Vec<Publication<(), ()>> = vec![
    Publication {
      outcome: Attempt::Unknown(None),
      retirement: Err(DriverError("first cleanup failed".into())),
    },
    Publication {
      outcome: Attempt::Accepted("stored".into()),
      retirement: Ok(()),
    },
    Publication {
      outcome: Attempt::Rejected("blocked".into()),
      retirement: Err(DriverError("last cleanup failed".into())),
    },
  ];
  let mut out = Vec::new();
  let mut errors = Vec::new();
  let result = report_publications(&destinations, reports, &mut out, &mut errors);
  assert!(result.is_err());
  let out = String::from_utf8(out).unwrap();
  let errors = String::from_utf8(errors).unwrap();
  assert_eq!(
    out,
    format!(
      "{:?}: delivery unknown\n{:?}: accepted\n{:?}: rejected\n",
      destinations[0], destinations[1], destinations[2]
    )
  );
  assert_eq!(
    errors,
    format!(
      "{:?}: driver retirement failed: first cleanup failed\n{:?}: driver retirement failed: last cleanup failed\n",
      destinations[0], destinations[2]
    )
  );
}
