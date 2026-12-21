//! A host approves a specific draft. Only the verified reply enters its feed.
use applecider::{
  Event, Filter, VerifyErrorKind,
  content::media_attachments,
  event::{SignError, note_draft, sign_with},
  store::EventStore,
  streams::Capacity,
};
use futures_util::FutureExt;
use nostr::{event::Tag, key::Keys};
use std::cell::Cell;

#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::{Event, VerifiedEvent};
}
use fixtures::{ALICE, LOW_42, NOTE_60, NOW, event, signed, verified};

#[tokio::test]
async fn only_the_approved_note_enters_the_filtered_feed() {
  let keys = Keys::parse(&format!("{:064x}", 3)).unwrap();
  let hash = "a".repeat(64);
  let text = format!("See https://example.org/{hash}.png");
  let mut draft = note_draft(keys.public_key(), 0, &text);
  assert!(draft.tags.is_empty());
  assert!(draft.id.is_none());
  let tag = Tag::parse(["t", "one"]).unwrap();
  draft.tags.push(tag.clone());
  draft.tags.push(tag);
  let fixture = signed(3, 1, 0, &[&["t", "one"], &["t", "one"]], &text);
  let result = sign_with(
    &draft,
    |d| d == &draft,
    async |_| Ok::<_, ()>(fixture.clone().into_event()),
  )
  .await
  .unwrap();

  let mut store = EventStore::new();
  store.insert(verified(LOW_42), None, NOW);
  store.insert(result, None, NOW);
  let filter: Filter = serde_json::from_str(r##"{"kinds":[1],"#t":["one"],"until":0}"##).unwrap();
  let page = store.timeline(&filter, Capacity::new(2).unwrap());
  assert_eq!(page.events.len(), 1);
  let note = page.events[0].as_event();
  assert_eq!(note.id, fixture.as_event().id);
  let media: Vec<_> = media_attachments(&note.content).collect();
  assert_eq!(media.len(), 1);
  assert_eq!(media[0].sha256, hash);
}

#[tokio::test]
async fn rejects_field_changes_and_bad_signatures() {
  let draft = note_draft(ALICE.parse().unwrap(), 60, "not a profile");
  for change in [
    |e: &mut Event| e.pubkey = event(fixtures::BOB_50).pubkey,
    |e: &mut Event| e.created_at += 1,
    |e: &mut Event| e.kind += 1,
    |e: &mut Event| e.content.push(' '),
    |e: &mut Event| e.tags.push(vec!["client".into()]),
  ] {
    let mut reply = event(NOTE_60);
    change(&mut reply);
    let result = sign_with(&draft, |_| true, async |_| Ok::<_, ()>(reply)).await;
    assert!(matches!(result, Err(SignError::Mismatch)));
  }
  let mut forged = event(NOTE_60);
  forged.sig = event(LOW_42).sig;
  let result = sign_with(&draft, |_| true, async |_| Ok::<_, ()>(forged)).await;
  assert!(matches!(
    result,
    Err(SignError::Invalid(VerifyErrorKind::InvalidSignature))
  ));
}

#[tokio::test]
async fn checks_authority_before_dispatch_and_after_reply() {
  let mut draft = note_draft(ALICE.parse().unwrap(), 60, "not a profile");
  let active = Cell::new(false);
  let result = sign_with(
    &draft,
    |_| active.get(),
    async |_| -> Result<Event, ()> { panic!("denied request reached signer") },
  )
  .await;
  assert!(matches!(result, Err(SignError::Denied)));
  active.set(true);
  let result = sign_with(
    &draft,
    |_| active.get(),
    async |_| {
      active.set(false);
      Ok::<_, ()>(event(NOTE_60))
    },
  )
  .await;
  assert!(matches!(result, Err(SignError::Denied)));

  draft.ensure_id();
  draft.content.push('!');
  let result = sign_with(
    &draft,
    |_| true,
    async |_| -> Result<Event, ()> { panic!("stale ID reached signer") },
  )
  .await;
  assert!(matches!(result, Err(SignError::InvalidDraft)));
}

#[tokio::test]
async fn cancellation_drops_only_the_pending_request() {
  let draft = note_draft(ALICE.parse().unwrap(), 60, "not a profile");
  let (tx, rx) = tokio::sync::oneshot::channel::<Event>();
  let mut pending = Box::pin(sign_with(&draft, |_| true, async |_| rx.await));
  assert!((&mut pending).now_or_never().is_none());
  drop(pending);
  assert!(tx.send(event(NOTE_60)).is_err());
  let err = sign_with(
    &draft,
    |_| true,
    async |_| Err(std::io::Error::other("private")),
  )
  .await
  .unwrap_err();
  assert_eq!(err.to_string(), "external signer failed");
  assert!(std::error::Error::source(&err).is_some());
  let sibling = sign_with(&draft, |_| true, async |_| Ok::<_, ()>(event(NOTE_60)))
    .await
    .unwrap();
  assert_eq!(sibling.as_event().id, fixtures::id(NOTE_60));
}
