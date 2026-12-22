//! A host approves a specific draft. Only the verified reply enters its feed.
use applecider::{
  Event, Filter, VerifiedEvent, VerifyErrorKind,
  content::media_attachments,
  event::{ReplyError, ReplyTarget, SignError, note_ancestry, note_draft, reply_draft, sign_with},
  relay::RelayIdentity,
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

#[tokio::test]
async fn marked_replies_keep_root_parent_and_feed_separate() {
  let root = verified(NOTE_60);
  let id = root.as_event().id.as_str();
  let bob = Keys::parse(&format!("{:064x}", 3)).unwrap().public_key();
  let carol = Keys::parse(&format!("{:064x}", 4)).unwrap().public_key();
  let extra = Keys::parse(&format!("{:064x}", 5)).unwrap().public_key();
  let direct = signed(
    3,
    1,
    61,
    &[
      &["e", id, "", "root", ALICE],
      &["e", id, "", "reply", ALICE],
      &["p", ALICE],
    ],
    "hello 🌱",
  );
  let parent = direct.as_event().id.as_str();
  let nested = signed(
    4,
    1,
    62,
    &[
      &["e", id, "", "root", ALICE],
      &["e", parent, "", "reply", &bob.to_hex()],
      &["p", ALICE],
      &["p", &bob.to_hex()],
      &["p", &extra.to_hex()],
    ],
    "nested",
  );
  // The selected parent now has distinct root and reply IDs.
  let next = reply_draft(
    extra,
    63,
    "deeper",
    ReplyTarget {
      root: &root,
      parent: &nested,
    },
    &[],
  )
  .unwrap();
  let expected = signed(
    5,
    1,
    63,
    &[
      &["e", id, "", "root", ALICE],
      &["e", &nested.as_event().id, "", "reply", &carol.to_hex()],
      &["p", ALICE],
      &["p", &carol.to_hex()],
    ],
    "deeper",
  );
  assert_eq!(next.compute_id().to_hex(), expected.as_event().id);
  let mut store = EventStore::new();
  store.insert(root.clone(), None, NOW);
  let peers =
    ["ws://127.0.0.1:9001", "ws://127.0.0.1:9002"].map(|url| RelayIdentity::try_new(url).unwrap());
  for (expected, draft, immediate) in [
    (
      &direct,
      reply_draft(
        bob,
        61,
        "hello 🌱",
        ReplyTarget {
          root: &root,
          parent: &root,
        },
        &[],
      )
      .unwrap(),
      id,
    ),
    (
      &nested,
      reply_draft(
        carol,
        62,
        "nested",
        ReplyTarget {
          root: &root,
          parent: &direct,
        },
        &[extra, bob, extra],
      )
      .unwrap(),
      parent,
    ),
  ] {
    assert!(draft.id.is_none());
    assert_eq!(draft.compute_id().to_hex(), expected.as_event().id);
    let verified = sign_with(
      &draft,
      |_| true,
      async |_| Ok::<_, ()>(expected.clone().into_event()),
    )
    .await
    .unwrap();
    let refs = note_ancestry(&verified).unwrap().unwrap();
    assert_eq!((refs.root, refs.parent), (id, immediate));
    for peer in &peers {
      store.insert(verified.clone(), Some(peer.clone()), NOW);
    }
    assert_eq!(
      store.seen_on(&expected.as_event().id).unwrap(),
      &peers.clone().into()
    );
  }
  let unrelated = signed(5, 1, 63, &[], "elsewhere");
  store.insert(unrelated, None, NOW);
  let ids = |filter| {
    store
      .timeline(&filter, Capacity::new(10).unwrap())
      .events
      .into_iter()
      .map(|e| e.into_event().id)
      .collect::<Vec<_>>()
  };
  let filter = |value| serde_json::from_value::<Filter>(value).unwrap();
  assert_eq!(
    ids(filter(serde_json::json!({"authors":[ALICE],"kinds":[1]}))),
    [id]
  );
  assert_eq!(
    ids(filter(serde_json::json!({"#e":[id],"kinds":[1]}))),
    [nested.as_event().id.as_str(), parent]
  );
  assert_eq!(
    ids(filter(serde_json::json!({"#e":[parent],"kinds":[1]}))),
    [nested.as_event().id.as_str()]
  );
}

#[test]
fn refuses_ambiguous_or_unrelated_reply_targets() {
  let root = verified(NOTE_60);
  let id = root.as_event().id.as_str();
  let other = signed(3, 1, 61, &[], "other");
  let author = ALICE.parse().unwrap();
  let reply = |root: &VerifiedEvent, parent: &VerifiedEvent| {
    reply_draft(author, 62, "text", ReplyTarget { root, parent }, &[])
  };
  assert_eq!(reply(&root, &other).unwrap_err(), ReplyError::WrongRoot);
  assert_eq!(
    reply(&root, &verified(LOW_42)).unwrap_err(),
    ReplyError::NotNote
  );
  let invalid = nostr::key::PublicKey::from_byte_array([255; 32]);
  let error = reply_draft(
    author,
    62,
    "text",
    ReplyTarget {
      root: &root,
      parent: &root,
    },
    &[invalid],
  )
  .unwrap_err();
  assert_eq!(error, ReplyError::InvalidMention);
  assert_eq!(error.to_string(), "invalid mention public key");
  let marker = &["e", id, "", "root"][..];
  let single = signed(3, 1, 61, &[marker], "direct");
  assert_eq!(reply(&single, &single).unwrap_err(), ReplyError::WrongRoot);
  assert_eq!(reply(&other, &single).unwrap_err(), ReplyError::WrongRoot);
  for tags in [
    vec![marker, marker],
    vec![marker, &["e", &other.as_event().id, "", "root"]],
    vec![marker, &["e", id, "", "reply"], &["e", id, "", "reply"]],
    vec![&["e", id]],
    vec![&["e", "bad", "", "root"]],
    vec![&["e", id, "", "unknown"]],
  ] {
    let parent = signed(3, 1, 61, &tags, "ambiguous");
    assert_eq!(
      reply(&root, &parent).unwrap_err(),
      ReplyError::InvalidAncestry
    );
  }
}

#[test]
fn accepts_single_markers_without_forwarding_hints_or_mentions() {
  let root = verified(NOTE_60);
  let id = root.as_event().id.as_str();
  let mention = signed(3, 1, 61, &[&["e", id, "", "mention"], &["q", id]], "quote");
  assert!(note_ancestry(&mention).unwrap().is_none());
  for marker in ["reply", "root"] {
    let parent = signed(
      3,
      1,
      61,
      &[
        &["e", id, "ws://127.0.0.1:9003", marker],
        &["p", ALICE, "ws://127.0.0.1:9003"],
        &["p", &event(fixtures::BOB_50).pubkey],
      ],
      "direct",
    );
    let draft = reply_draft(
      ALICE.parse().unwrap(),
      62,
      "nested",
      ReplyTarget {
        root: &root,
        parent: &parent,
      },
      &[],
    )
    .unwrap();
    let p = parent.as_event();
    let expected = signed(
      4,
      1,
      62,
      &[
        &["e", id, "", "root", ALICE],
        &["e", &p.id, "", "reply", &p.pubkey],
        &["p", ALICE],
        &["p", &p.pubkey],
      ],
      "nested",
    );
    assert!(
      draft
        .tags
        .iter()
        .map(Tag::as_slice)
        .eq(&expected.as_event().tags)
    );
  }
}

#[tokio::test]
async fn signer_cannot_switch_to_another_valid_parent() {
  let root = verified(NOTE_60);
  let other = signed(1, 1, 40, &[], "other");
  let bob = Keys::parse(&format!("{:064x}", 3)).unwrap().public_key();
  let draft = reply_draft(
    bob,
    61,
    "yes",
    ReplyTarget {
      root: &root,
      parent: &root,
    },
    &[],
  )
  .unwrap();
  let wrong = other.as_event();
  let changed = signed(
    3,
    1,
    61,
    &[
      &["e", &wrong.id, "", "root", &wrong.pubkey],
      &["e", &wrong.id, "", "reply", &wrong.pubkey],
      &["p", &wrong.pubkey],
    ],
    "yes",
  );
  let result = sign_with(
    &draft,
    |_| true,
    async |_| Ok::<_, ()>(changed.into_event()),
  )
  .await;
  assert!(matches!(result, Err(SignError::Mismatch)));
}

#[test]
fn resolves_missing_note_parents_from_verified_input_only() {
  use applecider::event::{ThreadPosition::*, resolve_note_thread};
  let root = verified(NOTE_60);
  let id = root.as_event().id.as_str();
  let marker = &["e", id, "", "root"][..];
  let reply = |parent: &VerifiedEvent| {
    signed(
      3,
      1,
      63,
      &[marker, &["e", &parent.as_event().id, "", "reply"]],
      "nested",
    )
  };
  let parent = signed(3, 1, 61, &[marker], "first");
  let child = reply(&parent);
  let grandchild = reply(&child);
  let mention = signed(3, 1, 63, &[&["e", id, "", "mention"]], "mention");
  let mut rows = vec![
    grandchild.clone(),
    child.clone(),
    child.clone(),
    mention.clone(),
    root.clone(),
  ];
  fn positions<'a>(
    root: &VerifiedEvent,
    rows: &'a [VerifiedEvent],
  ) -> Vec<(&'a str, applecider::event::ThreadPosition<'a>)> {
    resolve_note_thread(root, rows)
      .unwrap()
      .into_iter()
      .map(|(note, position)| (note.as_event().id.as_str(), position))
      .collect()
  }
  let missing = MissingParent(&parent.as_event().id);
  assert_eq!(
    positions(&root, &rows),
    [
      (grandchild.as_event().id.as_str(), missing),
      (child.as_event().id.as_str(), missing),
      (mention.as_event().id.as_str(), Excluded),
    ]
  );
  rows.push(parent.clone());
  rows.reverse();
  assert_eq!(
    positions(&root, &rows),
    [
      (parent.as_event().id.as_str(), Resolved),
      (mention.as_event().id.as_str(), Excluded),
      (child.as_event().id.as_str(), Resolved),
      (grandchild.as_event().id.as_str(), Resolved),
    ]
  );
  assert_eq!(
    resolve_note_thread(&parent, &[]).unwrap_err(),
    ReplyError::WrongRoot
  );
  assert_eq!(
    resolve_note_thread(&verified(LOW_42), &rows).unwrap_err(),
    ReplyError::NotNote
  );
  let wrong = signed(
    3,
    1,
    64,
    &[&["e", &parent.as_event().id, "", "root"]],
    "other thread",
  );
  let invalid = signed(3, 1, 65, &[marker, marker], "ambiguous");
  for (note, expected) in [
    (wrong, Excluded),
    (mention, Excluded),
    (invalid, Invalid),
    (verified(LOW_42), Excluded),
  ] {
    let descendant = reply(&note);
    let a = (note.as_event().id.as_str(), expected);
    let b = (descendant.as_event().id.as_str(), Invalid);
    let mut pair = [note.clone(), descendant.clone()];
    assert_eq!(positions(&root, &pair), [a, b]);
    pair.reverse();
    assert_eq!(positions(&root, &pair), [b, a]);
  }
}
