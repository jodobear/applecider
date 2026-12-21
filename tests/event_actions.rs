//! Offline drafts and retained addressable versions through public APIs.
use applecider::{
  event::{reaction_draft, repost_draft},
  relay::RelayIdentity,
  store::EventStore,
};
use nostr::{
  event::{Kind, UnsignedEvent},
  nips::nip01::Coordinate,
};
use serde_json::json;

#[allow(dead_code)]
#[path = "../src/fixtures.rs"]
mod fixtures;
mod event {
  pub use applecider::{Event, VerifiedEvent};
}
use fixtures::{ALICE, NOTE_60, NOW, signed, verified};

fn check(draft: UnsignedEvent, kind: u16, tags: serde_json::Value, content: &str) {
  assert_eq!(
    serde_json::to_value(draft).unwrap(),
    json!({
      "pubkey": ALICE, "created_at": 82, "kind": kind, "tags": tags, "content": content
    })
  );
}

#[test]
fn actions_bind_one_verified_version_without_copying_parent_tags() {
  let author = ALICE.parse().unwrap();
  let target = signed(
    3,
    1,
    60,
    &[&["e", "other"], &["p", ALICE], &["d", "irrelevant"]],
    "hi",
  );
  let t = target.as_event();
  check(
    reaction_draft(author, 82, &target, "🌱").unwrap(),
    7,
    json!([["e", t.id], ["p", t.pubkey], ["k", "1"]]),
    "🌱",
  );
  let hint = RelayIdentity::try_new("wss://relay.example/").unwrap();
  check(
    repost_draft(author, 82, &target, &hint).unwrap(),
    6,
    json!([["e", t.id, "wss://relay.example/"], ["p", t.pubkey]]),
    &serde_json::to_string(t).unwrap(),
  );
  let protected = signed(3, 1, 61, &[&["-"]], "do not copy");
  assert!(
    repost_draft(author, 82, &protected, &hint)
      .unwrap()
      .content
      .is_empty()
  );
  let note = verified(NOTE_60);
  check(
    reaction_draft(author, 82, &note, "+").unwrap(),
    7,
    json!([["e", note.as_event().id], ["p", ALICE], ["k", "1"]]),
    "+",
  );
}

#[test]
fn addressable_actions_preserve_full_identifier_and_refuse_conflicts() {
  let author = ALICE.parse().unwrap();
  let hint = RelayIdentity::try_new("wss://relay.example/").unwrap();
  for d in ["", "part:二"] {
    let target = signed(1, 30023, 81, &[&["d", d]], "article");
    let t = target.as_event();
    let address = format!("30023:{}:{d}", t.pubkey);
    check(
      reaction_draft(author, 82, &target, "-").unwrap(),
      7,
      json!([["e", t.id], ["p", t.pubkey], ["a", address], ["k", "30023"]]),
      "-",
    );
    check(
      repost_draft(author, 82, &target, &hint).unwrap(),
      16,
      json!([
        ["e", t.id, "wss://relay.example/"],
        ["p", t.pubkey],
        ["a", address],
        ["k", "30023"]
      ]),
      &serde_json::to_string(t).unwrap(),
    );
  }
  for tags in [
    vec![&["d"][..]],
    vec![&["d", "a"], &["d", "b"]],
    vec![&["d", "a"], &["d", "a"]],
  ] {
    let target = signed(1, 30023, 81, &tags, "bad address");
    let err = reaction_draft(author, 82, &target, "+").unwrap_err();
    assert!(matches!(
      err,
      applecider::event::TargetError::AmbiguousIdentifier
    ));
    assert_eq!(err.to_string(), "invalid or repeated address identifier");
    assert!(std::error::Error::source(&err).is_none());
    assert!(repost_draft(author, 82, &target, &hint).is_err());
  }
}

#[test]
fn retained_address_uses_only_winning_versions_sightings() {
  let article = |time, text| signed(1, 30023, time, &[&["d", "article-one"]], text);
  let old = article(70, "old");
  let mut tied = [article(71, "a"), article(71, "b")];
  tied.sort_by_key(|e| e.as_event().id.clone());
  let address = Coordinate::new(
    Kind::from_u16(30023),
    old.as_event().pubkey.parse().unwrap(),
  )
  .identifier("article-one");
  let first = RelayIdentity::try_new("wss://first.example/").unwrap();
  let second = RelayIdentity::try_new("wss://second.example/").unwrap();
  for order in [[0, 1], [1, 0]] {
    let mut store = EventStore::new();
    for other in [
      signed(2, 30023, 72, &[&["d", "article-one"]], "wrong author"),
      signed(1, 30024, 72, &[&["d", "article-one"]], "wrong kind"),
      signed(1, 30023, 72, &[&["d", "article-two"]], "other"),
    ] {
      store.insert(other, None, NOW);
    }
    assert!(store.addressable(&address).is_none());
    for index in order {
      store.insert(
        tied[index].clone(),
        Some([second.clone(), first.clone()][index].clone()),
        NOW,
      );
    }
    store.insert(old.clone(), Some(first.clone()), NOW);
    let (winner, peers) = store.addressable(&address).unwrap();
    assert_eq!(winner.as_event().id, tied[0].as_event().id);
    assert_eq!(peers, &[second.clone()].into());
    assert_eq!(store.len(), 6);
    assert_eq!(
      store.seen_on(&old.as_event().id).unwrap(),
      &[first.clone()].into()
    );
  }
}

#[test]
fn address_lookup_excludes_malformed_rows_and_only_claims_retained_history() {
  use applecider::streams::Capacity;
  let no_d = signed(1, 30023, 75, &[], "absent d");
  let pubkey = no_d.as_event().pubkey.parse().unwrap();
  let address = Coordinate::new(Kind::from_u16(30023), pubkey);
  let mut store = EventStore::new().with_event_capacity(Capacity::new(3).unwrap());
  let duplicate = signed(1, 30023, 76, &[&["d", ""], &["d", "hidden"]], "duplicate d");
  let malformed = signed(1, 30023, 77, &[&["d"]], "malformed d");
  store.insert(no_d.clone(), None, NOW);
  store.insert(duplicate.clone(), None, NOW);
  store.insert(malformed, None, NOW);
  assert_eq!(
    store.addressable(&address).unwrap().0.as_event().id,
    no_d.as_event().id
  );
  assert!(store.get(&duplicate.as_event().id).is_some());
  store.insert(signed(1, 1, 78, &[], "not an article"), None, NOW);
  assert!(store.addressable(&address).is_none());
  assert!(
    store
      .addressable(&Coordinate::new(Kind::TextNote, pubkey))
      .is_none()
  );
  let row = no_d.as_event();
  check(
    reaction_draft(ALICE.parse().unwrap(), 82, &no_d, "+").unwrap(),
    7,
    json!([
      ["e", row.id],
      ["p", row.pubkey],
      ["a", format!("30023:{}:", row.pubkey)],
      ["k", "30023"]
    ]),
    "+",
  );
}

#[test]
fn reposts_embed_signed_bytes_and_distinguish_replaceable_targets() {
  let author = ALICE.parse().unwrap();
  let hint = RelayIdentity::try_new("wss://relay.example/").unwrap();
  let note = verified(NOTE_60);
  check(
    repost_draft(author, 82, &note, &hint).unwrap(),
    6,
    json!([
      ["e", note.as_event().id, "wss://relay.example/"],
      ["p", ALICE]
    ]),
    NOTE_60,
  );
  let profile = verified(fixtures::STRAY_D_44);
  check(
    repost_draft(author, 82, &profile, &hint).unwrap(),
    16,
    json!([
      ["e", profile.as_event().id, "wss://relay.example/"],
      ["p", ALICE],
      ["a", format!("0:{ALICE}:")],
      ["k", "0"]
    ]),
    fixtures::STRAY_D_44,
  );
  check(
    reaction_draft(author, 82, &profile, "+").unwrap(),
    7,
    json!([["e", profile.as_event().id], ["p", ALICE], ["k", "0"]]),
    "+",
  );
  let other = signed(3, 65535, 80, &[&["d", "stray"], &["-"]], "protected");
  let t = other.as_event();
  check(
    repost_draft(author, 82, &other, &hint).unwrap(),
    16,
    json!([
      ["e", t.id, "wss://relay.example/"],
      ["p", t.pubkey],
      ["k", "65535"]
    ]),
    "",
  );
}

#[test]
fn repost_encoding_error_retains_its_cause() {
  use applecider::event::TargetError;
  use std::error::Error;

  let cause = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
  let message = cause.to_string();
  let error = TargetError::Encoding(cause);
  assert_eq!(error.to_string(), "could not encode repost target");
  assert_eq!(error.source().unwrap().to_string(), message);
}
