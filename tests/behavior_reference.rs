//! Public Rust observations paired with independently specified upstream cases.
#[path = "behavior_reference/content.rs"]
mod content;
#[path = "behavior_reference/core.rs"]
mod core_reference;

use applecider::profile::ProfileContent;
use applecider::relay::RelayIdentity;
use applecider::store::EventStore;
use applecider::streams::Capacity;
use applecider::{Event, Filter, VerifiedEvent};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[path = "behavior_reference/relay.rs"]
mod relay;

fn fixtures() -> Value {
  serde_json::from_str(include_str!("../dev/behavior/reference/events.json")).unwrap()
}
fn raw(name: &str) -> Event {
  serde_json::from_value(fixtures()[name].clone()).unwrap()
}
fn verified(name: &str) -> VerifiedEvent {
  VerifiedEvent::try_from(raw(name)).unwrap()
}
fn label(event: &VerifiedEvent) -> String {
  fixtures()
    .as_object()
    .unwrap()
    .iter()
    .find(|(_, e)| e["id"] == event.as_event().id)
    .unwrap()
    .0
    .clone()
}
fn page(store: &EventStore) -> Value {
  json!(
    store
      .timeline(&Filter::default(), Capacity::new(20).unwrap())
      .events
      .iter()
      .map(label)
      .collect::<Vec<_>>()
  )
}
fn observe(id: &str) -> Value {
  let filter = match id {
    "filter-kind" => Some(json!({"kinds":[0]})),
    "filter-wrong-kind" => Some(json!({"kinds":[1]})),
    "filter-empty-authors" => Some(json!({"authors":[]})),
    "filter-inclusive-time" => Some(json!({"since":42,"until":42})),
    "filter-limit-zero" => Some(json!({"limit":0})),
    "filter-and-tags" => Some(json!({"&t":["cat","black"]})),
    "filter-and-missing" => Some(json!({"&t":["cat","white"]})),
    "filter-or-tags" => Some(json!({"#t":["white","cat"]})),
    "filter-empty-tag" => Some(json!({"#t":[]})),
    "filter-until-zero" => Some(json!({"until":0})),
    "filter-long-tag" => Some(json!({"#long":["v"]})),
    _ => None,
  };
  let mut base = raw("LOW_42");
  base.tags = vec![
    vec!["t".into(), "cat".into()],
    vec!["t".into(), "black".into()],
    vec!["long".into(), "v".into()],
    vec!["empty".into(), "".into()],
  ];
  if let Some(filter) = filter {
    return json!(
      serde_json::from_value::<Filter>(filter)
        .unwrap()
        .matches(&base)
    );
  }
  let mut store = EventStore::new();
  match id {
    "readonly-signer" => {
      use applecider::event::{ReadOnlySigner, SigningDenied};
      use nostr::event::{EventBuilder, FinalizeEvent, FinalizeUnsignedEvent, Kind, SignEvent};
      use nostr::key::{GetPublicKey, PublicKey};

      let key = PublicKey::from_hex(&raw("LOW_42").pubkey).unwrap();
      let signer = ReadOnlySigner(key);
      let draft = EventBuilder::new(Kind::TextNote, "draft");
      assert!(draft.clone().finalize(&signer).is_err());
      let result = signer.sign_event(draft.finalize_unsigned(key));
      json!({
        "key": signer.get_public_key().unwrap().to_hex(),
        "rejected": matches!(result, Err(SigningDenied))
      })
    }
    "replacement-invalid-source" => {
      store.insert(
        verified("LOW_42"),
        Some(RelayIdentity::try_new("wss://a.example/").unwrap()),
        1000,
      );
      let mut bad = raw("LOW_42");
      bad.content.push('!');
      if let Ok(event) = VerifiedEvent::try_from(bad) {
        store.insert(
          event,
          Some(RelayIdentity::try_new("wss://bad.example/").unwrap()),
          1000,
        );
      }
      json!(
        store
          .seen_on(&raw("LOW_42").id)
          .unwrap()
          .iter()
          .map(ToString::to_string)
          .collect::<Vec<_>>()
      )
    }
    "signed-verification" => {
      let good = raw("NOTE_60");
      let mut bad = good.clone();
      bad.content.push('!');
      json!([
        VerifiedEvent::try_from(good).is_ok(),
        VerifiedEvent::try_from(bad).is_ok()
      ])
    }
    "duplicate-sources" => {
      for relay in ["wss://a.example/", "wss://a.example/", "wss://b.example/"] {
        store.insert(
          verified("NOTE_60"),
          Some(RelayIdentity::try_new(relay).unwrap()),
          1000,
        );
      }
      json!(
        store
          .seen_on(&raw("NOTE_60").id)
          .unwrap()
          .iter()
          .map(ToString::to_string)
          .collect::<Vec<_>>()
      )
    }
    "timeline-distinct-seconds" | "timeline-tie-order" | "profile-history" => {
      let names: &[&str] = match id {
        "timeline-distinct-seconds" => &["OLD_41", "LOW_42", "NOTE_60"],
        "timeline-tie-order" => &["LOW_42", "HIGH_42"],
        _ => &["OLD_41", "LOW_42"],
      };
      for name in names {
        store.insert(verified(name), None, 1000);
      }
      page(&store)
    }
    "profile-winner" => {
      for name in ["HIGH_42", "LOW_42"] {
        store.insert(verified(name), None, 1000);
      }
      json!(label(
        store
          .profile(&raw("LOW_42").pubkey)
          .unwrap()
          .current()
          .unwrap()
      ))
    }
    "profile-content" => json!(
      ProfileContent::parse(&raw("LOW_42").content)
        .unwrap()
        .name()
    ),
    "profile-invalid-json" => json!(ProfileContent::parse(&raw("BROKEN_43").content).is_ok()),
    "profile-normalization" => json!(
      ProfileContent::parse(r#"{"website":"example.org"}"#)
        .unwrap()
        .string("website")
    ),
    "tag-empty-value" => json!(base.has_tag_value("empty", "")),
    "relay-count-valid"
    | "relay-count-invalid"
    | "relay-abort-lifecycle"
    | "relay-abort-unsubscribe" => relay::observe(id),
    "store-callback-stop" | "profile-derived-model" | "profile-factory" => {
      core_reference::observe(id)
    }
    "article-tags" | "content-media" | "tag-pipeline" => content::observe(id),
    _ => panic!("No public adapter for {id}"),
  }
}

#[test]
fn public_observations_match_checked_expectations() {
  let cases: Vec<Value> =
    serde_json::from_str(include_str!("../dev/behavior/reference/cases.json")).unwrap();
  let mut observed = BTreeMap::new();
  for case in cases {
    if let Some(expected) = case.get("rust") {
      let id = case["id"].as_str().unwrap();
      let actual = observe(id);
      assert_eq!(&actual, expected, "{id}");
      assert!(observed.insert(id.to_owned(), actual).is_none());
    }
  }
  assert!(!observed.is_empty());
  println!("E5_OBSERVED={}", serde_json::to_string(&observed).unwrap());
}
