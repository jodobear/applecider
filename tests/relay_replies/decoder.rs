use super::fixtures;
use applecider::{
  Event, VerifiedEvent,
  relay::{ClientMessage, RelayMessage, decode_client_message, decode_relay_message},
};
use proptest::{prelude::*, test_runner::RngSeed};
use serde_json::{Value, json};

proptest! {
  #![proptest_config(ProptestConfig {
    cases: 128,
    rng_seed: RngSeed::Fixed(27),
    max_shrink_iters: 512,
    ..ProptestConfig::default()
  })]

  #[test]
  fn signed_event_survives_extensions_and_rejects_corruption(
    id in "(?s).{1,64}",
    extension in "(?s).{0,32}",
    field in prop::sample::select(vec!["id", "pubkey", "created_at", "kind", "tags", "content", "sig"]),
    cut in any::<u16>(),
  ) {
    let expected: Value = serde_json::from_str(fixtures::OLD_41).unwrap();
    let extra = json!([{"value": extension}]);
    let raw = format!(r#"{{"extra":{extra},{}"#, &fixtures::OLD_41[1..]);
    let client = format!(r#"["EVENT",{raw}]"#);
    let relay = format!(r#"["EVENT",{},{raw}]"#, json!(id));
    let direct: Event = serde_json::from_str(&raw).unwrap();
    let ClientMessage::Event(sent) = decode_client_message(&client).unwrap() else {
      panic!("expected client EVENT");
    };
    let RelayMessage::Event { id: received, event } = decode_relay_message(&relay).unwrap() else {
      panic!("expected relay EVENT");
    };
    prop_assert_eq!(received, id);
    for decoded in [direct, sent, event] {
      prop_assert_eq!(&serde_json::to_value(&decoded).unwrap(), &expected);
      VerifiedEvent::try_from(decoded).unwrap();
    }

    // Escape the first letter so a byte comparison would miss the duplicate.
    let duplicate = format!(r#"{{"\u{:04x}{}":{},{}"#,
      field.as_bytes()[0], &field[1..], expected[field], &raw[1..]);
    prop_assert!(serde_json::from_str::<Event>(&duplicate).is_err());
    let bad_client = client.replace(&raw, &duplicate);
    let bad_relay = relay.replace(&raw, &duplicate);
    prop_assert_eq!(decode_client_message(&bad_client).unwrap_err().raw, bad_client);
    prop_assert_eq!(decode_relay_message(&bad_relay).unwrap_err().raw, bad_relay);

    let prefix = |frame: &str| {
      let length = usize::from(cut) % frame.chars().count();
      frame.chars().take(length).collect::<String>()
    };
    let short = prefix(&client);
    prop_assert_eq!(decode_client_message(&short).unwrap_err().raw, short);
    let short = prefix(&relay);
    prop_assert_eq!(decode_relay_message(&short).unwrap_err().raw, short);
  }
}
