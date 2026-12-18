//! Signed test events shared by unit tests.

use crate::event::{Event, VerifiedEvent};

// Alice's events are signed with a published test key. LOW_42 and HIGH_42
// share a timestamp; LOW_42 has the lower ID.
pub(crate) const ALICE: &str = "385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd";
pub(crate) const OLD_41: &str = r#"{"id":"f0ccdc19fe2ebae173ca41eb64b81aeb99b7b6147d3a344eeda0ee6aa4fbfb4e","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":41,"kind":0,"tags":[],"content":"{\"name\":\"alice-old\"}","sig":"efd8e92d523c86751044f3355733f81ac908f27db4ad7df9f466a67c090e9631049943116bcd536c853df3e59c429ac4288b5e470ecfaffe3b7fb756218cee46"}"#;
pub(crate) const LOW_42: &str = r#"{"id":"40d1c9dfc06b5bbf51c4f2f1fd0f016b3fe17a5c5db22b8a375e8c89f70c980e","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":42,"kind":0,"tags":[],"content":"{\"name\":\"alice-x\"}","sig":"15e19d4a0b6e9f1f5858bb815f52a351de7b746d1e6ccfd1faf48db245c2327b85796c50997f0109db01a72ae5928dc6b05cec48ecf034de4714c7b467193b45"}"#;
pub(crate) const HIGH_42: &str = r#"{"id":"d75ab1571cec5a82e1374d5778409569425827c7b4185a7e46535d8e98255c80","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":42,"kind":0,"tags":[],"content":"{\"name\":\"alice-y\"}","sig":"ba74673158670c1c80f124ace2da4a6979f9c16e2b95d9d2384625ec354ee79de5689dabfbf1c568869d29e45bebfe89e61d11274bdd9df3708c1fcff8b8af00"}"#;
pub(crate) const BROKEN_43: &str = r#"{"id":"5a95a8ef9becef7b4b834bf93f1513492a3089a143bbb3f7dd8bb1e9fabe39d2","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":43,"kind":0,"tags":[],"content":"{\"name\":\"alice-broken\"","sig":"068553737e600b1aae4c91eb4a7bffd50dd5b7fc61d16a439414aadfbff19ad2ae6a5eefe0ce9927137d0507702bafd99b0f4bacda510fee11dc90e3184372e2"}"#;
pub(crate) const STRAY_D_44: &str = r#"{"id":"9b1c59c1bc0b7dfc94ddb524819d4e01f62ff824ee7c323a99899bff453c1673","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":44,"kind":0,"tags":[["d","stray"]],"content":"{\"name\":\"alice-d\"}","sig":"4fccc05ebba91c78e0dc46133b6d73885837e0f6e43e52ac0e5f48e85cc1fb68412289dba4261cfdcec67af1abe9176ab2ae931e8728e7dc3243a7975492cac1"}"#;
pub(crate) const NOTE_60: &str = r#"{"id":"e70d4db4b3711c26dbed7b7c10dd2710c490b02a8cd4c82f88d4508f117fbd08","pubkey":"385c3a6ec0b9d57a4330dbd6284989be5bd00e41c535f9ca39b6ae7c521b81cd","created_at":60,"kind":1,"tags":[],"content":"not a profile","sig":"ce7ce8f2eeec8e95a682144bffef3389627977548e73f8eebe603b21e0b3d2224ac86f6b5c73c9d3ab8fa00deb26d7c100f27287307033460659dc1188e4fecc"}"#;
/// Signed with a second fixed test key.
pub(crate) const BOB_50: &str = r#"{"id":"ff336987f2aa5ebe231ca27552fe8eacc17d0f5fac7968601694a77ebf061095","pubkey":"17162c921dc4d2518f9a101db33695df1afb56ab82f5ff3e5da6eec3ca5cd917","created_at":50,"kind":0,"tags":[],"content":"{\"name\":\"bob\"}","sig":"1676ddf33b27fba6caaf37f1c9d5d1227800dcc191fef0898a224dd26dfff24eec8ef8803c9a5262958452e00f2ef8f0015d4c28b68f2974bedd126d3854b3dd"}"#;

// Carol's events are signed with secret key 3, a published test key.
pub(crate) const CAROL_50: &str = r#"{"id":"c06a8879f875193b9e6d6dba7714161db58b6004e10af868eca63aca59957cc9","pubkey":"f9308a019258c31049344f85f89d5229b531c845836f99b08601f113bce036f9","created_at":50,"kind":0,"tags":[],"content":"{\"name\":\"carol\"}","sig":"d3f50671d2fceeb9664ee7d67fc31b3420641133ee97174a7e0e190b44fbb4219be5ed2f9274d2c1f6300582f8bdbdddaaec42cd34b0081b0837505a08b7f7ba"}"#;
/// Dated 2100-01-01.
pub(crate) const CAROL_2100: &str = r#"{"id":"d228547acbca74b2d41201385cab26d59d005757cac63e260e076064a198a7de","pubkey":"f9308a019258c31049344f85f89d5229b531c845836f99b08601f113bce036f9","created_at":4102444800,"kind":0,"tags":[],"content":"{\"name\":\"carol-2100\"}","sig":"8d8f5cefb55e30ee8b70e23fb468aad25e5a754ae9900b385cbfc3b6cb783f5d572fd7d7f9760d3b5910f6435c33ba062a794678607df982bf5422185e25b924"}"#;

/// A note dated 2100-01-01.
pub(crate) const CAROL_NOTE_2100: &str = r#"{"id":"aa220ffe8d1f42c5e6ad010d297d4edea8a25e42d4679a91e06696eadc49604d","pubkey":"f9308a019258c31049344f85f89d5229b531c845836f99b08601f113bce036f9","created_at":4102444800,"kind":1,"tags":[],"content":"dated 2100","sig":"d3ea1f784920b17431aa74047cf4063e16a16dab66ee62857a36a97f2569e312218e52dce61ac71a9860cd5f8822508c73514416ae4589a1b5c2976ea13274aa"}"#;

/// A Unix time after every fixture except the ones dated 2100.
pub(crate) const NOW: u64 = 1_000;

pub(crate) fn event(json: &str) -> Event {
  serde_json::from_str(json).unwrap()
}

pub(crate) fn verified(json: &str) -> VerifiedEvent {
  VerifiedEvent::try_from(event(json)).unwrap()
}

pub(crate) fn id(json: &str) -> String {
  event(json).id
}

/// Signed kind-1 note with explicit tags and a public test key.
pub(crate) fn tagged(key: u8, second: u64, tags: &[&[&str]]) -> VerifiedEvent {
  signed(key, 1, second, tags, "")
}

/// Signed event with a public test key.
pub(crate) fn signed(
  key: u8,
  kind: u16,
  second: u64,
  tags: &[&[&str]],
  content: &str,
) -> VerifiedEvent {
  use nostr::event::{Kind, Tag, UnsignedEvent};
  use nostr::key::Keys;
  use nostr::types::Timestamp;

  let keys = Keys::parse(&format!("{key:064x}")).unwrap();
  // EventBuilder links a clock fallback even with a fixed timestamp on WASM.
  let unsigned = UnsignedEvent::new(
    keys.public_key(),
    Timestamp::from_secs(second),
    Kind::from_u16(kind),
    tags
      .iter()
      .map(|tag| Tag::parse(tag.iter().copied()).unwrap()),
    content,
  );
  let signature = keys.sign_schnorr_with_aux_rand(
    &Default::default(),
    unsigned.compute_id().as_bytes(),
    &[0; 32],
  );
  let signed = unsigned.add_signature(signature).unwrap();
  let row: Event = serde_json::from_value(serde_json::to_value(signed).unwrap()).unwrap();
  row.try_into().unwrap()
}
