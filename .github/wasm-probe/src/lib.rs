// Compile production modules without the native network and TLS dependencies.
#[path = "../../../src/event/mod.rs"]
pub mod event;
#[path = "../../../src/relay/identity.rs"]
mod identity;
#[path = "../../../src/profile.rs"]
pub mod profile;
#[path = "../../../src/store.rs"]
pub mod store;
#[path = "../../../src/streams/mod.rs"]
pub mod streams;
#[path = "../../../src/relay/wire.rs"]
pub mod wire;
pub mod relay {
  pub use super::identity::{RelayIdentity, RelayIdentityError};
}

// Every test module above compiles here. Only tests that import
// `wasm_bindgen_test` as `test` run, in a headless browser.
#[cfg(test)]
#[path = "../../../src/fixtures.rs"]
mod fixtures;
#[cfg(test)]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

#[cfg(all(test, target_family = "wasm"))]
mod browser;
