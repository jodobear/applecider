# Changelog

## [Unreleased]

## [0.1.0-alpha.1]

This first alpha packages the Rust library and SDK together. Existing
`rustic-applesauce` users should rename the dependency to `applecider` and
replace `rustic_applesauce::` imports with `applecider::`.

- Verify signed events, track relay sightings and select current profiles
  in a bounded store. On Unix, close readers before saving a checkpoint
  to a fresh path in a trusted private directory. Restore starts no requests.
- Share one store across live subscriptions and history requests. The host
  runs and shuts down both the SDK and relay pool drivers. Slow observers
  can miss intermediate snapshots. Relay limits can leave gaps in history.

Build with Rust 1.100.1 and a C compiler for aws-lc-rs. The native SDK uses
Tokio networking. The browser WASM probe covers selected modules only.
