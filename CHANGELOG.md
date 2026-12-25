# Changelog

## [Unreleased]

## [0.1.0-rc.2]

- Bounded history counts a matching EVENT even when a JSON field name
  contains an unpaired surrogate. After EOSE, the page stays interrupted
  and the same interval remains pending. Check `progress` before advancing.
- Dropping a refresh or the last live lease stops later frames. An event
  already past the lease check can still enter the store.
- Run `python3 docs/feed/check.py --demo` on Linux with Python 3.11+
  to see a live note arrive during a profile refresh. The demo uses
  the local crate and a loopback relay.
- The `bounded_signer` example reports later outcomes even if a relay
  driver fails to shut down. An unknown result still needs reconciliation.

No API migration from rc.1. Use Rust 1.100.1 and a C compiler for aws-lc-rs.
Checkpoints and saved history gaps require Unix. Browser support remains
limited to a probe.

## [0.1.0-rc.1]

Applecider pairs a verified Nostr event store with a Tokio SDK. This
candidate adds managed readers, bounded reads and local imports.

- Use `ReadSession::open` to start the store and relay pool. Await
  `shutdown()` even after a read error. Inspect `shutdown` and `store`
  separately. Dropping the session aborts both tasks and loses the store.
  Existing manual drivers remain available.
- Import a `VerifiedEvent` through `Client::import` without opening a relay
  connection. Check the returned admission outcome. Local observers and
  network reads share the same store.
- Register `watch_inserts` before following a feed. `Live::eose_revision`
  separates initial rows from later arrivals, even during a profile refresh.
  Recover a lagging view with `timeline_when_ready`. A snapshot cannot
  reconstruct missing history.
- Use `fetch_bounded_into` for finite reads across relays and
  `History::next_page_bounded` for a single SDK page. Duplicates and invalid
  events consume verification budgets. Unused relay shares stay reserved.
  Transport buffers, decoding and store capacity have separate limits.
- Run `cargo run --locked --example bounded_signer` to sign with an ephemeral
  host key and publish once over loopback. Without an acknowledgement,
  delivery may be unknown. The SDK never retries that send.

Build with Rust 1.100.1 and a C compiler for aws-lc-rs. Enable `nip19`
for offline `nevent` and `naddr` decoding. Checkpoints and saved history
gaps require Unix. Browser support is limited to a probe.

Existing manual readers need no migration. When switching a Git dependency
to `https://github.com/jodobear/applecider`, update the lockfile and check
the resolved revision.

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
