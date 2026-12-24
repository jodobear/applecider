# Applecider

Applecider is a [Rust library and SDK](docs/PRODUCT.md) for Nostr applications on Tokio. Use `applecider` in Cargo and Rust. To migrate, rename the `rustic-applesauce` dependency and replace `rustic_applesauce::` imports.

## Try a feed on loopback

Build a [standalone reader](docs/feed/README.md) in a fresh Cargo project. Try a clean reply, then a forged note beside valid data.

With Rust 1.100.1 and a C compiler for aws-lc-rs, run [the recovery example](examples/recovery.rs). It supplies signed fixtures and a local relay. No keys or relay URLs required. All relay traffic stays on loopback.

```sh
cargo run --locked --example recovery
```

Three signed notes overflow a two-slot reader. Expect one missed change, inserts 2 and 3, and a two-row page. The page recovers while the history gap stays open. The example stops both drivers and exits.

## Current API

These capabilities describe `master`. See the [changelog](CHANGELOG.md) for version-specific changes.

### Library

| Capability | Available now | Boundary |
|---|---|---|
| [Event verification](src/event/verified.rs) | Offline with `VerifiedEvent::try_from` | Decoding alone leaves the ID and signature unchecked. |
| [Profile discovery](docs/NOSTR-FIELD-GUIDE.md#1-profile-identity-and-sightings) | Offline with `EventStore::profiles_of` and `seen_on` | [Show an older readable profile as stale](examples/profile_history.rs). Only sightings of the winning ID count for that version. |
| [Read-only relay pools](docs/CONCURRENT-READS.md#read-only-relay-pools) | Loopback with `ReadRelayFactory::loopback()` or public read with `ReadRelayFactory::public(&urls)?` | Supply exact WSS roots for public reads. Pass the factory to `RelayPool::new`. Both refuse publication. |
| [Restart checkpoints](docs/ARCHITECTURE.md#local-restart-checkpoints) | Offline on Unix | Restoring the store grants no network access. |

### SDK

| Capability | Available now | Boundary |
|---|---|---|
| [Concurrent reads](docs/CONCURRENT-READS.md#available-now) | `sdk::WebSocketClient` runs a local timeline, live feed and finite refresh on one store | `follow` maintains a subscription to a supplied filter. It does not select an author's contacts. |
| [Route preview](src/sdk/routes.rs) | Offline with `Client::relay_routes` | Supply a creation window and explicit destinations. A retained list grants no authority. Keep URLs private. |
| [Signing and publication](src/sdk/account.rs) | Host-approved operations with `AccountSession` | The host supplies a signer and controls grants and durable claims. After dispatch, a missing acknowledgement leaves delivery uncertain. |

Run both client and relay pool drivers during network reads. Shut down and await both on every exit. For single-owner reads, `client::fetch_into` and `client::follow_into` credit only verified, matching events from explicit relays.

An account session binds operations to one public key. Record intent before dispatch. Revoke and await active work. Require fresh grants after restart.

Build a [marked reply](src/event/reply.rs) with `event::reply_draft`. Pass the verified root as both fields of `ReplyTarget` for a direct reply. For a nested reply, set `parent` to the selected reply. Approve the exact draft through [`event::sign_with`](src/event/signing.rs) before deciding where to publish. See the [signed thread test](tests/signing.rs).

### Lower-level library operations

- `OperationSpec`: inert, cloneable factory. `.activate()` creates independent single-use `Operation`; first poll acquires demand. Drop cancels that consumer.
- `streams`: read/write contracts, bounded fan-out, sharing, replay, stream operators. Factories support explicit timeout/retry/repeat. Use `Shared::with_host` to supply task scheduling and reset timers.
- `transport`: WebSocket sessions, demand leases, idle keep-alive, construction cooldown. Passive state observation creates no demand. Lower-level `ManagedSocket::subscribe()` acquires demand immediately.
- `Relay`: typed NIP-01 live subscriptions, finite requests, publication attempts. Single-relay EOSE ends finite request; live subscription continues.
- `RelayPool`: reuse relay handles and adopt their drivers. `RelayGroup` and `DynamicRelayGroup`: fan-out, tagged outcomes, bounded claimed-ID deduplication.

[Architecture](docs/ARCHITECTURE.md#current-contract-limits) describes delivery/trust limits. Use `VerifiedEvent::try_from` to check each decoded event's encoding, ID and signature. Group deduplication can discard later copies before verification. Use individual relay operations when every candidate/source matters.

Default group request policy allows five-second grace after first EOSE. Drain stream to completion for remaining replies; source exhaustion or whole-request timeout can also end it. `Ok(PublishAck { accepted: false, .. })` means relay rejection. Acceptance proves no recipient delivery.

## Next

See the [roadmap](docs/ROADMAP.md#next-applecider-work) for consumer trials and delivery checks. The [browser adapter](docs/TESTING.md#platform-checks) runs only in tests.

## Live examples

These demos contact public relays.

Native TLS enables rustls's aws-lc-rs provider and prefers hybrid post-quantum key exchange when supported by the relay. The demo installs this provider explicitly. Hosts that enable multiple rustls providers must install their chosen process default before opening TLS connections.

```sh
# Live subscription, explicit retry across transport sessions. Stop after 10 seconds.
cargo run --locked --example demo -- relay-websocket wss://nos.lol --seconds=10

# Query NIP-66 monitor, then request up to two discovered, permitted relays.
cargo run --locked --example demo -- relay-group wss://relay.nostr.watch --count=2 --allow-relay=wss://nos.lol --allow-relay=wss://relay.damus.io

# Fetch one author's profile from two relays, then follow it for a minute,
# reconnecting a lost relay up to three times in a row.
cargo run --locked --example profile -- fetch <pubkey> --relay=wss://nos.lol --relay=wss://relay.damus.io
cargo run --locked --example profile -- follow <pubkey> --relay=wss://nos.lol --seconds=60 --reconnect=3

# Generate local API reference.
cargo doc --locked --no-deps --open
```

[Demo dispatcher](examples/demo/main.rs) defines flags/defaults. [relay-websocket](examples/demo/demos/relay_websocket.rs) shows live retry and shutdown. [relay-group](examples/demo/demos/relay_group.rs) shows discovery and fan-out. The [profile CLI](examples/profile/main.rs) reads a profile from a file of signed events (`read --import=FILE`), fetches it, or follows it. It prints JSON lines to stdout and diagnostics to stderr. Relay text and decoded events remain untrusted input.

Group discovery checks original request filter and event signature before reading relay hints. Repeat `--allow-relay=URL` for each permitted destination. Permissions match canonical URLs exactly, including paths and queries. Without permissions, only monitor query runs. Monitor permission does not authorize its URL as a discovered destination. `--count` accepts 1 through 64, defaults to 5, and limits selection after permission checks.

## Documentation

[Docs index](docs/README.md): guides and proposals. [Contributing](CONTRIBUTING.md) and [Rust style](STYLE.md): change/review rules.

[Releases](docs/RELEASING.md): versions, candidates and publication setup.

## Credits

Thanks to [hzrd149](https://github.com/hzrd149) for creating [TypeScript Applesauce](https://github.com/hzrd149/applesauce), an excellent Nostr library, and starting [Rustic Applesauce](https://github.com/hzrd149/rustic-applesauce). Applecider continues that work with its own direction; Applesauce remains its primary behavioral reference. Copyright notices and MIT terms: [LICENSE](LICENSE).
