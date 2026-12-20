# Applecider

Applecider is a [modular Rust library and integrated SDK](docs/PRODUCT.md) for Nostr software, applications first. It provides local event handling and lazy async relay operations on Tokio. Cargo dependency and Rust import: `applecider`. Existing checkouts: rename dependency `rustic-applesauce` to `applecider`; replace `rustic_applesauce::` with `applecider::`.

Current 0.1 supports client-side WebSockets, relay pooling, fixed/dynamic groups. `VerifiedEvent` checks an event's encoding, ID and signature. `ProfileSlot` selects one author's current kind-0 profile from verified events. `EventStore` retains verified events, relay sightings and current profiles in memory, with local profile watches and an ordered change feed. On Unix, apps can save and load [local restart checkpoints](docs/ARCHITECTURE.md#local-restart-checkpoints). `client::fetch_into` fetches from explicit relays into the store, and `client::follow_into` keeps live subscriptions feeding it. Both credit only verified, request-matching events. The [browser adapter](docs/TESTING.md#platform-checks) runs only in tests. Routing and accounts remain design goals. [Project docs](docs/README.md) cover implemented behavior, limits, direction and Nostr reference cases.

## Current API

For [concurrent reads](docs/CONCURRENT-READS.md#available-now), use `sdk::WebSocketClient`: bounded local timeline, live lease and independent refreshes share one store. Host runs client and relay pool drivers.

- `OperationSpec`: inert, cloneable factory. `.activate()` creates independent single-use `Operation`; first poll acquires demand. Drop cancels that consumer.
- `streams`: read/write contracts, bounded fan-out, sharing, replay, stream operators. Factories support explicit timeout/retry/repeat. Use `Shared::with_host` to supply task scheduling and reset timers.
- `transport`: WebSocket sessions, demand leases, idle keep-alive, construction cooldown. Passive state observation creates no demand. Lower-level `ManagedSocket::subscribe()` acquires demand immediately.
- `Relay`: typed NIP-01 live subscriptions, finite requests, publication attempts. Single-relay EOSE ends finite request; live subscription continues.
- `RelayPool`: reuse relay handles and adopt their drivers. `RelayGroup` and `DynamicRelayGroup`: fan-out, tagged outcomes, bounded claimed-ID deduplication.

App polls the returned driver to run socket I/O, requests shutdown, then awaits completion. [Architecture](docs/ARCHITECTURE.md#current-contract-limits) describes delivery/trust limits. Constructing decoded `Event` proves no signature validity; convert it with `VerifiedEvent::try_from`. Group deduplication can discard later copies before verification. Use individual relay operations when every candidate/source matters.

Default group request policy allows five-second grace after first EOSE. Drain stream to completion for remaining replies; source exhaustion or whole-request timeout can also end it. `Ok(PublishAck { accepted: false, .. })` means relay rejection. Acceptance proves no recipient delivery.

## Try it

Requires Rust 1.100.1, pinned in `rust-toolchain.toml` (rustup installs it on first use), a C compiler for aws-lc-rs, and locked dependencies. Demos contact live public relays.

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
