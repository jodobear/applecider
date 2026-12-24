# Applecider

Applecider is a fast, reactive Nostr library and SDK for Rust, inspired by [Applesauce](https://github.com/hzrd149/applesauce).

The functional core handles filter matching, thread resolution and replaceable event ordering without an async runtime. The Tokio SDK adds live queries over an indexed `EventStore`. Local subscriptions never open relay connections.

In [paired benchmarks](docs/BENCHMARKS.md#applesauce-comparison), Applecider returned the latest 50 of 8,192 cached notes about 25× faster than TypeScript Applesauce. Both stores were warm. The timing excludes verification and network I/O.

For Applesauce users, start with local snapshots and watches, then add explicit relay reads. Applecider keeps sightings on each exact event version and orders equal-time notes by lower ID. General model composition remains open. See the [pinned capability comparison](docs/NOSTR-FIELD-GUIDE.md#applesauce-capabilities) for differences and gaps.

## Try it locally

Requires Rust 1.100.1 and a C compiler for aws-lc-rs. Run from the repository root.

```sh
cargo run --locked --example recovery
```

The [example](examples/recovery.rs) feeds three signed notes through a loopback relay into a two-slot change stream. The reader detects lag and rebuilds the page from the store. The missing change stays visible as a gap.

For a standalone Cargo project, start with the [feed reader](docs/feed/README.md).

Run `cargo run --locked --example bounded_signer` to [sign a note](examples/bounded_signer/main.rs) with an ephemeral key and publish it once to loopback relays. A missing acknowledgement leaves delivery unknown.

## Current API

These links track `master`. See the [changelog](CHANGELOG.md) for version-specific changes.

| Task | Start here |
|---|---|
| Import a decoded event | [`VerifiedEvent::try_from`](src/event/verified.rs) checks the ID and signature; [`Client::import`](src/sdk.rs) inserts it without relay attribution |
| Start and stop SDK reads | [`ReadSession::open`](src/sdk/session.rs) starts both drivers; await `shutdown()` and inspect its result |
| Resolve `nevent` or `naddr` | [`pointer::decode`](src/pointer.rs) with feature `nip19` builds a lookup target offline |
| Read a profile | [Profile history](examples/profile_history.rs) distinguishes the winning event's sources from older sightings |
| Follow a feed while paging history | [Concurrent reads](docs/CONCURRENT-READS.md) covers `Live::eose_revision`, bounded history pages and recovery after lag |
| Fetch into a store you own | [`fetch_bounded_into`](src/client.rs) caps candidates per relay and total candidates and EVENT bytes; `follow_into` adds explicit reconnect policy |
| Inspect a conversation | [`resolve_note_thread`](src/event/thread.rs) follows marked replies and reports missing parents |
| Compose a reply | [`reply_draft`](src/event/reply.rs) takes a verified root and parent and returns an unsigned draft |
| Preview relay routes | [`Client::relay_routes`](src/sdk/routes.rs) intersects a retained NIP-65 list with your destinations |
| Sign and publish | [`AccountSession`](src/sdk/account.rs) uses your signer and reports each attempt separately |
| Restore a store on Unix | [Checkpoints](docs/ARCHITECTURE.md#local-restart-checkpoints) restore local data without reconnecting |

The [relay API](src/relay/mod.rs) also exposes raw protocol operations. Group deduplication uses claimed IDs before verification. Use individual relay reads when every candidate or source matters. A missing acknowledgement after dispatch leaves publication uncertain.

## Live examples

These commands contact public relays. For the profile examples, set `PUBKEY` to a lowercase hex public key.

```sh
cargo run --locked --example demo -- relay-websocket wss://nos.lol --seconds=10
cargo run --locked --example profile -- fetch "$PUBKEY" --relay=wss://nos.lol --relay=wss://relay.damus.io
cargo run --locked --example profile -- follow "$PUBKEY" --relay=wss://nos.lol --seconds=60 --reconnect=3
cargo run --locked --example demo -- relay-group wss://relay.nostr.watch --count=2 --allow-relay=wss://nos.lol --allow-relay=wss://relay.damus.io
```

If your app enables multiple rustls providers, install a process default before opening TLS connections. The demos install aws-lc-rs.

The [profile CLI](examples/profile/main.rs) writes JSON lines to stdout and diagnostics to stderr. The [group demo](examples/demo/demos/relay_group.rs) queries a NIP-66 monitor and contacts only discovered URLs that match `--allow-relay`. Without that flag it queries only the monitor.

## Documentation

The full crate depends on Tokio networking and cannot target browser WASM. Checkpoint and history-gap persistence require Unix. See [platform checks](docs/TESTING.md#platform-checks) for target coverage.

Run `cargo doc --locked --no-deps --open` for the API reference. See the [guides](docs/README.md), [roadmap](docs/ROADMAP.md) and [contributing instructions](CONTRIBUTING.md).

## Credits

[hzrd149](https://github.com/hzrd149) created [Applesauce](https://github.com/hzrd149/applesauce) and started [Rustic Applesauce](https://github.com/hzrd149/rustic-applesauce), the Rust project Applecider continues and is brewing. [MIT license](LICENSE).
