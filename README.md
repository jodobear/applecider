# Applecider

Applecider is a fast, reactive Nostr library and SDK for Rust, inspired by [Applesauce](https://github.com/hzrd149/applesauce).

The functional core handles filter matching, thread resolution and replaceable event ordering without an async runtime. The Tokio SDK adds live queries over an indexed `EventStore`. Local subscriptions never open relay connections.

Applecider rc.1 read the newest 50 of 8,192 cached notes 1,000 times in 1.58 ms. TypeScript Applesauce took 34.12 ms. These are [medians from five paired runs](docs/BENCHMARKS.md#applesauce-comparison) with warm stores and the default JS verifier. Query timings exclude verification and network I/O.

Like Applesauce, Applecider shares one store across reactive views. Applecider tracks relay sightings per event ID and sorts equal-time notes by ascending ID. See the [Applesauce comparison](docs/NOSTR-FIELD-GUIDE.md#applesauce-capabilities) for model and loader support.

## Try it locally

Use Rust 1.100.1 and a C compiler for aws-lc-rs. From the repository root on Linux with Python 3.11+, run

```sh
python3 docs/feed/check.py --demo
```

A loopback relay sends a new note while the reader waits for kind 0. The [reader](docs/feed/live.rs) prints the cached ID, the live ID, `profile "alice-x"` and `history unresolved`. The [guide](docs/feed/README.md) shows how to keep the standalone Cargo project.

| Example | What to check |
|---|---|
| [`cargo run --locked --example recovery`](examples/recovery.rs) | After lag, a snapshot restores the current page. The gap stays visible |
| [`cargo run --locked --example profile_history`](examples/profile_history.rs) | Only one relay saw the unreadable winning event. Three relays have seen some version of this profile |
| [`cargo run --locked --example bounded_signer`](examples/bounded_signer/main.rs) | An ephemeral host key signs one note. Each loopback destination gets at most one attempt. A missing acknowledgement leaves delivery unknown |

## Current API

These links track `master`. See the [changelog](CHANGELOG.md) for version-specific changes.

| Task | Start here |
|---|---|
| Import a decoded event | [`VerifiedEvent::try_from`](src/event/verified.rs) checks the ID and signature. After [`Client::import`](src/sdk.rs), check `dropped` and `future_dated` on the returned `InsertOutcome` |
| Start and stop SDK reads | [`ReadSession::open`](src/sdk/session.rs) starts both drivers. Await `shutdown()` and inspect its result |
| Resolve `nevent` or `naddr` | [`pointer::decode`](src/pointer.rs) with feature `nip19` builds a lookup target offline |
| Read a profile | [Profile history](examples/profile_history.rs) distinguishes the winning event's sources from older sightings |
| Follow a feed while paging history | [Concurrent reads](docs/CONCURRENT-READS.md) covers `Live::eose_revision`, bounded history pages and recovery after lag |
| Bound a finite read | [`fetch_bounded_into`](src/client.rs) divides candidate and EVENT byte budgets among relays |
| Stream into your own store | [`follow_into`](src/client.rs) takes a reconnect policy and has no finite read budget |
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

Run `cargo doc --locked --no-deps --open` for the API reference. See the [guides](docs/README.md), [roadmap](docs/ROADMAP.md) and [contributing instructions](https://github.com/jodobear/applecider/blob/master/CONTRIBUTING.md).

## Credits

[hzrd149](https://github.com/hzrd149) created [Applesauce](https://github.com/hzrd149/applesauce) and started [Rustic Applesauce](https://github.com/hzrd149/rustic-applesauce), the Rust project Applecider continues and is brewing. [MIT license](LICENSE).
