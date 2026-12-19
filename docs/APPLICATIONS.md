# Application architecture

Use [concurrent reads](CONCURRENT-READS.md#available-now) for current SDK operations. [Architecture](ARCHITECTURE.md) covers guarantees and [Product](PRODUCT.md) defines ownership.

## What broke in a second view

The [profile CLI](../examples/profile/main.rs) can open a local watch before calling [`follow_into`](../src/client.rs). During the follow, another call borrowing the same store fails with E0499. The pending future owns `&mut EventStore` even when the network is idle. Holding a mutex across that wait would block the second view.

The first two-view experiment borrowed the store only during verified insertion. Both relay loops could then progress while local readers stayed open. The [SDK driver](../src/sdk.rs) owns the store. Callers open local views, refresh or follow through cloned handles. The [public tests](../tests/profile_trace/sdk.rs) exercise a shared follow during partial refresh, cancellation with late frames and shutdown under load. See the [experiments](READ-EXPERIMENTS.md) for the original design tradeoffs.

## Timeline needs three answers

A second replay pinned Alice's current profile in a one-event store. Bob's valid profile arrived, then EOSE. [`RelayFetch::is_complete()`](../src/client.rs) returned true, `accepted = 0`, `dropped = 1`. Bob was absent locally. The relay finished its response. An app inferring "Bob has no profile" would be wrong.

- **Visible now.** Return a bounded local snapshot and revision. An empty result means no local match. Keep parse errors distinct from missing events.
- **Relay outcome.** Keep per-source EOSE, timeout, rejection, lag, invalid frames and drops accessible alongside the data. A live subscription continues after EOSE.
- **History retained.** Track which requested intervals remain usable for this scope, relay and exact query. Default to unknown. A timeout, lag or cancellation cannot advance coverage. A refused insert or eviction can leave a gap even after a successful response. Invalidate affected intervals, conservatively the whole claim when necessary.

Start the TUI with a bounded kind-1 feed from explicit authors and relays. Give built-in and custom projections the same local read path. [`changes()`](../src/store.rs) returns a revision and later changes. The [local timeline](../src/store/timeline.rs) returns matching rows at a revision. For ordered recovery capture both the snapshot and cursor under one store borrow. A queued ID may already have been evicted. Resnapshot on lag or an unrecoverable gap. Let renderers skip intermediate snapshots. Keep loss visible to ordered consumers.

Sort by descending creation time, then ascending ID. For history, retry the oldest second inclusively and deduplicate verified IDs. If a relay repeatedly caps a page at that second, surface the blocked boundary. Subtracting one second can skip unseen notes. Test three notes at one second against a relay returning only two, then cancel a page and resume.

Compare Applesauce's [timeline model](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/timeline.ts#L245-L286) and [page completion rules](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/timeline-loader.ts#L590-L625) with [NMP's retained intervals](https://github.com/pablof7z/nmp/blob/2ce3fdb536960b8a1f12c9f9f76c93ed4717f6c1/crates/nmp-store/src/coverage.rs#L1-L24). Adopt these cases as tests before choosing indexes or a persistent database.

## Resource limits

[Profile watches](../src/store.rs) lose eviction protection when the last reader leaves. Dropping a reader runs no cleanup callback. A change to that profile, eviction or a sweep on valid registration reclaims idle channels. The [store tests](../src/store.rs) cover churn and surviving siblings.

In an early experiment, opening and dropping 10,000 watches left 10,000 idle entries before sweeping and 16 with a prototype sweep. The [current store](../src/store.rs) bases the next sweep on live authors and valid registrations.

An event limit cannot bound active views. Hosts still need to limit concurrent readers and measure registration latency and retained bytes after a burst.

## Two more application tests

### Scheduled CLI publication

Start with one signed event, one due time and explicit destinations. Persist that exact event. Expose signing later as a distinct mode requiring an authorized signer at execution. Never silently replace a signed timestamp. Delegate cryptographic operations to [existing libraries and signers](PRODUCT.md).

Use existing verification and publication operations. Extend reusable SDK coordination as callers need it, per [product ownership](PRODUCT.md#which-product-owns-a-feature).

1. Host runs the CLI executor. The executor claims each due job exclusively. Recheck cancellation, permissions, destination policy and missed deadlines before dispatch.
2. Durably record the attempt per destination before sending. Use [publish outcomes](../src/relay/protocol.rs) to distinguish failure before admission, accepted, rejected and unknown. Persist each result.
3. Crash after relay acceptance but before saving the acknowledgment. On restart report unknown for that attempt. Require explicit retry policy. A job can have both accepted and uncertain destinations. Never resend to all by default.

Use a local scripted relay, virtual time and two competing executors. Also crash before send, revoke a queued grant and take the signer offline. Compare [NMP's durable attempt handling](https://github.com/pablof7z/nmp/blob/2b471610824460aadc8a734f0f8d061ebea6d94a/crates/nmp-engine/src/outbox/mod.rs#L46-L103). Keep the development relay a test tool.

### Headless Uzel

Uzel issues capabilities. Give each napplet a scoped handle. Start with separate views and requests. Never hand a napplet the host's raw store, pool or signer.

Test two napplets requesting Alice. A may read R1. B may read R2. R1 returns a newer profile. R2 stays silent. Under a source-restricted read policy, B must see neither A's cached result nor R1 metadata. A network-only restriction has different semantics. Require the host to specify which applies. A global current winner cannot answer both scoped queries. Keep restricted stores separate until [scoped eviction](READ-EXPERIMENTS.md#scoped-reads) works across distinct permission sets.

Revoke A while a response is in flight. Invalidate A's handle and queued deliveries. Reopening under a new grant must reject late replies from the old grant. B keeps running. Share work only after proving equivalent permissions, filters, endpoints and lifecycle. Test these rules independently of any desktop UI.

## Packaging evidence

Scratch tests used Rust 1.100.1 and production sources from `bb443fb`. These changes stay in scratch copies. The public API remains unchanged.

- **Concurrency.** Baseline [profile traces](../tests/profile_trace.rs), [verified fetch](../tests/verified_fetch.rs) and [convergence](../tests/store_convergence.rs) passed 19 tests. The short-borrow variant passed those plus the two-view replay. One manual benchmark stayed ignored in both. No multithreaded throughput claim.
- **Offline library.** In one package, an experimental default `network` feature enabled the client, transport, relay operations, pool, groups, WebSockets, TLS and Tokio networking. Relay identity stayed available offline. Adjusting links to disabled modules and gating an unused method let strict offline rustdoc pass. All 116 offline library unit tests passed.
- **External caller.** An empty package added only a path dependency with defaults disabled and `serde_json`. Compared with the original manifest, distinct normal dependencies fell from 110 to 74 (name and version from `cargo tree -e normal`, excluding the caller). Tokio stayed. Rustls, AWS-LC and Tungstenite disappeared. The caller rejected a modified event, verified the original and checked its stored profile ID and name. It ran natively on Linux and as `wasm32-unknown-unknown` under Node 26. Browser I/O and embedded support remain untested.

Keep one package initially. Test the external caller in CI with the network feature off and the existing client with defaults on. Check that Cargo feature unification in a real application still permits the desired dependency set. Revisit packages if callers need a Tokio-free core, incompatible targets or independent release cycles.

## What would change this recommendation?

First give a fresh agent an empty project and the two-view task using only public docs. Fail the exercise if it needs a second store, loses the timeout, accepts the forgery or stops Alice. Replay locally on every relevant change. Use fresh blind trials for meaningful API, usability or discoverability changes; otherwise replay saved consumers.

Before optimizing, replay the same signed events, duplicates, evictions and slow readers against pinned Applesauce and Rust. Check identical required outputs, verification work and retention first. Measure verified events per second, p95 time to visible update, peak memory and requests separately. The [first performance pilot](READ-EXPERIMENTS.md#performance-pilot) covers imports and a bounded query. The [100× target](PRODUCT.md#how-we-judge-both-products) still needs end-to-end measurements.

Replace a layer when a replay isolates the failure there. For example, replace the profile index if scoped winner selection cannot be expressed efficiently. Reconsider a full rewrite only if several independent workflows still need incompatible ownership or duplicated verification after these changes.
