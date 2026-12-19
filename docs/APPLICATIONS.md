# Application architecture

**Proposal.** Keep the verification, store and relay code. Replace how the client coordinates them. Start with two simultaneous profile views. They expose a problem that also affects a timeline loading history and two napplets sharing a host. For current guarantees see [Architecture](ARCHITECTURE.md). For product boundaries see [Product](PRODUCT.md).

For the next implementation, see [concurrent reads](CONCURRENT-READS.md) and [what the experiments established](READ-EXPERIMENTS.md).

## What broke in a second view

The [profile CLI](../examples/profile/main.rs) registers a local watch before calling [`follow_into`](../src/client.rs). The watch keeps reading. Open another watch *after* the follow starts and Rust rejects the second mutable borrow (E0499). The pending future owns `&mut EventStore` even when the network is idle. A mutex held for the same duration would make the second caller wait for the first view to close.

In a scratch copy, both relay loops called a synchronous insert function after matching and verification. The function borrowed one store only during insertion. The direct helpers still took `&mut EventStore`. A single-threaded test used `RefCell` to check when the borrow ended. Keep this mechanism private. The SDK should own the store and expose operations with these lifetimes.

| Application call | Lifetime and effects |
|---|---|
| Read or observe local data | Return current value or a view with an initial value. No socket demand. |
| Refresh | Finite operation. Return a report per requested relay. Cancellation keeps committed evidence. |
| Follow | Hold demand until release or termination. Report relay status even while the view stays open. |
| Close host | Stop admission, cancel owned operations, release subscriptions, await driver shutdown. |

Have one driver poll independent operations. Commit each verified result, its source, index changes and revision together. Count acceptance from the insert outcome. Keep storage access synchronous between waits. Bound work per turn so a busy relay cannot starve local reads, deadlines or cancellation. Preserve [registration before send](../tests/relay_replies.rs). Keep direct library access for offline jobs.

**First public test.** Reuse the [scripted profile relay](../tests/profile_trace.rs). Follow Alice on R1. After the first value, observe Bob locally and assert no new request. Refresh Bob on R1 and R2. R1 returns Bob and EOSE. R2 stays silent. During the refresh send a forged Alice followed by a valid one. Keep Bob's value and R1 sighting alongside R2's timeout. Drop Bob. Deliver another Alice at the same second with a lower ID. Alice must advance. Stop the follow.

The scratch replay passed. Next run it through public handles. Add cancellation *during* Bob's refresh, two simultaneous readers of Alice, shutdown under continuous input and a slow reader. Count requests and CLOSEs. Only the last compatible reader can release shared demand. Defer sharing until separate requests pass these tests.

## Timeline needs three answers

A second replay pinned Alice's current profile in a one-event store. Bob's valid profile arrived, then EOSE. [`RelayFetch::is_complete()`](../src/client.rs) returned true, `accepted = 0`, `dropped = 1`. Bob was absent locally. The relay finished its response. An app inferring "Bob has no profile" would be wrong.

- **Visible now.** Return a bounded local snapshot and revision. An empty result means no local match. Keep parse errors distinct from missing events.
- **Relay outcome.** Keep per-source EOSE, timeout, rejection, lag, invalid frames and drops accessible alongside the data. A live subscription continues after EOSE.
- **History retained.** Track which requested intervals remain usable for this scope, relay and exact query. Default to unknown. A timeout, lag or cancellation cannot advance coverage. A refused insert or eviction can leave a gap even after a successful response. Invalidate affected intervals, conservatively the whole claim when necessary.

Start the TUI with a bounded kind-1 feed from explicit authors and relays. Give built-in and custom projections the same local read path. [`changes()`](../src/store.rs) returns a revision and later changes. The [local timeline](../src/store/timeline.rs) returns matching rows at a revision. For ordered recovery capture both the snapshot and cursor under one store borrow. A queued ID may already have been evicted. Resnapshot on lag or an unrecoverable gap. Let renderers skip intermediate snapshots. Keep loss visible to ordered consumers.

Sort by descending creation time, then ascending ID. For history, retry the oldest second inclusively and deduplicate verified IDs. If a relay repeatedly caps a page at that second, surface the blocked boundary. Subtracting one second can skip unseen notes. Test three notes at one second against a relay returning only two, then cancel a page and resume.

Compare Applesauce's [timeline model](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/timeline.ts#L245-L286) and [page completion rules](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/timeline-loader.ts#L590-L625) with [NMP's retained intervals](https://github.com/pablof7z/nmp/blob/2ce3fdb536960b8a1f12c9f9f76c93ed4717f6c1/crates/nmp-store/src/coverage.rs#L1-L24). Adopt these cases as tests before choosing indexes or a persistent database.

## Resource limits

[Profile watches](../src/store.rs) lose eviction protection when the last reader leaves. Their channels can stay in the map until that author changes again. An event limit alone cannot bound scrolling through unknown authors.

Open and immediately drop one watch for each of 10,000 distinct lowercase hex keys without inserting events. Baseline retained 10,000 entries with zero receivers. In a scratch variant, opening a watch at the sweep threshold first removed idle entries. The next threshold was `max(64, 2 × remaining entries)`. The same trace ended with 16 entries. All 20 existing store tests and this probe passed.

This experiment leaves a large map after a burst of simultaneous readers and can pause admission for a scan. Before shipping, bound active views separately, report saturation, and test reopening an author with a surviving reader. Measure tail latency and retained bytes after a burst. Compare incremental cleanup if scans delay delivery. Keep watched winners protected.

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
