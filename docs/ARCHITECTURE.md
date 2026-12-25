# Architecture

## Existing client

[Applecider](../src/lib.rs) ships as one [Rust crate](../Cargo.toml). The native client uses Tokio and WebSockets. The SDK driver owns the in-memory store. Each relay operation reports its own outcome. See [concurrent reads](CONCURRENT-READS.md) for the caller lifecycle.

| Component | Responsibility and source |
|---|---|
| Domain values | [event/mod.rs](../src/event/mod.rs): `Event`, `Filter`, replacement keys, newest-first ordering with lower-ID tie-break. `Filter::matches` ignores history limit. |
| Verification | [verified.rs](../src/event/verified.rs): `VerifiedEvent::try_from(Event)` rejects non-lowercase or wrong-length hex, off-curve keys, kinds above 65535 and empty tags, then recomputes the ID and verifies the signature. Fields stay private and unchanged; no unchecked constructor or deserialization. `VerifyError` returns the rejected event with the failed check. Request filters remain the caller's check. |
| Profiles | [profile.rs](../src/profile.rs): `ProfileSlot` keeps one author's current kind-0 `VerifiedEvent` using `replace_key` and `candidate_wins`, returning displaced events. `ProfileContent` parses content separately, keeping unknown fields. |
| Store | [EventStore](../src/store.rs) commits a verified event, its indexes, sighting and profile change together. Local imports credit no relay. See [retention rules](DECISIONS.md#profiles-and-store). |
| Client | [Verified ingestion](../src/client.rs) checks the requested filter and signature before crediting a relay. The direct helpers borrow the store throughout the operation. Use the [SDK](../src/sdk.rs) for concurrent access. |
| Streams | [streams/](../src/streams/mod.rs): `Source`, `Sender`, `Duplex`, lazy `OperationSpec`/`Operation`, bounded views, sharing, operators, driver/shutdown contracts. |
| Transport | [connection.rs](../src/transport/connection.rs): demand, lifecycle, command admission, cooldown, teardown. [websocket.rs](../src/transport/websocket.rs): finite WebSocket sessions. |
| Relay protocol | [wire.rs](../src/relay/wire.rs) encodes and decodes NIP-01 JSON. [protocol.rs](../src/relay/protocol.rs) handles capabilities, subscriptions, requests, publication acknowledgments and parent events. |
| Identity/pool | [identity.rs](../src/relay/identity.rs): canonical relay keys. [pool.rs](../src/relay/pool.rs): relay reuse, pooled handles, aggregate driver. Keep the driver alive when suspending I/O. Dropping it closes admission and signals pool shutdown, even before the first poll. Call `shutdown()` and await the driver for graceful cleanup. |
| Groups | [group.rs](../src/relay/group.rs): fixed/dynamic membership, per-relay tagged outcomes, bounded deduplication, finite completion policies. Fan-out belongs here; pool has no pool-wide request/subscribe/publish methods. |
| Hosts | [demo example](../examples/demo/main.rs), [demos/](../examples/demo/demos/mod.rs): assemble handles/drivers, poll ops, report outcomes, request/await shutdown. [Profile CLI](../examples/profile/main.rs): imports a file, fetches or follows one author's profile, prints JSON lines to stdout and diagnostics to stderr, and joins the pool driver on exit. |

### Store rank memory

[Decision 28](DECISIONS.md#profiles-and-store) defines bounded rank memory, equal-rank readmission and cutoff expiry. Dropped profiles can change that memory without changing retained rows, exact-ID sightings, current views or revision, or publishing notifications. An unreadable winner stays current, with a parse error; history supplies no implicit fallback.

Store mutations have one `&mut` owner. Published changes describe retained state, not every rank-memory change. Matching revisions and public rows cannot establish restart parity. Active watches and hidden cutoffs affect later admission. See the [Carol counterexample](LEAN.md#where-the-theorem-stops); no store or restart theorem is proved.

Inactive profile-watch senders are reclaimed during valid watch registrations, plus existing profile-change/eviction cleanup. Registration sweeps preserve live siblings and compact the registry after population collapse. With `L` live authors after a sweep, the next sweep follows at most `max(L, 64)` valid registrations; registry removals shorten this delay. Dropping alone schedules no work. Active watches have no fixed limit, and this entry-count policy promises no total-byte bound. Local watches own no relay demand.

### Local restart checkpoints

On Unix, [`EventStore::save_checkpoint`](../src/store/checkpoint.rs) saves a store with closed readers to a fresh path. [`EventStore::load_checkpoint`](../src/store/checkpoint.rs) re-verifies retained events and restores admission order, event capacity, revision, exact-ID sightings, current slots and cutoff order. Restore rebuilds query indexes and starts with fresh readers and the default change buffer. The [restart tests](../tests/store_checkpoint.rs) include the two Carol histories at the same public revision.

Both calls take an encoded byte limit. Use a private, trusted directory on a local filesystem that supports file and directory sync and hard links. The writer syncs the complete staging file, links it to the new destination and syncs the directory. Success covers the saved state. After interruption, a staging file may remain. After a finalization error, the new destination may be visible with durability unconfirmed. Keep the previous successful generation until the next save succeeds.

Use only files produced by the checkpoint writer. The encoding is private. Restore checks structural invariants and uses the normal event decoder, which ignores unknown event extensions. It cannot establish that every combination of metadata arose from a real insertion history. The file contains event bodies and sightings. Nostr signatures verify event fields. Trust in sightings and admission metadata comes from the local writer and directory. The checkpoint grants no relay or signing authority and starts no requests.

### Operation flow

1. Construct spec. No activation. `.activate()` creates unpolled operation.
2. First poll runs activator, binds sends and reply views to one finite session, then acquires demand. Dropping operation releases its lease.
3. On first active poll, relay operation opens its decoded event view and registers the socket receiver before admitting REQ/EVENT. It then polls replies, routed by subscription ID or published event ID.
4. Finite single-relay request emits EOSE and ends with best-effort CLOSE. Live subscription emits EOSE and keeps listening. CLOSED, errors, cancellation, timeout have distinct outcomes.
5. Group adds source identity, merges member work, suppresses repeated claimed event IDs within bounded activation cache. Finite default is first EOSE plus grace. Drain until stream ends; other members can still reply during grace. Source exhaustion can finish sooner.
6. App drops views, requests shutdown, awaits returned driver. Retry requires explicit caller policy. [Live demo](../examples/demo/demos/relay_websocket.rs) reactivates subscription after terminal sessions.

Lazy specs and views warn when discarded, as do consuming builders whose returned settings would be lost. Poll retained operations/views to run them; use `let _ = ...` for intentional discard. Direct operation drop releases its owned stream and lease. Shared views follow their configured reset policy: `Shared` defaults to 60 seconds after final active-view drop, while `OperationSpec::share` requests immediate source-task cancellation. Task cleanup may finish later. Relay cancellation attempts bounded, best-effort CLOSE on the original session; it does not await a flush or acknowledgement. Await the owned driver after shutdown to confirm cleanup.

`ManagedSocket::events()` registers a bounded receiver immediately and acquires connection demand on first poll. `ManagedSocket::subscribe()` acquires a lease immediately and yields `Result<ConnectionEvent, StreamError>`. Both views report one terminal event and end with their selected session. `ConnectionLease::wait_open()` returns that session's retained setup, EOF, I/O or shutdown error; fresh demand is required for a replacement. `state()`, `current_state()`, `backoff_state()` remain passive.

### Relay capabilities

[Relay::subscribe and Relay::request](../src/relay/protocol.rs) require declared EOSE/CLOSED-reason support, plus multiple-filter support for more than one filter. `Relay::publish_attempt` requires `publish_ack`. Missing requirement returns typed `CapabilityMissing` before sending. Backend declaration guarantees no actual remote reply.

Older `Relay::req` differs: unsupported multiple filters emit `ReqEvent::CapabilityMissing`, then end. Missing EOSE/CLOSED reasons emit same item category, but further polling can still send request.

Enable the `nip19` feature for [offline pointer lookup](../src/pointer.rs). `pointer::decode` keeps optional author and kind constraints on `nevent` and the literal identifier on `naddr`. Reject unsupported kinds before querying. Use `target.filter()` for the request and `target.matches()` on verified results. Hints never select a destination. A host can reject uppercase input, unknown fields or excess hints under its own policy.

JSON is sole current wire representation. `Nip01Codec` also decodes UTF-8 JSON carried in binary WebSocket messages; binary opcode selects no alternative format. [Connector](../src/transport/connection.rs) currently discards upgrade response, supplies no negotiated profile.

For a per-event budget, use [`decode_relay_message_with_event_bytes`](../src/relay/wire.rs) on a frame or [`Nip01Codec::relay_events_with_event_bytes`](../src/relay/protocol.rs) on a socket. Each decoded EVENT carries the original UTF-8 byte count from opening through closing brace, including whitespace inside the object and ignored fields. Other items carry `None`. The [managed socket test](../tests/relay_replies.rs) applies a 370-byte limit to two encodings of the same signed event. It accepts 358 bytes, counts 387 bytes as a refusal and distinguishes that result from an empty reply at EOSE.

The caller chooses the limit, correlates subscription IDs and verifies accepted events. The measurement happens after decoding. Keep transport limits for the full message and individual frames. Standard relay operations apply no event byte budget.

Both codec directions require subscription IDs of 1..=64 Unicode scalar values, including outgoing REQ/CLOSE and relay EVENT/EOSE/CLOSED. `ClientMessage::to_json` and `RelayMessage::to_json` now reject invalid IDs with `Nip01EncodeError`; callers constructing messages directly must supply valid IDs before encoding. Multibyte characters count once per scalar, and combining marks count separately. OK event IDs and client EVENT fields remain separate from subscription-ID validation.

### Current contract limits

These describe existing code, not fixes delivered by documentation. Prior controlled experiments at pinned baseline inform cases below; no live-relay or platform claim follows.

| Boundary | Current behavior / limitation | Source |
|---|---|---|
| Receiver registration | Raw socket view registers its bounded receiver before operation admits write. Immediate replies remain available before first receive poll; slow consumers can still lag. | [socket source](../src/transport/connection.rs), [request/publish setup](../src/relay/protocol.rs), [regression tests](../tests/relay_replies.rs) |
| Driver ownership | `SocketDriver` owns and polls all finite session futures. Demand wakes it; no socket I/O occurs before or between host polls. Shutdown waits for bounded teardown of replaced sessions too; dropping the driver cancels its work and leaves the socket stopped. | [lease/session/driver](../src/transport/connection.rs) |
| Trust/provenance | Decode does not verify ID/signature or recheck original request filter; callers convert candidates with `VerifiedEvent::try_from`, or use `fetch_into`, which checks the filter and verifies per relay. Groups keep first claimed ID before verification, lose later candidates/sightings. Individual relay requests preserve candidates for caller validation. | [wire codec](../src/relay/wire.rs), [group dedup](../src/relay/group.rs), [verification](../src/event/verified.rs), field-guide lesson 2 |
| Delivery | Bounded event paths expose lag. Latest-value state can coalesce. `messages()`/`diagnostics()` discard parent events, including lag. No universal loss-reporting guarantee for derived views. Replay/terminal ordering needs care before store watches reuse sharing. | [read contracts](../src/streams/read.rs), [sharing](../src/streams/share.rs), [filtered sources](../src/relay/protocol.rs) |
| Matching/compatibility | Filters accept the known `ids`, `authors`, `kinds`, `since`, `until`, `limit` fields and tag selectors with `#` or `&` followed by a nonempty name. Unsupported selector keys, including known field names placed in `Filter::tags`, fail closed in direct matching. REQ encoding, decoding and operations reject any invalid filter, including one beside valid alternatives, before socket activation or send. Explicitly empty `#` selector matches nothing; absent selector adds no constraint. NIP-91 compatibility conversion preserves explicitly empty `#` lists, even beside nonempty `&` lists. Clients retain original filters for local verification. Valid empty branches may coexist with matching alternatives. NIP-91 overlap rules remain unchanged. Decoder accepts an optional string parameter on OK/CLOSED and draft NIP-67 string-array hints on EOSE. Required fields and supported suffix shapes remain checked. | [matcher](../src/event/mod.rs), [decoder](../src/relay/protocol.rs), field-guide lessons 7, 40 |
| Completion/identity | Dynamic finite requests capture original identities from the first nonempty snapshot used to start children. Later members cannot substitute. EOSE, CLOSED, removal or terminal non-lag failure settles each original once; errors remain visible. One membership diff owner feeds private transitions and public relay items, so completion opens no separate membership view. Lag terminates that request child and permanently disqualifies its identity from built-in completion for the activation, including removal/re-add. A later lag retracts that identity's earlier EOSE contribution; healthy sibling EOSE can still complete FirstEose. Fixed and dynamic requests use one inline completion owner. Each FirstEose branch waits until its earliest eligible EOSE timestamp plus grace. Predicate/settled branches need no grace. Any completes when one branch is ready; All requires every branch, including elapsed grace. Later matches do not restart deadlines, and predicate branches remain observable during grace. Triggering items and earlier tagged errors reach the caller in source order before EOF. Relay identity collapses repeated pathname slashes, so `/feed` and `//feed` share one pool entry. Encoded path bytes and query bytes remain unchanged. Raw control, whitespace and bidi control characters are rejected anywhere in the URL; their percent-encoded forms stay valid. | [group conditions](../src/relay/group.rs), [normalizer](../src/relay/identity.rs), field-guide lessons 27, 42 |

Relay identity follows [Applesauce's repeated-slash policy](https://github.com/hzrd149/applesauce/blob/aefcf8f22820dea125dc5ea2c3c40f3f6a2c98fc/packages/core/src/helpers/url.ts#L229). This can change routing on servers that distinguish repeated slashes. Re-normalize persisted keys containing repeated slashes and resolve resulting key collisions when loading them. Other URL policies remain specific to this crate, including literal-only dot-segment normalization.

`decode_relay_message_with_metadata` returns `DecodedRelayMessage`, pairing the core message with optional `RelayMessageMetadata`. Unknown EOSE hint strings and OK/CLOSED parameters remain available verbatim. Callers must ignore unknown hint meanings. `decode_relay_message`, `Nip01Codec` and existing operation items expose the core-message projection and omit metadata. Existing message enum fields remain unchanged. Hints do not change finite/live completion or authorize retries, authentication or new destinations.

After a [`managed_socket`](../src/transport/connection.rs) subscription yields `Disconnected`, check `SocketEvents::read_limit()` before dropping the stream. A size violation still produces `ConnectionError::Read`. The accessor reports the byte count and limit for that session. The native transport does not distinguish a single oversized frame from an oversized assembled message. Custom connectors supply no size evidence. These limits apply before relay decoding.

Managed sessions keep one active write while polling reads, demand, shutdown, idle expiry and stability. A private 30-second deadline starts when the driver dequeues each command and covers sink readiness through flush. Expiry retires that session, resolves active and queued senders, and sends no command to a replacement. Releasing all demand can expire the idle deadline earlier. Teardown remains owned by the driver and bounded by `WebSocketConfig::close_timeout`. These bounds are separate from connect, request and publication deadlines; a failed or timed-out flush does not prove that the peer received nothing.

Request cleanup is a move-only `SendCleanup` obligation. `TypedRelaySocket::send_req` now accepts this token and returns it on success. Backends arm it immediately before a request may become observable and carry it through pending acknowledgements. `Sender` implementors must provide `send_scoped` with the same ownership guarantee; `Multiplex` forwards it. Managed commands retain cleanup through queueing, readiness, write and acknowledgement, so dropping an unconsumed success still attempts one ordered CLOSE on the original session. Ordinary `send` and `try_send` carry no obligation. Cleanup remains bounded and best-effort when the command queue is full or the session has ended. CLOSED disarms cleanup; finite EOSE attempts it; live EOSE preserves it. The former `CloseReqOnDrop` type was removed; subscription operation resources are now `()`.

Raw backends now implement `RawRelaySocket::send_frame`, and typed backends return `RelaySendError<ParentEvent>` from `send_event`. `Unsent(SendError)` requires delivery to be ruled out; unknown or started writes return `Indeterminate(ParentEvent)`. The managed driver records phase per command before converting errors to generic send diagnostics. Readiness failures and queued commands stay unsent; start_send errors, failed flushes and lost acknowledgements may have reached the peer. The codec and Multiplex retain typed transport parents, and publication maps uncertain sends to `PublishIndeterminateCause::Transport`. Ordinary Sender sends remain diagnostic-only. Publication timeout remains distinct and may follow delivery; neither timeout nor uncertainty authorizes replay.

Pool retry count defaults to zero. Enabling it retries reads and publications, potentially with fresh per-attempt timeout. Keep overall deadline outside retries. Post-admission publication loss can be indeterminate. `PublishAck.accepted == false` means explicit rejection, not transport failure.

A direct or pooled relay operation releases its reply view on a final result. Both kinds of OK, finite EOSE, CLOSED and terminal errors end the attempt. Live EOSE and recoverable pool buffer lag leave work pending. An outer timeout respects these distinctions through `tap`, `retry` and `repeat`. Outstanding repeats still count as work. A tap calls `on_complete` when polled to EOF and `on_cancel` on earlier drop.

On each poll, positive deadlines take precedence over unread replies, even before the timer driver wakes the task. Group requests use the earlier of the hard deadline and eligible grace expiry based on already observed items. The hard deadline wins ties.

### Broadcast buffer limits

Broadcast capacities must be in `1..=Capacity::MAX_CHANNEL`, currently 2^20 slots. `Capacity::for_channel` owns this validation. Checked stream constructors, connection event buffers, pool operation buffers and group membership buffers reject larger values with `TooLarge` before allocating. Tokio rounds valid capacities up to a power of two. This bounds slot count, not total memory for arbitrary event sizes.

`Capacity::new` checks only nonzero retention. Replay depth, deduplication and store event retention remain independent of broadcast allocation. Configure store change delivery with `EventStore::set_change_capacity(usize) -> Result<(), CapacityError>`. Invalid settings preserve the store and existing views; valid settings replace the feed and end older views. This replaces the consuming `with_change_capacity` builder. Capacity/config error enums are non-exhaustive; downstream matches need a fallback arm.

Dynamic groups reject initial or later snapshots whose normalized distinct relay count exceeds `GroupConfig::membership_capacity`. `GroupOperationError::TooManyMembers { capacity, actual }` ends the operation before any newly requested child starts. Consuming the terminal stream or dropping the operation releases existing children. Actual membership-source loss retains `Membership(ShareError::Lagged { missed })`; pooled and socket lag keep their existing categories. `GroupOperationError` is now non-exhaustive, so downstream exhaustive matches need a fallback arm.

Finite requests retain failed-identity and eligible EOSE contributor histories until they end. Under dynamic membership churn, memory grows with distinct identities encountered over the request lifetime, beyond the simultaneous membership limit. Histories are not evicted, so a failed identity cannot regain completion authority by rejoining. The outer deadline still bounds request duration. Group requests expose the first pooled or socket lag without retry, even with a configured retry budget. Explicit retries for other relay failures retain the caller's budget.

Group requests no longer use a separate bounded completion observer. The unowned `GroupOperationError::Lagged` variant was removed; callers should remove that match arm and handle membership-source loss under `Membership`, or child loss through tagged pooled/protocol errors. The generic stream `complete_when` operator keeps its existing signal-cutoff contract; it does not promise to forward the observer-consumed prefix.

Fixed groups now return `GroupOperationError<std::convert::Infallible>`, also the default for `GroupOperationError`. This replaces the former `()` default and lets fixed-group errors implement `Display` and `std::error::Error`. Change explicit fixed-operation error annotations from `GroupOperationError<()>` to `GroupOperationError` or `GroupOperationError<Infallible>`. Dynamic groups still return `GroupOperationError<ShareError<M>>` with their concrete membership payload.

Group, pool and protocol error wrappers expose contained errors through `source()` under existing bounds. Display text and typed payloads remain intact. Backend parent values require only `Debug`, so protocol transport/cancellation causes remain inspectable through enum fields, without a `source()` link. Dynamic membership chains expose `ShareError<M>` and stop there. `ShareError` accepts source payloads implementing `Debug` and `Display`, including `String`, without requiring `Error`. Match `ShareError::Source` to inspect original membership payload.

## Target design

[Decisions](DECISIONS.md) records the design constraints. Keep the SDK on the same library interfaces available to [other applications](APPLICATIONS.md). Split packages only when a dependency or platform requires it.

### Rust library reuse

Recommendations below apply to the inspected versions. The production [manifest](../Cargo.toml) uses `nostr` with only `std`. Keep optional integrations out of the default build until a caller needs them.

| Need | Recommendation and evidence |
|---|---|
| Event verification and CLI identifiers | Keep [`VerifiedEvent`](../src/event/verified.rs) and rust-nostr's ID and signature checks. Use [NIP-19](https://github.com/nostrdevkit/nostr/blob/603803770441fff34866aad1a06ba60d5a10f9ef/nostr/src/nips/nip19.rs) from the same dependency for `npub` and `note`. Both round-tripped with the locked features. A second type family such as [nostr-types](https://github.com/mikedilger/nostr-types) would require conversions without filling a demonstrated gap here. |
| Filter matching | Keep [Applecider selectors](../src/event/mod.rs). The [0.45.8 matcher and decoder](https://github.com/nostrdevkit/nostr/blob/603803770441fff34866aad1a06ba60d5a10f9ef/nostr/src/filter/mod.rs) differ on empty authors and extended tags. Require a lossless conversion or reject the filter before sending. |
| Relay operations | Retain per-relay reports. In `nostr-sdk` 0.45.7, [client fetch](https://github.com/nostrdevkit/nostr/blob/603803770441fff34866aad1a06ba60d5a10f9ef/nostr-sdk/src/client/api/fetch_events.rs#L68-L105) collects a set and logs individual stream errors. [Client streaming](https://github.com/nostrdevkit/nostr/blob/603803770441fff34866aad1a06ba60d5a10f9ef/nostr-sdk/src/client/api/stream_events.rs#L75-L99) preserves source and errors but filters out completion items. Neither interface alone supplies Applecider's completion evidence. |
| CLI development relay | Trial [`LocalRelay`](https://github.com/nostrdevkit/nostr/blob/603803770441fff34866aad1a06ba60d5a10f9ef/nostr-sdk/src/local_relay/builder.rs) behind an optional CLI feature. Keep scripted peers for precise frame order and injected faults. The trial resolved both 0.28 and 0.30 of `tokio-tungstenite`. |
| Storage | Keep [`EventStore`](../src/store.rs) for profile history. [`nostr-memory` 0.45.2](https://github.com/nostrdevkit/nostr/blob/2b89c14404428306e10cf01b08f488c595162059/database/nostr-memory/src/store.rs#L219-L230) discards superseded profiles. [`NostrDatabase` 0.45.2](https://github.com/nostrdevkit/nostr/blob/2b89c14404428306e10cf01b08f488c595162059/database/nostr-database/src/lib.rs#L133-L200) assumes verified input and lacks an atomic snapshot with a revisioned change feed. For persistence, test restart, retained ranks, sightings and lag before choosing a backend. Review native build and [GPL-3.0-or-later license](https://github.com/damus-io/nostrdb-rs/blob/2e90bce0f9a81e6d535f8f28665710d302ec9c13/Cargo.toml) before considering `nostrdb` 0.9.0. |
| Routing and synchronization | Evaluate [`NostrGossip` 0.45.1](https://github.com/nostrdevkit/nostr/blob/2b89c14404428306e10cf01b08f488c595162059/gossip/nostr-gossip/src/lib.rs#L200-L240) for relay recommendations. Apply host policy to each final destination. Try [negentropy 0.5.3](https://crates.io/crates/negentropy/0.5.3) for ID reconciliation. Fetch and verify missing bodies separately. |
| Durable writes | Compare [NMP's write intents](https://github.com/pablof7z/nmp/blob/2ce3fdb536960b8a1f12c9f9f76c93ed4717f6c1/README.md) against cancel, restart and lost acknowledgment cases. Embedding its engine alongside Applecider would add a second owner of routing and publication. Keep it as a reference. |

### Runtime boundary

Decision 06 keeps Tokio as default native runtime. Functional core stays synchronous, deterministic, runtime-independent. Incrementally apply Sans-I/O principles: protocol rules take state, time, input; return next state and requested effects. Appropriate runtime layers own execution, timers, networking, task lifetimes. Browser/WASM may use browser-native execution and WebSockets.

Avoid runtime-specific types in new portable public APIs. No generic runtime abstraction, alternative runtime dependency or actor framework without demonstrated need. Existing Tokio-coupled streams/drivers need not all become portable at once.

[`Shared::new`](../src/streams/share.rs) schedules source tasks and reset timers on Tokio. With `Shared::with_host`, callers provide a `ShareHost` that schedules tasks without blocking and returns cancellable timers. The host must keep polling scheduled tasks so cancellation can release resources. Native socket sessions still run inside the host-polled `SocketDriver`. Transport, shutdown and timed operators still use Tokio.

The [browser probe](https://github.com/jodobear/applecider/blob/master/.github/wasm-probe/src/lib.rs) compiles selected modules directly for `wasm32-unknown-unknown`. Its [test adapter](https://github.com/jodobear/applecider/blob/master/.github/wasm-probe/src/browser.rs) uses browser WebSockets and timers with the shared JSON codec, event verification and profile store. The full crate still depends on Tokio networking and cannot target browser WASM. See [platform checks](TESTING.md#platform-checks) for the evidence and limits.

### State, execution and delivery

One owner commits store changes. Scope subscriptions to a client, account and data-sharing policy. Register receivers before sending. Reject unsupported guarantees before dispatch. Preserve error causes, lag and cancellation when adapting streams. A latest-value view may coalesce updates.

Use [individual relay operations](../src/client.rs) when provenance matters. Group merging preserves order within a source only. Pool removal invalidates old handles but allows a fresh lookup. Keep commands and cleanup tied to the original session.

### Snapshot and watch

The in-memory store supports current-state recovery through `changes()` plus borrowed, unordered `entries()`. Register the feed, then enumerate retained verified events and exact-ID sighting sets under the same uninterrupted borrow. Discover authors through rows and query `profile(pubkey)` for actual winners; retained older history may have no current slot after eviction. With an external mutex, keep one guard through registration and copying, then release it before awaiting. On lag, discard the stale projection and repeat registration and traversal. The first later published change has snapshot revision + 1; renewed lag requires another recovery.

This projection excludes private cutoff ranks, insertion age and active watches. It describes retained state, not a store restart image. The [public recovery trace](../tests/profile_trace.rs) covers unknown authors, eviction, older retained history, exact-ID duplicate sightings and repeated lag. Future asynchronous snapshots must retain later changes, discard overlap and apply remaining changes in order. Filtered views may skip irrelevant revisions.

Each consumer owns interest. Dropping releases it immediately; socket closure/flushing may finish later. Explicit shutdown confirms completion. Shared work must preserve account, policy, filter, lifetime boundaries. Replay one item only when that item is whole current answer.

### Signing and publication

[Signing](../src/event/signing.rs) checks the returned event against the intended author and draft. [AccountSession](../src/sdk/account.rs) separates signing from publication. Relay acceptance does not establish recipient delivery. Recheck approvals after account changes and restart. Keep private data scoped to the account.

### Proposed wire representation

[JSON](../src/relay/wire.rs) is the only implemented format. An alternative must preserve signed fields, verification, relay identity and delivery outcomes. [binostr](https://github.com/jodobear/binostr) is an external experiment.

- Negotiate per physical session with explicit opt-in. Reject unoffered formats and never infer a downgrade from a failed handshake. The current connector discards the handshake response.
- Bound encoded, decoded and queued bytes. Reject malformed input without committing partial state. Never replay admitted EVENT or AUTH messages on reconnect.
- Compare equivalent traffic against JSON with and without compression. Measure link bytes, p95 completion time, CPU and peak memory. Require interoperability vectors before adoption.

See the [field guide](NOSTR-FIELD-GUIDE.md#applesauce-capabilities) for protocol coverage and [porting checks](TESTING.md#behavior-across-implementations) for caller-visible differences.
