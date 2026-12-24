# Nostr field guide

Protocol/porting cases for Applecider. [Architecture](ARCHITECTURE.md) owns current implementation limits; [decisions](DECISIONS.md) own agreed direction. The inventory links current evidence. Numbered cases supply counterexamples and test ideas. A proposed case alone establishes no shipped feature or release requirement.

## Evidence and scope

Pinned references: [Applesauce 6642bf39](https://github.com/hzrd149/applesauce/tree/6642bf3925e5cfdfd4e17174c094609c3f6d2517), [Rustic Applesauce f026dca](https://github.com/hzrd149/rustic-applesauce/tree/f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9), [NIPs 8efedb12](https://github.com/nostr-protocol/nips/tree/8efedb126340e6e04fe23f79ce733ad525e3e9dc). Source/test links describe those revisions, not current upstream guarantees. Check applicable spec revision and extension status before adopting behavior.

Use [executable behavior](TESTING.md#commands-and-registry) for current pinned reference commands, registry and scope. Package metadata inventory establishes no behavioral coverage. Historical probes ran selected TypeScript helper bodies, not full suite. Reported Rust experiments used scripted native peers. Neither supplies live-relay, browser, Android, performance or security certification. Curation checked current Rust source; historical experiments not rerun here. Proposed tests remain proposed. Optional wire-profile cases require future opt-in support; current implementation uses JSON only. Temporary harnesses/logs stay outside repo.

| Work | Lessons |
|---|---|
| First profile / trusted ingress | 1-6, 30, 33, 39, 47 |
| Filters, routing, history | 7-12, 21-25, 42-43 |
| Lifecycle / concurrency | 10, 18-19, 26-29, 40-41 |
| Stores / models / content | 6, 13-16, 30-32, 37-39 |
| Publishing / accounts / private data | 17-20, 33-36, 44-46 |

Signer permissions/revocation, encrypted-message interoperability, durable recovery, platform lifecycle need their own proofs. Relay administration, payments, full media storage outside first-profile scope.

## Applesauce capabilities

Use the [package list at 6642bf39](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/README.md#packages) to spot omissions. Rows cover named behaviors only. **Ported** preserves the named behavior. **Partial** names a working subset and a gap. **Deviated** records a deliberate difference. **Deferred** awaits a caller or prerequisite. **Rejected** excludes a design from this layer. **Unassessed** means no decision yet.

| TS package and behavior | Status | Rust evidence or remaining decision |
|---|---|---|
| core, collapse repeated relay path slashes | Ported | [Identity tests](../src/relay/identity.rs) preserve this [normalization rule](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/url.ts#L229-L251). |
| core, store and reactive models | Partial | [Local snapshots and watches](CONCURRENT-READS.md#available-now) cover profiles and bounded timelines. [Insert and parsed profile replays](../tests/behavior_reference/core.rs) exercise independent consumers and stopping callbacks. Insert reports carry IDs and commit details. General model composition remains open. |
| core, profile relay sightings | Deviated | [Discovery across retained profiles](#1-profile-identity-and-sightings) leaves the winning ID’s own sightings intact. |
| core, live timeline ties | Deviated | The [pinned model](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/timeline.ts#L60-L64) can put the last arrival first. Rust uses [lower ID first](../tests/timeline.rs) regardless of arrival order. |
| core, unsigned profile draft | Ported | [Profile content](../src/profile.rs) edits fields and builds a kind-0 draft at a caller-supplied time. [Draft replay](../tests/behavior_reference/core.rs) checks fields, kind, tags and timestamp. |
| core and common, typed drafts | Partial | [Plain notes](../src/event/signing.rs) preserve text and explicit time. [Marked replies](../src/event/reply.rs) require verified root and parent notes. [Signing tests](../tests/signing.rs) cover direct and nested replies. Automatic text tags and general factory composition remain open. |
| common, note threads | Partial | [Verified parent chains](../src/event/thread.rs) identify missing parents within supplied events. [Tests](../tests/signing.rs) cover descendants arriving first, duplicate IDs and invalid paths. Legacy unmarked replies and automatic lookup remain unsupported. |
| common, reactions and reposts | Partial | [Drafts](../src/event/actions.rs) require verified targets. A reaction names the exact version and includes its address even for an empty identifier. Reposts require an explicit relay hint and omit protected content. Custom emoji tags and quotes remain open. |
| core, addressable events | Partial | [Retained lookup](../src/store.rs) selects one version and its own sightings. [Tests](../tests/event_actions.rs) cover same-second ties, raw history, eviction and ambiguous identifiers. No persistent winner after eviction. |
| core, named tag value selection | Ported | [Reference case](../dev/behavior/reference/cases.json) exercises [`Event::tag_values`](../src/event/mod.rs). Rust iterators compose filters and transforms. |
| common, NIP-23 article metadata | Partial | [Article projection](../src/article.rs) checks kind, title and body. Publication time falls back to event time when the tag is missing or fails unsigned decimal parsing. TS also accepts negative seconds, hexadecimal prefixes, and partial numbers such as `99later`. |
| content, hash-addressed HTTP(S) media links | Partial | [Content helper](../src/content.rs) scans delimited HTTP(S) links for URL path hash claims. General note parsing and metadata joining remain open. |
| relay, pool and subscriptions | Partial | [Requests and publication](ARCHITECTURE.md#current-contract-limits) work. Account authentication policy remains open. |
| relay, abort observations | Ported | [Reference replay](../tests/behavior_reference/relay.rs) wraps [`Shutdown::cancelled`](../src/streams/driver.rs) in a one-item stream. Dropping a waiting view releases its wake registration. |
| relay, counts and reconciliation | Partial | [COUNT payload validation](../src/relay/count.rs) covers the count, approximation flag and sketch encoding. COUNT requests and reconciliation need caller and fallback policies. See lesson 43. |
| loaders, timeline paging | Deviated | When a relay [reduces its page cap](../tests/profile_trace/sdk/history.rs), the [history cursor](../src/sdk/history.rs) keeps the ambiguous second unresolved. |
| loaders, automatic batching and address lookup | Unassessed | Check sharing, cancellation and source scope before choosing a policy. |
| signers, read-only identity | Ported | [ReadOnlySigner](../src/event/readonly.rs) returns the supplied public key and denies signing through rust-nostr. See [readonly-signer](../tests/behavior_reference.rs). |
| signers and accounts, active signer and multiple identities | Partial | [Host signing](../src/event/signing.rs) checks approval before dispatch and on reply. The host owns account selection, request correlation and revocation. See lessons 34 and 35. |
| actions, follow, mute and bookmark writes | Deferred | Need an authorized signer and per-destination outcomes. |
| react, framework hooks in the SDK | Rejected | [Hosts own rendering](PRODUCT.md#library-sdk-and-host). |
| sqlite, persistent event store | Partial | [Unix checkpoints](ARCHITECTURE.md#local-restart-checkpoints) restore retained events and rank history from a trusted local file. SQLite and automatic persistence remain deferred. |
| wallet and wallet-connect, payments | Deferred | Outside first applications. See lesson 46. |
| extra, messaging | Deferred | Requires private delivery. |
| extra, napplet hosting | Rejected | Hosts own permissions. See [cache isolation](CONCURRENT-READS.md#restricted-reads-and-the-shared-cache). |
| extra, spam filters and external services | Unassessed | No selected application policy. |

When touching a capability, check the pinned entry points, including callbacks and errors. Split rows where statuses differ. Link the fixture or explain the decision. On a pin change, compare the package list and touched exports again. The [roadmap](ROADMAP.md) sets priorities.

## Worked case: immediate reply

Historical scripted peer answered REQ before initiating operation polled its receive view. Independent socket observer got EOSE; finite request timed out. Delayed EOSE control passed. Immediate publish OK could disappear too.

[Request setup](https://github.com/hzrd149/rustic-applesauce/blob/f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9/src/relay/protocol.rs#L1021-L1045) constructs view before send, but [socket stream body](https://github.com/hzrd149/rustic-applesauce/blob/f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9/src/transport/connection.rs#L709-L735) registers receiver only on polling. Longer timeout cannot recover missed reply. Required ordering: unused spec inert; first active poll registers receiver, then admits write. Test through real manager, scripted peer, immediate/delayed controls. [Applesauce registration](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/lib/socket-router.ts#L32-L55) offers comparison. Current [socket view](../src/transport/connection.rs) registers its receiver at construction and defers demand until first poll. [Regression tests](../tests/relay_replies.rs) cover immediate replies through the real manager.

## Profiles and trusted reads

### 1. Profile identity and sightings

Relays R1 and R2 supplied profile X. R3 supplied a newer profile Y. Under [decision 31](DECISIONS.md#profiles-and-store), `seen_on(Y.id)` contains only R3. Replaying X changes no sightings for Y. The [store regression](../src/store.rs) and [arrival-order test](../tests/store_convergence.rs) check per-ID sightings while the events remain stored.

To find candidates for a refresh, iterate `EventStore::profiles_of(pubkey)` and union the relays from `seen_on` for each retained ID. While both versions remain, this gives R1, R2 and R3. Local imports add no relay. Eviction removes that event's sightings. An empty set means no retained sightings for this author. It says nothing about other relay copies. Candidates carry no guarantee of current availability. Decision 22 still requires application network policy before contact.

The [public API test](../tests/store_convergence.rs) exercises this local query in both arrival orders, including duplicates, an unrelated author, a note and eviction.

Run `cargo run --locked --example profile_history` offline. The [example](../examples/profile_history.rs) verifies both signed versions. Y wins even though its profile content is invalid JSON. The output labels X stale, lists only R3 for Y and keeps all three candidates.

After eviction, a retained version can outrank the current slot. The example only labels a readable version stale if it ranks below the current one. It stops if the slot is empty. A view that needs to show unreadable content should watch the raw profile. A content-only watch skips unreadable updates.

```rust
let candidates: std::collections::BTreeSet<_> = store
    .profiles_of(pubkey)
    .flat_map(|profile| store.seen_on(&profile.as_event().id))
    .flatten()
    .collect();
```

The pinned TypeScript store [copies relay sightings](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/event-store.ts#L293-L317) onto the winner when it rejects an older profile with `keepOldVersions` disabled. [Upstream's metadata change](https://github.com/hzrd149/applesauce/commit/200d9a857eeb6049103c9b8bdf702e3f9e5d9ecb) explicitly retained that behavior. Applecider keeps discovery separate so callers can tell which relay actually sent each version.

Sources: [NIP-01](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/01.md#L94-L105), [Applesauce identity helper](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/event.ts#L118-L151), [sighting merge logic](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/event-store.ts#L206-L268).

### 2. Verify before accepting duplicates

Corrupt copy claims genuine ID, arrives before valid copy. Claimed-ID dedup drops valid candidate before downstream verifier sees it. Check original filter, recompute ID, verify signature before accepting content or crediting sighting.

Historical signed Rust experiment observed this with group requests; individual requests exposed both candidates. Test invalid-first/valid-second and valid wrong-author event under correct subscription ID.

Future wire-profile case: corrupt X arrives in JSON, valid X through negotiated representation. Same verification rule accepts valid copy; each verified source retains its own sighting.

Sources: [rust-nostr verification](https://github.com/nostrdevkit/nostr/blob/90a84d4ed808071b297167f70c5cf044db0d1efd/nostr/src/event/mod.rs#L180-L200), [the relay verification test](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/__tests__/group.test.ts#L804-L827), [finite group](https://github.com/hzrd149/rustic-applesauce/blob/f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9/src/relay/group.rs#L594-L617), [individual request path](https://github.com/hzrd149/rustic-applesauce/blob/f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9/src/relay/protocol.rs#L1051-L1078).

### 3. Same-second edits need tie-break

NIP-01 recommends lower ID at equal timestamp. Use descending `created_at`, ascending ID. Profile's stray `d` tag creates no second slot. Draft helper that advances timestamp avoids ties but can create future times.

Test arrival permutations, rapid edits, clock behind current event. Writer clock policy remains separate from winner rule.

Sources: [NIP-01](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/01.md#L94-L105), [tie-break history](https://github.com/hzrd149/applesauce/commit/90d525af96ef7553ca2db85de9b183158964b902), [draft construction](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/factories/event.ts#L25-L44).

### 4. Signature and interpretation differ

Signed profile can contain broken JSON or wrong field types. Verify signed event, parse separate fallible view, preserve unknown fields. Display name grants no authority.

Test absent event, broken JSON, wrong field type, unknown fields, fetch timeout. Under [decision 27](DECISIONS.md#profiles-and-store), the caller may show an older readable profile marked stale. Check that [the store keeps it accessible](../src/store.rs).

Sources: [profile helper](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/profile.ts#L55-L84), [JSON helper](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/json.ts#L1-L8).

### 5. Address cache hit means newest known

Exact verified ID settles content lookup. Profile/address cache holds newest version known locally; later import/fetch can advance it. Refresh requires explicit caller choice.

Test local watch plus explicit finite refresh. Timeout changes network status while cached answer remains visible.

Sources: [ID loader](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/event-loader.ts#L150-L196), [address loader](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/address-loader.ts#L193-L260), [cache handoff](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/helpers/cache-sequence.ts#L6-L63).

### 6. Watch startup needs revision boundary

Read A, register observer, miss intervening B. Registering first also fails when old asynchronous snapshot overwrites newer change. Capture snapshot/change position together, retain later changes, remove overlap, replay in order. Overflow requires lag signal and resnapshot.

Test remove A/add B during pending snapshot; compare query/watch, join second consumer, drop first. Linked older Rust model tests describe retired code, absent from current client.

Sources: [timeline startup](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/timeline.ts#L188-L305), [upstream race tests](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/__tests__/timeline.test.ts#L299-L324), [race tests](https://github.com/hzrd149/rustic-applesauce/blob/04c35cdab93d6cde848444e60a89ee377f42c61e/src/models/tests.rs#L127-L260).

## Queries and partial history

### 7. Matching differs from page selection

NIP-01 expected cases: absent selector unrestricted; present empty `#e` matches nothing; `until=0` real bound; equal since/until inclusive. `limit=0` selects zero history rows but does not reject live matches. OR within selector, AND across fields, OR across filters.

Historical TypeScript probes found simple/compiled matchers agreed on nine cases, both wrong on empty tag and zero upper bound. For local multi-filter query, select each branch then union IDs; global minimum limit loses rows.

Future wire-profile case: round-trip multi-filter REQ without broadening absent/empty selectors, zero history limits or branch OR semantics. Preserve reply correlation identifiers.

Sources: [simple matcher](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/filter.ts#L51-L99), [compiled matcher](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/filter.ts#L149-L234), [NIP-01 filter rules](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/01.md#L137-L153), [per-filter memory path](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/event-memory.ts#L523-L575), [SQL limit selection](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/sqlite/src/helpers/sql.ts#L185-L205).

### 8. Batch exact author/identifier pairs

Combining Alice/x and Bob/y into one filter asks four pairs. Group authors only with identical identifier sets. Comma-joined set keys confuse literal `"x,y"` with two identifiers `"x"`, `"y"`.

Historical adversarial probe: 8 mismatches among 961 pair sets; structured sorted-array key had zero in same sample. No population failure rate implied. Test expanded output equals original pair set, including empty/comma/URL identifiers.

Sources: [batching helper](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/helpers/address-pointer.ts#L21-L85).

### 9. Budget relay reach, expose gaps

NIP-65 author posts use write relays; mentions use read relays; unmarked serves both. Apply app policy to final destinations. Historical selector probe spent three connections on redundant sources, left another author unreachable; per-author cap changed coverage.

Test uncovered authors and relay-specific author subsets. Example cap supplies no default policy.

Sources: [NIP-65](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/65.md#L27-L43), [policy order](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/outbox.ts#L14-L48), [scoring algorithm](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/relay-selection.ts#L13-L115), [plan inversion](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/relay-selection.ts#L139-L167).

### 10. EOSE has relay-local meaning

EOSE marks stored/live boundary for one subscription at one relay. Proves no global completeness. CLOSED reports end/reason; timeout leaves partial evidence. Positive publish OK means one relay accepted, no recipient receipt.

Test live event after EOSE, silent second relay, partial timeout. Preserve relay/filter/access context for optional hints. First group EOSE need not end group stream.

Sources: [NIP-01 relay messages](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/01.md#L155-L186), [NIP-67 completeness hints](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/67.md), [group behavior](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/group.ts#L217-L326).

### 11. Timestamp alone loses pages

65 events share second 100, relay returns 64. Advancing to 99 loses one; repeating 100 can stall forever. Inclusive boundary plus seen IDs detects progress. Count raw rows because duplicates consume cap. Repeated full page without progress leaves possible gap, not known missing count.

Test per-relay cursors, silent caps, bounded progress. Commit page data before advancing durable cursor.

Sources: [boundary algorithm](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/paginated-sync-loader.ts#L27-L85), [same-second regression](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/__tests__/paginated-sync-loader.test.ts#L41-L76), [unknown page caps](https://github.com/hzrd149/applesauce/commit/e12040a1f08dd0de24f9402237c6cc520adf33d6), [cursor commit fix](https://github.com/hzrd149/applesauce/commit/acc7c2a88e181440a396c5ba9bc261e63fd3b428).

### 12. Reconciliation differs from body/count recovery

NIP-77 can identify missing IDs while bodies remain unavailable. Preserve unresolved IDs and original constraints. Read authorizes no upload. Relay counts can overlap; merge sketches only with compatible query/parameters. Distinct-author estimate differs from exact event count.

Test unavailable bodies, overlapping counts, receive-only policy. Keep each claim separately inspectable.

Future wire-profile cases: COUNT retains query ID, OR semantics, refusal, approximation, optional HLL sketch. Establish deterministic selector order before HLL: pinned NIP-45 derives offset from first tag key/value. NIP-77 opening uses one filter and separate NEG identifier namespace. Negentropy bytes stay opaque: JSON hex versus optional raw bytes. Preserve NEG-ERR termination and NEG-CLOSE cleanup.

Sources: [NIP-77](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/77.md), [result status](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/sync-loader.ts#L509-L534), [NIP-45 algorithm](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/45.md#L42-L55), [Applesauce merge logic](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/helpers/count.ts#L45-L98).

## Changes, interpretation, performance

### 13. Deletion, expiry, eviction differ

Deletion can precede target. Check author authority; keep greatest authorized address cutoff including equality. Exact-ID deletion says nothing about other versions. Replacement retains winner relation; expiry retains deadline; eviction loses local residency. Deletion request ensures no global erasure.

Test reverse deletion arrivals, unauthorized author, target after request, expiry at boundary/resume. Retaining expired winner's rank remains open policy.

Sources: [NIP-09](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/09.md#L31-L53), [NIP-40](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/40.md#L7-L41), [deletion map](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/delete-manager.ts#L66-L113), [synchronous](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/event-store.ts#L353-L375), [asynchronous](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/async-event-store.ts#L283-L302).

### 14. Tags retain position; compatibility differs from equality

Empty tag fields preserve later marker positions. Coordinate parsing splits first two colons, retains identifier tail. Optional-author compatibility can accept A/B and B/C, reject A/C. Cannot implement transitive Rust `Eq`.

Test positional empties, colon-containing identifiers, three-pointer compatibility. Use exact identity key plus separate compatibility relation.

Sources: [positional helpers](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/tags.ts#L38-L56), [address and key parsing](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/pointers.ts#L99-L138), [compatibility helper](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/pointers.ts#L428-L444).

### 15. Reference needs relationship classification

Root filter can return reply, descendant, mention. NIP-10 uses root/reply markers and legacy fallback; NIP-22 uppercase root differs from lowercase parent; quote alone implies no reply. Reactions need target interpretation.

Use `event::note_ancestry` after filtering. A single root or reply marker names a direct parent. Repeated markers and unmarked ancestry return errors. An explicit mention alone creates no edge. A signed root reference cannot prove the intervening chain.

[Applesauce](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/common/src/operations/note.ts) copies notification tags from the parent. Applecider limits notifications to verified root and parent authors plus explicit mentions. This keeps an incoming note from adding arbitrary recipients or relay hints to a new draft.

Use `event::resolve_note_thread` with a verified top-level root and a bounded slice of verified events. If a child names an absent parent, it and its descendants report the same `ThreadPosition::MissingParent` ID. Supply the parent and resolve again. Ignore relay hints. A resolved path establishes membership only. Other replies may still be missing.

Sources: [NIP-10 notes](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/10.md#L34-L56), [NIP-22 comments](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/22.md), [NIP-18 quotes](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/18.md#L22-L29), [NIP-25 reactions](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/25.md#L20-L29), [reaction helper](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/common/src/helpers/reaction.ts#L19-L46), [thread model](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/common/src/models/thread.ts#L48-L199), [mixed thread tests](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/common/src/models/__tests__/thread.test.ts#L73-L122).

### 16. Measure work before notifications

Pinned TypeScript test expects 101 snapshot computations for one downstream notification. UI throttling can leave every sort/copy intact. Measure matching, verification, projection, allocation, rendering separately. Coalesce before costly snapshot construction only when ordered-change contract permits.

Test top-50 removal admits former 51st. Cache keys include parser config, changing dependencies, account/policy scope where relevant.

Sources: [timeline test](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/__tests__/timeline.test.ts#L438-L452), [timeline fast paths](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/timeline.ts#L99-L178), [typed view cache](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/casts/cast.ts#L31-L84), [wrong-tree cache bug](https://github.com/hzrd149/applesauce/commit/5727e85fa0cf2dbd8a469d84104c5703ff956974).

## Writing and private state

### 17. Unknown list differs from empty list

Follow action built from unknown contacts can replace existing large list with one entry. Code-path risk, no documented user incident. Distinguish unknown base, known empty, unreadable private section. Preserve unrelated fields, require deliberate new-list intent, recheck base before signing.

Test delayed contacts and conflicting second-device edit. Local serialization cannot prevent cross-device conflict.

Sources: [follow action](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/actions/src/actions/contacts.ts#L6-L21), [hidden tags](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/operations/tags.ts#L64-L124), [locked reads](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/common/src/helpers/lists.ts#L36-L78).

### 18. Approval can become stale

Signer approves AUTH challenge X; relay now expects Y. Bind approval to author, exact draft, operation. Before sending, recheck challenge, relay, connection, account. UI account switch does not clear socket authentication.

Test challenge change, reconnect, account switch while prompt pending. Discard stale approval.

Repeat pending-signer reconnect test with future wire-profile change. Approval stays scoped to original challenge/session; account owns signing. AUTH remains separate from publication.

Sources: [Applesauce regression tests](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/__tests__/relay.test.ts#L2428-L2504), [NIP-42](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/42.md), [stale AUTH repair](https://github.com/hzrd149/applesauce/commit/29cd9bd076b3c2ffb8e5383bc72010250ef4d854), [prompt queue](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/accounts/src/account.ts#L157-L194).

### 19. Local write, send, acceptance differ

Optimistic local update proves no relay delivery. R1 accepts; R2 disconnects after transmission. Keep R1 acceptance, R2 unknown verdict.

Test explicit durable-outbox opt-in, approved destinations, original signed bytes, per-relay unresolved work. Restart without opt-in sends nothing. Re-signing can create different event.

Repeat with future wire-profile change: re-encoding retains exact signed event and grants no retry authority.

Sources: [ActionRunner](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/actions/src/action-runner.ts#L76-L104), [Kehto planner](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/extra/src/kehto/services/outbox.ts#L188-L225), [executor](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/extra/src/kehto/services/outbox.ts#L258-L292).

### 20. Private message has layered identities

NIP-17/NIP-59 outer wrap has separate sender/ID. Signed seal authenticates sender; unsigned rumor holds content. Require seal/rumor author agreement. Track envelope delivery, dedup validated inner identity within account, order by inner time. Randomized outer time needs catch-up overlap.

Test duplicate wraps reversed, mismatched inner author, account-isolated plaintext. Outer key identifies no conversation partner.

Sources: [NIP-17](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/17.md#L12-L68), [NIP-59](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/59.md), [author binding](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/common/src/helpers/gift-wrap.ts#L164-L233), [restore regression](https://github.com/hzrd149/applesauce/commit/b64ddbef368bc3136c5c6e84ec05913cf979138e).

## Shared requests and coverage

### 21. Shared lookup requires directional coverage

Same profile key can mean cached R1 lookup or fresh R2 read. Joining by key alone changes requested work. Relay coverage and cache-bypass checks directional: stronger work can satisfy weaker caller only within permissions.

Test cache policy and relay-set expansion separately, both arrival orders. Account/network policy constrains sharing.

Sources: [pointer coverage check](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/helpers/pointer.ts#L40-L47), [joining running work](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/helpers/loaders.ts#L245-L253).

### 22. Union rows, intersect coverage

Alice scanned 10-30, Bob 20-40. Combined rows union; shared coverage 20-30. Claiming 10-40 hides missing ranges. Filter merge can change page boundaries.

Test Carol joins with empty coverage. Keep old rows, request missing intervals, commit completed-page progress only. Relay-local scan still proves no global completeness.

Sources: [timeline loader](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/timeline-loader.ts#L405-L430), [New authors](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/timeline-loader.ts#L456-L480).

### 23. Changing window must not reset silence forever

Scrolling each second restarts five-second request timer; silent source can appear loading indefinitely. Preserve first-response silence budget across windows. First item does not bound remainder of finite fetch; caller owns overall deadline.

Test fake-clock window churn, silence visible by budget, then first item followed by stall.

Sources: [first-response timer](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/timeline-loader.ts#L544-L573), [commits completed pages](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/timeline-loader.ts#L589-L625).

### 24. Relay-only predicates need branch provenance

Search branch A and tag branch B can falsely combine after broadened fallback. Client can recheck tags, cannot reconstruct which search term relay matched. Pinned Applesauce separates mixed search branches, combines EOSE after all branches, permits earlier CLOSED.

Test result matching A's search and only B's tags fails both. Preserve branch/source until validation. Fallback remains future capability.

Sources: [request planning](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/relay.ts#L1230-L1255), [merge path](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/relay.ts#L1281-L1305).

### 25. Bounded concurrency still needs fairness

Hundreds of queued sends can starve one receive batch under shared limit. Pinned scheduler interleaves directions within round. Admission fairness guarantees no transfer completion.

Test both directions start early, active count bounded, receive-only mode sends zero. Bound queued work separately.

Sources: [scheduler](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/relay.ts#L2037-L2052).

## Relay ownership and timing

### 26. Relay liveness needs context

Simultaneous failures can mean local outage. Old failure can arrive after newer success. Pinned liveness code distinguishes transport/policy, stale observations, peer corroboration, recovery delay.

Test local outage, clean close, policy refusal, one dead relay while peers succeed. Preserve raw observations; thresholds/host lifecycle remain policy.

Sources: [Failure classification](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/liveness.ts#L365-L417), [A stronger dead-relay verdict](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/liveness.ts#L423-L439), [Recovery](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/liveness.ts#L569-L588).

### 27. Register group membership before child poll

Immediate failure from A must not end group before B starts. Record full expected member set first. For activation-time settlement, later C cannot substitute for silent original B. Historical Rust experiment showed count-based substitution; current code still uses original count.

Test A immediate error, B event/EOSE, reverse order. Add C after A settles; B still owed. Include terminal lookup failure in settlement.

Sources: [group implementation](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/group.ts#L236-L295), [activation contract](https://github.com/hzrd149/rustic-applesauce/blob/f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9/src/relay/group.rs#L182-L192).

### 28. Terminal callback can install replacement

CLOSED callback may register authenticated retry under same subscription ID. Dispatch over mutable routes can deliver old terminal to new listener or erase replacement after callback. Pinned router snapshots subscribers, clears old terminal routes first.

Test replacement registered during terminal handling, old handle dropped, next event delivered once. Keep locks away from callbacks/awaits.

Sources: [Socket dispatch](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/lib/socket-router.ts#L66-L98), [request path](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/relay.ts#L1167-L1183).

### 29. Acknowledgment key identifies no attempt

Identical signed AUTH calls share event ID. One denial can complete both if routing accepts any matching OK. Pinned regression exercises serialized opposing outcomes.

Test delayed reply after timeout. Serialization alone may leave ambiguity. Preserve caller outcomes; wire carries no attempt number.

Sources: [socket router](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/lib/socket-router.ts#L3-L20), [duplicate AUTH regression test](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/relay/src/__tests__/relay.test.ts#L2428-L2456).

## Models, memory, verification

### 30. Replay whole answer

One retained profile can be whole current answer. Query emitting A/B/C individually owes new subscriber all three; replaying C loses two. Pinned models replay snapshots, rerun store read for individual filter matches.

Test two normal subscribers each receive existing A/B. Future-only subscriber gets later C. Specify snapshot/change/event semantics.

Sources: [Model caching](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/event-models.ts#L69-L112), [filter tests](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/__tests__/event-store.test.ts#L699-L728).

### 31. Index maintenance must preserve eviction order

Index scan that touches recency makes every row appear user-read. Pinned builder walks without touching recency, builds several absent indexes in one pass.

Test identical stores, touch A, build indexes in one, compare answers/next eviction. Keep simple scan until measurements justify indexes.

Sources: [lazy index builder](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/event-memory.ts#L315-L335).

### 32. Owned bytes differ from query membership

`Arc` can retain event bytes after store removes event from indexes. Existing screens display A while new query misses it. Pinned memory store uses separate claim counts.

If pinned membership needed, test two explicit claims, one drop/prune, last drop/eviction. Incidental reference counts should not define membership policy.

Sources: [memory store](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/event-memory.ts#L232-L299).

### 33. Admission differs from verification

Optional optimistic TypeScript verifier can admit event after ID check while skipping signature under sampling. Cached/skipped/checked outcomes differ. Successful admission supplies no cryptographic proof. Pinned cache checks recomputed ID, keys by ID/signature.

Test changed signature for known ID, changed body retaining claimed ID. Skipped result never becomes `VerifiedEvent`; sampling outside trusted-ingress agreement.

Sources: [optional optimistic verifier](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/optimistic-verifier.ts#L296-L353).

### 47. ID serialization follows the verifier's escaping

NIP-01 lists the content escapes and says every other character goes in verbatim. rust-nostr writes other control characters as `\u00XX`, as JavaScript `JSON.stringify` does. A signer that follows the NIP-01 text literally gets a different ID for content containing such a character, and `VerifiedEvent` reports `IdMismatch`. The failure rejects a valid event; it cannot admit a forged one.

A JSON-escaped lone surrogate such as `"\ud800"` is valid JSON but not a Rust `String`, so `Event` decoding fails before verification. Current `JSON.stringify` writes the escape text back, so the signed ID covers `\ud800` itself. Lossy decoding to U+FFFD would not reproduce that ID.

During relay ingestion, count `IdMismatch` by content shape and decode failures by relay; `fetch_into` and `follow_into` report these as `RelayFetch::id_mismatch`, `id_mismatch_control` and `undecodable`. Add a second ID serialization or a different decoder only with that evidence. Either must still verify the signature over the claimed ID. Decision 30 records the first counts: none of either, so neither was added.

Sources: [NIP-01 serialization rules](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/01.md#L45-L55), [rust-nostr 0.45.8 ID computation](https://docs.rs/nostr/0.45.8/src/nostr/event/id.rs.html), [verified conversion](../src/event/verified.rs).

## Drafts, accounts, content

### 34. Signer must return intended draft

Right key can sign modified tags. Signature valid, caller approved different content. Freeze intended author/fields, compute intended ID, verify returned event, compare author/ID to intent.

Test added tag signed by correct key, unchanged content signed by wrong key, forged claimed ID. Timeliness separate under lesson 18.

Sources: [account](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/accounts/src/account.ts#L108-L135), [extension adapter](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/signers/src/signers/extension-signer.ts#L44-L70).

### 35. Secret-persistence policy covers restore

Export omits key while legacy backup restores unlocked signer. Pinned account manager checks opt-out both ways; plaintext-key persistence allowed by its default, not Rust policy.

Test secret-bearing legacy fixture with restoration disabled: public descriptor gains no signing authority. Keep secrets outside diagnostics.

Sources: [account manager default](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/accounts/src/manager.ts#L32-L36), [save and restore logic](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/accounts/src/manager.ts#L149-L193).

### 36. Client tags can reveal software

Encrypted body can coexist with identifying visible-envelope tag. Inner tag reveals software to recipient. Pinned decorator skips private-message layers but leaves pre-existing tags.

Test public/private layers before signing, explicit policy for existing tag. Never rewrite signed object. Prefer explicit public decorator to global middleware.

Sources: [client-tag operation](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/operations/client.ts#L9-L30).

### 37. Reply builder may need parent context

Pointer to comment B cannot reveal root A. Guessing B as root splits discussion. Pinned comment builder asks parent tags. Unsigned inner object can supply context without becoming verified public event.

Test pointer-only returns missing-context outcome; caller fetches explicitly. With context, C retains uppercase A root, lowercase B parent.

Sources: [comment operation](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/common/src/operations/comment.ts#L22-L52).

### 38. Join media metadata by URL

Reversed metadata tags mislabel images when paired by position. Pinned transformer keys serialized URL, skips invalid URLs. Rust enrichment should be explicit pure transform.

Test reordered tags, malformed URLs, distinct query strings. Metadata dimensions/hash remain claims. Parsing starts no download.

Sources: [media transformer](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/content/src/text/imeta.ts#L16-L51).

## Storage, decoding, lifetimes

### 39. Replacement visibility needs atomic commit

Winner ID, indexes, provenance, watcher revision must agree. Partial replacement leaves header Y/search X. Late removal of X must clear slot only if slot still references X. Atomicity here proposed Rust guarantee.

Test failure before commit leaves reads/watchers at X; successful retry exposes Y consistently; crash after commit recovers Y. Same trace applies memory owner, later database.

Sources: [event admission](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/event-store.ts#L275-L375), [duplicate-insertion repair](https://github.com/hzrd149/applesauce/commit/8d1d7f02b76d14e567f6baefdf8a29eb2bfdaa77), [SQLite indexes](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/sqlite/src/helpers/statements.ts#L116-L132).

### 40. Supported reply suffixes need explicit policy

Pinned Rust decoder rejects `["EOSE","req",["finish"]]`, extended CLOSED/negative OK with retry delay. Pinned NIP-01 documents retry parameters; draft optional NIP-67 documents EOSE hints. At that revision, an operation could time out after the decoder rejected its reply.

Current Rust decoding accepts these suffix shapes. `decode_relay_message_with_metadata` retains optional data beside its correlated message; the existing decoder and operations return core messages without metadata. Unknown hint strings remain available without interpretation. A `finish` hint does not stop live events, and a retry parameter does not schedule a resend.

Test ordinary/supported extended frames, missing required field, unknown hint, actual waiting operation. Check extension status before API change. Retry hint grants no resend authority.

Future wire-profile cases: retain EOSE hints and OK/CLOSED metadata across supported representations. Reject truncation, trailing data, duplicate required fields, invalid UTF-8, overflow, oversized/decompressed data before partial delivery or trusted state changes. No alternate decoder or silent downgrade.

Sources: [reviewed codec](https://github.com/hzrd149/rustic-applesauce/blob/f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9/src/relay/protocol.rs#L329-L367), [NIP-01 replies](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/01.md#L155-L186), [NIP-67 hints](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/67.md).

### 41. Old idle timer must not close new demand

A leaves while B remains: socket stays useful. Both leave, grace starts, new demand arrives before deadline. Old timer must check current owner before closing. Lazy construction/polling separate moments; unpolled operation gets no promised lease.

Test reacquire during grace, advance old deadline, release last consumer, advance again. Check final release, retained tasks/entries/timers across repeated keys.

Sources: [leak repairs](https://github.com/hzrd149/applesauce/commit/30ca21229ce579fb5ae13508ee84bc328a0e0d8d), [timers affecting process exit](https://github.com/hzrd149/applesauce/commit/4c492ab8ce9cb1aa627a3a13bf368cd63fafbe26), [abandoned render handling](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/react/src/hooks/use-observable-state.ts#L4-L105), [polling it](https://github.com/hzrd149/rustic-applesauce/blob/f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9/src/streams/operation.rs#L147-L201).

### 42. Endpoint equality differs from session authority

Host case/default-port variants should not bypass denied relay policy. Rust relay identities collapse repeated pathname slashes to match Applesauce's relay-normalization policy. Servers can distinguish `//feed` from `/feed`, so this is a client policy rather than a universal URL equivalence. Apply policy after hint expansion.

Test denied spelling variant opens no connection, repeated-slash variants reuse one pool entry, encoded path and query bytes remain unchanged. Same URL for anonymous/authenticated accounts grants no permission or private-cache sharing.

Repeat session isolation with future wire-profile change. Incompatible requested settings reject pool sharing without changing relay identity/provenance. Old reply/CLOSE cannot affect replacement session; dropping one consumer leaves other interest active.

Sources: [hint validation](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/helpers/relays.ts#L14-L86), [outbox policy](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/outbox.ts#L14-L48), [Rust identity](https://github.com/hzrd149/rustic-applesauce/blob/f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9/src/relay/identity.rs#L8-L95).

### 43. Fallback must preserve authorization

Unsupported reconciliation and denied access differ. Generic fallback can silently page under changed account/selectors. Proposed Rust policy allows bounded paging for unsupported capability only where authorized; denial remains failure.

Test same account/destination/recipient selectors retained, reason recorded, denied route sends zero fallback requests. Reconciled ID still requires verified body.

Future negotiation case: confirmed non-selection before any write may permit one authorized JSON fallback under original deadline. Opaque browser handshake error, TLS failure, denial or malformed payload permits none. See [session contract](ARCHITECTURE.md#proposed-wire-representation).

Sources: [fallback guard](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/sync-loader.ts#L447-L476), [result status](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/sync-loader.ts#L509-L534), [repair preserving private-message selectors](https://github.com/hzrd149/applesauce/commit/9ec5465992d422bf6e36b21297e5e992a3f7c6d1), [NIP-77](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/77.md).

## Private delivery and service claims

### 44. Prepare private envelopes before first send

If last approval fails after earlier recipient send, cancelled UI cannot undo delivery. Fix authorized participant set, distinguish missing/empty inbox list, keep text mentions outside recipient selection.

Test prepare all envelopes, refuse last approval, zero sends. After approval, interrupt partial delivery, preserve per-envelope outcomes, retry authorized unresolved copies only. Preparation can be atomic; cross-relay delivery cannot.

Sources: [wrapped sender](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/extra/src/messages/wrapped/session.ts#L84-L251), [participant and retry tests](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/extra/src/messages/__tests__/clients.test.ts#L952-L1045).

### 45. Caller timeout need not end signer work

Timeout while signer prompt pending can cause duplicate prompt on resume. Proposed checkpoint policy applies only to explicitly enabled private persistence. Rejoin pending work within same account/envelope/operation; recheck authorization for late result.

Test one prompt across timeout/resume, commit accepted private state before completion checkpoint, isolate corrupt restored row beside valid row.

Sources: [account prompt queue](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/accounts/src/account.ts#L157-L194), [receiver processing](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/extra/src/gift-wrap/receiver.ts#L788-L909), [restore regression](https://github.com/hzrd149/applesauce/commit/b64ddbef368bc3136c5c6e84ec05913cf979138e).

### 46. Receipt consistency differs from service authority

Signed zap request and receipt can agree while receipt key belongs to wrong service. Request key identifies request signer; receipt key identifies claimant. Expected provider key requires independent evidence.

Test internally consistent receipt signed by other test service. Keep provider authorization unconfirmed/rejected, never trusted payment indication. Wallet integration owns payment policy.

Sources: [zap helper](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/common/src/helpers/zap.ts#L125-L153), [NIP-57](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/57.md).

## Promote case into regression proof

Name claim and source: protocol requirement, recommendation, compatibility choice, app policy. Choose smallest failing arrival sequence. Pure ordering can use symbolic IDs; trusted ingress needs signed fixtures. Permute arrivals, duplicate inputs, inject failure. Check final answer and retained evidence, including work that must remain absent. For optimization, compare independent small oracle. Link relevant source revision, explain intentional deviation.

Add lesson only when it changes implementation decision or prevents observable failure. Keep task sequencing outside guide. Revisit evidence after upstream/spec changes.
