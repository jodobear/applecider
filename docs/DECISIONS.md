# Design decisions

See [Architecture](ARCHITECTURE.md) for implementation status.

## Foundation

We chose Rust for native performance and compile-time checks on ownership and sharing across tasks.
The client library needs to embed in applications. A standalone relay server could make a different language choice.

| ID | Agreement | Reason |
|---|---|---|
| 01 | [One modular library and an integrated SDK](PRODUCT.md#library-sdk-and-host). [NMP](https://github.com/pablof7z/nmp/blob/2ce3fdb536960b8a1f12c9f9f76c93ed4717f6c1/README.md#L18-L73) reference only. | Small consumers need one capability; apps need integrated setup. |
| 02 | Choose the simplest design that preserves required behavior. Reuse existing code and third-party modules where they fit. Follow the [API compatibility policy](https://github.com/jodobear/applecider/blob/master/CONTRIBUTING.md#api-compatibility). | Preserve tested guarantees through redesign. Reuse proven cryptography and avoid competing owners of relay work. |
| 03 | Synchronous functional core plus first-class reactive APIs. | Lookup and long-lived view share rules. |
| 04 | Store reads/watches local. Client coordinates relay work/network demand. | Opening local view predictable offline. |
| 05 | Explicit read, refresh, live subscription. Freshness defaults deferred. | CLI/mobile bandwidth needs differ. |
| 06 | Retain Tokio as default native runtime. Keep functional core synchronous, deterministic, runtime-independent. Adopt Sans-I/O protocol logic incrementally. | Portable rules; runtime layers own execution. See [runtime boundary](ARCHITECTURE.md#runtime-boundary). |
| 07 | Trusted ingress requires checked `VerifiedEvent`. Verify before deduplicating accepted events. | Invalid copy cannot suppress later valid copy. |
| 08 | One owner per mutable state. Actors only for concurrent coordination. | Parsing/matching/projection remain ordinary functions. |
| 09 | Adopt Applecider for both products. Use `applecider` for the Cargo package and Rust import. Start with one package. | Shared identity for an independent SDK and library. Split only for actual dependency or target requirements. |

## Data, execution, network

| ID | Agreement | Reason |
|---|---|---|
| 10 | Immutable generic events, fallible typed views. Preserve unknown kinds/tags. | Interpretation evolves without changing signed data. |
| 11 | Client independent of identity; explicit scoped account handles. | Concurrent users and anonymous reads coexist. |
| 12 | App owns driver startup, execution, shutdown. Supply setup helpers. | Host controls exit/suspension. Native `SocketDriver` owns session execution; see architecture for current contracts. |
| 13 | Store semantics independent of persistence. Start in memory; backend abstraction when second implementation needs it. | Avoid guessed database contracts. |
| 14 | Complete snapshots, ordered changes, gap-free start, observable bounded-history lag. | Current-state recovery and missed-change detection. |
| 15 | Retain per-relay results, sightings, uncertainty. App defines sufficient success. | Partial success remains useful. |
| 16 | Planning separate from execution. Optional routing strategies over time. | Explicit relays, NIP-65, later strategies share transport. |
| 17 | Draft, sign, store, publish independently; helpers compose them. | External signer and delayed publication fit. |
| 18 | Publishing bounded attempt. Durable retries require explicit optional outbox. | Offline attempt authorizes no post-restart send. |
| 30 | Events are checked against one ID serialization, NIP-01's, and decoded strictly. An event whose ID matches only another signer's escaping of control characters, or that holds a lone surrogate, is rejected and counted in `id_mismatch_control` or `undecodable`. No second serialization or lossy decoder is added. The counters stay, so new counts can reopen this. | In December 2026, about 35,000 events from 17 public relays had no ID mismatches and no undecodable frames ([#16](https://github.com/jodobear/applecider/issues/16#issuecomment-7802358195)). A second path would accept more events with no observed need. |

## Scope, ownership, porting

| ID | Agreement | Reason |
|---|---|---|
| 19 | Build for [applications first](APPLICATIONS.md). Add infrastructure and platform support as consumers need it. | Clients and relays can share protocol rules without sharing execution or deployment policy. |
| 20 | Idiomatic Rust first. Native language adapters when needed. | Each host gets suitable lifetime/stream semantics. |
| 21 | Each consumer owns subscription handle. Drop releases interest; explicit cancellation available. | Closing one view preserves another's work. |
| 22 | App network policy applies to every route, including discovered hints. | Discovery grants no connection authority. |
| 23 | Account-scoped decrypted state; private persistence explicit. | Plaintext stays outside public queries/caches/exports. |
| 24 | Custom reactive models use same public tools as built-ins. | One projection serves snapshot and watch. |
| 25 | [Check TypeScript semantics](TESTING.md#behavior-across-implementations) with fixtures. Record [coverage and deliberate differences](NOSTR-FIELD-GUIDE.md#applesauce-capabilities). | Protocol knowledge survives Rust API changes. |
| 26 | Deliver one working path at a time, such as fetching and watching a profile. | Exercise whole path before expanding layers. |

## Profiles and store

| ID | Agreement | Reason |
|---|---|---|
| 27 | Newest verified profile stays current when its content is unreadable; reading it returns a typed parse error. Callers may show an older readable profile marked stale, found through `EventStore::profiles_of`; the library never substitutes one. | Broken content cannot roll back a newer signed event, and staleness stays visible. |
| 28 | The store holds a bounded number of events (65,536 by default). Past it, the earliest-stored events are evicted with their sightings, regardless of `created_at`. A current profile someone is watching is never evicted; evicting an unwatched one clears its author's slot but remembers its rank. Equal or better ranks can reopen the slot; older ranks cannot while that cutoff remains. Rank memory holds at most as many authors as event capacity, forgetting the oldest recorded first. After forgetting, an older profile may become current. When only watched profiles remain, the new event is dropped and reported. A dropped profile can update rank memory and displace another cutoff, without changing retained events, sightings, current profiles or revision, or publishing notifications. | Event retention has a count bound, watched current profiles stay put, and eviction cannot roll a profile back while its rank is kept. This bounds neither event bytes nor watch registrations. |
| 29 | A new profile ID dated more than 900 seconds after the caller's `now` is refused at insert, sighting included, and counted. Exactly 900 seconds ahead is allowed. An already stored verified ID may gain a sighting after clock rollback; this credits only that exact ID, never another event by its author. Every insert takes `now` from the caller, so file import and network fetch apply the same cutoff and tests control the clock. Other kinds are not checked. | A far-future profile would otherwise stay current over every later real update. The slack allows ordinary clock skew. |
| 31 | Record relay sightings per verified event ID. Replacing a profile preserves each retained version's own sightings. | A relay that supplied an older version is a [discovery candidate](NOSTR-FIELD-GUIDE.md#1-profile-identity-and-sightings). Only receipt of the winning ID counts as a sighting of that version. |

## Terminology

A NIP-65 outbox is an author's relay list (decision 16). A durable outbox queues publications (decision 18).

JSON is the only supported wire format. See [criteria for alternatives](ARCHITECTURE.md#proposed-wire-representation).
