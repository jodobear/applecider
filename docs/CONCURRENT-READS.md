# Concurrent reads

## Available now

[`ReadSession::open`](../src/sdk/session.rs) starts the store and pool drivers on Tokio. On setup failure, `OpenError.reason` describes the error and `*error.store` returns the original cache. On success, use `session.client()` for reads and `session.pool()` for more relays.

Await `session.shutdown()` even on failure. Check `end.shutdown` separately from the read result. A pool failure can leave `end.store` available. Dropping the session aborts both tasks without confirming cleanup or returning the store. For manual control, keep using `Client::open` and `RelayPool::new`.

| Need | API | Behavior |
|---|---|---|
| Local page | `timeline`, `timeline_when_ready` | Return retained matches at one revision. The first reports a full queue immediately. The second waits for space |
| Local event | `import` | Insert a `VerifiedEvent` without relay attribution. While the event stays in the store, a relay echo can add a sighting without another insert |
| Current view | `observe` | Starts with a snapshot. Slow readers can skip revisions |
| Author metadata | `watch_profile`, `watch_profile_content` | Use the raw watch to distinguish missing and unreadable profiles |
| Ordered inserts | `watch_inserts` | Reports new IDs and lag. Sightings alone produce no row |
| Live request | `follow`, `live.initial()`, `live.eose_revision()` | Wait for EOSE or failure with a caller deadline. EOSE leaves the subscription open; its first store revision stays recorded. Clone the lease to share it |
| Profile refresh | `refresh_profile` | Requests kind 0 for one author. Shares the public key with the relay. Local watches update independently |
| Finite request | `refresh` | One relay per call. Poll calls together and inspect each report |
| Older pages | `history` | One cursor per relay. Both `next_page` and `next_page_bounded` send at most one request |

Local reads create no network demand. Dropping a refresh or the last live lease cancels that request. Already committed events remain. The SDK does not reconnect automatically. For single-owner reconnects, see [`follow_into`](../src/client.rs).

With direct access to an `EventStore`, use [`fetch_bounded_into`](../src/client.rs) for a finite multi-relay read. It divides candidate and EVENT byte limits among distinct relays before sending. Duplicates and invalid candidates count. Unused shares stay reserved. Check each relay's `stop` and `report` for partial results. These limits bound admitted verification work, separate from WebSocket and store limits. Sockets may buffer and decode additional frames. Byte accounting covers original UTF-8 EVENT objects, including braces and ignored fields, but excludes the envelope.

Register `watch_inserts` before `follow`. After EOSE, compare insert revisions with `live.eose_revision()` to distinguish later inserts even when they arrive before `initial()` returns. Revisions also include other reads and sightings. See the [live caller](feed/live.rs) for page filtering.

## Recovering from lag

For a UI, replace the page on each snapshot. If you also need an ordered log, register `watch_inserts` **before** reading the initial page. Track the page revision separately. Earlier queued inserts still belong in the log.

On `StreamError::Lagged`, keep the same reader. Rebuild the page with `timeline_when_ready` using the same filter and size. Keep the old page until the [snapshot succeeds](../examples/recovery.rs).

A snapshot repairs the view only. Sightings also advance revisions, so neither a revision jump nor the lag count tells you how many notes were lost. Drop the insert stream when the view closes. It can outlive the client.

## Loading older notes

Give history its own time range, page budget and deadline. A relay can ignore `limit`. Use `next_page_bounded` to cap verification work per page. Check `fetch.stop` for local limits and `fetch.report` for relay outcomes. Interrupted pages keep their pending filter until you retry.

| [Page progress](../src/sdk/history.rs) | Next step |
|---|---|
| `Overlap(t)` | Continue at the same second. Deduplicate verified IDs |
| `Gap(t)` | Keep second `t` unresolved. The cursor moves below it. Another source may fill the gap |
| `Interrupted` | Inspect the report. The interval stays pending |
| `Empty` | Stop this traversal. Other relays may have more data |

EOSE ends a finite request even if the store refused an insert. Check `dropped` and local results before reporting an empty page. A cancelled page leaves the cursor unchanged.

On Unix, save a [`HistoryGap`](../src/sdk/gap.rs) for each unresolved second before persisting the new cursor. Its filter narrows a retry to that second. Even a successful retry cannot prove all events arrived.

## Read-only relay pools

[`ReadRelayFactory::loopback()`](../src/relay/pool/read.rs) accepts numeric loopback WS addresses. For public reads, pass distinct lowercase DNS roots such as `wss://relay.example.org/` to `ReadRelayFactory::public(&urls)?`. No credentials, explicit ports, path suffixes, queries or fragments. Both factories allow only REQ and CLOSE.

Set message and frame limits before opening the pool. Public connections reject redirects and DNS answers containing any disallowed address. An AUTH challenge ends the connection. Relay hints never grant access. The relay sees the client's IP and filters.

## Restricted reads and the shared cache

Use a separate store per data-sharing policy. A relay filter cannot isolate cached data. Another source can change the winning profile or evict a row before the view reads it.

Check permissions before admission, cache updates and delivery. On revocation, stop new work and callbacks, cancel pending reads, shut down and join both drivers, then discard the store and factory. Removing a relay from the pool alone allows a fresh lookup. A cancelled system DNS lookup can outlive its caller but cannot start a later connection.

## Proposed SDK work

| Current caller responsibility | [Proposed change](ROADMAP.md#near-term) |
|---|---|
| Combine single-relay SDK refreshes | Expose existing bounded multi-relay fetch accounting through the shared store driver. Page size alone cannot bound verification work |
| Track page recovery and missing history separately | Return the rebuilt page with unresolved intervals by source. A new snapshot cannot fill a gap in the insert log |

Profile-request sharing remains deferred until duplicate compatible requests are demonstrated. Local watches create no network demand.
