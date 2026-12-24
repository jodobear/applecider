# Concurrent reads and timeline history

## Available now

Start with the [loopback example](../examples/recovery.rs). The [client driver](../src/sdk.rs) owns one store. The pool driver handles WebSocket I/O. Dropping either driver, even with `_`, stops its work. Run both during network reads, then shut down and await both on every exit.

| Caller action | Behavior |
|---|---|
| `Client::open(store, max_reads, now)` | Returns a cloneable handle and a driver. Run both concurrently. Supply Unix seconds for profile admission. |
| `client.timeline(&filter, size)` | Reads one bounded local snapshot and its store revision. No network. |
| `client.observe(filter, size)` | Poll for the initial snapshot, then for updates on revision changes. Each snapshot waits for queue space. Slow readers skip intermediate revisions. |
| `client.watch_profile(pubkey)` | Opens a raw local profile watch. Its lifetime follows the store. No network. |
| `client.watch_profile_content(pubkey)` | Opens a local watch that yields readable profile content. Absent or unreadable current data produces no item. Use the raw watch if the caller needs to detect either state. |
| `client.watch_inserts()` | Watches new retained IDs in commit order. Sighting-only changes produce no item. Slow readers get a lag error. The stream follows the store, and dropping it stops that reader. |
| `client.follow(&relay, filter)` | Admit one live request. Clone the returned lease to share demand. Separate calls create separate subscriptions. Inspect `report()` and await `changed()` for coalesced updates. |
| `client.refresh(&relay, filter, timeout)` | Request one finite history page. Poll independent futures concurrently for separate sources. Inspect the end reason and counts, including drops. |
| `client.history(&relay, filter, size)` | Create a [per-source history cursor](../src/sdk/history.rs). Each `next_page(timeout)` makes at most one request. |
| `client.shutdown()` | Signal stop outside the command queue. Await the driver to reclaim the store. Keep a client alive while using a live lease. |

Poll local watches/process callbacks in consuming task; drop stream at stop. Live siblings continue independently. Insert records describe their commits even after eviction. An exact-ID timeline query can read a currently retained event. Lag counts missed store changes, including any sightings.

For a current view, replace the visible page on each snapshot. For an ordered insert log, register `watch_inserts()` before reading the initial snapshot. Keep the snapshot revision as a watermark. Discard queued inserts through that revision when updating the view. A revision jump alone does not establish loss because sightings also advance the revision.

On `StreamError::Lagged`, keep history unresolved and continue polling the same reader for queued inserts. A view-only caller can re-register if it can discard that queue. Rebuild with `timeline` using the same filter and size. Advance the view watermark only after a successful read. Repeat on further lag. A snapshot cannot reconstruct evicted rows or prove what happened between revisions. Any network repair needs explicit caller policy.

If `timeline` returns `ReadError::Busy`, keep the old page and its revision.
The [recovery caller](../examples/recovery.rs) queues one more snapshot by
taking the first item of `observe` with the same filter and size. This waits
for command capacity within the caller's deadline. Keep polling the original
insert stream after the snapshot. Drop it explicitly when leaving the view,
since it can outlive the client while the returned store remains alive.

Run [the loopback example](../examples/recovery.rs) with `cargo run --locked --example recovery`.
Three inserts overflow two slots. The reader reports one overwritten change, rebuilds two rows at revision 3 and still records inserts 2 and 3. Neither record needs another view update.

In a mixed stream, suppose the reader delivered insert 1 and silently consumed sighting 2. If insert 3 and sighting 4 then overflow, `missed` is 2. Adding it to the last insert would point to the wrong revisions. Only the [scripted trace](../tests/profile_trace/sdk.rs) knows the exact interval here because it also tracks every commit. Keep the loss unresolved. A relay disconnect concerns network delivery. An application's `output_gap` concerns records lost after reading the store. Neither measures this reader's lag.

In the [slow reader test](../tests/profile_trace/sdk.rs), a reader starting at revision 0 misses two changes. The retained tail starts at 3. The view recovers at 3 and accepts 4, while revisions 1 and 2 remain unresolved in the log.

The queue holds 32 pending commands. Direct calls such as `timeline` return `ReadError::Busy` when full. Keep polling the same `observe` stream through congestion. Once space opens, it can deliver a snapshot without another write.

`max_reads` limits active relay reads. A new read returns `ReadError::Busy` if all slots are in use. To switch feeds, drop the last clone of the old lease before calling `follow` again. That frees its local slot for the next call. The relay may still be processing the close. Dropping a refresh also cancels local demand. Committed events remain. EOSE ends a finite request. Live demand continues through EOSE. The SDK disables retries for these operations.

If shutdown prevents admission, `refresh` and `next_page` return `ReadError::Ended`. If shutdown interrupts an admitted request, inspect the partial report. It retains counts with `end: None`. History reports `Interrupted` and keeps the same interval.

[`EventStore::timeline`](../src/store/timeline.rs) reads retained rows through a time index. Each admitted event has one global position and one author position. Both share the verified event. An exact ID list uses direct lookups. Multiple authors normally use a merge of their ordered ranges. A single `#` or `&` selector with one ASCII letter and one value can use the [tag index](../src/store/timeline/tags.rs). Entries point into retained rows. Events with at most eight tags get one position per distinct indexed name and value. Longer lists get one position in a separate time range. The reader merges both ranges before limiting and checks the full tag constraint. A match at tag nine is eligible. A miss can require checking every long list in the window.

For an untagged query with multiple authors, the store can start with the global time range. It tries this when the author count reaches the page limit and the newest row in the interval belongs to a selected author. This avoids seeking every author when recent matches fill the page. An empty interval needs no seeks by author.

Both this path and indexed tag queries with multiple authors build a temporary set of selected keys. Each checks at most as many candidates as there are author selectors, then looks ahead for another row. If the page remains short with more candidates available, it discards the partial result and restarts from the author ranges. A sparse author list therefore avoids scanning an entire popular tag. All paths enforce the full filter before using a result slot. The smaller of size and filter limit wins. A zero limit selects no rows. The result includes eligible superseded versions. Use `profile` for a current profile. Observation can yield identical rows at a newer revision. To replace a local projection after lag, register `changes()` and read the timeline or traverse `entries()` under one borrow. Keep the original reader for ordered evidence. See the [recovery test](../tests/timeline.rs).

Use one client only within one data-sharing policy. The current SDK provides no per-reader access control, automatic history repair, reconnect policy or coverage guarantee. Use [`follow_into`](../src/client.rs) for the existing single-owner reconnect policy.

### Loading older notes

Start live demand with its own filter. Use a finite interval for history. Set a page count and total deadline in the host. The wire limit applies per request. A relay can ignore it. Keep one cursor per source and watch the local timeline for rows.

| Progress | Caller action |
|---|---|
| `Overlap(t)` | Continue if budget permits. The next request includes second `t`. |
| `Gap(t)` | Record a possible omission at `t`. The next request goes below it, if allowed. Try a separate cursor over just that second on another authorized source. |
| `Interrupted` | Inspect the report. The cursor kept the same interval. Retry only under explicit policy. |
| `Empty` | Stop this traversal. This relay returned no rows for this request. |

A canceled call leaves the cursor unchanged. A zero limit or inverted interval makes no requests. `pending()` shows the exact remaining request. Keep that interval unresolved on budget exhaustion. Even the final second may produce a conservative gap. An overlap that returns only that second cannot prove every tie arrived. Later inserts and evictions can change local results. The SDK makes no coverage claim.

See the [two-source repair test](../tests/profile_trace/sdk/history.rs). The model checks newest-first prefix replies on a fixed dataset. It cannot detect arbitrary omissions.

## Read-only relay pools

Choose one [factory](../src/relay/pool/read.rs) per pool. `ReadRelayFactory::loopback()` accepts numeric loopback WS identities. For public reading, pass explicitly approved URLs to `ReadRelayFactory::public(&urls)?`. Each must be a distinct lowercase ASCII DNS root such as `wss://relay.example.org/`. Omit credentials, port, path suffix, query and fragment. Never add an address from event tags or relay replies without separate approval.

Pass the factory and a `PoolConfig` to `RelayPool::new`. Set timeouts, message and frame bounds before opening the pool. The factory accepts only REQ and CLOSE. Public connections resolve the absolute name on each dial, reject the entire answer if any address falls outside the allowed unicast ranges, and connect to the first checked address. TLS and HTTP keep the requested name. Redirects fail. An AUTH challenge ends the public connection. Keep the default zero retries. The relay sees the client's IP address and requested filters.

Authorize filters before polling, including on reused connections. Start a separate bounded store for each permission set. To revoke access, stop admitting work and delivering results, cancel active reads, shut down and join the client and pool drivers, then discard the store and factory. Removing a pool entry alone permits fresh lookup. A cancelled system DNS lookup can outlive its caller, but cannot start a later dial. Hosts with process deadlines should also bound runtime shutdown.

## Further design

Remaining sections are proposals. Preserve [library and SDK roles](PRODUCT.md); [experiments](READ-EXPERIMENTS.md) supply evidence/limits.

Future convenience call may combine observation/live demand; retain distinct underlying lifetimes.

- **Observe.** Read only the authorized local store. Return the initial snapshot and subsequent revisions without an intervening gap. Empty means no local match. Offline library callers can use the same query synchronously.
- **Follow.** Return an owned lease after local admission. Expose connecting, stored-prefix end, live, reconnecting and terminal states per relay. Opening a handle proves neither connection nor remote acknowledgment. Holding it keeps demand even when rendering pauses.
- **Refresh.** Bound the request. Return one outcome per requested source and gaps for the requested window. Dropping an unfinished read withdraws its remaining interest. Keep committed events. Successful live traffic cannot complete a separate page.
- **Close.** Drop releases local interest without blocking. Explicit close waits for the owner to retire that lease. Report local cleanup failure separately. A successful CLOSE write cannot prove the remote relay processed it.

A custom projection needs the same snapshot and change cursor as a built-in view. It must never receive unrestricted store access from a scoped handle. Host supplies the executor and policy. No application callback runs with the writer borrowed.

## Why one writer

Current [fetch and follow](../src/client.rs) each borrow the store until completion. The [two-view replay](APPLICATIONS.md#what-broke-in-a-second-view) showed shorter borrows suffice. A lock around each commit could also work for direct imports. It would leave each application coordinating leases, revisions, stale replies and shutdown. Giving each view its own store duplicates ingestion and lets two screens disagree. Start with a single driver per authorized sharing domain and measure its queue delay.

Keep existing relay operations, [pool](../src/relay/pool.rs) and [session cleanup](../src/transport/connection.rs). SDK owns logical demand; pool owns connections. One pool entry may serve distinct subscriptions. Existing [shared streams](../src/streams/share.rs) handle subscriber lifetimes. They cannot decide whether two grants authorize the same request.

### Owner turn

1. Check shutdown, expired deadlines and revoked grants. Process bounded batches of opens and relay items in rotation, including timers under sustained input. An always-ready relay cannot take unbounded turns. Start with one item per ready source per rotation. Measure before increasing batch sizes.
2. Represent each activation with its owning grant generation, relay session and operation identity. Validate them before admitting a reply and again before committing any result delayed by other work. A late terminal event cannot close a replacement.
3. Check exact filter and verification through the existing ingestion path. Atomically update retained events, source sightings, affected indexes and revision. Record refusals in operation status even when the store revision stays unchanged. Return that status with the revision it describes.
4. Publish immutable snapshots by shared reference. Return owned values to callers. A raw Tokio [watch borrow](https://docs.rs/tokio/1.54.2/tokio/sync/watch/struct.Receiver.html#method.borrow) can block the writer across an await. Slow renderers may skip snapshots. Ordered readers receive explicit lag and a new snapshot cursor.
5. End a finite page only after its preceding events have committed or failed. Keep verification inline first. If measurements justify workers, bound outstanding bytes, carry sequence numbers, and hold EOSE behind outstanding checks. Revalidate grants on completion. Never parallelize by bypassing checks.

Use a bounded admission queue and separate active-work limits. Reject overload visibly before contact. A canceled open must leave no orphan when its reply receiver vanishes. Observe last-reader release and shutdown independently of free queue slots. In the experiment, waiting for all watch receivers to close woke an idle driver. Sending a best-effort unsubscribe into the full admission queue could lose the only cleanup signal.

Share only identical live demand initially. Match authority and generation, account or anonymous session, actual endpoint and auth context, complete filter semantics, reconnect policy and execution mode. Preserve distinct finite deadlines. Never merge different readers' author and tag lists into a broader Cartesian product. Coalescing is optional. When equality is uncertain, keep operations separate.

On shutdown, reject new opens, settle pending callers, retire operations and await owned drivers. Report unfinished relays and cleanup errors. Never discard a confirmed result because a sibling timed out. For repeated reconnects, keep a visible gap until explicit history repair.

## Data available to a view

**Two clocks matter.** A store revision orders commits. Event time orders rows. An old note arriving now can change a past page. A new sighting of an existing ID can change an authorized projection without changing the event body. A timeout can change the UI without changing either clock. Deliver status updates independently of content changes.

Start with a bounded kind-1 feed over explicit authors and relays. Use descending creation time and ascending event ID for ties. Compare [NIP-01](https://github.com/nostr-protocol/nips/blob/8efedb126340e6e04fe23f79ce733ad525e3e9dc/01.md) and [Rust's comparator](../src/event/mod.rs). Keep scroll position anchored to an ID in the TUI. Define how it recovers if that row disappears. Avoid offsets that drift when new rows arrive.

Keep the [scan and sort comparison](../tests/store_convergence.rs) independent of the index. A sparse kind or tag filter can still visit the whole interval. Require measured demand before adding another index. Keep profile replacement independent of historical selection. Deletions, expiry, threads, mutes and replacement policies need explicit tests before advertising a general feed.

Capture the first K and a change cursor in one writer turn. A top-K view must backfill from retained candidates when a visible row leaves. An ID in [`StoreChange`](../src/store.rs) can disappear before the reader polls. Recompute on missing evidence, lag, or a changed selector. For asynchronous loads, discard superseded generations and never overwrite a newer snapshot with an earlier one. A lagging renderer can recover locally. Lost network input needs a relay repair or an explicit gap.

## History protocol

Use independent state per authorized source, exact selector and requested interval. Track the visible interval, outstanding request, oldest boundary IDs, unresolved intervals and source outcome. A cache, a relay and a live stream provide different evidence. Reuse work only inside the same policy. A local page cursor may include an ID. Standard NIP-01 timestamps alone cannot express that cursor to the relay.

1. Subscribe to live changes before loading history. Request a finite overlapping interval. Keep live demand through EOSE. If a bounded live filter has an upper timestamp, it will miss later notes. Use separate wire filters.
2. On clean finite EOSE, account for every matching verified result and store refusal. Keep the oldest second inclusive. Deduplicate by verified ID while preserving each relay sighting. Never use a claimed ID to suppress a later valid event.
3. When a retry yields only already-seen boundary events, record that second as unresolved. Continue below it if the caller wants older results. Use checked subtraction at time zero. Never convert a short repeat into proof that history ended. Stop on the lower bound, an empty response, cancellation or the work budget. Expose remaining uncertainty. Ordinary short final pages may leave a conservative warning.
4. Bound pages, bytes, elapsed time and remembered boundary IDs. Exhaustion leaves an explicit gap. No silent filter broadening. On failed, superseded, lagged or canceled requests, preserve accepted data without advancing the interrupted page. An empty reply states only what this relay returned for that request.
5. Invalidate retained coverage after eviction or drops. Start by invalidating the whole affected claim if exact repair is expensive. When scrolling, prioritize the visible range and cancel obsolete prefetch. When reconnecting, requery an overlap. Late backdated events mean no fixed overlap can guarantee completeness.

For the first release, present rows, per-source outcomes and unresolved ranges. Avoid persisting a positive coverage claim until the store can invalidate it transactionally. [Applesauce's window loader](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/timeline-loader.ts#L590-L625) provides test cases for cancellation, reuse and source independence.

## Restricted reads and the shared cache

Host distinguishes permission to contact a relay from permission to read cached data. For a shared public feed, [Kehto's browser host](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/extra/src/kehto/foundation/pool.ts#L19-L55) intentionally exposes matching data loaded by other napplets. A source-restricted reader needs stronger isolation.

Use a separate store for each distinct restricted read policy initially. Bound the number and total memory of such stores. Sharing event bytes later still requires separate visibility, winner ranks, eviction history, coverage and diagnostics. The [eviction example](READ-EXPERIMENTS.md#scoped-reads) defeats filtering global results after the fact. Each host owns authorization. The host must check the current grant generation before admission, cache commit and delivery, cancel SDK operations on revocation and discard stale work. Data already delivered cannot be recalled.
