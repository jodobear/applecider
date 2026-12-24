# Applecider roadmap

## First release candidate

Start with an independent review of the public API, examples and packaged crate. Compare the reader workflows with [Applesauce](NOSTR-FIELD-GUIDE.md#applesauce-capabilities). Use the findings to decide what blocks the first candidate. The order below is proposed.

### Near term

| Priority | Work | Acceptance |
|---|---|---|
| 1 | Simplify [SDK startup and shutdown](https://github.com/jodobear/applecider/issues/162) | A reader can run without spawning and joining two drivers by hand. Success, error and cancellation all release resources. Shutdown errors stay visible. Keep manual control available. |
| 2 | Shorten the [finite reader](feed/first.rs) | Target under 30 formatted lines. Return verified rows on timeout, report incomplete results and reject a forged copy even when it arrives first. |
| 3 | Shorten the [live reader](feed/live.rs) | Target under 60 formatted lines. Reject a bad cache before connecting. Distinguish the initial snapshot from live updates. Keep the feed responsive during profile refresh. |
| 4 | Bound work per relay | Count candidate events before verification, including duplicates and invalid signatures. A relay ignoring `limit` must leave capacity for other relays. |
| 5 | Bound multi-relay reads | Cap total candidates and event bytes separately from WebSocket frame size and store capacity. Keep verified results, exact relay sightings and the reason each request stopped. |
| 6 | Simplify recovery after lag | Return a rebuilt page and unresolved intervals per relay. Preserve queued inserts. A successful refresh alone cannot establish complete history. |
| 7 | Share profile requests | Coalesce compatible kind-0 lookups across views. Keep relay and account scopes separate. Cancel the request when its last reader leaves. |

Count error handling and cleanup in both examples. Test [concurrent reads](CONCURRENT-READS.md) with a full store. A refused insert followed by EOSE must report the drop and leave the revision unchanged.

### Candidate checks

- Run the packaged examples and a [fresh reader trial](TESTING.md#fresh-consumer-trial). Record first-run failures separately from fixes.
- Replay [each consumer](APPLICATIONS.md) against its pin and the candidate. Investigate regressions and intermittent failures.
- Check migration notes, supported targets, measured performance claims and known limits against the [candidate commit](RELEASING.md#readiness-review).

## Next

- Extend offline [NIP-19 decoding](../src/pointer.rs) beyond `nevent` and `naddr` to `npub`, `nprofile` and `note`.
- Read NIP-02 follow lists. Distinguish missing, malformed and empty lists. Never turn zero follows into an unrestricted feed.
- Combine NIP-65 list refresh with the [local route preview](../src/sdk/routes.rs). Leave destination selection to the caller.
- Publish through an external signer in a complete example. Cover cancellation, account switches and uncertain delivery without automatic retries.
- Let offline applications build without the network stack.

## Later

Deletion requests, list editing, durable event storage, relay counts, search and authentication. Shared scheduling follows immediate publication and recovery. Kili keeps its existing scheduled jobs.

## Out of scope

Applecider leaves key custody, background jobs, interface design, napplet permissions and browser isolation to [applications](APPLICATIONS.md). Running a production relay is outside the SDK's scope.

## Local task selection

[backlog.json](backlog.json) tracks earlier application work. Neither roadmap order nor task selection authorizes execution. See [selector recovery](AGENT_WORK.md#selector-state).
