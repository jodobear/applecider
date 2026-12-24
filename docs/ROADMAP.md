# Applecider roadmap

## First release candidate

Start with an independent review of the public API, examples and packaged crate. Compare the reader workflows with [Applesauce](NOSTR-FIELD-GUIDE.md#applesauce-capabilities). Use the findings to decide what blocks the first candidate. The order below is proposed.

### Near term

| Priority | Work | Acceptance |
|---|---|---|
| 1 | Shorten the [live reader](feed/live.rs), continuing [SDK lifetime work](https://github.com/jodobear/applecider/issues/162) | Target under 60 formatted nonblank lines, including error handling and cleanup. Preserve cache rejection before connecting, the EOSE revision boundary, responsive profile refresh and visible shutdown errors. Keep manual driver control. |
| 2 | Put bounded multi-relay reads behind the SDK client | Reuse `fetch_bounded_into` accounting with the shared store driver. Preserve per-relay and total candidate limits, EVENT byte limits, verified rows, exact sightings and stop reasons. |
| 3 | Combine page recovery with unresolved history | Build on snapshots, bounded history pages and Unix `HistoryGap` records. Return the rebuilt page and unresolved intervals per relay without replacing the insert reader or discarding queued inserts. A refresh cannot establish complete history. |

`ReadSession` already owns driver startup and shutdown. The [finite reader](feed/first.rs) meets its under-30-line target at 29 formatted nonblank lines. The live reader still exceeds its target, so #162 stays open. Count error handling and cleanup in both. Existing [bounded fetches](../src/client.rs) count duplicates and invalid candidates before verification; unused relay shares stay reserved.

Test [concurrent reads](CONCURRENT-READS.md) with a full store. A refused insert followed by EOSE must report the drop and leave the revision unchanged.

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

Deletion requests, list editing, durable event storage, relay counts, search and authentication. Profile-request sharing stays deferred until callers demonstrate duplicate compatible requests. Any sharing must preserve relay and account scopes and cancel on last-reader drop. Scheduled sends have low priority. Kili keeps its existing scheduled jobs.

## Out of scope

Applecider leaves key custody, background jobs, interface design, napplet permissions and browser isolation to [applications](APPLICATIONS.md). Running a production relay is outside the SDK's scope.

## Local task selection

[backlog.json](backlog.json) tracks earlier application work. Neither roadmap order nor task selection authorizes execution. See [selector recovery](AGENT_WORK.md#selector-state).
