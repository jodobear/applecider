# Applecider roadmap

## First release candidate

### Near term

| Work | Acceptance |
|---|---|
| [Finite reader](https://github.com/jodobear/applecider/issues/162) | Keep verified rows on timeout. Reject a forged copy and accept the valid original that follows. After a refused insert and EOSE, report the drop, preserve the revision and return no match for that ID. |
| [Live reader](feed/live.rs) | Reject a bad cache before connecting. Separate initial results from later inserts, including immediate arrivals. Keep reading during a stalled profile refresh. Surface shutdown failures. |
| [Package](RELEASING.md#build-candidate) | Test the extracted crate with default features and `nip19`. Run both readers against the archive and separately against the public Git pin. |
| [Fresh trials](TESTING.md#fresh-consumer-trial) | Two attempts each for finite reads, live reads and publishing with a supplied signer. Record first builds and runs separately from fixes. |
| [Compatibility](APPLICATIONS.md) | Replay Kili, Pipsqueak and Komori at their own pins and the candidate. Investigate regressions and intermittent failures. |
| [Release review](RELEASING.md#readiness-review) | Repeat [benchmarks](BENCHMARKS.md), check migration notes and known limits, then independently review the exact candidate. |

[Finite](feed/first.rs) and live readers use `ReadSession` for both drivers. They take 29 and 108 lines respectively (30 and 113 with comments and blank lines). Targets are under 30 and 60. Count imports, helpers, error handling and cleanup.

## Next

- Bring bounded multi-relay reads to the shared SDK store. Preserve [per-relay budgets and stop reasons](CONCURRENT-READS.md#available-now).
- Rebuild a page after lag and report unresolved intervals by relay. Preserve queued inserts.
- Extend offline [NIP-19 decoding](../src/pointer.rs) beyond `nevent` and `naddr` to `npub`, `nprofile` and `note`.
- Read NIP-02 follow lists. Distinguish missing, malformed and empty lists. Never turn zero follows into an unrestricted feed.
- Combine NIP-65 list refresh with the [local route preview](../src/sdk/routes.rs). Leave destination selection to the caller.
- Connect the [signer example](../examples/bounded_signer/main.rs) to an external signer transport. Preserve cancellation, account checks and single-attempt publication.
- Let offline applications build without the network stack.

## Later

Deletion requests, list editing, durable event storage, relay counts, search and authentication. Share profile requests only if views issue duplicate lookups in the same account and relay scope. Scheduled sends have low priority. Kili keeps its existing scheduled jobs.

## Out of scope

Applecider leaves key custody, background jobs, interface design, napplet permissions and browser isolation to [applications](APPLICATIONS.md). Running a production relay is outside the SDK's scope.

## Local task selection

[backlog.json](backlog.json) tracks earlier application work. Neither roadmap order nor task selection authorizes execution. See [selector recovery](AGENT_WORK.md#selector-state).
