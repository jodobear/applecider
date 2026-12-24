# Applecider

Applecider is a Rust library and SDK for reactive Nostr clients. A query over imported events should give the same answer as a live view given the same events, history and policy.

## Design principles

- Keep protocol decisions pure. Pass time and policy explicitly. Isolate network and disk I/O.
- Separate local observation from relay requests. Closing one view must leave other readers running.
- Verify each candidate before crediting its source. A forged copy must never suppress a valid one in the store.
- Bound queues, retained events and concurrent reads. Report drops and lag even after a relay sends EOSE.
- Measure insert time and memory alongside query speed. Compare [equivalent workloads](BENCHMARKS.md) with verification enabled.

## Library, SDK and host

| Layer | Responsibility |
|---|---|
| Library | Event types, filters, verification, indexes, projections and relay operations |
| SDK | Shared reads, pagination, cancellation, signer calls and per-relay outcomes |
| Host | Account and relay choices, authorization, retry policy, durable jobs and UI |

Build the SDK on public library APIs. Callers should be able to replace one operation without maintaining a second store or pool. Use established cryptographic libraries and signers. Never retry an uncertain write without explicit caller policy.

## Relationship to Applesauce

[Applesauce](https://github.com/hzrd149/applesauce) guides feature discovery, API design and optimization. Compare [pinned behavior](NOSTR-FIELD-GUIDE.md#applesauce-capabilities) and document intentional differences.

## Incremental delivery

Choose a concrete developer task from Applesauce, an independent project or [our consumers](APPLICATIONS.md). Check the existing API first. Define [acceptance](TESTING.md#executable-behavior) before implementation, including failure and cleanup. Ship one usable path at a time. Preserve existing behavior or document the change and migration together.
