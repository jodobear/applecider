# Project docs

| Need | Read |
|---|---|
| Library and SDK responsibilities, first applications, success criteria | [Product](PRODUCT.md) |
| Existing client, limits, runtime boundaries, proposed call patterns | [Architecture](ARCHITECTURE.md) |
| First applications, scheduled delivery, resource limits | [Application architecture and experiments](APPLICATIONS.md) |
| Koodu and other independent SDK consumers | [Reporting issues and testing SDK changes](APPLICATIONS.md#independent-consumers) |
| Run a feed, handle lag and stop both drivers | [Loopback example](../examples/recovery.rs) and [concurrent reads](CONCURRENT-READS.md#available-now) |
| Phases D through I, closure evidence, local next-task command | [Application roadmap](ROADMAP.md) |
| Historical TS comparisons, local probes and performance measurements | [Read experiments](READ-EXPERIMENTS.md) |
| Applesauce bug candidates, contribution evidence and next actions | `docs/UPSTREAM.md` in the Git checkout. The crate omits this contributor log. |
| Which Rust dependencies to reuse and why | [Rust library reuse](ARCHITECTURE.md#rust-library-reuse) |
| Fork agreements, rationale, open choices | [Decisions](DECISIONS.md) |
| Nostr failure cases, porting examples, pinned sources and evidence limits | [Nostr field guide](NOSTR-FIELD-GUIDE.md) |
| Executable acceptance, pinned parity, deviations/gaps and focused replay | [Executable behavior](TESTING.md#executable-behavior) |
| Versions, release candidates, publication gates | [Releases](RELEASING.md) |
| Which test tool answers which question, local relays, network faults | [Testing](TESTING.md) |
| Profile selection proofs, limits of Rust extraction and proposed SDK milestones | [Lean adoption plan](LEAN.md) |

Rust/C++/Elixir and relay-server rationale: [Language choice](LANGUAGE-CHOICE.md).

[Project overview](../README.md) gives entry points; Rustdoc/source owns exact signatures.

Design agreements are fork decisions; upstream review independent. Proposed names imply no implemented API/release commitment.
