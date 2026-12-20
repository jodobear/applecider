# Project docs

| Need | Read |
|---|---|
| Library and SDK responsibilities, first applications, success criteria | [Product](PRODUCT.md) |
| Existing client, limits, runtime boundaries, proposed call patterns | [Architecture](ARCHITECTURE.md) |
| First applications, scheduled delivery, resource limits | [Application architecture and experiments](APPLICATIONS.md) |
| Driver ownership, feed snapshots, paging and cache permissions | [Concurrent reads](CONCURRENT-READS.md) |
| Phases D through I, closure evidence, local next-task command | [Application roadmap](ROADMAP.md) |
| Historical TS comparisons, local probes and performance measurements | [Read experiments](READ-EXPERIMENTS.md) |
| Applesauce bug candidates, contribution evidence and next actions | [Upstream contribution log](UPSTREAM.md) |
| Which Rust dependencies to reuse and why | [Rust library reuse](ARCHITECTURE.md#rust-library-reuse) |
| Fork agreements, rationale, open choices | [Decisions](DECISIONS.md) |
| Nostr failure cases, porting examples, pinned sources and evidence limits | [Nostr field guide](NOSTR-FIELD-GUIDE.md) |
| Executable acceptance, pinned parity, deviations/gaps and focused replay | [Executable behavior](TESTING.md#executable-behavior) |
| Versions, release candidates, publication gates | [Releases](RELEASING.md) |
| Which test tool answers which question, local relays, network faults | [Testing](TESTING.md) |
| Profile selection proofs, limits of Rust extraction and proposed SDK milestones | [Lean adoption plan](LEAN.md) |

Historical rationale for Rust, C++ and Elixir tradeoffs and relay servers lives in [Language choice](LANGUAGE-CHOICE.md).

See the [project overview](../README.md) for entry points and Rustdoc or source for exact signatures.

Design agreements belong to fork contributors. Upstream review independent. Proposed names describe intent, imply no implemented API or release commitment.
