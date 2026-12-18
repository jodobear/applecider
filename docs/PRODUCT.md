# Applecider

Applecider has two products for building Nostr software in Rust. The **library** lets callers use individual Nostr capabilities in their own systems. The **SDK** combines those capabilities into application workflows with explicit, configurable defaults. We design both for coding agents and human developers.

We start with applications. A relay, indexer or constrained device should be able to reuse the same protocol rules. We add infrastructure and platform support when a concrete consumer needs it. See [current capabilities](../README.md#current-api) and [implementation limits](ARCHITECTURE.md#current-contract-limits) before relying on any design below.

Use maintained libraries for all cryptography. Use established signer implementations for signing. We own input validation, verification policy, signer permissions and how failures reach applications. Never implement cryptographic primitives here.

## Incremental delivery

Choose the next missing behavior in a real application. Establish [executable acceptance](TESTING.md#executable-behavior) independently before implementation. Name the caller, expected result, failure it must expose and work it must stop. Deliver one usable path through the public API. Exercise it alongside existing workflows before expanding scope. Keep each merged step usable on its own.

When replacing working code, establish the current behavior first. Switch callers and retire the old path together. Review redesign and optimization separately against that baseline. For a deliberate behavior change, show the old result, the intended difference and the migration in the same PR.

## Relationship to Applesauce

[TypeScript Applesauce](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/README.md#packages) supplies behavior, examples and hard cases. Its scope already includes databases, wallets, multi-account applications and [browser napplet hosting](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/extra/src/kehto/host/index.ts#L19-L32). Applesauce also provides [an agent skill and searchable documentation](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/README.md#for-ai-agents). We select work from real applications. A Rust port of every package would delay the first usable feed.

Our first commitments include host-controlled lifetime, observable partial results, stable ordering, source-restricted reads and recovery of scheduled sends after a crash. The CLI, TUI and native runtime remain independent consumers. Reuse upstream behavior when it serves those commitments. Keep counterexamples for [intentional differences](READ-EXPERIMENTS.md).

Use **Applecider** for the library and SDK. [Decision 09](DECISIONS.md#foundation) names the Cargo package. Preserve the history of [Rustic Applesauce](https://github.com/hzrd149/rustic-applesauce) and credit its authors.

## Which product owns a feature?

Put a rule or operation in the library when another program can use it independently. Put coordination in the SDK when several callers would otherwise have to get the same sequence right. The host decides what it authorizes and how it presents the result.

| Task | Library | SDK | Host application |
|---|---|---|---|
| Read a profile | Verify events, select the winner, track its sources, observe local changes | Coordinate cache reads, explicit refresh and live demand, report each relay's outcome | Decide when to refresh and whether to show stale data |
| Browse a timeline | Match filters, order events, project a view, report missed changes | Load history, resolve profiles, share compatible work, release unused subscriptions | Choose feeds, preserve scroll position and render updates |
| Schedule publication | Construct and verify signed events, represent intent, attempt delivery, distinguish rejection from uncertain delivery | Persist authorized work, restore it, check permissions when due and report attempts | Choose time, destinations, signing mode and missed-deadline policy. Supply a running executor |

The SDK uses supported library interfaces. A custom projection should have the same access to snapshots and changes as a built-in one. Callers can start with the SDK and take control of one operation without creating a second store or pool. These are product responsibilities. Crate layout follows actual dependency and platform needs.

A relay illustrates the scope. A client and a relay both need to know whether an event matches a filter. The relay also selects historical results and enforces admission policy. Sharing the matcher does not commit us to shipping a production relay.

## First applications

Each application belongs in its own repository and exercises the public interfaces. These examples describe the intended workflows.

1. A [nak](https://github.com/fiatjaf/nak)-style CLI for humans, scripts and coding agents. Include scheduled publication and a small development relay for replaying failures. Distinguish signing now from requesting a signature later. Scheduling never grants permission to retry an uncertain write.
2. A Ghostty-first timeline browser. Keep cached results usable while history loads, profiles change and relays disconnect. Closing a thread must preserve subscriptions still needed by the feed.
3. Uzel, a portable napplet runtime. Start headless with two independently authorized consumers. Uzel owns napplet permissions and isolation. Applecider supplies scoped Nostr operations. Debian with KDE is the first desktop target. Test smaller subsets on constrained hardware before claiming support for devices such as the ESP32.

## How we judge both products

- **Correctness.** Replay identical evidence, policy, time and relevant history. Compare answers, missing evidence and side effects. Use [TypeScript Applesauce](NOSTR-FIELD-GUIDE.md#evidence-and-scope) as the primary behavioral reference. Record deliberate differences and protect previously accepted cases.
- **Usability.** Give a fresh coding agent an empty Rust project, public docs and a task. Test the library and SDK separately. Check whether the agent found and used the intended capability, rebuilt it unnecessarily or needed private source. Run the result against unseen cases. Record repairs and inference cost alongside correctness. Repeat representative tasks with human developers.
- **Performance.** Target **100×** over pinned TypeScript Applesauce on comparable application workloads. Name each workload and metric before optimizing. Match inputs, verification, retention and delivered results. Report latency, throughput, memory and network work separately. Publish misses alongside wins. The [first pilot](READ-EXPERIMENTS.md#performance-pilot) covers two local workloads. See [performance criteria](TESTING.md#performance-target).
- **Portability.** Keep deterministic rules usable without a network driver. Let small consumers omit unused transports and storage engines. Test each advertised target with the capabilities it actually runs.
