# Applecider

Applecider has two Rust products for Nostr software. **Library** supplies individual capabilities; **SDK** combines them into application workflows with explicit, configurable defaults. Both serve coding agents and human developers.

Applications first; relays, indexers and constrained devices should reuse protocol rules. Add infrastructure/platform support for concrete consumers. Check [current capabilities](../README.md#current-api) and [implementation limits](ARCHITECTURE.md#current-contract-limits) before relying on designs below.

Use maintained crypto libraries and established signers. We own input validation, verification policy, signer permissions and error reporting to apps. Never implement cryptographic primitives here.

## Incremental delivery

Choose next missing behavior in a real application. Define independent [executable acceptance](TESTING.md#executable-behavior) first: caller, result, failure to expose, work to stop. Deliver one usable public-API path; exercise alongside existing workflows before expanding scope. Each merged step must work independently.

Before replacing working code, establish baseline behavior. Switch callers and retire old path together. Review redesign and optimization separately against baseline. Intentional behavior changes need old result, intended difference and migration in same PR.

## Relationship to Applesauce

[TypeScript Applesauce](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/README.md#packages) supplies behavior, examples and hard cases. Its scope already includes databases, wallets, multi-account applications and [browser napplet hosting](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/extra/src/kehto/host/index.ts#L19-L32). Applesauce also provides [an agent skill and searchable documentation](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/README.md#for-ai-agents). We select work from real applications. A Rust port of every package would delay the first usable feed.

Our first commitments include host-controlled lifetime, observable partial results, stable ordering, source-restricted reads and recovery of scheduled sends after a crash. The CLI, TUI and native runtime remain independent consumers. Reuse upstream behavior when it serves those commitments. Keep counterexamples for [intentional differences](READ-EXPERIMENTS.md).

Use **Applecider** for the library and SDK. [Decision 09](DECISIONS.md#foundation) names the Cargo package. Preserve the history of [Rustic Applesauce](https://github.com/hzrd149/rustic-applesauce) and credit its authors.

## Which product owns a feature?

Library owns independently reusable rules/operations. SDK owns coordination several callers would otherwise repeat. Host owns authorization and presentation.

| Task | Library | SDK | Host application |
|---|---|---|---|
| Read a profile | Verify events, select the winner, track its sources, observe local changes | Coordinate cache reads, explicit refresh and live demand, report each relay's outcome | Decide when to refresh and whether to show stale data |
| Browse a timeline | Match filters, order events, project a view, report missed changes | Load history, resolve profiles, share compatible work, release unused subscriptions | Choose feeds, preserve scroll position and render updates |
| Schedule publication | Construct and verify signed events, represent intent, attempt delivery, distinguish rejection from uncertain delivery | Persist authorized work, restore it, check permissions when due and report attempts | Choose time, destinations, signing mode and missed-deadline policy. Supply a running executor |

SDK uses supported library interfaces. Custom/built-in projections need equal snapshot/change access. Callers must be able to take control of one SDK operation without a second store/pool. Crate layout follows actual dependency/platform needs.

Clients and relays share filter matching; relays also select history and enforce admission. Sharing matcher implies no production-relay commitment.

## First applications

Each app has its own repo, uses public interfaces. Intended workflows:

1. A [nak](https://github.com/fiatjaf/nak)-style CLI for humans, scripts and coding agents. Include scheduled publication and a small development relay for replaying failures. Distinguish signing now from requesting a signature later. Scheduling never grants permission to retry an uncertain write.
2. A Ghostty-first timeline browser. Keep cached results usable while history loads, profiles change and relays disconnect. Closing a thread must preserve subscriptions still needed by the feed.
3. [Oozel](APPLICATIONS.md#headless-uzel) (working name, Uzel in the backlog), a native Linux developer runtime for existing web napplets. Keep its Rust core independent of any display. Oozel owns sandboxing, authorization and lifecycle. Applecider provides verified Nostr operations. Start with two isolated callers and a local Debian/KDE client. A standalone service and remote clients come later. Test constrained devices separately before claiming support.

## How we judge both products

- **Correctness.** Replay identical evidence, policy, time and relevant history. Compare answers, missing evidence and side effects. Use [TypeScript Applesauce](NOSTR-FIELD-GUIDE.md#evidence-and-scope) as the primary behavioral reference. Record deliberate differences and protect previously accepted cases.
- **Usability.** Give a fresh coding agent an empty Rust project, public docs and a task. Test the library and SDK separately. Check whether the agent found and used the intended capability, rebuilt it unnecessarily or needed private source. Run the result against unseen cases. Record repairs alongside correctness. Repeat representative tasks with human developers.
- **Performance.** Target **100×** over pinned TypeScript Applesauce on comparable application workloads. Name each workload and metric before optimizing. Match inputs, verification, retention and delivered results. Report latency, throughput, memory and network work separately. Publish misses alongside wins. The [first pilot](READ-EXPERIMENTS.md#performance-pilot) covers two local workloads. See [performance criteria](TESTING.md#performance-target).
- **Portability.** Keep deterministic rules usable without a network driver. Let small consumers omit unused transports and storage engines. Test each advertised target with the capabilities it actually runs.
