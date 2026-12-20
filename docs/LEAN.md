# Lean adoption plan

The [profile pilot](#first-pilot) proves how a handwritten model selects a profile. Whether the production Rust comparator implements that model for every input remains open. Rust builds need no Lean toolchain.

[Contributing](../CONTRIBUTING.md#checks) owns required checks. A proof about a selection rule cannot establish that an event passed [ID and signature verification](../src/event/verified.rs). Consider expanding proof coverage when another consumer depends on a guarantee or a mistake could grant authority, lose data or expose private state.

## Start now

Follow [Rust style](../STYLE.md#ownership-and-behavior) for pure decisions and [Testing](TESTING.md#choosing-where-a-test-goes) for checking the caller's result. If tests, docs and code disagree, consult [Decisions](DECISIONS.md) and settle the intended behavior before writing a theorem.

Keep proof tools outside consumer builds. Extract a private helper only when it clarifies the decision. Follow the [API compatibility policy](../CONTRIBUTING.md#api-compatibility) and library safety rules. Avoid a second Rust implementation, a new crate or a runtime abstraction solely for extraction.

Choose evidence by question. Use the smallest check that covers the failure.

| Question | Evidence | Limit |
|---|---|---|
| Can arithmetic or a short trace violate a bound? | Optional [Kani](https://model-checking.github.io/kani/tutorial-loop-unwinding.html) harness over production Rust | Report input assumptions and bounds. Require unwinding checks to pass. |
| Can a proposed protocol lose an update during restart or cancellation? | Optional [TLA+ and TLC](https://docs.tlapl.us/using%3Atlc%3Astart) before implementation, then replay failures in Rust | Explored model and configuration only |
| Does one stable rule hold for every allowed input or finite history? | Lean theorem with explicit preconditions | Only the definitions and assumptions in that theorem |

Kani and TLC are independent options. Neither is a prerequisite for Lean.

## First pilot

The [Lean model](../proofs/lean/README.md) selects the newest timestamp, then the lowest numeric ID. Equal ranks keep the incumbent. Starting empty, every finite sequence of eligible offers yields the same winning rank regardless of order or duplicates. An empty sequence leaves the slot empty.

To reproduce the checks, follow the [setup instructions](../proofs/lean/README.md#run) and run `proofs/lean/check --rust-negative` from the repo root. Expect 14 audited claims, 16 signed event pairs and 367 histories. The checks compare the model and Rust on those examples. They also reverse the tie-break separately in the model and a disposable Rust copy. Both reversals must fail and the restored Rust test must pass.

The [advisory workflow](../.github/workflows/lean-pilot.yml) runs on manual dispatch. Promotion still needs a maintainer and evidence from a real refactor. The original pilot budget was five engineering days for setup and the comparator. Stop extraction if the tool needs a public API change or an assumption that already asserts the desired result.

[Client ingestion](../src/client.rs) filters and verifies candidates. [Store insertion](../src/store.rs) controls admission. [ProfileSlot::offer](../src/profile.rs) checks the slot key, then calls [candidate_wins](../src/event/mod.rs). Start at the comparator.

| Step | Acceptance criterion |
|---|---|
| 1. Specify independently | For verified kind-0 events by one author, candidate wins exactly when newer, or equally recent with a lexically smaller ID. Equal ranks keep the incumbent. Follow [NIP-01 and project policy](NOSTR-FIELD-GUIDE.md#3-same-second-edits-need-tie-break). |
| 2. Exercise the rule | Run `every_arrival_order_selects_newest_then_lowest_id` in [profile tests](../src/profile.rs). At timestamp 42, `LOW_42` beats `HIGH_42` in both orders. Reversing the tie-break must fail. The [store property](../tests/store_convergence.rs) checks arrival order and sightings. Both orders could agree on the wrong winner. |
| 3. Extract the comparator | Translate the actual call through `replacement_rank`. Inspect tuple ordering, `Reverse<u64>` and string comparison. Record any external semantics. Limit the claim to canonical IDs if relying on [verified encoding](../src/event/verified.rs). The public comparator also accepts raw events. |
| 4. Prove the result | Prove termination and successful return with the specified Boolean. Include witnesses for ties, equality and different timestamps. Reverse the Rust tie-break locally, re-extract and confirm the original theorem fails for that reason. Restore and rerun. |
| 5. Extend only after success | From an empty slot, prove by induction that any finite sequence of eligible offers selects the best rank, or no winner for empty input. Include duplicates. Prove the extracted offer step implements the model before attributing the sequence theorem to Rust. |

If `Arc`, containers or library calls block extraction, keep the narrower result. A hand-written Lean fold proves a model. Shared fixtures can detect divergence. They cannot establish equivalence.

### Where the theorem stops

A slot theorem says nothing about which events reach the slot. At capacity one, insert Alice `HIGH_42`, then `BOB_50`. Watch Bob. `CAROL_50` gets dropped, but her rank displaces Alice's remembered rank without advancing the revision. Release the watch and insert Alice `OLD_41`. She becomes current. Omit Carol and Alice has no current profile.

Both branches have identical retained rows, sightings, current profiles and published changes at revision 2. The drop publishes no change or profile notification. [Store regression](../src/store.rs) `dropped_rank_can_displace_an_evicted_rank` preserves both branches. A backend replaying published changes up to revision 2 sees identical histories. Before promising restart parity, specify which state survives.

Equal remembered ranks may return after eviction; older ranks may win after their cutoff is forgotten. The [public recovery trace](../tests/profile_trace.rs), `lag_rebuild_discovers_unknown_ids`, checks retained rows, exact-ID sightings and actual current slots after repeated lag. Current-state recovery excludes private rank memory, insertion age and active watches. It cannot promise restart equivalence. Test short histories with watches, drops and evictions against an independent model after each step. Admission, future-time checks, exact-ID provenance, eviction, watch lifetime and delivery remain outside the comparator claim.

## Proof workflow

The maintainer approves the observable rule, exclusions and assumptions. The proof author maintains extraction and proofs. The reviewer checks the theorem against a caller and counterexample independently of the proof tactics. One person can cover multiple roles.

### Extract production Rust

[Charon](https://github.com/AeneasVerif/charon/blob/main/docs/usage.md) lowers Rust to LLBC, an intermediate representation. [Aeneas](https://github.com/AeneasVerif/aeneas/blob/main/documentation/getting-started.md) translates LLBC into Lean definitions. Aeneas supports [a subset of safe sequential Rust](https://github.com/AeneasVerif/aeneas#targeted-subset-and-current-limitations).

In the [extraction trial](../proofs/lean/extraction.md), Charon translated all three production comparator functions. Aeneas left ordering operations as external assumptions. Expanding the standard library definitions exposed mutually recursive definitions that Aeneas could not translate. The pilot excludes that generated output. Rust string ordering, its correspondence to numeric IDs and the actual `ProfileSlot::offer` implementation remain outside the proof.

1. Pin Charon, its Rust nightly, Aeneas, Lean 4 and Lake dependencies separately from [stable Rust](../rust-toolchain.toml). Record target, Cargo features, lockfile and extraction roots. Check both compilers see the intended code.
2. Keep one reproducible entry point in `proofs/lean/`. Separate generated definitions, external models, specifications and proofs. Generate from the checkout in a clean directory. Never patch output.
3. Index each claim by Rust symbol, policy link, theorem name, scope, assumptions, negative test, owner and status. Distinguish a model, an extracted function and a composed caller. State unproved links. Trust includes extraction, library models and compilation. [Lean validates the stated theorem](https://lean-lang.org/doc/reference/latest/ValidatingProofs/).

### Decide when CI should block

- Keep the pilot advisory. Run the [local checks](../proofs/lean/README.md#run) for PR review. Regenerate and build all indexed theorems with Lake. Fail the job on missing declarations or empty coverage. Keep full coverage until transitive inputs are tracked.
- [Audit transitive axioms](https://lean-lang.org/doc/reference/latest/Axioms/) with `#print axioms` for each claim. Allow only `propext`, `Classical.choice` and `Quot.sound` for required proofs. Reject `sorryAx`, unchecked claims and unreviewed external models.
- Record source revision, tool versions, assumptions, cold and warm timings and repair effort. Target five minutes on warm CI. These timings measure proof cost. Performance claims about Rust still need the caller's [release workload](TESTING.md#which-tool-for-which-question).
- Promote a claim only after a clean build, rejection of the deliberate bug and one real refactor within the agreed maintenance budget. Name a maintainer and add the adopted check to Contributing. Defer expansion if upkeep outweighs the failures caught.

## Changes and releases

- For a covered change, update the affected specifications and proofs alongside the [implementation and regression tests](../CONTRIBUTING.md#pr-scope). Show the reviewer the old and new statements, changed assumptions, counterexample and check results. Review a stronger premise or weaker conclusion as a policy change.
- When a proof fails, isolate the cause in the Rust behavior, extraction, specification or proof. Recheck every claim after tool upgrades and before advertising it for a release. A failed or skipped required check blocks the change. Restore working pins or repair the proof. Retirement requires explicit maintainer review, removal of the claim and preservation of regression tests.
- Report scope precisely. For example, the first pilot could establish how the extracted comparator orders two timestamps and canonical IDs. It would leave event verification, admission, eviction and delivery outside that proof.

## Expansion by SDK milestone

Each row depends on the corresponding [architecture milestone](ARCHITECTURE.md#target-design). Reuse earlier theorems only after checking that the new caller satisfies their premises.

| Trigger | Next candidate for Lean | Separate evidence |
|---|---|---|
| Second query engine or filter optimizer | Equivalent matches under supported selectors, including absent versus empty tags. Apply history limits separately. | Differential tests against [Filter::matches](../src/event/mod.rs), rejection of unsupported filters |
| Changes to shared fetch and follow ingestion | Only matching, verified candidates can credit the responding relay. Invalid copies cannot suppress valid ones. | [Forged-copy tests](../tests/verified_fetch.rs), [live traces](../tests/profile_trace.rs). Trust rust-nostr. Exercise [decision 30](DECISIONS.md#data-execution-network) rejection counters. Group deduplication by claimed ID needs separate review. |
| Persistent store or incremental models | Each transition preserves indexes and rank bounds. Snapshot plus ordered changes agrees with recomputation under stated retention assumptions. | Crash and restart tests, lag and resnapshot, coalescing watches, backend parity |
| Shared session or retry state machine | Reject stale session commands. Preserve other consumers' demand. In `follow_into`, reset consecutive retries only on that relay's EOSE. | [Immediate replies](../tests/relay_replies.rs), paused time, shutdown races. State scheduling assumptions for any progress claim. |
| Discovered routes and fallback relays | Every final normalized destination passes current app policy. Hints grant no authority. | Denied hints, redirects, fallback routes, endpoint normalization |
| Accounts or external signers | Approval matches account, session, author and intended event. Public projections exclude private inputs. | Switch accounts during signing, inspect caches and exports, reject changed signed fields |
| Durable publication | Every retry has current authorization. An unacknowledged send stays uncertain. | Disconnect after admission, crash before recording ACK, restart with revoked permission |
| SDK helpers and host bindings | Composition preserves proven core decisions and exposes partial results. | Same signed fixtures across CLI, browser and mobile. Exercise cancellation and lifecycle per host. [WASM probe](../.github/wasm-probe/src/lib.rs) covers selected modules only. |

Keep socket behavior, scheduling, cryptographic implementations and host integration outside the initial proof scope. Describe verified functions and their limits individually. No library-wide or SDK-wide guarantee.
