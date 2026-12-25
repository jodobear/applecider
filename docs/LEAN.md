# Lean proof scope

## First pilot

The [handwritten Lean model](https://github.com/jodobear/applecider/blob/master/proofs/lean/README.md) selects a profile for one author. Newer timestamps win. At equal timestamps, the lower numeric ID wins. Equal ranks keep the incumbent. Any finite sequence of eligible offers gives the same winning rank regardless of order or duplicates. An empty sequence leaves the slot empty.

The [Rust extraction trial](https://github.com/jodobear/applecider/blob/master/proofs/lean/extraction.md) stopped at library ordering operations. Equivalence between the model and production Rust remains open. [CI](https://github.com/jodobear/applecider/blob/master/.github/workflows/lean-pilot.yml) runs the pilot manually as an advisory check. Rust builds need no Lean toolchain.

| Step | Evidence |
|---|---|
| 1. Specify the rule | [NIP-01 and project policy](NOSTR-FIELD-GUIDE.md#3-same-second-edits-need-tie-break) and [independent specification](https://github.com/jodobear/applecider/blob/master/proofs/lean/Profile/Spec.lean) |
| 2. Check the Rust caller | [Profile tests](../src/profile.rs) exercise both arrival orders. Signed fixtures compare Rust with the model on finite examples |
| 3. Extract the comparator | Open. Account for [`replacement_rank`](../src/event/mod.rs), reversed timestamp ordering and string order on canonical IDs. The public comparator also accepts raw events |
| 4. Prove the extracted comparator | Open. Show termination and the specified result. Reverse the Rust tie-break and require the original theorem to fail after extraction |
| 5. Prove the fold | [Model proof](https://github.com/jodobear/applecider/blob/master/proofs/lean/Profile.lean) complete. Applying it to Rust still requires proving that `ProfileSlot::offer` implements the model step |

## Where the theorem stops

Verification, admission, eviction, watches and delivery determine which offers reach a caller. The model says nothing about restart behavior.

The [store regression](../src/store.rs) `dropped_rank_can_displace_an_evicted_rank` gives a counterexample. With capacity one, insert Alice's `HIGH_42`, then `BOB_50`. Watch Bob. The store drops `CAROL_50` but forgets Alice's cutoff without advancing revision 2. Release the watch and insert Alice's `OLD_41`. It becomes current. Skip Carol and Alice has no current profile.

Both branches expose identical rows, sightings and changes at revision 2. A [snapshot after lag](../tests/profile_trace.rs) can recover current rows. Replaying public changes cannot recover hidden cutoffs, insertion age or active watches.

## Proof review

- Agree on the caller, rule, exclusions and assumptions with the maintainer. Preserve a Rust counterexample and a passing control. Review the statement independently of the tactics.
- Follow the [pilot setup](https://github.com/jodobear/applecider/blob/master/proofs/lean/README.md#run) and run `proofs/lean/check --rust-negative`. Check every indexed claim and both reversed tie-breaks. The restored Rust test must pass. Only `propext`, `Classical.choice` and `Quot.sound` are allowed as transitive axioms.
- Pin extraction tools separately. Record target, features, lockfile, roots and external semantics. Regenerate in a clean directory. Never patch generated output or assume the result under review.
- Update proofs and regression tests together. Review weaker conclusions or stronger premises as policy changes. Recheck all claims after tool upgrades and before release claims. Retiring a claim requires maintainer review and retention of its regressions.
- Before making CI mandatory, name a maintainer, measure clean and warm builds, reject a deliberate fault and record repair effort through a real refactor. Add any adopted check to [Contributing](https://github.com/jodobear/applecider/blob/master/CONTRIBUTING.md#checks).
