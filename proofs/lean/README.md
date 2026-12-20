# Profile comparator model pilot

Model proof only. No extracted Rust theorem. Production Rust unchanged.

[Spec](Profile/Spec.lean) specifies newer timestamp, then lower ID; equal ranks keep incumbent.
[Model](Profile/Model.lean) holds executable definitions; [Profile.lean](Profile.lean) holds proofs.
`wins_policy` proves branch-based model matches independent `Better` predicate.
`finite_offers` proves chronological finite offers select member dominating every offer.
`arrival_order` proves rank independence from order and multiplicity. Empty history selects
none. Duplicate offers preserve incumbent. Lean accepts only terminating definitions.
No theorem claims Rust comparator terminates or returns successfully.

## Run

Need Python 3, pinned project Rust with Clippy/rustfmt, Lean/Lake 4.19.0 on PATH.
No Lake dependencies; `lake-manifest.json` records empty dependency set.
From repo root:

```sh
export CARGO_BUILD_JOBS=2
export CARGO_TARGET_DIR="$PWD/proofs/lean/.cargo-target"
proofs/lean/check --rust-negative
```

`PILOT_CACHE` optionally chooses scratch parent. Each mutation copy gets own target.
Seed target optional; copies cached dependencies, clears crate artifacts/fingerprints.
Scratch copies retained for counterexample inspection. No original source mutation.
`check --rust-negative` runs all pilot controls through one entry point.
Omit flag for proof/fixture checks alone. `check` uses fresh Lean invocation for every
axiom audit, requires every indexed claim,
rejects extra axioms, compiles real crate and bridge, checks signed fixtures, then expects
reversed model to fail with original theorem/witness statements intact.
`check-rust-negative` requires actual failed assertion from existing winner test,
restores disposable Rust source, requires same test pass, checks original source hash.

Lean binary install, Linux x86_64:

```sh
curl -fL -o lean.tar.zst https://github.com/leanprover/lean4/releases/download/v4.19.0/lean-4.19.0-linux.tar.zst
echo '6fe3ce97a58f44e2b3567d455b994eacec5bfe9ae7774f2a573444480ba813fe  lean.tar.zst' | sha256sum -c
tar --zstd -xf lean.tar.zst
export PATH="$PWD/lean-4.19.0-linux/bin:$PATH"
```

Checksum records fetched release artifact; no separate signature verification claim.
[Advisory workflow](../../.github/workflows/lean-pilot.yml) runs on manual dispatch. Use the local command above for PR review.
CI execution untested locally; local commands cover job payload. Warm target five minutes
remains maintenance goal, not guarantee. Consumer builds require no Lean; Cargo package
already excludes `proofs` through explicit include list.

## Claims and trust

All indexed claims under namespace `Profile`; owner proof maintainer, still unassigned
for adoption. Status model proof. Policy [Nostr field guide](../../docs/NOSTR-FIELD-GUIDE.md#3-same-second-edits-need-tie-break), same-second
edits section. Call path `ProfileSlot::offer` → `candidate_wins` →
`compare_events_newest_first` → `replacement_rank` in `../../src`.

| Claim | Scope | Negative/control |
|---|---|---|
| `wins_policy` | All natural timestamp/ID ranks; exact Boolean policy | Reversed model rejected |
| `equal_keeps`, `newer_wins`, `lower_id_wins` | Equality, timestamp priority, equal-time lower ID | Concrete witnesses |
| `select_best`, `fold_prefix`, `finite_offers` | Every finite eligible model history; membership, maximality, empty case | Shared histories |
| `arrival_order` | Same rank membership implies same selected rank | All shared histories |
| `duplicate_offer`, `duplicate_history` | Repeated ranks | Shared histories with duplicates |
| `tie_witness`, `equality_witness`, `timestamp_witness` | Independent concrete ranks | Kernel `decide` |
| `negative_control` | Reversed tie comparator cannot satisfy original policy | Explicit ranks 42/1 and 42/2 |

Audit all 14 indexed claims. Allowed transitive axioms only `propext`, `Classical.choice`,
`Quot.sound`; four concrete witness/control claims axiom-free. Helper lemmas transitively
audited through indexed claims. No `sorry`, new axioms, native computation oracle or external
library model. Trust Lean kernel/toolchain and standard Lean definitions. Specifications
still need human review. Model `Nat` covers unrestricted numbers, not machine encoding.

ID interpretation is unproved: canonical 64-character lowercase hexadecimal string maps
to its natural-number value. Fixed-width ASCII lexical order should equal numeric order;
this pilot does not prove Rust string order, tuple `Ord`, `Reverse<u64>`, casts, verification,
or Rust-to-Lean correspondence. Raw public comparator accepts noncanonical IDs, excluded
from bridge. Fixtures use actual production constants `OLD_41`, `HIGH_42`, `LOW_42`, `BROKEN_43`, read
afresh from `src/fixtures.rs`. Bridge verifies all signatures through existing library,
checks sixteen comparator pairs against fixed independent winner table, checks 364 histories
of lengths 0..5 over first three fixtures plus three timestamp-priority histories
through actual `ProfileSlot`, proves same examples in Lean. Numeric-ID
conversion occurs in Python. `BROKEN_43` has unreadable profile content but valid
signature; ranking still applies. Fixtures detect divergence; finite agreement proves no
universal equivalence. Slot key rejection, admission, rank memory, eviction, watches,
provenance, delivery, SDK integration, cryptography outside proof scope.

## Extraction

Setup evidence and exact attempted pins in [extraction.md](extraction.md). No generated definitions,
external models or patched extractor output committed. All Lean sources handwritten;
model/spec/proofs separate. Rust-to-LLBC and narrow Lean generation succeeded. Required
library semantics remain unproved, so first-pilot step 3 incomplete, extracted step 4
unmet. Finite model theorem does not discharge extracted offer correspondence.
No required gate or adoption claim. Real refactor maintenance trial still outstanding.

## Pilot measurements

Production source revision `a943a885c93c5a04d113f422a6636a15ef3dc001`.
Linux x86_64, shared host under concurrent load; Rust 1.100.1, Lean/Lake 4.19.0.
Cargo.lock SHA-256 `59a98f7714b8e972fdc2a8b301f30518e28750260987bc8a2bc80a383e8b2954`.
No production source/manifest/lock changes. No toolchain changes outside task cache.

Observed 2026-12-18:

- Proof/fixture portion after `lake clean`, existing Lean install and Rust dependency cache: 23.83s.
- Warm proof/fixture portion, same host/cache: 27.49s. Includes fixture proofs and Lean negative.
- Complete `check --rust-negative`, existing dependency caches: 101.91s.
- Rust reversal plus restoration, seeded separate target: 122.53s. Rejected one actual
  assertion; restored one test passed. Both targets retain separate artifacts.
- Native `dev/check`: format/Clippy/rustdoc passed; 408 tests passed, 18 ignored,
  23 doctests passed. Focused baseline winner test also passed once before mutation.
- `cargo package --locked --list --allow-dirty`: 61 files, no Lean artifacts.

Cold install, CI warm-cache behavior and maintenance after production refactor unmeasured.
Setup/repair effort under two engineering hours for this initial run, within five-day pilot
budget. Extraction setup failures did not alter theorem scope. No gate promotion.
