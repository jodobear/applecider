# Extraction attempt

Production base `a943a885c93c5a04d113f422a6636a15ef3dc001`, verified before edits.
No production changes. Target Linux `x86_64-unknown-linux-gnu`; root Cargo defaults,
no custom Cargo features. Lockfile hash in README. Stable consumer Rust 1.100.1 unchanged.

## Candidate choice

Actual profile call: `ProfileSlot::offer` verifies slot key, then calls `candidate_wins`,
`compare_events_newest_first`, `replacement_rank`. Last function returns
`(Reverse<u64>, &str)`; tuple `Ord`, reversed timestamp order, string lexical order
and `Ordering::is_lt` all need semantics. Verified ingestion establishes canonical
lowercase IDs, but public comparator accepts raw strings. Profile offer also contains
`VerifiedEvent`/`Arc` ownership, outside initial comparator root.

`src/sdk/history.rs::advance` takes primitive timestamps, `Option` and overlap flag.
Its checked subtraction and `Option::filter` closure look smaller for extraction.
It proves pagination progress, a different rule. Comparator remains agreed priority.
No substitution of pagination claim for profile policy.

## Tool pins and setup

- Lean/Lake 4.19.0, standalone model only, no Lake dependencies.
- Charon initial inspection `a6031c2cc17e5e9612bcaa7257c715e2d3d49a61`.
- Aeneas source `ab0f2177190919e93e9ad19ede397c239ab229eb`.
- Aeneas `charon-pin` requires `bea3fcc27f625ee05ffe2a1acd1d761e8d2f32b9`.
- Compatible Charon 0.1.343 uses nightly `2026-11-25`, rustc 1.102.0-nightly
  `739adecd4`, rustc-dev, rust-src, llvm-tools. Installed under task-local Rustup home.
- Charon minirust submodule `c0b555e5b15accc6c1366b1d911a1bfd49c3d9d0`.
- Aeneas Lean backend requires 4.36.0. Not interchangeable with model's 4.19.0.
  No generated Aeneas proof checked with model toolchain.

Initially no Lean, Lake, Charon, Aeneas, OCaml, Dune or opam installed. Nix available.
GitHub latest-release endpoints for Charon/Aeneas returned 404; fetched commit-pinned
source archives. Initial offline Charon build lacked git dependency `libspecr`.
Compatible source build fetched locked dependencies into isolated Cargo home. Archive
omitted minirust submodule; fetched exact submodule commit before retry.

Nix alternate evaluated 540 derivations, 1.4 GiB download, 4.5 GiB unpacked.
Install failed unpacking full Rust docs: `No space left on device` on shared root
filesystem. Stopped this path. Normal Nix deletion of outputs from task install freed
5.4 GiB; rooted references preserved. No further shared-store install.
Fallback installer uses opam 2.3.0 with task-local OPAMROOT, OCaml 5.3.0 switch,
two jobs and `--no-depexts`; system package installation disabled.
OCaml package versions recorded in [toolchain/ocaml-packages.txt](toolchain/ocaml-packages.txt).
Missing GMP headers repaired through task-local extraction of Debian
`libgmp-dev` and `libgmp10` 2:6.3.0+dfsg-3; no system package install.
Local GMP compile/link check passed. Required
`visitors` 20260520 and `ppx_deriving_hash` 0.1.5 confirmed available before build. Native source tool build and all
proof/Rust scratch targets use task-local storage with bounded two-job builds.

Sources: [Aeneas build instructions](https://github.com/AeneasVerif/aeneas/tree/ab0f2177190919e93e9ad19ede397c239ab229eb),
[compatible Charon](https://github.com/AeneasVerif/charon/tree/bea3fcc27f625ee05ffe2a1acd1d761e8d2f32b9).

## Observed extraction results

Copied-body smoke probe used verbatim `Event` fields and three comparator function
bodies from `src/event/mod.rs`, without serde derives or unrelated module items.
This probe alone is not production-crate extraction evidence.

- Default-sysroot smoke: 41 functions, three structured bodies; ordering library calls
  opaque. `has_errors=false` establishes successful LLBC emission only.
- Broad `--extract-opaque-bodies`: 578 functions, 42 specialization warnings,
  `has_errors=true` despite process exit zero. Rejected. No patched output.
- Selective `core::cmp`, `core::tuple`, `core::str` expansion emits comparator library
  bodies but still includes opaque `String::deref`, panic and intrinsic operations.
- First full-MIR setup failed fetching `wasip1` under restricted DNS. Charon silently
  fell back to distributed sysroot after warning. Not counted as full-MIR evidence.
- Retried with network permission, installed Miri in isolated toolchain, full-MIR
  smoke emitted 145 functions with `has_errors=false`. No Aeneas theorem follows.
- Initial production-crate filter made crate root opaque and emitted zero structured
  bodies. Rejected empty coverage even though exit zero and `has_errors=false`.
- Corrected production-crate filter emitted 382 functions, 97 structured bodies,
  `has_errors=false`. Actual `compare_events_newest_first`, `replacement_rank`,
  `candidate_wins` all structured. Native crate source, no copied helper or API change.
  Root pass took 5m13s with dependency compilation; corrected cached pass 1m45s.

- Narrowed module filter further with opaque event children and explicit comparator
  includes: 50 functions, exactly three structured comparator bodies, no errors,
  5.54s cached. This is preferred reproducible LLBC pass.

Reproduce actual-crate LLBC pass with compatible Charon on PATH and isolated pinned
nightly. `CARGO_TARGET_DIR` must name this checkout's extraction target. Output outside
repo; this command does not generate Lean or prove library semantics.

```sh
charon cargo --preset aeneas --sysroot default \
  --opaque applecider::client --opaque applecider::profile \
  --opaque applecider::relay --opaque applecider::sdk \
  --opaque applecider::store --opaque applecider::streams \
  --opaque applecider::transport --opaque 'applecider::event::_' \
  --include applecider::event::Event --include applecider::event::candidate_wins \
  --include applecider::event::compare_events_newest_first \
  --include applecider::event::replacement_rank \
  --dest-file "$PILOT_OUT/applecider-comparator.llbc" \
  -- --locked --offline --lib
python3 - "$PILOT_OUT/applecider-comparator.llbc" <<'PY'
import json, sys
artifact = json.load(open(sys.argv[1]))
assert artifact['charon_version'] == '0.1.343'
assert not artifact['has_errors']
functions = [x['Ok'] for x in artifact['translated']['fun_decls'] if 'Ok' in x]
for name in ['compare_events_newest_first', 'replacement_rank', 'candidate_wins']:
    matches = [f for f in functions
               if f['item_meta']['name'].get('Value', [None, {}])[1]
               .get('elem', {}).get('Ident', [None])[0] == name]
    assert len(matches) == 1 and 'Structured' in matches[0]['body'], name
print('Three production comparator bodies present; no Lean proof yet')
PY
```

## Lean translation result and stopping point

Aeneas source build completed with OCaml 5.3.0 and recorded dependency versions.
Binary reports exact pinned commit. Initial native link lacked local GMP search path;
setting task-local LIBRARY_PATH fixed link without source changes.

Both actual-crate inputs import successfully. Optional `-print-unknown-externals`
diagnostic crashes on tuple names: `Can't convert the name of a tuple to a pattern`.
Retried without diagnostic printing, keeping strict error handling and trait-model
filtering. No proof checks disabled.

Narrow actual comparator input generates Lean definitions in 1.63s, but external
templates contain axioms for required operations:

- `core.cmp.Ordering.is_lt`
- `core.cmp.Reverse.Insts.CoreCmpOrd.cmp`
- `Shared0A.Insts.CoreCmpOrd.cmp`
- `Str.Insts.CoreCmpOrd.cmp`
- `Pair.Insts.CoreCmpOrd.cmp`
- `alloc.string.String.Insts.CoreOpsDerefDerefStr.deref`

These are not accepted models. Supplying their desired comparator behavior would
assume the missing Rust-to-Lean link. Generated templates and output stay in scratch,
unmodified and uncommitted. No extracted theorem or axiom audit claims them as trusted.

Second actual input expands `core::cmp`, `core::tuple`, `core::str` bodies.
Charon emits 173 functions, no extraction errors. Aeneas exits 2 on mixed mutually
recursive definitions: `Ord<u64>::min`, `Ord<u64>::max`, `Ord<u64>`, and
`IntegerPrimitive<u64>`. Diagnostic names caller `compare_events_newest_first`
at `src/event/mod.rs:85`. Compiler source `interp/Interp.ml:104`. No generated
Lean for this pass accepted. No tool patch, public API change or new Rust helper.

Reproduce either translator result with pinned Aeneas on PATH:

```sh
aeneas -backend lean -split-files -namespace AppleciderComparator \
  -subdir AppleciderComparator -abort-on-error -warnings-as-errors \
  -no-progress-bar -sequential -filter-trait-methods \
  "$PILOT_OUT/applecider-comparator.llbc" -dest "$PILOT_OUT/lean-narrow"
```

For expanded input, add `--include core::cmp --include core::tuple --include core::str`
to Charon command and use separate output/input path. Never count process success alone:
reject LLBC `has_errors`, missing root bodies and generated external axioms.

Pilot stops with model proof and actual Rust fixture bridge. Remaining work is reviewed
library semantics or extraction-tool support, then successful-return theorem and Rust
reversal re-extraction against that theorem. Finite model offers do not prove extracted
`ProfileSlot::offer` correspondence. Generated Lean never compiled as accepted proof;
Lean 4.36.0/mathlib4.36.0 backend dependencies not installed. No compiler behavior,
cryptography, admission, eviction or delivery guarantee.
