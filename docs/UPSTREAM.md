# Applesauce contribution log

Track contribution status here. Keep reproductions and behavior contracts in existing [field guide](NOSTR-FIELD-GUIDE.md), [experiments](READ-EXPERIMENTS.md) and [reference catalogue](../dev/behavior/reference/cases.json). Link evidence instead of copying it.

## Local contribution preparation, 2026-12-20

Owner: local Codex session. Authorized scope: local patches, verification, tracker update. No pushes, submissions, maintainer messages, releases or historical parity changes.

Rechecked `git ls-remote https://github.com/hzrd149/applesauce.git refs/heads/master`: `040025bb4ade4d3abb05519b0ce53bb267acd3ac`, unchanged. Initial clone clean, `master` at same SHA, one worktree, only `origin` pointing to `git@github.com:jodobear/applesauce.git`. Fork remote preserved; no remote added. Applecider's pre-existing `CONTRIBUTING.md`, `docs/README.md` edits and untracked tracker preserved.

Duplicate check broadened to all 22 issues and all 106 PRs, open and closed, with PR pagination. Targeted issue and PR searches also used `repo:hzrd149/applesauce` with each expression: `("until" OR "empty" OR "compileFilter" OR "matchFilter")`, `("comma" OR "identifier" OR "groupBySharedValues")`, `("timeline" OR "coverage" OR "page cap")`, `("wallet-connect" OR "types" OR "entrypoint")`. No exact duplicate found for AS-001–004/006. Search metadata saved in `/tmp/applesauce-contributions/upstream-search.json`; repeat before submission.

Related work inspected: [#127](https://github.com/hzrd149/applesauce/pull/127) preserves NIP-91 AND/OR overlap semantics; [#41](https://github.com/hzrd149/applesauce/issues/41) and [#42](https://github.com/hzrd149/applesauce/pull/42) concern colon parsing, not identifier-set grouping. [#123](https://github.com/hzrd149/applesauce/issues/123) closed through `6d35c95cf399f76264a3c57b8dbe9a3f738517b6`, changing sync-loader, not timeline-loader. Open [#54](https://github.com/hzrd149/applesauce/pull/54) includes relay selection, per-author caps, scoring and cache-key work; AS-009 remains overlapping design work, no patch proposed.

[NIP-01](https://github.com/nostr-protocol/nips/blob/6de9d2415411fbaf8f6fa808eb0332d643392479/01.md) explicitly requires empty selector lists to match nothing and inclusive time bounds. [NIP-91 proposal](https://github.com/dskvr/nips/blob/b93bda29d45998866e81c65e0693616294a78672/91.md), still open as [#2252](https://github.com/nostr-protocol/nips/pull/2252), requires AND precedence and ignoring repeated AND values in OR. Fix rejects originally empty OR arrays; preserves skipping a nonempty OR array exhausted by AND deduplication.

### Prepared patches

Both branches start directly at upstream SHA above. Each can be reviewed/applied independently; neither depends on the other. Current checkout ends on address branch, clean.

| IDs | Local branch and complete fix revision | Result |
|---|---|---|
| AS-001 + AS-002 | `contribution/filter-boundaries`, `3e95b0ed06f76e753e260c7bb2ad0cdc12a7654b` | Two matcher guards, regressions/control cases, two single-change core patch changesets; ready for upstream review |
| AS-003 | `contribution/address-identifier-sets`, `3462ef665690544b20b1815f44fcac33e48823b0` | JSON-encoded sorted-set key, public-wrapper exact expanded-pair tests, loaders patch changeset; ready for upstream review |

Patch exports: `/tmp/applesauce-contributions/AS-001-002.patch`, `/tmp/applesauce-contributions/AS-003.patch`. Local commits remain authoritative if temporary artifacts disappear.

Node `26.15.0`, pnpm `12.25.1`, TypeScript `7.0.2`, Vitest `5.1.2`. System Corepack failed resolving pnpm entrypoint; installed pinned pnpm with `npm install --prefix /tmp/applesauce-toolchain pnpm@12.25.1 --ignore-scripts --no-audit --no-fund`. Commands below use `P=/tmp/applesauce-toolchain/node_modules/.bin/pnpm`. Dependencies installed with `$P install --frozen-lockfile --ignore-scripts`; lockfile unchanged. Dependency lifecycle scripts skipped; tested package builds explicitly ran prebuild and `tsc`.

| Revision / scope | Command | Result |
|---|---|---|
| Upstream + new AS-001/002 tests, before fix | `$P --filter applesauce-core test src/helpers/__tests__/filter.test.ts` | 4 failures, 79 pass; both matchers reproduce both bugs |
| Upstream built core on address branch | `node /tmp/applesauce-contributions/filter-public.mjs` | 4 wrong results through `applesauce-core/helpers/filter`; controls pass |
| Filter fix | `$P --filter applesauce-core build`; `$P --filter applesauce-core test` | Build passes; 75 files, 1,057 tests pass |
| Filter fix | `$P --filter applesauce-relay... -r build`; `$P --filter applesauce-relay test` | Dependency builds pass; 23 files, 594 tests pass, including NIP-91 |
| Filter fix | `node /tmp/applesauce-contributions/filter-public.mjs` | Built public API passes 16 assertions |
| Upstream + new AS-003 tests, before fix | `$P --filter applesauce-loaders test src/helpers/__tests__/address-pointer.test.ts` | Comma, empty, URL cases fail; 6 cases pass |
| Original address helper built on filter branch | `node /tmp/applesauce-contributions/address-public.mjs` | Exact pair equality fails with missing B/x, B/y and extra B/x,y |
| Address fix | `$P --filter applesauce-loaders... --filter applesauce-wallet-connect... -r build`; `$P --filter applesauce-loaders test` | Six package builds pass; 27 files, 546 tests pass |
| Address fix | `node /tmp/applesauce-contributions/address-public.mjs` | Built `applesauce-loaders/helpers/address-pointer` exact expanded-pair equality passes comma, empty, URL and ordinary cases |
| Both patch diffs | `git diff --check 040025bb...contribution/filter-boundaries`; `git diff --check 040025bb...contribution/address-identifier-sets` | Pass; changed files pass `prettier --check` |

Logs and public-API probes in `/tmp/applesauce-contributions/`. Initial loaders build/test lacked built relay/signers dependencies; resolved by recursive dependency build, then full loaders suite passed. Initial filter edit also touched merge bounds; existing merge control caught scope leak, reverted before final passing checks. No existing expectation changed. Full workspace/browser/example/SQLite suites not run; no combined branch claimed verified.

### AS-004 follow-up

Confirmed through full built public `createTimelineLoader` and `isTimelineWindowCovered` APIs at `3462ef665690544b20b1815f44fcac33e48823b0`; timeline and core source identical to upstream `040025bb`. Command `node /tmp/applesauce-contributions/timeline-replay.mjs`, output `/tmp/applesauce-contributions/timeline-replay.json`. Replays [existing seven-note experiment](READ-EXPERIMENTS.md#timeline) with deterministic ordered-prefix fake relay, no network/store/verifier changes. Fixed-cap control returns six distinct notes including 99, reports `incomplete` with boundary reason. Cap 5 then 2 returns five distinct notes, omits third note at 100 plus note at 99, reports `covered`; coverage predicate returns true. Both observed-outcome assertions pass. Follow-up needs desired-contract failing regression and separate fix; no AS-004 fix prepared.

### AS-006 follow-up

Confirmed broken `./types` subpath in locally built/packed `applesauce-wallet-connect@7.2.0` at same address revision, and in actual registry artifact `7.2.0`. Root import and root typecheck pass in both fresh consumers. Scope is advertised subpath, not entire package.

Commands: after dependency build above, run `npm pack --cache /tmp/applesauce-npm-cache --ignore-scripts --json --pack-destination /tmp/applesauce-contributions/wallet-local` from `packages/wallet-connect`; run `npm pack applesauce-wallet-connect@7.2.0 --cache /tmp/applesauce-npm-cache --ignore-scripts --json --pack-destination /tmp/applesauce-contributions/wallet-registry`. Neither file inventory contains `dist/types.js` or `dist/types.d.ts`. Local tarball SHA-1 `3500336b960159fb8645cf358fbed4ae3a5cb15f`; registry tarball SHA-1 `99da81e30c4a2b5e131308159c671fec8c63ff11`. Inventories saved as `wallet-local-pack.json` and `wallet-registry-pack.json` in evidence directory.

Fresh consumer dirs `/tmp/applesauce-contributions/consumer-local` and `consumer-registry` each install corresponding tarball with `npm install --prefix <consumer-dir> --cache /tmp/applesauce-npm-cache --ignore-scripts --no-audit --no-fund`. From each consumer: `node --input-type=module -e 'await import("applesauce-wallet-connect/types")'` fails `ERR_MODULE_NOT_FOUND`; root import succeeds. Compiler `/home/yo/data/sync/projects/nostr-base/applesauce/node_modules/.bin/tsc --noEmit --skipLibCheck --module NodeNext --moduleResolution NodeNext --target ES2022 types.ts` fails `TS2307` for type-only `/types` import; same command with `control.ts` importing root `WalletConnect` type passes. Exact commands/output saved in `wallet-local-consumer.log` and `wallet-registry-consumer.log`. Follow-up needs decision on intended types entrypoint, separate fix and export smoke test; no wallet fix prepared.

AS-005 remains contract concern. Read upstream SECURITY.md; no adversarial reproduction, disclosure or report. AS-007/008 remain docs/design opportunities; no new bug claim. Historical Applecider parity expectations unchanged.

## Earlier helper-only check, 2026-12-20

Checked 2026-12-20 against [`master` at 040025bb4ade4d3abb05519b0ce53bb267acd3ac](https://github.com/hzrd149/applesauce/commit/040025bb4ade4d3abb05519b0ce53bb267acd3ac), committed 2026-12-16. Historical reference pin remains `6642bf3925e5cfdfd4e17174c094609c3f6d2517`. No parity expectations changed.

Runtime check used Node 26.15.0 on fetched helper bodies, with TypeScript stripped. Filter probe included actual upstream cache helper; removed unused imports and merge/equality functions. Batch probe executed actual `createExactAddressableFilters` and `groupBySharedValues` bodies, without public wrapper. No package build, full timeline run or published-package trial. Source-only findings remain labelled. Temporary probe/output: `/tmp/applecider-upstream-audit/`. Summary below preserves observations if temporary files disappear.

GitHub issue/PR search, open and closed: `repo:hzrd149/applesauce is:issue (filter OR address OR timeline OR provenance OR wallet)` and same query with `is:pull-request`. Returned 12 issues, 46 PRs. No exact duplicate identified for AS-001 through AS-006 in returned results. Search is keyword-limited; repeat targeted search before filing. Related reports below are not assumed duplicates.

## Candidates and next actions

Local preparation owner and verification recorded above. No upstream issue/PR submitted. Earlier helper-only observations remain historical evidence; current statuses include later package checks.

| ID | Finding and existing evidence | Current status | Next contribution |
|---|---|---|---|
| AS-001 | Empty `#t` selector broadens match. [Case `filter-empty-tag`](../dev/behavior/reference/cases.json), [original probes](NOSTR-FIELD-GUIDE.md#7-matching-differs-from-page-selection). | Confirmed via source and built public APIs; fixed locally at `3e95b0ed`, full core + relay suites pass. | Review local filter patch with AS-002; repeat upstream check before authorized submission. |
| AS-002 | `until:0` treated as absent. [Case `filter-until-zero`](../dev/behavior/reference/cases.json). | Confirmed via source and built public APIs; fixed locally at `3e95b0ed`, full core + relay suites pass. | Review local filter patch with AS-001; zero timestamp and inclusive-bound controls included. |
| AS-003 | Address grouping conflates comma-containing identifiers. [Historical probe](NOSTR-FIELD-GUIDE.md#8-batch-exact-authoridentifier-pairs). | Confirmed through public wrapper and built package; fixed independently at `3462ef66`, full loaders suite passes. | Review independent local address patch; exact expanded-pair regressions and controls included. |
| AS-004 | Changing page cap can falsely mark history covered. [Seven-note experiment and control](READ-EXPERIMENTS.md#timeline). | Confirmed with full current built loader replay; changing-cap case falsely reports covered, fixed-cap control reports incomplete; fix pending. | Port confirmed public-loader replay into desired-contract failing regression; discuss boundary contract, then separate fix. |
| AS-005 | Source evidence can change before verification. [Case `replacement-invalid-source`](../dev/behavior/reference/cases.json). | Source path remains: metadata merge on losing replacement precedes verifier. No new adversarial runtime test. Current comments explicitly treat cross-version sightings as address-level delivery metadata; contract discussion required. | Follow private reporting policy for trust-boundary concern. Clarify whether sightings describe exact event or replaceable address before proposing change. |
| AS-006 | Wallet-connect `./types` export lacks source entrypoint. [Inventory caveat](TESTING.md#commands-and-registry). | Confirmed local build/pack and registry `7.2.0` tarball omit targets; fresh-consumer `/types` runtime/typecheck fail, root controls pass; fix pending. | Choose intended types entrypoint, fix advertised subpath, add export smoke test; local and registry consumer failures now confirmed. |

Filter controls passed in both matchers: absent selector, matching tag, nonmatching tag, inclusive `since:42,until:42`. Batch control with A/`x`, B/`x` preserved both pairs. These checks confirm specific failures; they do not establish full package correctness.

Current source evidence:

- AS-001/002: [filter helper](https://github.com/hzrd149/applesauce/blob/040025bb4ade4d3abb05519b0ce53bb267acd3ac/packages/core/src/helpers/filter.ts). Truthiness checks skip zero bounds; empty OR values skip tag check.
- AS-003: [address helper](https://github.com/hzrd149/applesauce/blob/040025bb4ade4d3abb05519b0ce53bb267acd3ac/packages/loaders/src/helpers/address-pointer.ts). `sorted.join(",")` remains grouping key.
- AS-004: [timeline loader](https://github.com/hzrd149/applesauce/blob/040025bb4ade4d3abb05519b0ce53bb267acd3ac/packages/loaders/src/loaders/timeline-loader.ts). `returned >= largest`, then `!fresh && !capped` covers query. Related [closed #123](https://github.com/hzrd149/applesauce/issues/123) concerns sync-loader fallback, a different caller/path; inspect resolution before filing.
- AS-005: [store admission](https://github.com/hzrd149/applesauce/blob/040025bb4ade4d3abb05519b0ce53bb267acd3ac/packages/core/src/event-store/event-store.ts). Existing defensive fixture scope remains authoritative.
- AS-006: [manifest](https://github.com/hzrd149/applesauce/blob/040025bb4ade4d3abb05519b0ce53bb267acd3ac/packages/wallet-connect/package.json), [build config](https://github.com/hzrd149/applesauce/blob/040025bb4ade4d3abb05519b0ce53bb267acd3ac/packages/wallet-connect/tsconfig.json).

## Docs and design opportunities

| ID | Existing evidence | Contribution decision |
|---|---|---|
| AS-007 | [Shared cache and synthetic EOSE](READ-EXPERIMENTS.md#scoped-reads), [intentional host policy](CONCURRENT-READS.md#uzel-and-the-shared-cache). | Docs/test opportunity, not confirmed bug. Check current host/docs before offering clarification. |
| AS-008 | Catalogue deviations `timeline-tie-order`, `profile-history`, `profile-normalization`, `filter-long-tag`. | Intentional compatibility differences. Offer contract examples only after checking current docs. No bug filing from deviation alone. |
| AS-009 | [Relay-budget probe](NOSTR-FIELD-GUIDE.md#9-budget-relay-reach-expose-gaps). | Design question. Related [open PR #54](https://github.com/hzrd149/applesauce/pull/54) changes relay selection and per-author caps. Coordinate there before proposing overlapping work; current selector not replayed. |

Historical Rust-only defects and already-fixed upstream cases in field guide stay outside this queue unless new upstream evidence appears.

## Contribution order

1. Review independent prepared filter and address patches. Repeat upstream/duplicate checks before submission; upstream pushes and submissions need separate authorization.
2. AS-004 replay confirms failure. Add desired-contract regression and separate loader fix.
3. AS-006 consumer trials confirm broken subpath. Decide intended entrypoint, prepare separate fix and export smoke test.
4. AS-005 remains contract question. Follow upstream [private reporting policy](https://github.com/hzrd149/applesauce/blob/040025bb4ade4d3abb05519b0ce53bb267acd3ac/SECURITY.md) for any security report. No report sent.

Root CONTRIBUTING.md absent at checked upstream revision. Toolchain and applicable package checks recorded above. Full workspace/browser/example/SQLite suites remain unverified.

## New entry

Record stable ID, discovery date, owner, package + full upstream SHA, caller impact, evidence link, expected/observed result, verification scope, status and next action. Unknowns stay explicit. Track issue/PR URLs, fix SHA and first released version as work progresses. Preserve dated observations after resolution. Security evidence follows upstream reporting policy.
