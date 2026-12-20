# Contributing to Applecider

[This fork](https://github.com/jodobear/rustic-applesauce) continues [hzrd149's project](https://github.com/hzrd149/rustic-applesauce). Preserve upstream history, attribution and license. Applecider is the independent product name. Keep the repository links accurate when changing package metadata. Develop, file issues and open PRs on this fork. Offer self-contained improvements upstream through maintainer's preferred route when appropriate. Keep fork-specific workflow here unless invited upstream. Upstream maintainer decides what to adopt and when.

## Issues

Search fork's existing issues and PRs first. Reuse relevant work. Plans explain direction, issues track coordination/follow-up, PRs show changes and evidence.

- Open issue for feature, architectural change, confirmed bug needing investigation, actionable work outliving current PR.
- For outcome spanning PRs, use one tracking issue. Split independently actionable work only.
- Self-contained fix, cleanup, test, docs change can go straight to PR. Keep speculative ideas outside tracker. If issues unavailable, report follow-up without changing repo settings.

Describe caller's problem and observable acceptance criteria. Add reproduction, prior art, boundaries, dependencies when useful. Leave implementation choices open unless constrained.

Example: relay replies before initiating operation listens. Success means immediate EOSE reaches request, immediate OK reaches publisher, delayed replies still work.

## Upstream contributions

- Record Applesauce bugs, test gaps and docs opportunities in [contribution log](docs/UPSTREAM.md) when found. Link existing evidence; label unverified claims.
- Before handoff, check new deviations and workarounds have entries. Assign next action when taking ownership.
- Before submitting, check current upstream, search issues/PRs, add standalone regression plus control. Follow upstream reporting policy.
- Track issue/PR, fix SHA and released version. Recheck open entries on pin updates and releases. Remote writes need task authorization.

## PR scope

One coherent review question per PR. Follow [incremental delivery](docs/PRODUCT.md#incremental-delivery). Reproduce failure or identify inaccurate claim. Check existing implementation first. Follow [STYLE.md](STYLE.md) for Rust changes.

Keep implementation, regression tests and relevant docs together when establishing the same contract. Split changes independently reviewable, mergeable, revertible. Listener fix and immediate/delayed tests belong together across modules. Unrelated dependency change can ship separately.

Keep commits coherent and independently reviewable. Keep a fix with its evidence.

## PR format

Use the Conventional Commit title format `type(scope): imperative summary`, for example `fix(relay): preserve cancellation cleanup`.

Use the [PR template](.github/pull_request_template.md) even when a CLI or agent supplies the body. Aim for 3–5 short bullets across these headings.

- **What** describes the change callers or contributors will see. Flag breaking changes and explain how to migrate.
- **Why** names the problem and who it affects.
- **How** explains the key decision and any remaining limits.
- **How to test** gives a runnable command or manual steps. State the expected behavior and what you observed. Mention relevant failures and skipped checks.

For trivial changes, combine sections and drop empty headings. Keep the reason and a way to verify the change.

### Evidence and links

- Include relevant diagrams and performance charts directly in the body using GitHub-compatible Mermaid or hosted images. Do not leave visual evidence only in chat or reference local image paths. Label units, measured revision, sample scope and material uncertainty; keep PR-head results separate from later reruns.
- Link extended evidence or place it in collapsed details. Add review focus only when it helps assess a risky change.
- Link relevant issues. Use `Refs #42` for partial work; use `Closes #42` only when merge satisfies all remaining acceptance criteria. Keep issues open while work remains. Record decisions/blockers there, skip repeated commit/status comments.

## API compatibility

Before `1.0.0`, breaking API changes are welcome when they solve a concrete problem. No separate approval is needed for the break. Explain the problem and how callers should adapt in the PR. Update affected callers, examples, tests and docs together. Avoid wrappers kept solely for backward compatibility.

Reassess compatibility and support commitment before releasing `1.0.0`. Published `0.y.z` breaks increment `y`; compatible changes increment `z`. Use [release process](docs/RELEASING.md).

## Checks

Apply every relevant row. [Testing](docs/TESTING.md#which-tool-for-which-question) lists tools and workloads. The [Lean profile pilot](docs/LEAN.md#first-pilot) runs separately in advisory CI. Normal Rust builds and checks need no Lean setup.

| Change | Required evidence |
|---|---|
| Prose/guidance | Verify claims, links, paths, commands. Compile changed Rust examples against actual crate. Prose alone needs no Rust build. |
| Port or replacement | Establish [executable acceptance](docs/TESTING.md#executable-behavior), then use the [semantic checklist](docs/TESTING.md#behavior-across-implementations). Update affected [capabilities](docs/NOSTR-FIELD-GUIDE.md#applesauce-capabilities) with evidence. |
| Change affecting an application | Run [downstream replay](docs/TESTING.md#downstream-replay) before merge, including changes to shared store, relay or SDK behavior. |
| Performance | Repeat the same release workload on one machine. Report command, before/after timings and variability. Limit claims to what you measured. |
| Behavior | Run affected [executable behavior cases and full check](docs/TESTING.md#executable-behavior). Show failure before fix, success after. Confirm selected test ran. Zero matching tests prove nothing. Run `cargo fmt --check`, `cargo clippy --locked --all-targets -- -D warnings`, `cargo test --locked --all-targets`. Commit any `.proptest-regressions` file a real failure wrote. |
| Affected logic or high-risk behavior | Run [targeted mutation checks](docs/TESTING.md#mutation-selection) for affected rules, including indirect effects, new files and deletions. Store/client behavior always requires mutation evidence. |
| Public API/rustdoc | Also run `cargo test --locked --doc`, `RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps`. README Rust snippets need separate compile check unless included in doctests. |
| Dependency/features/platform | Inspect manifest/lock diff. Run `cargo tree --locked -e features`, build affected target. Report runtime paths exercised. |

When baseline fails, compare against it. Report skipped checks, blockers, new failures. Compilation alone proves no runtime behavior.

Reuse passed evidence only for identical revision(s) and conditions. Record inputs, environment, flags, check version, nonzero selection and result records. Failure, missing evidence, changed inputs or a new combination of changes invalidates reuse; rerun affected checks. Required verification and CI remain mandatory.

## Review

Match review depth to caller risk, including automated PRs. For a small docs fix, check accuracy and cut repetition. Trace each PR claim to the diff and supporting evidence. Verify that tests catch the caller's failure and that CI ran the relevant cases. Flag coverage gaps without repeating CI diagnostics.

Inspect `git diff <base>...<head>`, run `git diff --check <base>...<head>` using actual target and submitted tip. Check `git status --short` for work outside diff. During edits, use `git diff --check HEAD` for tracked work.

Check related issues and PRs across affected repositories. Judge the need to rebase by how incoming changes affect the PR. Preserve independently useful commits. Consult history when intent is unclear. Report an existing defect if the change exposes or worsens it.

Trace changed lifecycles through [cancellation and cleanup](docs/TESTING.md#behavior-across-implementations). At trust boundaries, check malformed input, verification before use, permissions and secret exposure. For new crates, features, build tools or services, check necessity, privileges and deployment costs on affected targets.

Keep existing caller tests independent of replacements. Flag removed coverage, weaker assertions, regenerated snapshots, changed benchmark inputs or baselines, and check exceptions in the PR. Show old and new results on the same input. Require independent review of material changed expectations, weakened safeguards and check exceptions before merge. Never auto-refresh expectations to make failures pass or waive required verification or CI. An intentional API break remains allowed under [API compatibility](#api-compatibility). Preserve its behavioral checks through the migration.

Make one simplification pass over the whole PR. Prefer a fresh reviewer. Where independent review is optional, self-review for trivial changes or when no reviewer is available. Give the reviewer the outcome, affected callers and one failure worth trying. Can the existing API suffice? Does each rule have one owner? Remove redundancy while preserving validation and distinct contracts. Recheck affected behavior after edits.

### Findings and follow-up

Lead with the highest impact. Distinguish **blockers**, **follow-ups** and **questions**. For each, identify the affected caller, consequence and evidence, then suggest the smallest fix or check that would resolve it. Use full commit SHA permalinks for durable findings, external code and historical comparisons. Keep private evidence in its owning repository.

On re-review, lead with changes since the reviewed commit. Revisit prior findings and affected interactions. After a rebase, check incoming fixes, callbacks and tests against the final diff. Repeat affected checks on the new tip.

End with **merge** when ready, **merge with follow-ups** for nonblocking work, **request changes** for confirmed blockers or **blocked pending evidence** when required checks or review are missing. Name any outstanding work.

## Documentation ownership

Keep one authoritative location per subject. Agent-specific instructions in [AGENTS.md](AGENTS.md), contribution policy here, Rust conventions in [STYLE.md](STYLE.md). Public project docs belong in `docs/`; README gives overview and entry points. Update owning docs alongside implementation changes. Mark implemented behavior, agreed direction, open policy separately. Preserve relevant source references.

Keep temporary audits, research artifacts, patches, handoff instructions outside repo.

## Preparing a release

Check version/compatibility impact, package metadata, license files, changelog, public docs/examples. Inspect `cargo package --locked --list` for missing files and accidental inclusions. Build/test packaged crate; run relevant release checks and review CI for claimed targets. Report unverified targets/blockers before publishing.

Use [release process](docs/RELEASING.md) for candidate and publication workflows.
