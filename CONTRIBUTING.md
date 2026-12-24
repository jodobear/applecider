# Contributing to Applecider

[This fork](https://github.com/jodobear/rustic-applesauce) continues [hzrd149's project](https://github.com/hzrd149/rustic-applesauce) as Applecider. Preserve upstream history, attribution and license; keep package repository links accurate. Develop, file issues and PRs here. Offer self-contained improvements through upstream maintainer's preferred route; maintainer decides adoption/timing. Keep fork workflow here unless invited upstream.

## Issues

Search existing fork issues/PRs; reuse relevant work. Plans own direction, issues coordination/follow-up, PRs changes/evidence.

- Open issue for feature, architectural change, confirmed bug needing investigation, actionable work outliving current PR.
- For outcome spanning PRs, use one tracking issue. Split independently actionable work only.
- Self-contained fix, cleanup, test, docs change can go straight to PR. Keep speculative ideas outside tracker. If issues unavailable, report follow-up without changing repo settings.

Name caller problem and observable acceptance. Add useful reproduction, prior art, boundaries, dependencies. Leave unconstrained implementation choices open.

Example: relay replies before initiating operation listens. Success means immediate EOSE reaches request, immediate OK reaches publisher, delayed replies still work.

## Cross-project coordination

This process covers [Applecider](https://github.com/jodobear/applecider),
[Kili](https://github.com/jodobear/kili),
[Pipsqueak](https://github.com/jodobear/pipsqueak) and
[Komori](https://github.com/jodobear/komori).

Authorization to work on a task includes the issue reports, technical comments,
cross-links and scoped PRs needed to complete that task across these four
repositories. Continue that coordination without requesting permission again.
Keep the work within the authorized outcome and use each repository's existing
owner for delivery and overlapping changes.

- Search existing issues and PRs first. When an issue is needed, keep one owning
  issue in the repository that owns the fix. Open a second linked issue only for
  a distinct action in another project. Skip duplicate reports and routine status
  mirrors. Small self-contained changes can still go straight to a PR.
- Include the smallest reproducer, exact revisions, expected and observed
  behavior, cleanup and the blocked caller. Link the fixing PR. Return consumer
  verification results to the owning issue or PR and close only after its
  acceptance is met.
- Push scoped PRs and complete authorized merges when independent review and
  all required checks pass on the current head. Verify the merged tree and
  affected consumers. Follow each repository's check matrix and ownership rules.
- Inspect outgoing text, patches, attachments and metadata before publication.
  Keep credentials, private evidence and local setup details private. Publish
  only the project facts and verification needed for the action.

Third-party repositories, tags, releases, public network trials and permission
changes retain their separate approval requirements. Tool approval failures
remain blockers to resolve through the normal approval process.

## Upstream contributions

- Record Applesauce bugs, test gaps and docs opportunities in [contribution log](docs/UPSTREAM.md) when found. Link existing evidence; label unverified claims.
- Before handoff, check new deviations and workarounds have entries. Assign next action when taking ownership.
- Before submitting, check current upstream, search issues/PRs, add standalone regression plus control. Follow upstream reporting policy.
- Track issue/PR, fix SHA and released version. Recheck open entries on pin updates and releases. Remote writes need task authorization.

## PR scope

One coherent review question per PR. Follow [incremental delivery](docs/PRODUCT.md#incremental-delivery). Reproduce failure or identify inaccurate claim. Check existing implementation first. Follow [STYLE.md](STYLE.md) for Rust changes.

Keep implementation, regression tests and relevant docs together when establishing the same contract. Split changes independently reviewable, mergeable, revertible. Listener fix and immediate/delayed tests belong together across modules. Unrelated dependency change can ship separately.

Keep commits coherent and independently reviewable; fixes with their evidence.

## PR format

Use the Conventional Commit title format `type(scope): imperative summary`, for example `fix(relay): preserve cancellation cleanup`.

Use the [PR template](.github/pull_request_template.md) even when a CLI or agent supplies the body. Aim for 3–5 short bullets across these headings.

- **What** describes the change callers or contributors will see. Flag breaking changes and explain how to migrate.
- **Why** names the problem and who it affects.
- **How** explains the key decision and any remaining limits.
- **How to test** gives a runnable command or manual steps. State the expected behavior and what you observed. Mention relevant failures and skipped checks.

For trivial changes, combine sections, omit empty headings. Retain reason and verification.

### Evidence and links

- Include relevant diagrams and performance charts directly in the body using GitHub-compatible Mermaid or hosted images. Do not leave visual evidence only in chat or reference local image paths. Label units, measured revision, sample scope and material uncertainty; keep PR-head results separate from later reruns.
- Link extended evidence or place it in collapsed details. Add review focus only when it helps assess a risky change.
- Link relevant issues. Use `Refs #42` for partial work; use `Closes #42` only when merge satisfies all remaining acceptance criteria. Keep issues open while work remains. Record decisions/blockers there, skip repeated commit/status comments.

## API compatibility

Before `1.0.0`, breaking API changes that solve concrete problems need no separate approval. Explain problem/migration in PR; update affected callers, examples, tests and docs together. Avoid wrappers solely for backward compatibility.

Reassess compatibility and support commitment before releasing `1.0.0`. Published `0.y.z` breaks increment `y`; compatible changes increment `z`. Use [release process](docs/RELEASING.md).

## Checks

Run focused checks locally while you work. Record the base and head revisions, commands, results and gaps in the PR. Require independent review and passing [CI](.github/workflows/ci.yml) on the current head. Recheck the resulting tree when either revision changes. A new PR push cancels the older run. Skip local repeats of checks CI covers on the same revision.

Most PRs run all five checks. Regular prose edits confined to `AGENTS.md` and `CONTRIBUTING.md` can run Guidance instead. Base rules check the merge against both parents. Both paths check edited guides for malformed links, local file references and missing headings. New external links need a reviewed destination. Use inline Markdown links and ATX headings with leading # signs. Keep commands in inline code or fenced blocks. Changed commands and examples require full checks. Review factual claims and command syntax independently. Mixed changes, missing plans and uncertain history default to full checks. Manual checks and release candidates always run in full.

CI result verifies the named jobs and planned skips for the current attempt. Rerun the whole workflow after a partial attempt. Master derives the selection again and runs full checks unless the latest passing PR attempt proves the same plan, base, head and tree. The called workflow must identify the tested merge commit. Changes to dependencies, workflows or selection rules always require fresh checks.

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

Compare failures against baseline; report skipped checks, blockers, new failures. Compilation proves no runtime behavior.

Reuse passed evidence only for identical revision(s) and conditions. Record inputs, environment, flags, check version, nonzero selection and result records. Failure, missing evidence, changed inputs or a new combination of changes invalidates reuse; rerun affected checks. Required verification and CI remain mandatory.

## Review

Match review depth to caller risk, including automated PRs. For small docs fixes, check accuracy/repetition. Trace PR claims to diff/evidence. Verify tests catch caller failure and CI ran relevant cases. Flag coverage gaps; omit repeated CI diagnostics.

Inspect `git diff <base>...<head>`, run `git diff --check <base>...<head>` using actual target and submitted tip. Check `git status --short` for work outside diff. During edits, use `git diff --check HEAD` for tracked work.

Check related issues and PRs across affected repositories. Judge the need to rebase by how incoming changes affect the PR. Preserve independently useful commits. Consult history when intent is unclear. Report an existing defect if the change exposes or worsens it.

Trace changed lifecycles through [cancellation and cleanup](docs/TESTING.md#behavior-across-implementations). At trust boundaries, check malformed input, verification before use, permissions and secret exposure. For new crates, features, build tools or services, check necessity, privileges and deployment costs on affected targets.

Keep existing caller tests independent of replacements. Flag removed coverage, weaker assertions, regenerated snapshots, changed benchmark inputs or baselines, and check exceptions in the PR. Show old and new results on the same input. Require independent review of material changed expectations, weakened safeguards and check exceptions before merge. Never auto-refresh expectations to make failures pass or waive required verification or CI. An intentional API break remains allowed under [API compatibility](#api-compatibility). Preserve its behavioral checks through the migration.

Make one simplification pass over the whole PR. Prefer a fresh reviewer. Give the reviewer the outcome, affected callers and one failure worth trying. Can the existing API suffice? Does each rule have one owner? Remove redundancy while preserving validation and distinct contracts. Recheck affected behavior after edits.

### Findings and follow-up

Lead with the highest impact. Distinguish **blockers**, **follow-ups** and **questions**. For each, identify the affected caller, consequence and evidence, then suggest the smallest fix or check that would resolve it. Use full commit SHA permalinks for durable findings, external code and historical comparisons. Keep private evidence in its owning repository.

On re-review, lead with changes since the reviewed commit. Revisit prior findings and affected interactions. After a rebase, check incoming fixes, callbacks and tests against the final diff. Repeat affected checks on the new tip.

End with **merge** when ready, **merge with follow-ups** for nonblocking work, **request changes** for confirmed blockers or **blocked pending evidence** when required checks or review are missing. Name any outstanding work.

## Documentation ownership

One owner per subject: agent instructions in [AGENTS.md](AGENTS.md), contribution policy here, Rust conventions in [STYLE.md](STYLE.md). Public docs in `docs/`; README owns overview/entry points. Update owning docs with implementation changes. Distinguish implemented behavior, agreed direction, open policy. Preserve source references.

Keep temporary audits, research artifacts, patches, handoff instructions outside repo.

## Preparing a release

Check version/compatibility impact, package metadata, license files, changelog, public docs/examples. Inspect `cargo package --locked --list` for missing files and accidental inclusions. Build/test packaged crate; run relevant release checks and review CI for claimed targets. Report unverified targets/blockers before publishing.

Use [release process](docs/RELEASING.md) for candidate and publication workflows.
