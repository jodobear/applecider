# Contributing to Applecider

Preserve the history, attribution and license of [hzrd149's project](https://github.com/hzrd149/rustic-applesauce). File Applecider issues and PRs here.

## Issues

Search existing issues and PRs first.

| Change | Where to start |
|---|---|
| Self-contained fix, test, cleanup or docs | Open a PR |
| Feature, architecture change, bug investigation or follow-up | Open an issue in the repo that owns the fix |
| Several PRs | Use one tracking issue |

Include the affected caller, revisions, minimal reproduction, expected and actual results, cleanup and acceptance criteria. If issues are disabled, report the follow-up without changing settings.

## Cross-project coordination

Task authorization covers necessary reports, technical comments, cross-links and scoped PRs across [Applecider](https://github.com/jodobear/applecider), [Kili](https://github.com/jodobear/kili), [Pipsqueak](https://github.com/jodobear/pipsqueak) and [Komori](https://github.com/jodobear/komori).

- Coordinate with each repo's owner. Open another issue only for a distinct action.
- Link the fix and consumer results on the owning issue. Close when acceptance criteria pass.
- Push scoped PRs. Complete authorized merges after independent review and required checks on the current head. Verify the merged tree and affected consumers.
- Inspect outgoing text, patches, attachments and metadata. Keep credentials, local setup and private evidence out of publications.

Third-party submissions, tags, releases, public network trials and permission changes require separate approval. Resolve blocked approvals before proceeding.

## Upstream contributions

Search [existing reports](docs/UPSTREAM.md) and upstream issues. Reproduce on current upstream with a passing control. Follow maintainer policy, link the report and verify the released fix. Record intentional differences in the [field guide](docs/NOSTR-FIELD-GUIDE.md).

## PR scope

Reproduce the failure or identify the inaccurate claim. Keep each [change](docs/PRODUCT.md#incremental-delivery) independently reversible, with tests and docs. Follow [Rust style](STYLE.md).

## PR format

Use a Conventional Commit title, e.g. `fix(relay): preserve cancellation cleanup`. Aim for 3–5 bullets in the [PR template](.github/pull_request_template.md). Always include the reason and verification.

### Evidence and links

- Use `Refs #42` for partial work. Use `Closes #42` only when merging completes the issue.
- Record decisions and blockers on the issue. Link or collapse long evidence.
- Embed relevant diagrams and charts as Mermaid or hosted images. Label units, revision, sample and uncertainty. Separate later reruns.

## API compatibility

Before `1.0.0`, breaking changes that solve a caller problem need no separate approval. Explain the migration. Update callers, examples, tests and docs together. Avoid compatibility-only wrappers.

Published `0.y.z` releases increment `y` for breaks or `z` for compatible changes. Reassess support before `1.0.0`.

## Checks

Run focused checks locally. Record base and head commits, commands, results, baseline differences and skips. Apply every relevant row. See [Testing](docs/TESTING.md).

| Change | Required checks |
|---|---|
| Prose | Verify claims, paths, links and commands. Compile changed Rust examples. Prose alone needs no Rust build |
| Behavior | Show failure then success. Run focused and full [behavior checks](docs/TESTING.md#executable-behavior) and [`dev/check`](dev/check). Verify test counts. Commit generated proptest regressions |
| Port or replacement | Define acceptance first. Check [semantics](docs/TESTING.md#behavior-across-implementations) and update [coverage](docs/NOSTR-FIELD-GUIDE.md#applesauce-capabilities) |
| Affected logic or high risk | [Mutation checks](docs/TESTING.md#mutation-selection) including indirect changes, additions and deletions. Always cover store and client behavior |
| Application impact, including shared SDK changes | [Downstream replay](docs/TESTING.md#downstream-replay) before merge |
| Public API or rustdoc | Doctests and warning-free docs via [`dev/check`](dev/check). Compile README snippets outside doctests separately |
| Dependencies, features or platforms | Inspect manifest and lockfile changes. Run `cargo tree --locked -e features`. Build affected targets and report runtime coverage |
| Performance | Repeat the same release workload on one machine. Report before and after timings, variability and measurement limits |

### CI

Require independent review and passing [CI](.github/workflows/ci.yml) on the current head. Recheck after base or head changes. Rerun partial workflows in full.

| Run | Rule |
|---|---|
| Guidance | Coordination prose in [AGENTS.md](AGENTS.md) and this guide, plus edits to [listed Markdown pages](dev/passed-pr). Check local links and anchors without building products or running commands from documentation |
| Full checks | Mixed changes, Rust example edits, release notes, unlisted files, dependencies, workflows, selection rules and uncertain scope. Manual product checks and release candidates always run in full |
| Reuse | Identical revisions, inputs, environment, flags, tool versions and test selection. Keep passing records. On `master`, match the PR plan, base, head and tree |
| [Lean pilot](docs/LEAN.md#first-pilot) | Advisory, manual |

For a full documentation check, choose **Actions → Check all documentation → Run workflow**
and select the branch. Or run `dev/passed-pr docs` locally on the committed revision.
Both check inline local links and anchors across Markdown pages without building the SDK.

## Review

Run `git diff --check HEAD` during edits. For review, inspect `git status --short`, `git diff <base>...<head>` and `git diff --check <base>...<head>`.

- Trace affected callers through cancellation and cleanup. Check related issues, incoming changes and defects exposed by the diff.
- Check malformed input, verification, permissions, secret exposure and dependency costs.
- Confirm regression tests ran in CI. Compare changed expectations, snapshots and benchmarks on identical inputs. Require independent review of material changes, lost coverage, weaker safeguards and exceptions. Never waive required checks or refresh expectations just to pass.
- Prefer a fresh reviewer for simplification. Preserve independent caller tests. Recheck after edits and rebases.

### Findings and follow-up

Rank blockers, follow-ups and questions by impact. Include caller, consequence, evidence and smallest fix. Use full-SHA permalinks. On re-review, start with changes since the reviewed commit and revisit prior findings. End with a verdict.

| Verdict | Condition |
|---|---|
| Merge | Ready |
| Merge with follow-ups | Only nonblocking work remains |
| Request changes | Confirmed blockers |
| Blocked pending evidence | Missing checks or review. Name outstanding work |

## Documentation ownership

[README](README.md) for entry points, [guides](docs/README.md) for details. Cite sources and distinguish plans from shipped behavior. Keep temporary audits, patches and handoffs outside the repo.

## Preparing a release

Follow the [release process](docs/RELEASING.md). Check compatibility, metadata, licenses, changelog and examples. Inspect `cargo package --locked --list`, test the packaged crate and verify CI for claimed targets. Report blockers and unverified targets before publishing.
