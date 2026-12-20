# Application roadmap and local task selection

Direction, not shipped app support. [Product](PRODUCT.md), [application cases](APPLICATIONS.md) and [read experiments](READ-EXPERIMENTS.md) own behavior and boundaries.

[backlog.json](backlog.json) owns task IDs, dependencies, ownership and closure evidence. Array order breaks ties. D1, D2 and D3 have no dependencies and disjoint ownership. E waits for all three. E5 follows E. F and H become independently eligible after E5; G requires F, I requires H. Selection grants no permission; future features remain paused until direction after E5 report. Independent tasks may run concurrently in separate checkouts. Ownership uses repository-prefixed relative paths; directory prefixes overlap descendants. Components allow ASCII letters, digits, `_`, `-` and `.`; `.` and `..` components, empty components and repeated slashes fail validation. One trailing slash marks a directory. `repo/path` and `repo/path/` share ownership and cannot appear twice in one task. Paths are case-sensitive. These are declared scopes, not filesystem enforcement. Expand scope before editing outside it. Shared library fixes need their own scoped task and regression.

| Task | Caller outcome | Closure evidence |
|---|---|---|
| D1 | Agent validates backlog, picks eligible work, resumes durable claim | Selector tests, malformed-state and concurrent-claim checks, docs links, reviewed local revision |
| D2 | Paired samples produce reproducible scoreboard | Baseline revision, input identity, verification mode, workload, pair order/count, ratios and variability. Show misses and wins. Separate warm reads from end-to-end delivery |
| D3 | Public SDK consumer replays deterministically | Fixed public protocol and seed, hidden evaluator kept outside builder context, saved failing inputs, manual repairs. Fresh agent uses public docs only |
| E | External headless timeline stays usable | Cached first render, forged cache rejection, live updates during profile refresh, timeout beside partial success, changing-cap gap and repair, reconnect, bounded slow reader, clean close. Paired live metrics |
| E5 | Executable application acceptance and pinned parity, [#90](https://github.com/jodobear/rustic-applesauce/issues/90) | [Behavior command](TESTING.md#executable-behavior), independent acceptance/drift checks, visible deviations/gaps, selector ordering and safe recovery; reviewed integrated evidence report before resuming F |
| F | Scripts and agents use nak-style CLI | Machine-readable results, help and exit codes, deterministic dev relay, finite/live reads, publication rejection versus unknown, offline replay. CLI and dev relay in separate repos |
| G | Host executes durable authorized scheduled publication | Exact signed event or distinct sign-later mode, explicit destinations/deadline policy, exclusive claims, durable attempt before send, permission recheck. Crash before send and after acceptance, mixed destination outcomes, unknown requires explicit retry authorization |
| H | Two headless Uzel grants stay isolated | Separate scoped handles, R1/R2 cache and diagnostic isolation, revoke in flight, discard queued/late old-grant delivery, reopen, sibling continues, eviction/rank-history cases. Separate Uzel repo |
| I | Ghostty TUI and Debian/KDE Uzel host use public SDK | TUI in E's timeline repo; Uzel native-host work in H's Uzel repo. Preserve feed while closing thread, host suspend/reconnect/close, target build plus runtime evidence. Advertise only exercised capabilities |

## Oozel delivery order

Oozel is the working name for Uzel. Retain the selector IDs and `uzel/` ownership. Use the [caller contract](APPLICATIONS.md#headless-uzel) when evaluating SDK changes. Preserve the H and I evidence requirements above. Check existing results before scheduling more work.

In the Oozel checkout, start with `docs/DELIVERY.md` and its linked replay inventory. For each H and I requirement, record which layer ran, what the observer saw and what remains untested. A checker rejecting a fabricated trace proves the checker works. Only an observed run can establish host behavior.

| Gate | Evidence to preserve | Next observation |
|---|---|---|
| H, restricted reads | Separate sources, cached profiles, diagnostics and rank history. Reopen a revoked grant with no inherited state. | Expire A during a signed burst with queued input and a held result. Reject both even after fresh approval. B must retain its own state and make progress. Distinguish approval expiry from a read timeout. |
| H, retention | Keep the single-author refusal and eviction cases. | Check eviction and forgotten ranks across authors separately. The [SDK profile control](APPLICATIONS.md#headless-uzel) cannot establish host behavior after a drop. |
| I, desktop | Keep the scripted Qt panels as a lifecycle baseline. Exercise Ghostty feed continuity independently. | On Debian/KDE Wayland, observe expiry, suspend, reconnect and close under load. Verify the visible decision, sibling progress and child cleanup. Distinguish a host suspend command from OS sleep. Record other compositors separately. |

After those host checks, the application plan continues outside the current selector. These steps add no release claim or authorization to resume paused work.

1. **Web trial.** Freeze the pinned launch cases before choosing an engine. Start with a signed kind-35129 manifest and one local HTML artifact requiring no domains. A changed byte must prevent execution. Require independent evidence for source and port binding, denied I/O, isolated browser state and cleanup. If no engine qualifies, keep the scripted host.
2. **Developer workflow.** Run an existing compatible build unchanged. Show its identity and available domains in trusted native controls. Retire the old document before verifying a reload. A failed reload leaves no live grant. Check close and clean reopen. Compare only shared behavior with the selected Paja mode. Test optional shell readiness separately.
3. **Host read.** Exercise an approved profile read against a controlled relay and refuse an unapproved destination before I/O. This does not expose a web domain. Add domains individually as callers require them. Defer a service until a detached client needs one and execution placement, authentication and disconnect policy have independent tests.

## Behavioral and measurement gates

Use [executable behavior](TESTING.md#executable-behavior) for independent acceptance, pinned TS observations, intentional deviations, gap discovery and replay. Phase E.5 adds this permanent gate after E. Preserve delivered early F work and its prior milestones; it does not establish completion of remaining F acceptance. Report E5 integrated checks and independent review before any decision to resume F. Completing selector evidence alone grants no automatic resumption authority.

For E, name dense/sparse live-feed workloads at 512, 8,192 and 65,536 retained events, including ties, duplicate sources, bursts and slow readers. Target 100× over pinned TS on comparable work. Report p95 visible-update latency, queue delay, verified events/second, peak bytes, requests and verification counts separately. Match signed inputs, verification, retention and delivered results. Preserve both JS and full-WASM verification baselines. Local warm-query wins do not prove live-feed speed. D2 reports existing samples; it does not manufacture end-to-end evidence.

Use [consumer trial rules](TESTING.md#fresh-consumer-trial) for fresh trials versus replay and evidence.

Use selective proof checks only when a change touches a covered rule or dependency. Read [Lean plan](LEAN.md) first; preserve counterexamples and report theorem gaps. A selector or app test does not establish formal verification. Native and change-specific checks remain required by [contributing](../CONTRIBUTING.md#checks).

## Local command

Requires Python 3.10+ and Unix `fcntl.flock`, tested locally on Linux. No daemon, scheduler, retry loop or agent runtime. From checkout root:

```sh
dev/next-task --help
dev/next-task validate
dev/next-task next
# All cooperating checkouts/executors must use the same external state file.
STATE="$HOME/.local/state/applecider/tasks.json"
dev/next-task --state "$STATE" claim --owner timeline-worker
# Restart with the same owner ID. Existing claim returns resumed=true.
dev/next-task --state "$STATE" claim --owner timeline-worker
# Set REVIEWED_REVISION and EVIDENCE_REFERENCE after task checks/review:
dev/next-task --state "$STATE" complete --owner timeline-worker --task D1 \
  --revision "$REVIEWED_REVISION" --check 'selector tests passed' \
  --artifact "$EVIDENCE_REFERENCE"
python3 dev/test-next-task.py
```

Default state is `$XDG_STATE_HOME/applecider/tasks.json`, or `$HOME/.local/state/applecider/tasks.json`. Use an absolute path outside source checkout. State and sibling `.lock` file contain machine-local claims/evidence, never tracked source. Explicit `--backlog` accepts a revised backlog for validation or tests. JSON stdout reports command result; errors use stderr and exit 2. Success exits 0. `next` returns `task: null` when blocked or finished. `claim` returns existing owner claim first, otherwise first eligible task, otherwise null. `next` only previews; never dispatch from it.

One stable owner ID per logical worker. A resumed claim means reconcile existing work, never launch a second executor. T3 owns executor lifetime, retries and PR watches. Concurrent invocations serialize on the shared state lock; disjoint owners can claim disjoint tasks. No automatic expiration or stealing. After an abandoned executor stops, resume its owner. There is deliberately no automatic release command. Distinct state files or hosts do not coordinate.

Validation rejects duplicate JSON keys/task IDs/dependencies/owners, missing dependencies, cycles, malformed status/evidence, unknown task state, incomplete prerequisites and overlapping active ownership. State writes replace atomically and fsync file/directory; process death releases lock. Missing state means new backlog; malformed existing state fails without resetting it. Do not delete state or lock files while workers run. State v3 stores one full `backlog` object, including task order, alongside `tasks` records. Backlog stays v1. First persisted claim binds state to that backlog. Every command checks binding before validation results, selection, resume, claims or completion. Changes to any task fail, including unclaimed tasks, added/removed tasks and reordered arrays. JSON whitespace and object key order do not affect binding. Mismatch exits 2 without changing state. Completed evidence remains bound to original backlog. No per-record definition copies.

`complete` requires matching owner plus revision, check descriptions and artifact references. These are recorded assertions for review, not automatic verification of test results or remote review. Preserve full evidence outside source; public summaries omit machine paths, credentials and private app details. Parent records review/CI/merge revisions before phase closure. D1 alone does not close Phase D.

## Restart and state recovery

Unchanged backlog plus same state and owner resumes the claim. Keep all workers on the same backlog revision and state path. Different IDs cannot reuse existing evidence automatically.

State v1 lacks task definitions. State v2 binds only recorded tasks, leaving unclaimed tasks and task order unchecked. Selector rejects both versions unchanged, even when empty. No automatic upgrade can prove which full backlog every worker used. For old state, changed backlog or abandoned work:

1. Stop every worker using this state. Preserve state, each worker's pinned backlog revision and evidence outside source. Keep stable `.lock` file in place.
2. For v3 mismatch, restore matching full backlog to resume existing work. Intended edits to unclaimed tasks or task order also require reconciliation. Changed tasks and transitive dependents require evidence revalidation, including wording-only edits. Preserve unrelated done records and valid claims unchanged. New unrelated work needs new task ID.
3. For v1/v2 migration, recover full original backlog, including unclaimed definitions and task order, from pinned revisions. For v2, compare each stored `definition` with recovered task. Resolve differences between workers before accepting any completion credit. If history cannot establish compatible definitions, archive old state/evidence, requeue unresolved work and affected dependents, transfer no unverified completion credit.
4. Prepare reconciled state in separate external file. Set `version` to `3`, put reviewed full backlog object under `backlog`, preserve verified owner/evidence fields under `tasks`, remove per-record `definition` fields. Never relabel existing evidence by copying current backlog over old history. Run `dev/next-task --backlog /absolute/backlog.json --state /absolute/reconciled.json validate`. Resolve every error before replacing shared state while workers remain stopped. Restart workers against reconciled backlog and common state path.

Manual reconciliation is an operator decision. Validation checks declared consistency, not evidence truth or executor shutdown. Archive original records before any manual reset.

### Selective Phase E.5 reconciliation

Use recovery steps above. D3's closure wording edit requires explicit D3 and dependent E evidence validation before retaining completion credit.

Concrete example: original state has D1/D2/D3/E done and F claimed. Archive F owner, work and early milestones; pause claim. Validate D3 and E evidence against revised closure. If valid, keep their exact records plus unchanged D1/D2 records in separate v3 file bound to reviewed new backlog; leave E5/F absent. Validate prepared file as above, then run `next`, expecting E5. Old state still rejects changed backlog without modification.

Preserve delivered early F milestones. After E5 integrated checks and independent review, report before any decision to resume future features.
