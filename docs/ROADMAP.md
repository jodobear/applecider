# Application roadmap and local task selection

Direction, not shipped app support. [Product](PRODUCT.md), [application cases](APPLICATIONS.md) and [read experiments](READ-EXPERIMENTS.md) own behavior and boundaries.

[backlog.json](backlog.json) owns task IDs, dependencies, ownership and closure evidence. Array order breaks ties. D1, D2 and D3 have no dependencies and disjoint ownership. E waits for all three. E5 follows E. F and I become independently eligible after E5. G requires F. Selection grants no permission; future features remain paused until direction after E5 report. Independent tasks may run concurrently in separate checkouts. Ownership uses repository-prefixed relative paths; directory prefixes overlap descendants. Components allow ASCII letters, digits, `_`, `-` and `.`; `.` and `..` components, empty components and repeated slashes fail validation. One trailing slash marks a directory. `repo/path` and `repo/path/` share ownership and cannot appear twice in one task. Paths are case-sensitive. These are declared scopes, not filesystem enforcement. Expand scope before editing outside it. Shared library fixes need their own scoped task and regression.

| Task | Caller outcome | Closure evidence |
|---|---|---|
| D1 | Agent validates backlog, picks eligible work, resumes durable claim | Selector tests, malformed-state and concurrent-claim checks, docs links, reviewed local revision |
| D2 | Paired samples produce reproducible scoreboard | Baseline revision, input identity, verification mode, workload, pair order/count, ratios and variability. Show misses and wins. Separate warm reads from end-to-end delivery |
| D3 | Public SDK consumer replays deterministically | Fixed public protocol and seed, hidden evaluator kept outside builder context, saved failing inputs, manual repairs. Fresh agent uses public docs only |
| E | External headless timeline stays usable | Cached first render, forged cache rejection, live updates during profile refresh, timeout beside partial success, changing-cap gap and repair, reconnect, bounded slow reader, clean close. Paired live metrics |
| E5 | Executable application acceptance and pinned parity, [#90](https://github.com/jodobear/rustic-applesauce/issues/90) | [Behavior command](TESTING.md#executable-behavior), independent acceptance/drift checks, visible deviations/gaps, selector ordering and safe recovery; reviewed integrated evidence report before resuming F |
| F | Scripts and agents use nak-style CLI | Machine-readable results, help and exit codes, deterministic dev relay, finite/live reads, publication rejection versus unknown, offline replay. Run Kili client and relay as separate processes of one binary |
| G | Host executes durable authorized scheduled publication | Exact signed event or distinct sign-later mode, explicit destinations/deadline policy, exclusive claims, durable attempt before send, permission recheck. Crash before send and after acceptance, mixed destination outcomes, unknown requires explicit retry authorization |
| I | Ghostty TUI in the Pipsqueak repository | Build for the target. Observe feed continuity across thread close and reconnect, then restore the terminal. Document only exercised platforms. |

## Next Applecider work

Use the selector for prerequisite evidence. Check merged work before assigning a task. The list below guides planning and grants no implementation authority.

1. Validate a reachable SDK candidate in Kili (client and scripted relay) and Pipsqueak. Reuse [paired replay](TESTING.md#downstream-replay), then check the actual Git pins, lockfiles and active documentation in separate consumer changes. Preserve historical measurement revisions.
2. Reconcile [ingestion #16](https://github.com/jodobear/rustic-applesauce/issues/16), [relay follow-ups #27](https://github.com/jodobear/rustic-applesauce/issues/27) and [discovery #50](https://github.com/jodobear/rustic-applesauce/issues/50) against current tests. Verify the dependency update window in #16. Check the existing [backfill](../tests/relay_replies/backfill.rs) and [group lag](../tests/pool_group.rs) cases before adding work. For #50 start with a caller using retained profile versions. Keep relay candidates separate from sightings of the winning event.
3. Exercise ordered delivery under slow readers. Compare a latest-view consumer with an ordered consumer. Require explicit lag, recovery from a bounded snapshot and a visible unresolved interval when history is unavailable. Never infer missing event counts from skipped snapshots.
4. Replay a real external signing adapter against cancellation, competing jobs and process restart. Observe child cleanup, sibling progress and no automatic retry of uncertain writes. Keep public CLI networking a separate policy decision.
5. Reassess SDK usability with a fresh consumer and reproduce remaining live-feed measurement gaps before optimizing. Prepare a new [candidate](RELEASING.md) only for a reviewed revision. Publication needs separate authority.

## Independent consumers

Applecider owns library and SDK behavior. [Consumer feedback](APPLICATIONS.md#independent-consumers) can trigger an SDK regression or a paired replay. Each independent project schedules its own work.

For selector state from before the split, follow [state recovery](#restart-and-state-recovery). Archive the former H records without transferring completion credit. Revalidate E5 and its dependents F, G and I. Only Pipsqueak evidence applies to I. The old grant and combined desktop inventory entries are retired. Use `required-timeline-lifecycle` for terminal checks. Historical behavior phases, including the readonly signer fixture, do not allocate work.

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

### Kili ownership change

Kili now owns both CLI and scripted relay work. Before reusing state with
separate CLI and relay paths, follow the recovery steps above. Revalidate E5
and its dependents F, G and I before carrying over completion evidence.

### Selective Phase E.5 reconciliation

Use recovery steps above. D3's closure wording edit requires explicit D3 and dependent E evidence validation before retaining completion credit.

Concrete example: original state has D1/D2/D3/E done and F claimed. Archive F owner, work and early milestones; pause claim. Validate D3 and E evidence against revised closure. If valid, keep their exact records plus unchanged D1/D2 records in separate v3 file bound to reviewed new backlog; leave E5/F absent. Validate prepared file as above, then run `next`, expecting E5. Old state still rejects changed backlog without modification.

Preserve delivered early F milestones. After E5 integrated checks and independent review, report before any decision to resume future features.
