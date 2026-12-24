# Testing

[Contributing](../CONTRIBUTING.md#checks) defines required checks, including when to run cargo-mutants and what to do with proptest failures.

## Executable behavior

Start from application use. Before implementation, define independently reviewable acceptance through public interfaces. Keep small deterministic happy and negative end-to-end cases. Assert returned results, errors, observable effects and cleanup, including callbacks after cancellation and sibling progress. Unit tests support this contract; compilation alone cannot establish it. Clients may link directly to this section.

Separate three claims: observed TypeScript behavior, intended Rust/application behavior, and evidence that implementation meets that intent. Pin real Applesauce at `6642bf3925e5cfdfd4e17174c094609c3f6d2517`; record package, source and input with each observation. TS quirks need not become Rust requirements. Name each deliberate deviation and reason. Add Rust ownership, resource, platform and application requirements explicitly. Keep architecture free within observable acceptance.

Use the [capability inventory](NOSTR-FIELD-GUIDE.md#applesauce-capabilities) to discover missing paths. Unsupported behavior remains a visible gap, never a passing parity case. Follow [incremental delivery](PRODUCT.md#incremental-delivery) when choosing which gap to close.

### Commands and registry

Use Python 3 and Git. Run `--list` in the checkout to find an ID and see what its replay runs.

```sh
dev/behavior/check --list
dev/behavior/check --gaps
dev/behavior/check --case request-deadline
dev/behavior/check --json
```

`--case` selects one exact ID. Blank or unknown IDs fail. Omit it for the full selection. `--list` and `--gaps` run no tests. Both accept `--case`. The gaps filter includes Rust gaps, pending requirements, external cases and exclusions. Other known IDs yield an empty list and exit zero.

- `dev/behavior/requirements.json` names exact native Cargo tests and gives replay guidance for other cases. Native replay uses Cargo and skips Node and reference validation. Most [profile process cases](#profile-cli-processes) need loopback access. `app-ctrl-c` also requires Unix and an external `kill`. `required-persistent-store` exercises a [local Unix checkpoint](ARCHITECTURE.md#local-restart-checkpoints) on a filesystem with hard links and directory sync.
- `external` means the owning application runs the acceptance test. Follow its `next` guidance and record the exact client and SDK revisions with the result. Individual replay of external, pending or excluded IDs exits 1 without launching tests. The SDK runner never launches those clients or imports their results.
- `dev/behavior/reference/cases.json` holds literal `ts` expectations and, for parity and deviation, `rust` expectations. Selecting one reference result runs the entire TS reference suite. Parity and deviation also run every paired Rust case through Cargo. Another case can therefore fail the replay. A gap can exit zero with TS evidence alone.

TS execution needs Bash, Node 26, npm, tar and sha256sum. For the source archive, use curl or set `APPLESAUCE_ARCHIVE` to an absolute cached path. The runner checks the pinned digest and installs locked npm dependencies with install scripts disabled. A populated npm cache supports `npm_config_offline=true`.

Add `--json` to any mode. `commands` records attempts and log paths. Package counts compare reported TS observations with named cases in the loaded catalogue. `next_gaps` lists Rust gaps and pending requirements. When `reference_loaded` is false, package lists are empty and only requirements contribute to `next_gaps`. Only `passed` rows count as passes. Check [downstream replay](#downstream-replay) for application acceptance.

Optional `dev/behavior/reference/run --upstream-core` runs pinned upstream core self-tests only, without Rust parity evidence. [upstream-core.mjs](../dev/behavior/reference/upstream-core.mjs) owns the six observer-spy dependency exclusions and exact source/selection/result checks.

`dev/behavior/reference/inventory.json` pins package name/main/exports metadata. Metadata checks establish no runtime coverage and cannot detect new named exports inside existing modules. Named cases exercise selected core, common, content, relay and signers behavior. Other packages and unlisted exports remain untested. Gap rows describe missing Rust adapters, not absence of all Rust watches or reactive behavior. The pinned wallet-connect manifest has `dist/types.js` and `dist/types.d.ts` exports without `src/types.ts`; checker preserves this known anomaly and rejects new missing entrypoints.

Use these field-guide owners when extending inventory:

| Case family | Behavioral questions |
|---|---|
| Filter matching and timeline order | [Matching versus paging](NOSTR-FIELD-GUIDE.md#7-matching-differs-from-page-selection), [same-second ties](NOSTR-FIELD-GUIDE.md#3-same-second-edits-need-tie-break) |
| Signed store input and duplicate source evidence | [Verify duplicates](NOSTR-FIELD-GUIDE.md#2-verify-before-accepting-duplicates), [admission versus verification](NOSTR-FIELD-GUIDE.md#33-admission-differs-from-verification) |
| Profile models, subscriptions and cleanup | [Watch startup](NOSTR-FIELD-GUIDE.md#6-watch-startup-needs-revision-boundary), [whole-answer replay](NOSTR-FIELD-GUIDE.md#30-replay-whole-answer), [callback replacement](NOSTR-FIELD-GUIDE.md#28-terminal-callback-can-install-replacement) |
| Factories, readonly signers and content helpers | [Signer result](NOSTR-FIELD-GUIDE.md#34-signer-must-return-intended-draft), [media metadata](NOSTR-FIELD-GUIDE.md#38-join-media-metadata-by-url) |
| Relay counts and abort observables | [Recovery boundaries](NOSTR-FIELD-GUIDE.md#12-reconciliation-differs-from-bodycount-recovery), [demand lifetime](NOSTR-FIELD-GUIDE.md#41-old-idle-timer-must-not-close-new-demand) |

After inspecting a deliberate catalogue diff, compute its matching digest locally to verify final head. Commit catalogue and digest together; both require [independent review before merge](../CONTRIBUTING.md#review). Seals detect edits, not correctness. Digest-only method from repo root:

```sh
sha256sum dev/behavior/reference/cases.json | cut -d ' ' -f 1 > dev/behavior/reference.sha256
sha256sum dev/behavior/requirements.json | cut -d ' ' -f 1 > dev/behavior/requirements.sha256
```

Update only the seal for the deliberately changed catalogue. Never reseal drift to make checks green.

To extend coverage, choose a missing application behavior from inventory, assign stable ID, pin its source, then observe TS independently. For example, add a cancellation case: two consumers share demand, one stops, sibling still receives its event, final stop releases demand, late callback stays silent. Record the TS observation under `ts`; write independently reviewed Rust/application acceptance under `rust`. Mark parity only when both contracts agree. Mark a deliberate different cleanup contract as deviation with named reason. If Rust cannot exercise it yet, register gap without `rust`. Add deterministic input, nearest negative control and actual public-interface execution before changing gap status.

Test drift in a disposable copy: change one supported case's expected result while leaving input and execution unchanged. Do not reseal. Run raw producer `dev/behavior/reference/run` for a TS expectation, or `cargo test --locked --test behavior_reference -- --nocapture` for Rust, bypassing central seal guard. Require failure naming changed case; inspect and retain its log. Restore exact bytes, then rerun. Also verify changed actual output fails against untouched expectations. Never copy expectations into actual output.

### Agent loop and completion

Inspect inventory and gaps before choosing work. Preserve failing input, fix behavior owner, replay that ID plus nearest positive control, then run full behavior command and every applicable [required check](../CONTRIBUTING.md#checks). Inspect effects and teardown as well as output. Record exact revisions, commands, actual selections and remaining unsupported cases under existing [evidence rules](../CONTRIBUTING.md#evidence-and-links). Focused replay does not replace full appropriate verification.

Follow [review rules](../CONTRIBUTING.md#review) for acceptance, expectation changes and check exceptions. A named deviation needs intent and old/new evidence. Gaps create follow-up, not authority for unrelated features.

## Mutation selection

Select affected rules by caller risk, including indirect dependencies, new files and behavior removed by deletion. Inspect `cargo mutants --list --file PATH` output before execution. `cargo mutants --list --in-diff PATCH` accepts a diff file but may miss changed branches or deleted logic; nonzero count alone proves no coverage of the risk. Run selected mutations with `cargo mutants --file PATH` or narrower verified flags. Keep selection, outcomes and surviving relevant mutants as evidence.

If generated mutations miss the changed rule, require a specific red/green regression or a documented hand mutation in a disposable copy. Show failure with the fault, success without it. For observer shutdown, constructor replacements cannot establish that a changed select branch ends under continuous input. Exercise that branch directly. Empty or inadequate selection never waives checks.

## Behavior across implementations

For a port, replacement or host change, pick the applicable cases below. Compare caller results and side effects against the pinned source or last working revision. Keep a deterministic fixture and nearby passing control for every confirmed regression. Record intentional differences in the [capability inventory](NOSTR-FIELD-GUIDE.md#applesauce-capabilities).

| Risk | Probe |
|---|---|
| Numeric conversion | Feed raw JSON for `kind`, `created_at` and filter `limit`. Compare `1`, `1.0`, fractions, negatives, field bounds, 2^53 and 2^53+1. Check rejection or exact round-trip before JS rounding. Exercise 32-bit WASM and native `usize` limits. |
| Defaults | Separate absent, `null`, empty string, empty list and zero. Check empty content, empty tag values, `#e: []`, `until=0` and `limit=0`. JS `||` can replace values that Rust `unwrap_or` preserves. |
| Event bytes | Compare escaping, Unicode, duplicate fields, computed ID and signature outcome through import and relay decoding. See [lesson 47](NOSTR-FIELD-GUIDE.md#47-id-serialization-follows-the-verifiers-escaping). |
| Ordering | Permute same-second events, duplicates across relays and page caps. Check IDs, source evidence and remaining gaps. |
| Ambient inputs | Pin clock, time zone and environment. Change them across a wait. Specify when the operation captures each value. |
| Cancellation and cleanup | Pair admission with release and state changes with stopping in-flight work. Cancel before and after admission, drop one reader then the last, reconnect and inject late frames. Check sibling progress, CLOSE, queued callbacks and driver shutdown. |
| Host responsiveness | During a verification burst, measure timer, input and cancellation delays on the async executor or browser main thread. A native pass cannot establish browser responsiveness. |
| Missing behavior | Trace each public entry point through I/O, callbacks, errors and completion. Replay existing caller tests unchanged and account for omitted behavior explicitly. |

## Tool checks and task measurements

Run `dev/check tools` to validate the checked-in behavior inventory before
running the offline Git, Cargo and process fixtures. The native workflow runs
this same command.
Use `dev/agent-work run controls -- dev/check tools` for an isolated run.
The behavior runner retains its logs under `APPLECIDER_EVIDENCE_DIR` when set.
Cancelling the runner also stops its active test group.

For a measurement study, choose a cohort before work begins. Keep the task
definition, acceptance check and follow-up interval fixed. Include failed
assignments. One task gets one stable ID within its project, even across
retries. A fresh trial and a fixed-source replay belong in separate cohorts.
Keep a dedicated private directory outside every checkout. From the SDK:

```sh
dev/measure record "$RECORDS" applecider consumer-v1 trial-01 "$REVISION" "$EVIDENCE" \
  --first-pass no --tool-retries 1 --repeat yes --review-defects 0
dev/measure summary "$RECORDS"
```

Use `applecider`, `kili` or `timeline`. Record the full revision under test
and a reference to private evidence with the original input, first attempt,
later attempts and outcome. The recorder checks the reference format only.
Keep the raw records private. It refuses overwrites. Omit unknown fields.
The summary groups by project and cohort and reports observed denominators.

| Field | Count |
|---|---|
| `--first-pass` | Did the first submitted solution pass independent acceptance without a repair? A broken evaluator leaves this unknown. |
| `--repeat` | Did a documented failure recur? Cite the earlier instance and shared cause in evidence. |
| `--escaped` | Did a confirmed defect escape delivery within the agreed observation window? Leave unknown until observed. |
| `--tool-retries` | Extra runs caused by tooling failures. Exclude planned repetitions and product fixes. |
| `--review-defects` | Distinct confirmed defects first identified in review. |
| `--corrections` | Human interventions to correct implementation or procedure. Exclude scope changes. |
| `--wait-seconds` | Measured time queued for shared resources. Exclude execution time. |

Use `yes` or `no` for the first three fields. Use nonnegative integers for
the rest. Compare records with the planned task list before drawing conclusions.
If a known failure recurs, preserve a failing control at the shared tool.

## Downstream replay

Before merging a relevant SDK change, run the affected application's committed tests against both its normal pin and the reviewed SDK head. For independent consumers such as Koodu, coordinate with the maintainer through [one issue or PR](APPLICATIONS.md#independent-consumers). Koodu maintains its own `dev/check-sdk` and version checks. Use its documented commands separately from the replay helper below. Each consumer owns its runner and expectations. Keep private tests in a trusted local checkout or private CI. Never run unreviewed contributions with private sources or credentials.

Use the application's documented checks and `dev/check-sdk SDK_CHECKOUT FULL_SDK_SHA`. Verify Cargo selected the candidate, keep the app pin intact and fail empty selections. Record both revisions, counts, failures and skipped cases. Publish only non-sensitive summaries. A missing run stays unverified. For a planned break, preserve the before result and replay the reviewed caller migration against the candidate.

For a separate host or terminal driver, bind the executable to the tested source and SDK revision. Record which checks used each binary. A backend replay alone cannot establish window contents, keyboard interaction or process cleanup on a desktop.

For Kili or Pipsqueak, run [dev/downstream](../dev/downstream) from the SDK checkout root. Use Python 3.11+, Git, the app's toolchain, cached Cargo dependencies and loopback access. The CLI runner also requires a writable `$HOME/.cache/tmp`. Supply one trusted local app checkout, two reviewed full commit SHAs and a new private directory outside both checkouts.

```sh
dev/downstream "$APP_CHECKOUT" "$APP_SHA" "$SDK_SHA" "$OUT"
python3 -B dev/test-downstream.py
```

Kili replay covers both client and scripted relay. The helper also accepts
archived `applecider-cli`, `applecider-dev-relay` and `applecider-timeline` revisions
with their original runner identities. Pipsqueak still reports as `Timeline`.
Use the runner committed with each revision.

The first command uses disposable local clones and ignores uncommitted edits. It checks the app's manifest and lock against its local SDK pin, then runs the committed `dev/check-sdk` twice with Cargo offline. The app runner archives the pin or candidate and checks Cargo's path selection. If the SDK version changes, the candidate replay needs a temporary app commit with the matching dependency and lock entry. Same-version replays use the original app commit.

Kili can also replay an explicit `features = ["nip19"]` dependency. Use a Kili runner that preserves this feature during path substitution and emits the locked Cargo resolution as one `SDK_NIP19` line per run. Both replays must select `nip19` and share the locked `bech32` package between Kili and Applecider. Package IDs and dependency edges must agree with the lock. The two resolved graphs must match, including features, dependency kinds and targets, after accounting for the archive paths and intended SDK version change.

When the revision changes, inspect `pair.diff` after both runs pass. It updates only Cargo's SDK revision, source and version. Run `git apply --check "$OUT/pair.diff"` in the reviewed app checkout. Review `other_pin_files` in the summary for controls and active documentation that still name the old full SHA. Preserve historical references. Run the app's normal locked checks after applying any update. A replay alone cannot verify the final Git dependency or other dependency migrations.

Keep `summary.json`, `baseline.log` and `candidate.log` private. Require exit zero and a passed pair. Missing runs stay unverified. Wrong identities, failed or empty Rust suites, changed suite counts and logs reaching 8 MiB fail the pair. Each summary needs matching individual test names and outcomes, including ignored tests. Order within a suite can vary. Current runners print `SDK_SUITE NAME` before each suite. Older unlabelled logs use suite order. Incomplete or duplicate names fail. The report records each runner's elapsed milliseconds, including builds and host checks. This duration cannot establish application speed. Run other app acceptance checks separately. The second command tests the helper with temporary repositories offline.

## Concurrent reads

The native [WSS policy tests](../tests/tls_policy.rs) need loopback access and `openssl req` with `-addext` support. They generate a one-day certificate in memory. Run `cargo test --locked --test tls_policy` for approved delivery, redirect refusal and revocation before explicit reconnect.

Run `dev/check reads` for [SDK lifecycle tests](../tests/profile_trace/sdk.rs), the [history model](../src/sdk/history.rs) and [bounded snapshots](../tests/timeline.rs). It also checks index ranges and compares ordered IDs with the [independent retained-state model](../tests/store_convergence.rs). Each suite must pass at least one test. The command reports counts and the log directory. Use `dev/check` for the full native suite. Give independent checkouts distinct Cargo targets, including temporary mutation copies.

For integration, run [`dev/integrate`](../dev/integrate) from a clean checkout. It uses the local `origin/master` reference by default. Supply another local revision to pin a run. It prints both commits, merges inside a disposable clone with its own Cargo target, then runs both checks. It does not update remote references, publish work or resolve conflicts. Use trusted inputs. The check executes code from both revisions.

### Fresh consumer trial

1. Run [`dev/consumer new`](../dev/consumer) after building the library. It prints a temporary project directory. The offline resolver needs cached Rust dependencies.
2. Give a fresh agent only the generated project and its task. Keep the library checkout and [relay checks](../tests/consumer.rs) out of its instructions. This measures discoverability. The path dependency gives filesystem access, so this is an honor system.
3. Review the code before running it. Check for public APIs, one store, checked imports, SDK paging and cleanup on errors. Run `dev/consumer check PROJECT`. It builds offline and runs the binary against loopback WebSockets. Expected rejection cases can write diagnostics to stderr.
4. Record compile attempts, source repairs and confusion. Reserve fresh blind trials for meaningful API, usability or discoverability changes; otherwise use `dev/consumer replay PROJECT`. The trial checks one live update within a bounded feed. It cannot establish arbitrary late-event handling or prove cleanup on every failure.

When changing the evaluator, check that it rejects a plausible wrong answer. A consumer can see EOSE and wrongly print a final feed after a rejected history event. The [controls](../tests/consumer.rs) run the original first, then change one behavior at a time.

On Unix, set `PROJECT` to the absolute directory that passed `check` or the new directory printed by a successful `replay`. Run from the Applecider checkout.

```sh
FEED_PROBE="$PROJECT/target/$(rustc --print host-tuple)/debug/feed-probe" \
  cargo test --locked --test consumer -- --ignored --exact evaluator_rejects_flawed_consumers
```

### Paired import and read check

Run [`dev/bench/run 512 5 1000`](../dev/bench/run) for 512 signed notes, five measured pairs per verifier and 1,000 queries per selector. On Linux, use `taskset -c 5 dev/bench/run 8192 5 1000` to repeat the larger workload on an available CPU. Inputs support up to 65,536 notes. Use Node 26, npm, Rust release builds, curl, tar, sha256sum and lscpu. The runner checks the pinned source archive digest and installs locked JS dependencies in a temporary directory. Set `APPLESAUCE_ARCHIVE` to an absolute path for a cached tarball. With a populated npm cache, use `npm_config_offline=true`.

Each pair parses and verifies identical JSON in fresh stores. Defaults use eight public test keys, shuffled unique seconds and no eviction. After one warmup per verifier, TS runs first by default. The TS worker writes its filters to `queries.json` for the Rust worker. An independent sort checks all ordered IDs and three pages of up to 50 notes each. The pages cover all authors, one author and the first 1,024 exact IDs in shuffled input order (all IDs for smaller inputs). A mismatch fails the run. Read batches exclude import. The printed directory contains `environment`, `events.json`, raw milliseconds in `samples.jsonl` and paired TS/Rust ratios in `summary.jsonl`. Keep the full directory with any performance report. Run on an idle host for decisions. This microbenchmark excludes relay traffic, duplicate sources, tie policies, UI latency and peak memory.

For a feed with many authors, repeat with the Rust worker first and a different shuffle. Choose available CPU numbers.

```sh
MANY_AUTHORS=1 taskset -c 5 dev/bench/run 8192 5 300
MANY_AUTHORS=1 RUST_FIRST=1 SHUFFLE_SEED=42 taskset -c 7 dev/bench/run 8192 5 300
```

This uses a distinct author for each note. Every second note has a URL tag, every fourth a common topic and every 128th a rare topic. Select the authors of the first 1,024 shuffled rows and check four pages, one with no tag constraint and one each for the common, rare and missing topics. The oracle sorts this subset by time and inspects its raw tags. Each author wrote just one note. Keep the seed, CPU and worker order with the result. Seed 13 is the default.

Summarize one saved run offline with Python 3, no npm install or benchmark rerun:

```sh
dev/bench/scoreboard /absolute/path/to/applecider-bench.RUN
dev/bench/scoreboard /absolute/path/to/applecider-bench.RUN --json
python3 -B -m unittest discover -s dev/bench -p 'test_*.py'
```

Scoreboard reads `environment` and raw `samples.jsonl`; ignores saved summaries. Output keeps JS/WASM separate, including import. Each workload reports median paired TS/Rust ratio, observed min/max, absolute batch times, per-query times for reads, sample count, median 100× attainment and pair hits/misses. JSON adds evidence hashes and full recorded host metadata. Missing pairs, invalid timings, dirty revision evidence or mismatched workloads fail with exit 2. One directory per call prevents cross-run pooling. Keep separate reports for different revisions, seeds, order or parameters. Saved evidence does not recheck signatures or ordered-ID agreement. Existing runner records no CPU affinity. No global score or end-to-end claim.

### Index and live feed costs

For a Rust comparison build `cargo build --locked --release --example timeline_measure` on both revisions in separate checkouts. Use workers that support the same measurements. Commit `3fa7cc3` adds the measurement worker to the scan baseline. On Linux with GNU time run [`dev/bench/store`](../dev/bench/store) with the signed JSON batch and the absolute paths of the two binaries.

```sh
taskset -c 5 dev/bench/store "$BATCH" "$BEFORE" "$AFTER" --pairs 5 --rounds 1000
```

Use 128 to 65,536 distinct signed kind-1 notes in multiples of 128. The checker alternates workers and validates the ordered IDs. Each pair in `samples.jsonl` lists before then after. Ratios divide before by after. Peak KiB includes the whole process. The second mode verifies first, then times filling a half-size store, duplicate inserts, bursts of 64 inserts with eviction followed by a page read, deep reads and queries for the least frequent retained author. Read timings cover all rounds. Burst p95 has nanosecond units and includes one read. Small datasets provide few bursts.

For the [SDK replay](../tests/profile_trace/sdk.rs), set `APPLECIDER_NOTES` to the absolute path of a batch of at least 512 notes. Run the same test on both revisions. A run must print 64 bursts and pass one test.

```sh
cargo test --release --locked --test profile_trace -- --ignored --exact sdk::bench_live_timeline_with_profile_refresh --nocapture
```

The scripted socket sends four new notes and one duplicate per burst. Latency starts before sending and ends when the active observer sees the fourth commit. The test drains the duplicate before the next burst. Verification stays enabled. A second reader skips intermediate revisions and checks the final 50 IDs. A profile refresh stays active across both halves. These times exclude real network delay and UI rendering.

For a wide local author selector, use `events.json` from the `MANY_AUTHORS=1` import and read check and set `APPLECIDER_BENCH_AUTHORS=1024`. The fixture needs at least 1,024 rows with distinct authors. The selector covers all 256 incoming notes and samples the cached authors evenly. The relay request still selects kind 1. Match the input file, author count and test source on both revisions.

## Which tool for which question

| Question | Tool | Command |
|---|---|---|
| Does a module keep its contract? | Unit and integration tests with scripted sockets and paused Tokio time | `cargo test --locked --all-targets` |
| How long do EVENT decoding, verified duplicate ingestion and group membership changes take? | Offline benchmarks with scripted sockets | `cargo test --locked --release --test verified_fetch --test pool_group bench_relay -- --ignored --nocapture` |
| When do prepared filters or shared decoding help? | Offline benchmarks | See [Relay comparisons](#relay-comparisons) |
| Below capacity at fixed time, do [current profile IDs and relay sightings](../tests/store_convergence.rs) agree after shuffling arrivals? | proptest | `cargo test --locked --test store_convergence` |
| At capacities 1–3, do admission, eviction, watch protection, rank memory and clock changes match an independent policy model after every step? | proptest | `PROPTEST_CASES=10000 cargo test --locked --test store_convergence bounded_store_matches_policy_after_every_step` |
| Does the client work with real relays? | strfry and nostr-rs-relay in Docker | `cargo test --locked --test local_relays -- --ignored` |
| What happens when a connection drops, stalls or slows down? | toxiproxy in front of each local relay | See [Faults](#faults) |
| Can browser views share a WebSocket, verify events and release demand? | wasm-bindgen-test in headless Chrome | [Platform checks](#platform-checks) |
| Which tests are slow or flaky? | cargo-nextest | `cargo nextest run --locked --all-targets` |
| Which lines do the tests never run? | cargo-llvm-cov | `cargo llvm-cov --locked --all-targets --html` |
| Would the tests notice a bug in this file? | cargo-mutants | `cargo mutants --file src/store.rs` |
| Did a change break the public API? | cargo-semver-checks | `cargo semver-checks --baseline-rev origin/master` |
| Does a dependency have an advisory? | cargo-audit | `cargo audit` |
| What do public relays actually send? | The profile CLI | `cargo run --example profile -- fetch <pubkey> --relay=wss://...` |

nextest does not run doctests, so run `cargo test --locked --doc` as well. Set `PROPTEST_CASES=10000` for a longer property run than the default 256 cases. When proptest finds a real failure, it writes the case to a `.proptest-regressions` file next to the test.

The bounded-store model uses admission-ordered rows, FIFO cutoff memory and direct timestamp/lexical-ID comparisons. Every step checks public known-ID rows, exact-ID sightings, current winners, ordered profile history, event count, insert outcomes, revisions and change records. Named trace prefixes cover the Carol cutoff counterexample, equal-rank readmission, future-time boundaries, rollback and an unreadable winner; generated suffixes add repeated arrivals, sibling watches and clock changes. Capacity stays fixed. Evidence covers ten signed fixture IDs and finite traces, excluding arbitrary event contents, watch-registry cleanup, concurrency and restart equivalence. The separate below-capacity shuffle property retains its narrower convergence claim.

## Choosing where a test goes

1. Start with a scripted socket. `ManualSocket` in `tests/profile_trace.rs` lets a test send each frame by hand. `ScriptedSocket` in `tests/verified_fetch.rs` replays a fixed script. With `#[tokio::test(start_paused = true)]`, timeouts fire without waiting, so these tests are fast and give the same result every run.
2. Add a property test when a rule must hold for every input order or size. A property test only checks what it compares, so check results against a simple model too, as `store_convergence` does for sightings.
3. Add a local-relay test when the behavior depends on what a real relay does: replaceable events, `OK` and `CLOSED` prefixes, limits. Both local relays keep only an author's newest kind-0 event, but implementations differ in the wording of `OK` and `CLOSED` messages, for example strfry's `replaced: have newer event`.
4. Use toxiproxy for network failures that a scripted socket cannot fake well, such as a TCP connection that stops answering without closing.
5. Use public relays only for manual checks and surveys. Their contents and availability change, so no test depends on them.

## Profile CLI processes

Build example outside Cargo test, then pass executable through `PROFILE_EXAMPLE`:

```bash
set -eo pipefail
PROFILE_EXAMPLE=$(cargo build --locked --example profile --message-format=json | python3 -c 'import json,sys
[exe] = [a["executable"] for a in map(json.loads,sys.stdin) if a.get("executable") and a["target"]["name"] == "profile"]
print(exe)')
test -x "$PROFILE_EXAMPLE"
PROFILE_EXAMPLE="$PROFILE_EXAMPLE" cargo test --locked --test profile_cli -- --ignored
```

`tests/profile_cli.rs` runs actual child processes against owned loopback WebSocket peers. Cases cover file import, fetch, partial timeout, follow updates after EOSE, repeated URLs, rejected credentials and closed stdout. Unix also runs real SIGINT through external `kill`; the portable example unit test `shutdown_waits_through_second_interrupt` covers repeated interrupts during joined shutdown. Current Unix runner selects eight tests, other platforms seven. Cases are ignored by default. Missing `PROFILE_EXAMPLE` fails when explicitly selected.

Readers drain stdout/stderr concurrently. REQ, output and reader-completion barriers coordinate peers; wall-clock deadlines bound process cases. Child guards kill and reap on failure. Tests observe socket closure/EOF and process exit. Application CLOSE remains best-effort during whole-pool shutdown; these tests do not require every queued CLOSE to flush. No public relay or nested Cargo build.

## Backfill queue sizing

```sh
cargo test --locked --test relay_replies backfill::
```

Backfills pass through two bounded queues. `ConnectionConfig.event_capacity` retains session events before protocol decoding. `PoolConfig::with_operation_capacity` sizes each pooled operation's delivery queue. Raising either alone leaves the other as a loss boundary. Both defaults remain 256 slots. Tokio broadcast rounds requested capacities up to a power of two; capacities count items, not bytes. Budget for EOSE and other control/lifecycle items as well as EVENTs, plus traffic arriving while consumers stall.

The [backfill controls](../tests/relay_replies/backfill.rs) use a real managed socket, driver, codec and pooled per-relay request. With both capacities 2,048, a stalled receiver retains 1,000 distinct EVENT payloads followed by EOSE and normal end. Fixtures are explicitly untrusted wire events; these tests establish delivery, not signature verification or store ingestion. REQ flush stays pending while an independent socket witness observes all 1,001 frames. Per-frame witness permits prevent witness loss without allowing the protocol receiver to advance.

With manager capacity 4 and operation capacity 2,048, the request reports `PooledRelayError::Relay(RelayOperationError::Lagged)` and ends without EOSE. With manager capacity 2,048 and operation capacity 4, the stalled caller reports `PooledRelayError::Lagged`, then receives the retained tail and EOSE under the existing shared-stream contract. That later EOSE does not restore missing events or establish a complete backfill. Lost counts plus retained distinct payloads account for the original 1,000 events. Actual CLOSE observation bounds the caller stall; peer commands and joined pool shutdown are checked.

This supplies bounded offline delivery evidence toward [#27](https://github.com/jodobear/rustic-applesauce/issues/27). Queue sizing still depends on traffic, control frames, scheduling and event sizes. Defaults remain unchanged.

## Lease acquire/release

```sh
cargo test --locked --release --lib transport::connection::tests::bench_open_socket_lease_cycles -- --ignored --exact --nocapture --test-threads=1
```

This ignored native test opens one loopback WebSocket through the real socket driver and holds a sibling lease. After one warmup batch, it prints nine samples of 10,000 lease acquire/drop cycles. Setup, peer probes, counter assertions and joined shutdown stay outside the cycle timings. The current-thread runtime does not poll the driver concurrently inside the timed loops. Results cover this lease workload, without measuring network throughput or multithread contention.

For comparisons, preserve separate source snapshots, release targets and binary hashes. Run the same fixture serially on the same host and CPU affinity; retain all samples, setup/teardown times, medians, ranges and IQR. Alternate baseline/candidate order to expose order effects. The test has no speed threshold.

## Relay comparisons

Both optimizations remain deferred. The [benchmark target](../tests/relay_benchmarks/main.rs) keeps the alternatives outside the library. Ordinary tests check agreement and delivery without timing thresholds. Run both timing tests serially with

```sh
cargo test --locked --release --test relay_benchmarks -- --ignored --nocapture --test-threads=1
```

Each case rotates method order across nine runs. Output gives median microseconds, minimum and maximum, then how often each alternative beat the baseline in the same run.

The tables show selected medians from the original probes on [82ff588](https://github.com/jodobear/rustic-applesauce/commit/82ff5882706ebfcc546cc709cb2d48117d40462c), Rust 1.100.1, release mode, one pinned Linux x86-64 CPU. Rerun on the target workload before choosing a cutoff.

### Prepared filters

The [filter benchmark](../tests/relay_benchmarks/filters.rs) compares `Filter::matches` with borrowed `HashSet` indexes for authors and IDs. It builds the indexes once per timed batch and leaves all other constraints to the original matcher. Half the synthetic events match.

| Selector | Events | Scan µs/batch | Prepared µs/batch | Prepared faster |
|---|---:|---:|---:|---:|
| 1 author | 256 | 4.82 | 20.02 | 0/9 |
| 64 authors | 8 | 3.25 | 6.50 | 0/9 |
| 64 authors | 256 | 96.29 | 27.26 | 9/9 |
| 64 IDs | 256 | 98.26 | 23.77 | 9/9 |
| 1,024 authors | 256 | 1,311.23 | 93.95 | 9/9 |

The signed workload decodes a profile and checks the filter before verification and duplicate insertion. With 1,024 authors and 256 events, misses fell from 11.95 to 3.86 µs/frame. Matches at the end of the list showed no consistent gain after verification. The prepared path won 5/9 runs.

Keep scans for single-author profiles and short batches. Revisit indexing when a feed repeatedly checks a large list and matching costs matter. Preserve the original wire filter, empty selectors and NIP-91 tag semantics.

### Shared decoding

The [fan-out benchmark](../tests/relay_benchmarks/fanout.rs) runs independent `Relay::subscribe` operations on one in-memory socket. The baseline runs `Nip01Codec` per view. Both alternatives decode once per incoming frame. The shared variant gives every view an owned reply. The routed variant checks the subscription ID before copying a reply. Both still broadcast to every view.

| Workload | Subscriptions | Per view µs/frame | Shared µs/frame | Routed µs/frame | Routed faster than baseline |
|---|---:|---:|---:|---:|---:|
| Profile | 1 | 3.79 | 4.35 | 4.14 | 2/9 |
| Profile | 2 | 9.10 | 5.65 | 4.64 | 9/9 |
| Profile | 8 | 28.65 | 9.98 | 6.30 | 9/9 |
| Synthetic 64-tag event | 8 | 432.50 | 215.27 | 67.94 | 9/9 |
| Profile with verification and duplicate insert | 8 | 144.11 | 128.78 | 128.12 | 9/9 |
| Profile with verification and duplicate insert | 16 | 176.27 | 149.46 | 144.83 | 8/9 |

Timings include delivery to all views and exclude setup, network I/O and reconnects. Only the verified workload checks signatures and writes to the store. At eight subscriptions, routing cut profile delivery time by 78%, but only 11% with verification and insertion.

Revisit shared decoding when several sustained subscriptions share one socket and repeated decoding costs matter. Check immediate replies, independent cancellation, lag, diagnostics and session boundaries through the real driver before adoption.

### Managed-driver decoding comparison

```sh
cargo test --locked --release --test relay_benchmarks managed_shared_decoding -- --ignored --nocapture --test-threads=1
cargo test --locked --test relay_benchmarks managed_
```

The [managed fixture](../tests/relay_benchmarks/managed.rs) compares per-view `Nip01Codec` decoding with a benchmark-only routed adapter. Both use `managed_socket_with_connector`, the real `SocketDriver` and a scripted transport. Each fixture binds one finite session. The adapter adds a decoding task, a 64-slot decoded broadcast queue and an event source that holds extra demand until teardown. Its task and driver are joined. This compares active delivery costs; it does not establish equivalent lazy activation or idle demand lifetime.

Cases use 1, 2 and 8 views with signed profile duplicates, malformed EVENTs and synthetic 64-tag events. Synthetic tags invalidate the signature and exercise decoding only. Nine samples alternate method order. Every sample prints setup, steady delivery and teardown microseconds plus exact frame/reply count. Steady timing includes enqueueing, delivery to every view, draining unrelated replies through pending after each complete batch, outcome assertions and, for signed duplicates, matching, verification and insertion into a prepopulated store. Setup includes subscription admission, immediate EOSE observation, frame construction, store preparation and one untimed batch with complete payload agreement. Printed frame counts cover steady batches only. No network or build cost is measured.

Ordinary controls check immediate finite/live replies, diagnostics, cancellation with continued sibling delivery, explicit manager loss and decoded-queue loss, and rejection of old commands/frames after replacement on the same manager. The extra queue can change loss counts; tests require explicit loss from each queue rather than identical missed counts between methods. Neither fixture measures general scheduling progress or native WebSocket throughput. Production shared decoding remains deferred. The older comparison still prints summaries of its nine internal samples, without raw samples or separate setup timings.


Rust 1.100.1 release measurements on one pinned Linux x86-64 CPU, nine alternating samples per method, gave these microseconds per input frame. Ranges retain every sample.

| Case | Views | Per-view median, min..max | Routed median, min..max | Routed faster pairs |
|---|---:|---|---|---:|
| Verified | 1 | 67.55, 64.22..71.26 | 68.54, 65.74..74.61 | 2/9 |
| Verified | 2 | 64.79, 62.58..73.27 | 65.21, 62.67..68.49 | 7/9 |
| Verified | 8 | 68.93, 67.67..76.43 | 63.19, 60.65..70.04 | 9/9 |
| Malformed | 1 | 3.79, 3.59..4.09 | 4.44, 4.21..4.74 | 0/9 |
| Malformed | 2 | 4.02, 3.96..4.12 | 3.64, 3.49..3.93 | 9/9 |
| Malformed | 8 | 10.10, 9.60..10.63 | 4.84, 4.49..5.22 | 9/9 |
| Tags64 | 1 | 19.77, 19.14..19.89 | 20.23, 19.60..20.34 | 0/9 |
| Tags64 | 2 | 36.47, 34.94..41.94 | 33.46, 31.66..37.11 | 9/9 |
| Tags64 | 8 | 147.75, 137.32..186.18 | 34.66, 33.17..40.27 | 9/9 |

For eight verified views, setup medians were 321.70 µs per-view and 265.34 µs routed; teardown medians were 42.16 and 41.31 µs. Setup includes fixture/event/store preparation, so these totals do not isolate task creation. Routed decoding won all nine pairs at eight verified views, but only two pairs at one view. The extra task, queue and demand lifetime remain costs. Keep production shared decoding deferred and keep scans for one-author filters.

The two older release workloads also ran three times before and after this benchmark-only addition. Frame and membership executables had identical before/after hashes. Their outputs remain aggregate timers or nine-sample summaries, with no separate setup or raw internal samples. Timing variation across those runs establishes no production speed change. These measurements cover this scripted driver and event mix only.

## Platform checks

- **Native.** `dev/check profile_trace profile_navigation_reuses_cached_projection_without_stopping_sibling` switches between two cached profiles while another view stays subscribed. This exercises the store without a terminal renderer.
- **Browser.** [`dev/check-browser`](../dev/check-browser) links the WASM tests, starts a scripted relay on `127.0.0.1:18765` and runs the tests in headless Chrome. Leave that port free. The tests cover signature checks, stale replies, updates after EOSE, sibling cancellation, reconnect on new demand and cleanup. The host simulates suspend and resume by dropping and reacquiring demand. OS sleep and background throttling remain untested.
- **Android.** The [ARM64 CI job](../.github/workflows/checks.yml) cross-links the profile example with the NDK. A separate API 29 x86_64 emulator run checked profile discovery and [loopback recovery](../examples/recovery.rs) in the guest shell. UI lifecycle and device CI remain untested.
- **Terminal.** Pipsqueak checks complete visible rows and selected styles in a pseudoterminal. Separate Ghostty captures checked the open thread and narrow selection. Neither measures physical display latency.

For the browser check, install the `wasm32-unknown-unknown` Rust target, a WASM C compiler and archiver, Chrome and its matching ChromeDriver. Install `wasm-bindgen-cli` at the `wasm-bindgen` version in the [probe lockfile](../.github/wasm-probe/Cargo.lock). The [CI workflow](../.github/workflows/checks.yml) shows the commands. Set `CC_wasm32_unknown_unknown`, `AR_wasm32_unknown_unknown` and `CHROMEDRIVER` to select tools. Set `WASM_CARGO_TARGET_DIR` to keep browser artifacts separate. This checks the [probe](../.github/wasm-probe/src/lib.rs) only. Applecider has no packaged browser transport yet.

## Local relays

`dev/relays/compose.yaml` starts the relays and the proxy under the Compose project `applecider-relays`. If the old `rustic-relays` project still holds these ports, stop it first with `docker compose -p rustic-relays -f dev/relays/compose.yaml stop`. Images are pinned by digest. Every start begins with empty databases, and the local-relay tests can run again without a restart. CI runs them in the "Local relays" job.

```sh
docker compose -f dev/relays/compose.yaml up -d --wait
cargo test --locked --test local_relays -- --ignored
docker compose -f dev/relays/compose.yaml down
```

| Service | Direct | Through toxiproxy |
|---|---|---|
| strfry | `ws://127.0.0.1:7777/` | `ws://127.0.0.1:7787/` |
| nostr-rs-relay | `ws://127.0.0.1:7778/` | `ws://127.0.0.1:7788/` |
| toxiproxy API | `http://127.0.0.1:8474/` | |

`dev/relays/strfry.conf` accepts the 1970-dated test fixtures and turns off NIP-42 auth and strfry's write-policy plugin. nostr-rs-relay runs with its defaults.

### Faults

The toxiproxy proxies are named `strfry` and `nostr-rs-relay`.

```sh
# Drop every connection and refuse new ones, then allow them again.
curl -sX POST localhost:8474/proxies/strfry -d '{"enabled":false}'
curl -sX POST localhost:8474/proxies/strfry -d '{"enabled":true}'

# Delay data from the relay by two seconds.
curl -sX POST localhost:8474/proxies/strfry/toxics \
  -d '{"type":"latency","stream":"downstream","attributes":{"latency":2000}}'

# Remove all toxics and re-enable every proxy.
curl -sX POST localhost:8474/reset
```

The [toxiproxy README](https://github.com/Shopify/toxiproxy#toxics) lists the other toxics, such as `timeout` and `bandwidth`.

## Installing the tools

The cargo tools are not dependencies of the crate. Install them once:

```sh
cargo install --locked cargo-nextest cargo-llvm-cov cargo-mutants cargo-semver-checks cargo-audit
rustup component add llvm-tools
```

## Decoder property test

Run `cargo test --locked --test relay_replies decoder::`. The test uses proptest
on stable Rust with seed 27 and 128 cases. It checks a signed event with
generated extension strings through direct, client and relay decoding. It
also checks the subscription ID, escaped duplicate fields and truncated frames.
Keep the minimized input from any failure and commit the regression file.
This bounded check does not measure code coverage.

## Not set up yet

- Deterministic network simulation, for example with turmoil.
- Coverage-guided fuzzing. cargo-fuzz needs a nightly toolchain, and this project pins one stable toolchain.
- Automated Android emulator runs and CI runners for macOS, Windows and Linux on ARM.
- Recording frames from public relays and replaying them in tests.

## Performance target

Aim for **100×** on named application workloads against pinned TypeScript Applesauce. Treat this as a research goal. Keep correctness and resource limits mandatory even when a workload falls short.

Start with signed event import, a populated timeline query, and live feed updates during an independent profile refresh. Compare imports against both the default JS verifier and full WASM verification. Optimize repeated work first. Measure duplicate verification, index scans, redundant subscriptions and snapshot copies separately. Never skip verification or narrow the delivered result to improve a score.

- Before optimizing, freeze dataset, policies, hardware, toolchains, concurrency, cache state, start and end points. Verify identical required IDs, ordering, source evidence, errors and final retention. Record deliberate behavioral differences separately.
- Run paired release trials. For time, divide TS time by Rust time. For throughput, divide Rust rate by TS rate. Publish median paired ratios, observed spread and raw samples per workload. Repeat independently before claiming a win. Include end-to-end p95 update latency, peak memory, verification counts and relay work.
- A 100× result applies only to that workload, metric and baseline. Keep misses visible. The [initial pilot](READ-EXPERIMENTS.md#performance-pilot) measured two local workloads. Network waits and signer prompts need separate accounting.
