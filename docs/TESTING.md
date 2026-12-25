# Testing

[Contributing](https://github.com/jodobear/applecider/blob/master/CONTRIBUTING.md#checks) defines required checks. Run commands from the repository root. Use [isolated targets](AGENT_WORK.md) for parallel checkouts and mutation runs.

## Test commands

| Scope | Command |
|---|---|
| Native checks | `dev/check` |
| One integration test | `dev/check profile_trace follow_advances_after_eose_and_closes_on_stop` |
| Store unit tests | `dev/check lib store::` |
| Concurrent reads | `dev/check reads` |
| Development tools and fixtures | `dev/check tools` |
| Store model, longer run | `PROPTEST_CASES=10000 cargo test --locked --test store_convergence bounded_store_matches_policy_after_every_step` |
| Decoder properties | `cargo test --locked --test relay_replies decoder::` |
| API docs | `cargo test --locked --doc` |
| Coverage | `cargo llvm-cov --locked --all-targets --html` |
| API compatibility | `cargo semver-checks --baseline-rev origin/master` |
| Dependencies | `cargo audit` |

Check the selected names and counts. An empty selection proves nothing. Keep minimized regressions. If using nextest, run doctests separately.

## Test fixtures

- Use [scripted sockets](../tests/profile_trace.rs) and paused Tokio time for protocol order, deadlines and cancellation.
- Compare generated cases with an independent [store model](../tests/store_convergence.rs) for ordering, admission and eviction.
- Use [local relays](#local-relays) for server behavior and toxiproxy for TCP faults. Keep tests independent of public relays.

## Executable behavior

Before implementation, define the caller's input, expected result, failure, side effects and cleanup through public APIs. Keep a failing case and a nearby positive control. Record pinned TypeScript observations separately from intended Rust behavior and actual results.

### Commands and registry

```sh
dev/behavior/check --list
dev/behavior/check --gaps
dev/behavior/check --case request-deadline
dev/behavior/check --json
```

The first two commands only list cases. Use an exact ID for focused replay, then run the full check. Inspect individual results and logs. A gap can exit successfully with TypeScript evidence alone. Count only `passed` rows.

| Source | What runs |
|---|---|
| [Requirements](https://github.com/jodobear/applecider/blob/master/dev/behavior/requirements.json) | Named native tests run through Cargo. External cases run in the owning app. Pending and excluded cases stay visible |
| [Reference cases](../dev/behavior/reference/cases.json) | Selecting a reference case runs the full TypeScript suite. Parity and deviation cases also run the paired Rust suite |
| [Inventory](https://github.com/jodobear/applecider/blob/master/dev/behavior/reference/inventory.json) | Checks package entry points only. See [capabilities and gaps](NOSTR-FIELD-GUIDE.md#applesauce-capabilities) for behavior |

The reference runner needs Bash, Node 26, npm, tar, sha256sum and curl or an absolute `APPLESAUCE_ARCHIVE` path. For a populated npm cache set `npm_config_offline=true`. `dev/behavior/reference/run --upstream-core` runs upstream core tests alone.

When changing a contract, record the source, input and reason for any deviation. In a disposable copy, change one expected result without resealing. Run `dev/behavior/reference/run` or `cargo test --locked --test behavior_reference -- --nocapture` directly. Require failure naming that case. Restore it, check the inverse fault in actual output and rerun clean.

After inspecting a deliberate catalogue change, update only its matching digest. Commit both for [independent review](https://github.com/jodobear/applecider/blob/master/CONTRIBUTING.md#review). Never reseal unexplained drift.

```sh
sha256sum dev/behavior/reference/cases.json | cut -d ' ' -f 1 > dev/behavior/reference.sha256
sha256sum dev/behavior/requirements.json | cut -d ' ' -f 1 > dev/behavior/requirements.sha256
```

## Behavior across implementations

| Risk | Compare |
|---|---|
| Input | Raw JSON, duplicate fields, Unicode, escaping, integer limits, JS precision and 32-bit targets |
| Defaults | Absent, null, empty and zero values, especially tag selectors, `until` and `limit` |
| Ordering | Same-second ties, duplicates, changing page caps, retained IDs, sightings and gaps |
| Ambient inputs | Clock, timezone and environment changes across waits |
| Cancellation | Before and after admission, sibling progress, final release, CLOSE, late callbacks and driver shutdown |
| Responsiveness | Timer, input and cancellation delays during verification bursts on each target |

## Mutation selection

Inspect `cargo mutants --list --file PATH` before running `cargo mutants --file PATH`. Include indirect dependencies, new files and deleted behavior. Diff filtering alone can miss changed branches.

Record selections, survivors and outcomes. When generated mutants miss a rule, demonstrate failure with a targeted regression or a hand mutation in a disposable copy, then success without the fault.

## Concurrent reads

`dev/check reads` covers [SDK lifetimes](../tests/profile_trace/sdk.rs), [history](../src/sdk/history.rs), [timelines](../tests/timeline.rs) and the store model. For committed branch integration, `dev/integrate REVISION` runs the read and native checks in a disposable clone. Use trusted revisions only.

`cargo test --locked --test tls_policy` needs loopback access and OpenSSL with `req -addext` support.

### Backfill queue sizing

Run `cargo test --locked --test relay_replies backfill::`. Size both `ConnectionConfig.event_capacity` and `PoolConfig::with_operation_capacity` for events plus control traffic. Both default to 256 slots. The [1,000-event fixture](../tests/relay_replies/backfill.rs) uses 2,048 slots at both layers and checks raw delivery only. EOSE cannot repair lag.

## Downstream replay

Compare the same consumer commit against its pin and the reviewed SDK revision. Use trusted clean checkouts, full SHAs, cached Cargo dependencies, loopback access and a fresh private output directory outside both repositories.

For Kili and Pipsqueak, use Python 3.11+ and [`dev/downstream`](https://github.com/jodobear/applecider/blob/master/dev/downstream). Komori has a [separate replay procedure](https://github.com/jodobear/komori/blob/60cfc90a0e0a87f6b7040ade6ac73c748c2f065c/docs/TESTING.md#sdk-replay).

Use `https://github.com/jodobear/applecider` for new pins. Replay also accepts the pre-rename URL. The manifest and lockfile must agree. Generated patches preserve the consumer's URL.

```sh
dev/downstream "$APP_CHECKOUT" "$APP_SHA" "$SDK_SHA" "$OUT"
python3 -B dev/test-downstream.py
```

- The helper runs the committed `dev/check-sdk` twice with Cargo offline. The script inherits the environment. Never run unreviewed revisions with private sources or credentials.
- Uncommitted edits have no effect. Use a temporary consumer commit for SDK version or caller migrations and retain the original baseline.
- Check Cargo resolution, enabled features, test names, counts and outcomes. Kili covers client and scripted relay. Preserve `nip19` and the shared `bech32` resolution when enabled. Pipsqueak may report its historical runner name, `Timeline`.
- Require exit zero and a passing pair. Keep `summary.json` and both logs private. Record failures and missing evidence. Test desktop or terminal behavior separately.
- On a pin change, inspect `pair.diff` and `other_pin_files`. Run `git apply --check "$OUT/pair.diff"` in the app checkout. Verify the final Git dependency with the app's normal locked checks.

## Fresh consumer trial

1. Build the library and run [`dev/consumer new`](../dev/consumer) with cached Rust dependencies.
2. Give a fresh developer only the generated project and task. Keep source, fixtures and evaluator out of the instructions.
3. Review the submitted code before running `dev/consumer check PROJECT` offline against loopback peers. Check public API use, verified imports, one store, paging and cleanup.
4. Record the first build and run separately from repairs. Use `dev/consumer replay PROJECT` for repeat checks. A replay cannot measure discoverability.

When changing the evaluator, run its [negative controls](../tests/consumer.rs) on Unix. Set `PROJECT` to the absolute directory that passed the check or the directory printed by a successful replay.

```sh
FEED_PROBE="$PROJECT/target/$(rustc --print host-tuple)/debug/feed-probe" \
  cargo test --locked --test consumer -- --ignored --exact evaluator_rejects_flawed_consumers
```

## Tool checks and task measurements

[`dev/check tools`](https://github.com/jodobear/applecider/blob/master/dev/check) checks the behavior inventory and runs offline tests for the development scripts. It skips the native Rust suite. See [shared CI helpers](https://github.com/jodobear/applecider/blob/master/dev/SHARED.md) for pin checks and [temporary builds](AGENT_WORK.md) for target isolation and cleanup.

[`dev/measure`](https://github.com/jodobear/applecider/blob/master/dev/measure) records a task once, including retries. Keep fresh trials and replays in separate groups. Include failures, omit unknown metrics and store records privately outside all checkouts.

```sh
dev/measure record "$RECORDS" applecider consumer-v1 trial-01 "$REVISION" "$EVIDENCE" \
  --first-pass no --tool-retries 1 --repeat yes --review-defects 0
dev/measure summary "$RECORDS"
```

## Profile CLI processes

Build the executable before running the ignored [process tests](../tests/profile_cli.rs). They use loopback peers and, on Unix, `kill` for SIGINT.

```bash
set -eo pipefail
PROFILE_EXAMPLE=$(cargo build --locked --example profile --message-format=json | python3 -c 'import json,sys
[exe] = [a["executable"] for a in map(json.loads,sys.stdin) if a.get("executable") and a["target"]["name"] == "profile"]
print(exe)')
test -x "$PROFILE_EXAMPLE"
PROFILE_EXAMPLE="$PROFILE_EXAMPLE" cargo test --locked --test profile_cli -- --ignored
```

## Platform checks

- **Browser.** [`dev/check-browser`](https://github.com/jodobear/applecider/blob/master/dev/check-browser) runs the WASM probe in headless Chrome on loopback port 18765. Install `wasm32-unknown-unknown`, a WASM C compiler and archiver, matching ChromeDriver and `wasm-bindgen-cli` at the [locked version](https://github.com/jodobear/applecider/blob/master/.github/wasm-probe/Cargo.lock). The adapter is test-only.
- **Android.** The [ARM64 job](https://github.com/jodobear/applecider/blob/master/.github/workflows/checks.yml) cross-links the profile example. Device behavior requires a separate run.

## Local relays

The [Compose project](https://github.com/jodobear/applecider/blob/master/dev/relays/compose.yaml) runs strfry and nostr-rs-relay on loopback ports 7777 and 7778. Their toxiproxy ports are 7787 and 7788. Always tear down after the run, including failures.

```sh
docker compose -f dev/relays/compose.yaml up -d --wait
cargo test --locked --test local_relays -- --ignored
docker compose -f dev/relays/compose.yaml down
```

### Faults

Disable the local strfry proxy, restore it, add a two-second downstream delay, then reset the proxies.

```sh
curl -sX POST localhost:8474/proxies/strfry -d '{"enabled":false}'
curl -sX POST localhost:8474/proxies/strfry -d '{"enabled":true}'
curl -sX POST localhost:8474/proxies/strfry/toxics \
  -d '{"type":"latency","stream":"downstream","attributes":{"latency":2000}}'
curl -sX POST localhost:8474/reset
```

## Performance target

100× over pinned Applesauce is a research goal per workload. Preserve correctness and resource limits. Report misses, median paired ratios, ranges and raw samples. Measure live p95 latency, memory, verification counts and relay work separately.

### Paired import and read check

Use [the paired runner](BENCHMARKS.md#reproduce-a-comparison) with both JS and WASM verification. Measure [write costs and live delivery](BENCHMARKS.md#index-and-live-feed-costs) separately from warm queries.
