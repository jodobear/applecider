# Testing

[Contributing](../CONTRIBUTING.md#checks) defines required checks, including when to run cargo-mutants and what to do with proptest failures.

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
| Does [event ID and signature verification](../src/event/verified.rs) work in a browser? | wasm-bindgen-test in headless Chrome | CI's WASM probe job |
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

## Local relays

`dev/relays/compose.yaml` starts the relays and the proxy. Images are pinned by digest. Every start begins with empty databases, and the local-relay tests can run again without a restart. CI runs them in the "Local relays" job.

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

## Not set up yet

- Deterministic network simulation, for example with turmoil.
- Fuzzing. cargo-fuzz needs a nightly toolchain, and this project pins one stable toolchain.
- Snapshot tests for CLI and TUI output, for example with insta. These come with the terminal client.
- Android in an emulator, and CI runners for macOS, Windows and Linux on ARM.
- Recording frames from public relays and replaying them in tests.
