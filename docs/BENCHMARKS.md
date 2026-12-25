# Benchmarks

Run paired release builds on the same idle machine. Match inputs, verification, retention, ordering and delivered results. Keep CPU affinity, versions, cache state, run order and raw samples with each report. Repeat independently before claiming a speedup.

## Applesauce comparison

[Applecider e2c1f85](https://github.com/jodobear/applecider/commit/e2c1f852358394c0d4ae2e4103c7560f1ec45d28) and [Applesauce 6642bf39](https://github.com/hzrd149/applesauce/tree/6642bf3925e5cfdfd4e17174c094609c3f6d2517) imported 8,192 signed kind-1 notes from eight authors on one Linux host. Each batch then ran 1,000 queries per selector against the populated store.

Median TypeScript time divided by Rust time, with observed ranges across five pairs per verifier. Verification runs during import only.

| TypeScript verifier | Import | Newest 50 | One author | 1,024 exact IDs |
|---|---:|---:|---:|---:|
| Default JS | 16.6× (12.5–24.2) | 26.3× (20.4–27.4) | 41.3× (29.2–54.0) | 4.7× (2.9–5.2) |
| Full WASM | 3.6× (3.0–4.1) | 24.7× (15.4–33.2) | 34.2× (23.1–61.8) | 3.6× (1.9–3.7) |

These historical measurements exclude relay traffic and rendering. Indexes also cost memory and insert time. See the [original measurements](https://github.com/jodobear/applecider/blob/86fc0dfe080a2a754cd1ea0cff9b3029e4559eb6/docs/READ-EXPERIMENTS.md#indexed-timeline-measurements) for sparse queries, tag frequency and write costs.

## Reproduce a comparison

[`dev/bench/run`](https://github.com/jodobear/applecider/blob/master/dev/bench/run) takes the note count, pairs per verifier and queries per selector. Use Node 26, npm, Rust, curl, tar, sha256sum and lscpu. Set `APPLESAUCE_ARCHIVE` to an absolute cached tarball and `npm_config_offline=true` for a populated npm cache. Choose available CPU numbers.

```sh
taskset -c 5 dev/bench/run 8192 5 1000
MANY_AUTHORS=1 taskset -c 5 dev/bench/run 8192 5 300
MANY_AUTHORS=1 RUST_FIRST=1 SHUFFLE_SEED=42 taskset -c 7 dev/bench/run 8192 5 300
```

Keep each output directory separate. `dev/bench/scoreboard /absolute/path/to/applecider-bench.RUN --json` recomputes ratios from raw samples. It cannot recheck signatures or ordered results.

## Index and live feed costs

Build `cargo build --locked --release --example timeline_measure` in separate checkouts. Set `BATCH` to the signed JSON input and `BEFORE` and `AFTER` to absolute binary paths. Use 128 to 65,536 distinct notes in multiples of 128.

```sh
taskset -c 5 dev/bench/store "$BATCH" "$BEFORE" "$AFTER" --pairs 5 --rounds 1000
```

Compare peak process memory, fill time and eviction bursts alongside query latency. For the [SDK replay](../tests/profile_trace/sdk.rs), set `APPLECIDER_NOTES` to the same absolute input path on both revisions with at least 512 notes. For a wide selector, use `MANY_AUTHORS=1` input with at least 1,024 authors and set `APPLECIDER_BENCH_AUTHORS=1024`.

```sh
cargo test --release --locked --test profile_trace -- --ignored --exact sdk::bench_live_timeline_with_profile_refresh --nocapture
```

Expect one passing test and 64 bursts. This measures scripted delivery through the observer during a profile refresh. Real network delays and UI time are separate.

## Relay comparisons

Run [filter and fan-out comparisons](../tests/relay_benchmarks/main.rs) serially. The lease benchmark measures acquire/drop cycles with another lease active.

```sh
cargo test --locked --release --test relay_benchmarks -- --ignored --nocapture --test-threads=1
cargo test --locked --release --test verified_fetch --test pool_group bench_relay -- --ignored --nocapture
cargo test --locked --release --lib transport::connection::tests::bench_open_socket_lease_cycles -- --ignored --exact --nocapture --test-threads=1
```

Keep setup, steady delivery and teardown separate. Compare single and multiple subscribers. Faster decoding alone says little about verified ingestion.
