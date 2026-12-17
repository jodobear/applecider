# Testing

This page says which tool answers which question, and how to run it. [CONTRIBUTING](../CONTRIBUTING.md) owns the checks a PR must pass.

## Which tool for which question

| Question | Tool | Command |
|---|---|---|
| Does a module keep its contract? | Unit and integration tests with scripted sockets and paused Tokio time | `cargo test --locked --all-targets` |
| How long do EVENT decoding, verified duplicate ingestion and group membership changes take? | Offline benchmarks with scripted sockets | `cargo test --locked --release --test verified_fetch --test pool_group bench_relay -- --ignored --nocapture` |
| Below its capacity, does the store end in the same state whatever order events arrive in? | proptest | `cargo test --locked --test store_convergence` |
| Does the client work with real relays? | strfry and nostr-rs-relay in Docker | `cargo test --locked --test local_relays -- --ignored` |
| What happens when a connection drops, stalls or slows down? | toxiproxy in front of each local relay | See [Faults](#faults) |
| Does verification work in a browser? | wasm-bindgen-test in headless Chrome | CI's WASM probe job |
| Which tests are slow or flaky? | cargo-nextest | `cargo nextest run --locked --all-targets` |
| Which lines do the tests never run? | cargo-llvm-cov | `cargo llvm-cov --locked --all-targets --html` |
| Would the tests notice a bug in this file? | cargo-mutants | `cargo mutants --file src/store.rs` |
| Did a change break the public API? | cargo-semver-checks | `cargo semver-checks --baseline-rev origin/master` |
| Does a dependency have an advisory? | cargo-audit | `cargo audit` |
| What do public relays actually send? | The profile CLI | `cargo run --example profile -- fetch <pubkey> --relay=wss://...` |

nextest does not run doctests, so run `cargo test --locked --doc` as well. Set `PROPTEST_CASES=10000` for a longer property run than the default 256 cases. When proptest finds a real failure, it writes the case to a `.proptest-regressions` file next to the test.

## Choosing where a test goes

1. Start with a scripted socket. `ManualSocket` in `tests/profile_trace.rs` lets a test send each frame by hand. `ScriptedSocket` in `tests/verified_fetch.rs` replays a fixed script. With `#[tokio::test(start_paused = true)]`, timeouts fire without waiting, so these tests are fast and give the same result every run.
2. Add a property test when a rule must hold for every input order or size. A property test only checks what it compares, so check results against a simple model too, as `store_convergence` does for sightings.
3. Add a local-relay test when the behavior depends on what a real relay does: replaceable events, `OK` and `CLOSED` prefixes, limits. Both local relays keep only an author's newest kind-0 event, but implementations differ in the wording of `OK` and `CLOSED` messages, for example strfry's `replaced: have newer event`.
4. Use toxiproxy for network failures that a scripted socket cannot fake well, such as a TCP connection that stops answering without closing.
5. Use public relays only for manual checks and surveys. Their contents and availability change, so no test depends on them.

[CONTRIBUTING](../CONTRIBUTING.md#checks) says when to run cargo-mutants and what to do with a `.proptest-regressions` file.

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
