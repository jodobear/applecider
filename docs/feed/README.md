# Read three verified notes

Build a standalone Cargo project. One local WebSocket peer sends signed notes out of order. The caller asks for kind 1 once and prints the retained IDs newest first. No account or public relay required.

Use Rust 1.100.1, Git and a C compiler for aws-lc-rs. The [manifest](Cargo.toml.example) pins a Git revision. The [caller](first.rs) uses only Applecider and Tokio. The other dependencies serve the [fixture](relay.rs).

From the SDK source directory, copy the files into a new directory. This works with the unpacked crate too.

```sh
project=$(mktemp -d)
mkdir "$project/src" "$project/examples"
cp docs/feed/Cargo.toml.example "$project/Cargo.toml"
cp rust-toolchain.toml docs/feed/check.py "$project/"
cp docs/feed/first.rs "$project/src/main.rs"
cp docs/feed/relay.rs tests/profile_trace/sdk/history.json "$project/examples/"
cd "$project"
cargo build --bin feed --example relay
```

The first build downloads dependencies and creates Cargo.lock. With the pinned Git revision and locked crates cached, rebuild with `cargo build --locked --offline --bin feed --example relay`.

The commands below use Cargo's default `target/debug` directory. If your configuration sends builds elsewhere, add `--target-dir target` to the build command.

On Linux, run `python3 check.py` to check both responses automatically. To inspect them manually, start the fixture. It prints a loopback URL with a free port, accepts one connection and exits. Its deadline is 60 seconds.

```sh
pwd
./target/debug/examples/relay
```

In a second terminal, change to the printed directory. Replace the sample URL with the one the fixture printed.

```sh
./target/debug/feed ws://127.0.0.1:12345/
```

Expect exit 0 and these lines.

```text
e873c0c18af7cd56ea046516f3b299c265fc23d3e493999def36f37a1f6afb47
d5465e6049939cdd09f384d553de81c97c81bad1393e7c9c107febd60b008d54
cd43ecf7b85195c1478a1d9ac2bc9e969654331c796ab15aa2394daef4e79781
```

Restart the fixture with `./target/debug/examples/relay forged`. Run the caller with its new URL. The peer first sends an edited note with the original ID and signature. The caller rejects that copy, keeps the three valid notes and exits nonzero with an incomplete feed diagnostic.

## What the caller knows

The loopback factory restricts destinations. The request has a one-second timeout. The limit asks for three notes. The local page bounds output even if the peer sends more. Both drivers stop and join before the caller reads the returned store. A timeout can leave verified rows there.

If a driver fails during shutdown, the caller names it on stderr and exits nonzero. If the read was also incomplete, the caller reports both problems. If the store driver returns the store, the caller still tries to print its verified rows.

`is_complete()` reports end of stored events (EOSE). Check rejected, unmatched, undecodable and dropped events separately. Those counts cover this request. Malformed frames that cannot be attributed to it need separate relay diagnostics. EOSE proves neither complete history nor retention of every event.

The fixture clock of 1000 seconds only suits this note example. Supply current Unix seconds when admitting profiles. For ongoing reads see [concurrent reads](../CONCURRENT-READS.md). The [recovery example](../../examples/recovery.rs) shows what survives a lagging reader.
