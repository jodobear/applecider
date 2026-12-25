# Read a verified feed

On Linux, run this command from the repository root or the unpacked crate. Use Python 3.11+, Rust 1.100.1 and a C compiler for aws-lc-rs. No account or public relay required.

```sh
python3 docs/feed/check.py --demo
```

The demo builds a temporary Cargo project against your local Applecider source. Cargo may download dependencies. The [live caller](live.rs) verifies `NOTE_60` from [events.json](../../dev/behavior/reference/events.json), follows notes on loopback and refreshes the cached author's profile. Expect exit 0 and these lines on stdout.

```text
cached e70d4db4b3711c26dbed7b7c10dd2710c490b02a8cd4c82f88d4508f117fbd08
live e873c0c18af7cd56ea046516f3b299c265fc23d3e493999def36f37a1f6afb47
profile "alice-x"
history unresolved
```

The peer sends a newer note while the profile request is pending. A successful refresh leaves gaps in note history unresolved. The demo checks both processes before printing the caller's output and removes the temporary project on exit.

## Read three verified notes

To keep a standalone project, use Git and the [manifest](Cargo.toml.example) with its pinned revision. One local WebSocket peer sends signed notes out of order. The [caller](first.rs) asks for kind 1 once and prints the retained IDs newest first. It uses only Applecider and Tokio. The live caller adds futures-util and serde_json. The [fixture](relay.rs) also needs tokio-tungstenite.

From the SDK source directory, copy the files into a new directory. This works with the unpacked crate too.

```sh
project=$(mktemp -d)
mkdir -p "$project/src/bin" "$project/examples"
cp docs/feed/Cargo.toml.example "$project/Cargo.toml"
cp rust-toolchain.toml docs/feed/check.py "$project/"
cp docs/feed/first.rs "$project/src/main.rs"
cp docs/feed/live.rs "$project/src/bin/"
cp docs/feed/relay.rs tests/profile_trace/sdk/history.json dev/behavior/reference/events.json "$project/examples/"
cd "$project"
cargo build --bins --example relay
```

The first build downloads dependencies and creates Cargo.lock. With the pinned Git revision and locked crates cached, rebuild with `cargo build --locked --offline --bins --example relay`.

The commands below use Cargo's default `target/debug` directory. If your configuration sends builds elsewhere, add `--target-dir target` to the build command.

On Linux, run `python3 check.py` to check the feed, live update, silent relay and cache refusals. To inspect them manually, start the fixture. It prints a loopback URL with a free port, accepts one connection and exits. Its deadline is 60 seconds.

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

The loopback factory restricts destinations. The request has a one-second timeout. The limit asks for three notes. The local page bounds output even if the peer sends more. `ReadSession::shutdown` joins both drivers before returning the store. Try `./target/debug/examples/relay partial` to keep one verified note after timeout.

If a driver fails during shutdown, the caller names it on stderr and exits nonzero. If the read was also incomplete, the caller reports both problems. If the store driver returns the store, the caller still tries to print its verified rows.

`is_complete()` reports end of stored events (EOSE). `is_clean()` also checks for rejected, unmatched, undecodable and dropped events. Malformed frames that cannot be attributed to this request need separate relay diagnostics. EOSE proves neither complete history nor retention of every event.

The fixture clock of 1000 seconds only suits this note example. Supply current Unix seconds when admitting profiles. For ongoing reads see [concurrent reads](../CONCURRENT-READS.md). The [recovery example](../../examples/recovery.rs) shows what survives a lagging reader.

## Keep reading during a profile refresh

In the same project, write one signed fixture note to a file. Start the live peer.

```sh
./target/debug/examples/relay cache > note.json
./target/debug/examples/relay live
```

In the other terminal, use the new URL.

```sh
./target/debug/live ws://127.0.0.1:12345/ < note.json
```

Supply one JSON line on stdin, up to 64 KiB including the newline. The caller starts as soon as the line ends, even if the pipe stays open. It verifies the note and prints the cached ID before contacting the relay. After the live subscription reaches EOSE, the caller asks the same peer for that author's profile. This reveals the author key to the peer. The fixture sends a newer note on the live subscription and withholds the profile response.

```text
cached cd43ecf7b85195c1478a1d9ac2bc9e969654331c796ab15aa2394daef4e79781
live e873c0c18af7cd56ea046516f3b299c265fc23d3e493999def36f37a1f6afb47
history unresolved
```

Expect a profile timeout on stderr and exit 1. The refresh budget is one second. The caller allows three seconds for the network reads together, then stops and joins both drivers. No manual stop required.

In `live` mode the peer rejects a disconnect or CLOSE on either request during the first 900 ms after the update. At shutdown it accepts either CLOSE order. The checker also measures elapsed time, so a caller that reports a timeout after 100 ms fails even with the right diagnostic.

To try a silent relay, run `./target/debug/examples/relay silent` and repeat the live command with its new URL. Without EOSE the caller never requests a profile. Only the cached ID appears on stdout. After three seconds the caller reports the feed deadline and unresolved history on stderr and exits with status 1. The separate `history unresolved` line on stdout appears only when a profile request returns a report.

If verification fails, restore the original signed note. Editing even one content byte can change its ID. The caller refuses invalid cache input before connecting and keeps the rejected note out of diagnostics.

The caller registers `watch_inserts` before `follow`. Then `live.eose_revision()` gives the store revision at the first EOSE. The caller prints one `live` ID when a later insert matches the newest retained note, even if it arrived before `initial()` returned. Run `python3 check.py` for the other fixtures.

| Fixture | Expected result |
|---|---|
| `initial` | The first batch changes the cached row. Only the next arrival prints as `live` |
| `immediate` | Same output as `initial`. The peer sends the next note with EOSE before reading the profile request |
| `refused` | The relay refuses the subscription. The reader keeps the cached note and skips the profile request |
| `closed` | The live subscription closes while the profile request stalls. Both failures appear on stderr |
| `broken` | With `NOTE_60` as input, the profile signature verifies but the metadata is unreadable. The reader also reports the timeout and history gap |
| `profile` | With `NOTE_60` from `examples/events.json` as input, the feed advances and prints `profile "alice-x"` from the refreshed store |

The insert stream covers the whole store, including profiles. The caller checks the current notes page and stops on [insert lag](../CONCURRENT-READS.md#recovering-from-lag). Even a successful profile response says nothing about missing note history.
