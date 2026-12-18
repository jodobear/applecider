# Language choice

Decision, 2026-12-18. Retain Rust for Rustic Applesauce's cross-platform Nostr library and SDK. Evaluate relay-server language separately if serving becomes project scope. This records rationale for existing [foundation and porting decisions](DECISIONS.md), with no new runtime or implementation commitment.

Goal remains fast, reliable native, mobile and browser clients. Rust combines native performance, explicit resource ownership and compile-time checks for asynchronous lifetimes. Industry popularity alone provides insufficient justification.

| Language | Strengths for this project | Costs and limits |
|---|---|---|
| Rust | Native execution without mandatory GC; ownership, borrowing, `Send` and `Sync` constrain lifetime and data-race errors; Cargo; native and WASM targets | Ownership complexity, slow builds, potential cloning or locking overhead; native crypto complicates cross-compilation; browser transport still needs adaptation |
| C++ | Comparable performance potential; mature libraries, hardware tooling, allocators and layout control; strong choice when extending existing C++ infrastructure | Lifetime and synchronization correctness depend more on engineering discipline; async buffers and coroutine references need careful review; sanitizers detect exercised failures |
| Elixir | Lightweight isolated BEAM processes, supervision, scheduling and runtime inspection suit connection-heavy relay services | VM deployment poorly suits embeddable mobile/browser SDKs; message copying, GC and CPU-heavy processing cost resources; mailboxes and native calls need overload control |

Rust and C++ can both produce excellent native code. C++'s long production history and installed infrastructure explain much existing adoption. Algorithm, allocation, indexing, routing and crypto implementation often decide Nostr throughput. No equivalent C++/Elixir benchmark establishes a language speed ranking here.

Rust memory safety is conditional on sound unsafe implementations, FFI dependencies and compiler behavior. Ordinary ownership checks run at compile time; safe indexing may retain runtime bounds checks. Unsafe code remains necessary inside many low-level implementations. Safe Rust prevents memory corruption and data races under those assumptions, while logical races, deadlocks, panics, leaks and resource exhaustion remain possible. See [unsafe Rust](https://doc.rust-lang.org/book/ch20-01-unsafe-rust.html) and [race conditions](https://doc.rust-lang.org/nomicon/races.html).

Our [library](../src/lib.rs) forbids unsafe code locally. Dependencies remain outside that restriction. [Verification](../src/event/verified.rs) reaches C through `nostr` → `secp256k1` → `secp256k1-sys`; TLS uses AWS-LC through rustls. Retain mature crypto implementations. Rewriting orchestration in C++ would not inherently accelerate the same underlying Schnorr routine.

Nostr concurrency needs explicit ownership of sessions, cancellation, queues and delivery uncertainty. Rust helps check memory lifetimes; protocol ordering still requires tests. [Current ingestion](../src/client.rs) merges concurrent relay responses but verifies and inserts synchronously per operation. CPU work may delay other processing. Parallel verification would need bounded workers and completion ordering so EOSE cannot overtake pending events. [Tokio guidance](https://docs.rs/tokio/latest/tokio/task/fn.spawn_blocking.html) recommends limiting concurrent CPU work.

Elixir deserves separate consideration for managed relays with many connections and independent failures. Supervision supports recovery, but restart does not restore durable state or authorize publication replay. Shard routing and bound overload; a global coordinator can serialize throughput. Native crypto can help, but a faulty NIF can crash BEAM. External workers improve failure isolation at IPC cost. See [supervision](https://hexdocs.pm/elixir/Supervisor.html), [message copying](https://www.erlang.org/doc/system/eff_guide_processes.html) and [NIF constraints](https://www.erlang.org/doc/apps/erts/erl_nif.html).

For agent-assisted maintenance, prefer Rust's compiler feedback on lifetimes and thread sharing. This is engineering judgment, with no measured agent defect-rate comparison. Tests still own protocol correctness.

Revisit this choice when a target lacks suitable Rust support, required infrastructure favors C++, or equivalent end-to-end workloads show unacceptable cost. Compare verified throughput, retained bytes, tail latency, slow consumers and reconnect recovery under identical guarantees. Existing [benchmarks](TESTING.md#relay-comparisons) compare Rust implementation strategies only. Prioritize measured bottlenecks and byte budgets; retain [runtime separation](ARCHITECTURE.md#runtime-boundary) for unfinished browser support.
