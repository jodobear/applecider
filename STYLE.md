# Rust style

Follow owning module, edition in [Cargo.toml](Cargo.toml), two-space indentation in [rustfmt.toml](rustfmt.toml). Let rustfmt settle layout. Keep unrelated formatting outside diff.

## Behavior owners

| Question | Owner |
|---|---|
| Which event wins or matches? | [src/event/mod.rs](src/event/mod.rs): `candidate_wins`, `compare_events_newest_first`, `Filter::matches`. History limit belongs to selection after matching. |
| Which inputs can enter the store? | [verified.rs](src/event/verified.rs) checks encoding, ID and signature. [client.rs](src/client.rs) checks request filters and supplies relay provenance. [store.rs](src/store.rs) applies admission and eviction rules. |
| Which profile is current? | [profile.rs](src/profile.rs) applies event ordering within one slot. The store owns retained ranks and watch protection. |
| Activation, bounds, cancellation? | [src/streams/](src/streams/mod.rs): `OperationSpec`, `Operation`, `Capacity`, lag outcomes. |
| Demand, cooldown, shutdown? | [src/transport/](src/transport/mod.rs): socket lifecycle. |
| Meaning of relay reply? | [src/relay/protocol.rs](src/relay/protocol.rs): wire decoding, relay ops. Single-relay EOSE ends finite request; live subscription continues. |
| Which relay or member? | [identity.rs](src/relay/identity.rs): identity. [pool.rs](src/relay/pool.rs): reuse. [group.rs](src/relay/group.rs): merging member ops. |

Search literals by meaning, spelling, units, nearby conditions. If one requirement changes two uses together, give rule one owner. Both NIP-01 decoders should count subscription ID characters consistently. Queue capacity 64 and 64-character limit unrelated. Independent boundary test may use literal 64.

## Naming and modules

- Follow owning API and familiar Nostr terms. One clear name per operation. Short names such as `id`/`url` when obvious; include units for ambiguous numeric values.
- `snake_case` for Rust files, modules, functions, variables; `UpperCamelCase` for types/traits; `SCREAMING_SNAKE_CASE` for constants/statics.
- Prefer `new` for construction, `with_*` for config. Use `try_new` to distinguish checked constructor from existing `new`. Fallible `new` fine. Follow the [API compatibility policy](CONTRIBUTING.md#api-compatibility) when renaming public items.
- Choose natural predicates such as `matches`, `contains`, `has_tag_value`, `is_open`. Prefer `*Error` for errors, `*Event` for event enums when suffix clarifies role.
- Keep internals private. Existing `mod.rs` boundaries own subsystem exports; `src/lib.rs` owns deliberate crate exports. Import owning module internally. Demos/integration tests consume public library through `rustic_applesauce::`.
- Keep test-only imports/helpers with tests. Reuse fixtures. Name doubles for role/behavior, such as `FakeTransport`, `PendingConnector`.

## Public APIs

- Prefer `&str`, `&[T]` and `Option<&T>` for borrowed inputs. Return iterators for traversal, owned collections for snapshots.
- Use newtypes or named fields when callers could swap values. Replace ambiguous boolean arguments with enums.
- Prefer standard traits such as `TryFrom` and `FromStr`. Derive when bounds fit. Implement `Default` only when a sensible default exists.
- Use `#[must_use]` when discarding a lazy operation or builder result silently skips work or loses config.
- Use `#[non_exhaustive]` for reports like `RelayFetch` and errors callers can handle generically. Keep outcomes like `FetchEnd` exhaustive when callers must distinguish each case.

## Ownership and behavior

- The [library](src/lib.rs) forbids unsafe code. For movable stream wrappers, explain which fields stay pinned and test moving the wrapper between polls. See [Operation](src/streams/operation.rs) and [SharedView](src/streams/share.rs).
- Borrow to inspect, move into owner, use `Arc` for shared lifetimes.
- Start concrete. Add a trait when callers need interchangeable implementations. Prefer generic inputs. Use `dyn Trait` for runtime dispatch.
- On hot paths, remove needless copies and temporary collections before adding caches or indexes. Include setup cost when comparing lookups.
- Pure decisions take explicit inputs, including time. Keep I/O at edges; concurrent updates have one owner. Release locks/transaction guards before callbacks or `.await`.
- Lazy construction stays inert. Document demand start, cancellation release, last-consumer drop. Distinguish coalescing current value from ordered changes requiring loss reports.
- Decoded events remain untrusted. Preserve signed fields. Before trusted sighting, check original filter, verify through rust-nostr's `nostr` crate. Post-send timeout can leave outcome unknown.

## Errors and diagnostics

- `Option` for ordinary absence; typed `Result` for failures. Public errors implement `Display`, `std::error::Error`. Preserve useful source errors, categories, relay context. No secrets in diagnostics.
- Propagate with `?`; translate at boundary adding meaning. Recoverable stream failures use documented item/error channel. Handle malformed peer input without panic.
- After mutex poisoning, verify or restore protected invariants before reusing state.
- Validate caller-controlled config. Panics only for documented programmer errors or established invariants. Avoid unchecked `unwrap` in fallible library paths. Justified `expect` names invariant.
- Ignore failed send only when outcome no longer matters, such as departed waiting caller. Explain unclear reason. Lint exceptions narrow, with local justification.
- Routine console output belongs to host; library returns values/events/errors. CLI data on stdout, operational diagnostics on stderr.

## Documentation

Use `//!` for module purpose/boundaries, `///` for public API items. Explain effects, ordering, errors, cancellation, limits, panic conditions where relevant. Use intra-doc links and small compiling examples when useful. `no_run` compiles examples needing live service.

Keep comments beside protected invariant. Explain why registration order, capacity bound, compatibility exception matters.

## Tests

Name tests for assertions proved. Default grace duration check proves configured value only. To prove request stays open during grace, observe it while another relay remains pending.

Keep unit tests beside implementation. Large suites may move to sibling `tests.rs`. Use `tests/` for public-API cross-module behavior.

Test pure rules with a small table of independent expected results. Include both permitted and forbidden cases for shared rules. Exercise races through the real manager with a scripted peer. See [Testing](docs/TESTING.md#choosing-where-a-test-goes) for tool selection.

Use controlled time, explicit synchronization. In [group grace test](tests/pool_group.rs), one relay stays silent, preventing every-member completion. For exact deadline, poll without waiting immediately before/at boundary. Open-ended await can advance paused clock past it.
