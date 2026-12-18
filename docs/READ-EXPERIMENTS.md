# Evidence for concurrent reads

These experiments compared the Rust fork at `bb443fb`, before the Applecider rename, with [Applesauce `6642bf39`](https://github.com/hzrd149/applesauce/tree/6642bf3925e5cfdfd4e17174c094609c3f6d2517). Use [the proposed design](CONCURRENT-READS.md) for implementation. These experiments expose internal methods for testing. They ship no new interface. The Rust lab ran 237 unit tests and 27 integration tests successfully. One manual benchmark stayed ignored.

## Ownership

The first [two-view experiment](APPLICATIONS.md#what-broke-in-a-second-view) proved that fetch and follow can interleave. A second experiment used a host-spawned owner, a one-slot command queue, a single pooled subscription, the real client ingestion method and two local readers. The owner held the store directly. Receiver closure and host shutdown could wake it separately from new commands.

- Both readers received Alice. Only one REQ reached the scripted socket. Dropping the first reader left the other active. A forgery failed verification before a valid update arrived.
- Queue a new open, verify another open sees saturation, then drop the last reader before the driver runs. The owner released the old subscription, started a fresh one and ignored a late old-session event. Shutdown closed the replacement even with an abandoned open queued.
- Cancel an open before admission. The next reader still made progress. Dropping it with no other commands woke the owner and produced a CLOSE.

These are separate experiments. The shared-reader prototype supports one exact key. It does not establish fairness under continuous traffic, arbitrary concurrent orderings or reconnect behavior for shared views.

## Timeline

Ran 114 tests in the pinned [model](https://github.com/hzrd149/applesauce/tree/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/__tests__) and [loader](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/__tests__/timeline-loader.test.ts) suites, plus five local probes. All passed. Probe assertions capture observed behavior, including cases we intend to change.

**Equal seconds.** Insert two distinct kind-1 notes at the same second. In immediate mode both the live model and unlimited query returned the last arrival first in each permutation. This agrees with the [sequence comparator](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/models/timeline.ts#L60-L64). Use lower ID first for stable Rust display. Distinguish ordinary notes from competing versions of one replaceable event.

**Changing page caps.** Query seconds 98 through 105. Supply seven notes at 104, 103, 102, 100, 100, 100 and 99. Disable prefetch. Reply newest first with lower IDs first within a second.

| Relay behavior | Observed pinned loader result |
|---|---|
| At most two notes per page | Six notes including second 99. Boundary marked incomplete at 100. |
| Five on the first page, then at most two | Second page repeats two known notes at 100. Loader reports covered after five distinct notes. One note at 100 and the note at 99 remain unseen. |

The [loader compares page sizes](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/loaders/src/loaders/timeline-loader.ts#L590-L608). A previously larger reply cannot rule out a smaller cap later. Our model preserves the gap at 100 and fetches 99. It may conservatively flag a second whose last note was already received.

**Paging model.** Enumerate zero, one or two notes at each of six seconds. Vary positive caps from one through four for each of the first three requests. Repeat the third cap thereafter. All 46,656 runs terminated with every omitted note's second marked unresolved. Separate tests covered the seven-note example, failed pages and superseded attempts. Assumes a fixed dataset and ordered prefix replies. It says nothing about arbitrary omissions, late writes or hostile ordering.

**Local index.** With capacity 31 insert 512 checked notes. For each, add a second source and repeat that source. Compare the indexed top ten against a full scan and sort after each group for all notes, one author and a time interval. All 1,536 comparisons agreed. A two-change queue reported lag. Resnapshot recovered the retained rows and the next revision. In a separate capacity-one test a refused note appeared in neither the index nor the revision. The scratch index scans from the newest entry, so sparse and deep queries still need measurement.

## Scoped reads

In a [Kehto store subscription](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/extra/src/kehto/foundation/pool.ts#L19-L55), preload a signed note from R1. Ask for R2 only and make its request fail immediately. The subscriber received the cached note and a synthetic EOSE. Keep such a host readiness signal distinct from a relay-confirmed reply.

Rust counterexample using the [signed profile fixtures](../src/fixtures.rs) and a three-event store.

1. Insert Alice's higher-ID profile at second 42 from R2, then her older profile at 41 from R2. Insert her lower-ID profile at 42 from R1. Global winner belongs to R1.
2. Insert Bob. Eviction removes R2's 42. Filtering retained Alice profiles by R2 now returns 41 first. R2's reader would silently roll back if the SDK called it current.
3. A separate one-event store receiving R2's 42 then 41 preserved the evicted winner rank and reported no current profile. That protection itself has a [bounded lifetime](DECISIONS.md#profiles-and-store). Do not promise permanent rollback prevention.

## Performance pilot

One Linux machine, i7-1355U, logical CPU 5, Rust 1.100.1 release, Node 26.15, Vitest 5.1.2. Use the same JSON array of 512 distinct signed kind-1 notes, eight authors, shuffled unique seconds, no tags, no network, no eviction. Parse, verify every event and insert into fresh in-memory stores. Exclude startup, empty store construction and output comparison. Check all ordered IDs and the newest 50. For reads, materialize the newest 50 from the populated store 1,000 times.

Use Applesauce's [default verifier](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/packages/core/src/event-store/event-store.ts#L96-L111) with nostr-tools 2.26.1. Repeat with nostr-wasm 0.1.0 using [the examples' verifier](https://github.com/hzrd149/applesauce/blob/6642bf3925e5cfdfd4e17174c094609c3f6d2517/apps/examples/src/extra/verifier.ts#L10-L28) on every event, without sampling. After two TS warmups, launch a fresh Rust binary immediately after each measured TS run. Report median of paired TS time divided by Rust time. Ranges are observed extremes.

| Workload | Pairs | Median speedup | Range |
|---|---:|---:|---:|
| Import vs default JS | 7 | 14.56× | 13.84–19.72× |
| Import vs full WASM | 7 | 4.20× | 3.03–4.70× |
| Newest 50, both sets of reads | 14 | 23.83× | 12.19–42.42× |

The index gave a 14.80× median improvement over Rust scan and sort on the same reads. Applesauce maintains more general indexes and checks. The Rust prototype implements a narrower query. Comparing these end results does not isolate language cost. All three medians fall short of the [100× target](TESTING.md#performance-target). No sustained speed, peak memory, tail latency, live fan-out or mobile claim. Keep both verification baselines.

## First public SDK trial

The [history tests](../tests/profile_trace/sdk/history.rs) now exercise both relay caps through public handles. Both retain six notes, reach second 99 and flag second 100. A separate request to a second relay recovers the seventh note without crediting the first relay. The [cursor model](../src/sdk/history.rs) repeats the 46,656 ordered-prefix cases above. It can flag a fully received second. The gap tells callers where the relay might have omitted rows.

One fresh agent built a [headless consumer](TESTING.md#fresh-consumer-trial) from rustdoc. Default Rust 1.94.1 failed the version check. The first Rust 1.100.1 build passed without source edits. The generated project now pins the toolchain. Hidden checks covered a forged cache entry, live updates during a refresh, timeout, EOSE, changing caps and a refused page. The app compared only the first 20 visible notes. This exercise says nothing about off-screen updates or general agent success rates.

The first [paired runner](TESTING.md#paired-import-and-read-check) run measured the scan separately from the indexed prototype above. A preliminary 8,192-note run on a busy i7-1355U showed faster imports and slower queries than Applesauce in every pair. This prompted the index comparison below.

## Indexed timeline measurements

The [index](../src/store/timeline.rs) holds global and author ranges in one ordered set. A trial with 8,192 distinct authors used about 0.4 MiB more peak process memory than the time-only index. Separate trees for those authors added about 3 MiB. The store adds both positions after admission and removes both on eviction. Repeated sightings leave them alone. Multiple-author reads keep one head per nonempty selected range. Exact IDs keep at most the requested number of distinct matches after each lookup.

Preliminary runs on a busy Linux i7-1355U with Rust 1.100.1 and Node 26.15. Use the [measurement commands](TESTING.md#index-and-live-feed-costs). These measurements compare the first combined time and author index with the Rust scan. The many-author runs below measure the later selection paths. Three alternating pairs per batch, using 1,000 page reads at 512 and 8,192 notes, 100 reads at 65,536. The largest input groups four notes per second and mixes recurring and rare authors.

| Notes | Newest 50, median scan/index time ratio | Observed range | Median peak KiB, scan to index |
|---:|---:|---:|---:|
| 512 | 11.0× | 10.3 to 11.7 | 4,212 to 4,388 |
| 8,192 | 297× | 118 to 374 | 14,872 to 15,736 |
| 65,536 | 2,745× | 2,429 to 6,117 | 94,636 to 101,316 |

Maintaining the index cost more per insert. At 8,192 notes, median time to insert the first 4,096 already verified rows rose from 7.2 to 21.1 ms. Median p95 for a 64-insert eviction burst plus one read rose from 0.39 to 0.63 ms. At 65,536 notes the same burst measurement fell from 22.6 to 1.74 ms. The [SDK replay](TESTING.md#index-and-live-feed-costs) at 8,192 notes gave median p95 of 5.37 ms with the scan and 2.57 ms with the index over five pairs.

### Applesauce comparison

With the bounded tag index, two local queries beat the 100× target across both [paired runs](TESTING.md#paired-import-and-read-check). The common-topic page returned 50 notes. The missing topic returned none. Both selected 1,024 authors. Most other workloads remained below target. These are warm store reads on one busy host. They exclude relay traffic, UI delivery and cold index construction.

Each cell gives the median paired TS/Rust time ratio and observed range. All inputs used 8,192 signed kind-1 events, shuffled unique timestamps and a page limit of 50. The default run at `e2c1f85` used eight authors, 1,000 queries per batch and five pairs per TS verifier. Verification runs during import. Read differences between verifier runs reflect variation.

| Verifier | Import | Newest 50 | One author | 1,024 exact IDs |
|---|---:|---:|---:|---:|
| Default JS | 16.6× (12.5–24.2) | 26.3× (20.4–27.4) | 41.3× (29.2–54.0) | 4.7× (2.9–5.2) |
| Full WASM | 3.6× (3.0–4.1) | 24.7× (15.4–33.2) | 34.2× (23.1–61.8) | 3.6× (1.9–3.7) |

For the mixed feed at `47c129c`, each note had a distinct author. Each column combines ten pairs, five per verifier, 300 queries per read batch. Both seeds selected 1,024 authors. Seed 13 selected 264 common and nine rare notes. Seed 42 selected 235 common and eleven rare notes. An earlier shuffle used low generator bits that correlated with tag assignment. These figures use the corrected shuffle.

| Selected authors | TS first, seed 13, CPU 5 | Rust first, seed 42, CPU 7 |
|---|---:|---:|
| No topic constraint | 8.0× (6.8–13.2) | 8.0× (5.7–9.0) |
| Common topic | 273.1× (164.1–317.2) | 248.7× (183.4–279.8) |
| Rare topic | 17.1× (10.0–26.4) | 15.8× (14.0–26.9) |
| Missing topic | 213.9× (107.9–326.7) | 278.9× (226.8–461.0) |

Median time per common-topic query was about 154–156 µs in Rust and 39 ms in TS. Every pair exceeded 100× for common and missing topics. This feed had at most three tags per note. A missing topic can end at the first lookup when no long rows need checking. These ratios depend on tag frequency, author overlap and list lengths.

### Tag indexing cost

Before the cap, five Rust pairs measured the cost of adding [tag ranges](../src/store/timeline/tags.rs) to the author and time indexes. On the original mixed batch, median peak process memory rose from 17,472 to 17,908 KiB. Filling the first 4,096 verified rows rose from 8.8 to 11.2 ms. Median burst p95 rose from 0.27 to 0.42 ms.

The larger risk came from long lists. Five pairs per input used 512 signed notes with 0, 16, 128 or 512 distinct `p` values per note. At 512 tags per note, indexing every value raised median verified import from 235 to 700 ms. We chose eight tags per event as a conservative initial budget, below the first measured long list. An event with more tags gets one time-ordered entry. Reads must check those events, including for missing topics.

With this cap and the same 512-tag input, median import was 276 ms against 267 ms without the tag index. Median peak process memory was 86,676 against 86,592 KiB. Separate trials ran under changing host load. These figures do not establish an optimal threshold or a byte limit on event bodies.

### Exact IDs

Once an exact-ID page fills, a candidate at or below its last rank cannot improve it. Skipping that insertion improved the shuffled-ID query by a median 1.56× over the prior Rust path in seven alternating pairs (1.31–2.27×). With oldest first, each newer match still forces a replacement. That trial ranged from 0.79× to 1.40×.

## Implementation order

1. Move the scripted owner cases into [profile traces](../tests/profile_trace.rs) against public handles. Keep the direct helpers and their existing rejection counts. Combine two live readers with Bob's independent finite refresh. Test quiet cancellation, flooded input, shutdown, reconnect and a dropped open reply.
2. Add the local bounded snapshot and change cursor. Require agreement with scan and sort under permutation, same-second ties, duplicate sightings, lag, eviction and refusal. Then attach the independent page loader and replay both cap patterns through the scripted relay.
3. Exercise a headless feed in a separate consumer. Give a fresh agent the public docs and an empty project. Require cached first render, continued updates during profile refresh, explicit timeout, gap repair and clean close. Reject private imports, a second ad hoc store or reimplemented verification.
4. Repeat with a second grant, revoke during an in-flight read, then reopen. Check delivery and diagnostic isolation. Keep shared restricted stores disabled until this includes eviction and stale rank history.
5. Measure dense and sparse feeds at 512, 8,192 and 65,536 retained events. Include duplicate sources, ties, bursts and slow readers. Record p95 time to visible update, queue delay, peak bytes, requests and verification counts. Measure author ranges against the global index on each sparse workload. Add bounded verification workers only if inline verification delays control work. Re-run the same accepted cases after each change.

Keep fixtures and cheap deterministic tests local. Use fresh blind trials for meaningful API, usability or discoverability changes; otherwise replay saved consumers. A failed replay needs a preserved input and an explanation of the changed rule. Escalate changes to trust, permissions, dependency policy or public compatibility. Routine implementation choices can proceed from these tests.
