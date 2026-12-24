# Working on Applecider

Work from task, current checkout, diff.

Use [CONTRIBUTING.md](CONTRIBUTING.md) for issue/PR scope, checks, review. Use [STYLE.md](STYLE.md) for Rust conventions. Keep shared policy in those files.

## Before editing

- State requested outcome, behavior to preserve, smallest check. Plan in conversation unless task requests file.
- Define independent [executable acceptance](docs/TESTING.md#executable-behavior) before implementation. Inspect inventory/gaps; preserve unsupported cases.
- Trace real caller through behavior owner and tests. Search equivalent helpers, literals, fixtures. Check deletion, config, standard library, existing dependencies before adding mechanisms.
- For performance work, measure the caller's baseline before editing.
- Read the [Lean plan](docs/LEAN.md) before formal proof work, edits to a covered rule or its dependencies, or claims of formal verification.
- Verify uncertain assumptions against locked versions, enabled features, target, signatures, failure paths. Check unfamiliar flags with tool help. Compile small example when source leaves doubt. Revise plan before relying on assumption.

## While working

- Implement named change only. Extend existing path. Preserve unrelated local edits. Follow the [API compatibility policy](CONTRIBUTING.md#api-compatibility).
- Follow [incremental delivery](docs/PRODUCT.md#incremental-delivery). State what completes this step, including cleanup and callbacks. Use the [review rules](CONTRIBUTING.md#review) before changing expected results. Never waive a failed check yourself.
- For PR reviews, record the base and head commits with findings and outstanding checks. On a new revision, compare against the last reviewed head. If unavailable, review the current diff in full. Use the [shared verdicts](CONTRIBUTING.md#findings-and-follow-up). A merge recommendation grants no permission to merge.
- Keep a deterministic test for each confirmed regression. When a failure class recurs, identify the cause and give prevention one owner. Prefer a test or automated check. If automation cannot observe it, add a scoped rule to the owning guide. Show how it catches the repeat.
- Make failures observable. Never silently broaden query, bypass verification, report unconfirmed success. Retry uncertain writes only under explicit caller policy. Never implement cryptography yourself.
- If a proof breaks, preserve the counterexample and report the affected theorem and gap. Never weaken the claim, add assumptions or skip checks just to pass.

Return result, evidence, material uncertainty. For local-only tasks, report actionable follow-ups without remote changes. Create/update issues or PRs, push, merge, publish only when authorized.

Apply [cross-project coordination](CONTRIBUTING.md#cross-project-coordination)
for task-related reports, comments, links and PRs across Applecider, Kili,
Pipsqueak and Komori. Task authorization includes that coordination within scope.

## Parallel development

- Use [owned temporary work](docs/AGENT_WORK.md) for new disposable builds and worktrees. Each task cleans only runs and disposable paths it created. Coordinate overlapping paths without transferring cleanup authority. Finish owned runs before handoff; report retained work and cleanup failures. Required evidence belongs outside disposable scratch.
- Check `git worktree list`, branch and diff before editing. Use separate checkouts for concurrent writers. Give each checkout and mutation-test copy its own Cargo target directory. Sharing one can silently reuse another checkout's test binary.
- Assign overlapping work to one integrator. Only integrate commits their owners released. Keep focused tests local. If concurrent builds slow checks, compare elapsed time and resource use alone and together. Have the integrator stagger heavy suites when contention costs time. Keep all required checks.
- For concurrent reads, start with [current behavior](docs/CONCURRENT-READS.md#available-now) and `dev/check reads`. Run the [SDK traces](tests/profile_trace/sdk.rs) and [timeline tests](tests/timeline.rs) against the integrated tree after store or relay changes. Reconcile overlapping work before merging. Keep the full [native and change-specific checks](CONTRIBUTING.md#checks).
- Keep admission, eviction and profile rank history in the store. Reuse the client's verified ingestion path. When changing either, check a refused insert followed by EOSE and verify the reported drop, unchanged revision and empty local result.
- Use [paired measurements](docs/TESTING.md#paired-import-and-read-check) for performance claims.
- Run `dev/integrate <local-revision>` on committed work before combining concurrent branches. Record both printed hashes. Resolve conflicts on an integration branch. Rerun after either input moves.

## Autonomous assignments

When asked to complete a plan, continue through its authorized scope. Use the plan's order, review requirements and stopping point. For application work, check [roadmap dependencies and closure evidence](docs/ROADMAP.md).

- Resume from evidence. Check the active branch, diff, last verified commit and any open review before replaying work. Keep one writer per checkout. Leave unrelated work intact.
- Pick the next unmet caller behavior. Preserve a failing input, fix the owner, rerun that case and its nearest positive control. Reuse local fixtures before more research.
- When available, run `dev/check profile_trace follow_advances_after_eose_and_closes_on_stop` for a focused integration example or `dev/check lib store::` for store unit tests. Empty selections fail. Run `dev/check` for native checks before handoff. Read the failing log first. Apply all additional [checks for the change](CONTRIBUTING.md#checks), including mutation, platform or performance checks where applicable.
- Keep a compact checkpoint outside the repo. Record branch and commit, pending edits, observed failure, verification commands and counts, evidence paths, review or CI state, next unmet case. Resume from that checkpoint after interruption. Never infer completion from a clean checkout alone.
- Follow [consumer trial rules](docs/TESTING.md#fresh-consumer-trial) for fresh trials versus replay and evidence.
- Continue after routine test or review failures. Revisit the hypothesis when the same failure repeats. Pause for missing authority, a consequential change in trust or product scope, a hard resource limit, or a blocker with no productive local work left. Preserve the counterexample and state the smallest decision needed.
