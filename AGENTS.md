# Working on Rustic Applesauce

Work from task, current checkout, diff.

Use [CONTRIBUTING.md](CONTRIBUTING.md) for issue/PR scope, checks, review. Use [STYLE.md](STYLE.md) for Rust conventions. Keep shared policy in those files.

## Before editing

- State requested outcome, behavior to preserve, smallest check. Plan in conversation unless task requests file.
- Trace real caller through behavior owner and tests. Search equivalent helpers, literals, fixtures. Check deletion, config, standard library, existing dependencies before adding mechanisms.
- For performance work, measure the caller's baseline before editing.
- Read the [Lean plan](docs/LEAN.md) before formal proof work, edits to a covered rule or its dependencies, or claims of formal verification.
- Verify uncertain assumptions against locked versions, enabled features, target, signatures, failure paths. Check unfamiliar flags with tool help. Compile small example when source leaves doubt. Revise plan before relying on assumption.

## While working

- Implement named change only. Extend existing path. Preserve unrelated local edits. Follow the [API compatibility policy](CONTRIBUTING.md#api-compatibility).
- Make failures observable. Never silently broaden query, bypass verification, report unconfirmed success. Retry uncertain writes only under explicit caller policy. Never implement cryptography yourself.
- If a proof breaks, preserve the counterexample and report the affected theorem and gap. Never weaken the claim, add assumptions or skip checks just to pass.

Return result, evidence, material uncertainty. For local-only tasks, report actionable follow-ups without remote changes. Create/update issues or PRs, push, merge, publish only when authorized.
