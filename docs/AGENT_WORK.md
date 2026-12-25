# Temporary builds and worktrees

Use [`dev/agent-work`](https://github.com/jodobear/applecider/blob/master/dev/agent-work) on Linux with Python 3.12+, Git, GNU `cp` and the pinned Rust toolchain. Cargo runs offline. Cache dependencies first.

Keep one writer per checkout and a separate target for every checkout and mutation copy. Record your run names. Clean only your own runs. A handoff requires explicit acceptance.

## One command

```sh
dev/agent-work run check -- dev/check
```

`run` creates a private Cargo target and scratch directory. On exit, including failure, SIGINT, SIGTERM or SIGHUP, it stops the process group and removes both directories. Avoid detached services. Cleanup errors fail the run.

Read the JSON result for the evidence directory. Logs and receipts survive cleanup. A receipt records the starting revision. Check the diff and test results separately. Copy required output to `APPLECIDER_EVIDENCE_DIR` before exit. Keep evidence private.

Storage defaults to `applecider-agent` under the system temp directory, grouped by Git repository. For persistent storage, set `APPLECIDER_AGENT_HOME` to the same absolute path outside all checkouts for every command.

## Repeated checks

```sh
dev/agent-work new task --base HEAD --branch work/task
dev/agent-work exec RUN_NAME -- dev/check lib store::
dev/agent-work exec RUN_NAME -- dev/check
dev/agent-work finish RUN_NAME --delivered-to master
```

Replace `RUN_NAME` with the name returned by `new`. Omit `--base` and `--branch` to work in the existing checkout. `exec` retains the target between checks.

After delivery, name the local or remote branch containing the reviewed commits. `finish` removes builds and scratch. It removes an owned worktree only if its HEAD is an ancestor of that branch and it has no changes, untracked or ignored files. Existing checkouts and branches stay. Finish before handoff and report any retained work.

## Dependency reuse

```sh
dev/agent-work run --reuse-deps check -- dev/check
dev/agent-work exec --reuse-deps RUN_NAME -- dev/check
```

The wrapper copies cached `serde` and `serde_json` builds into empty targets. Cargo checks fingerprints and builds Applecider locally. Retry lock conflicts after the other run finishes. Builds default to two jobs and no dev or test debug info.

## Interrupted runs

Inspect `dev/agent-work sweep` at task start. It lists runs idle for 24 hours by default. Age and lock status cannot establish ownership.

After checking your own interrupted run, use `dev/agent-work sweep --run YOUR_RUN_NAME --apply`. Locked runs stay untouched. Never force worktree removal or delete paths by wildcard. Shared cache pruning requires separate maintenance authorization. See `dev/agent-work prune-seeds --help`.

Run `python3 -B dev/test_agent_work.py` after changes to the wrapper.

## Selector state

Use `dev/next-task --help` for commands and `python3 dev/test-next-task.py` for tests. All workers share one external state file. Give each worker a stable owner ID. Resume a claim only after the previous worker stops.

If the backlog or state version changes, stop workers and preserve the state, lock, revisions and evidence. Restore the matching backlog or reconcile in a separate file. Revalidate changed tasks and dependents, including order or wording changes. Recover the full original backlog for older state or requeue unresolved work.

Run `dev/next-task --backlog /absolute/backlog.json --state /absolute/reconciled.json validate` before switching workers. Review completion evidence separately.
