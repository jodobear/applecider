# Releases

Library + SDK share version; clients version independently. Keep exact SDK pin and lockfile. [Compatibility policy](../CONTRIBUTING.md#api-compatibility).

## Candidate

### Readiness review

Before selecting a candidate commit, record the following in the release PR.

- Name the shipped scope and exact commits. Work available only on local
  branches is excluded until separately reviewed and merged. Update release
  notes to describe the selected tree, migrations and known limitations.
- Check package name, repository URL, README commands and artifact names against
  the current repository. The former Timeline client is now
  [Pipsqueak](https://github.com/jodobear/pipsqueak). Clients choose their own
  versions and retain exact SDK pins.
- Record successful CI and affected downstream checks for the candidate tree.
  Preserve intermittent failures and their limits when a retry passes. Decide
  whether each unresolved failure blocks the advertised release behavior.
- Build the candidate from a clean checkout. Check archive contents, source
  identity and checksums. Exercise the packaged crate through a fresh consumer
  and run client smoke checks using the extracted executable.
- Verify publishing ownership, environment protection and required configuration
  before publication. Record unavailable checks as pending. A successful
  candidate build does not establish that publishing is configured.

The release PR should link the successful candidate run and record its commit,
version, artifact checks and remaining limitations. Refresh the candidate after
any change to that commit. Tagging and publication follow the approval below.

### Build candidate

1. Release PR updates manifest/lockfile; adds `## [VERSION]` to CHANGELOG.md. Note migrations, Rust/target requirements, limits. Versions: `X.Y.Z`, optional `-alpha.N`, `-beta.N`, `-rc.N`.
2. Pass [checks/review](../CONTRIBUTING.md#checks) and affected [downstream replays](TESTING.md#downstream-replay).
3. Run **Release candidate** on reviewed commit, VERSION without `v`. Metadata validation precedes CI/build. Inspect artifacts, `release.json`, `SHA256SUMS`. Retention: 30 days.

Local, clean checkout, Python 3.12+, Rust 1.100.1:

```sh
python3 dev/release.py VERSION --check
python3 dev/release.py VERSION /absolute/new/output
```

Library candidate runs extracted-crate all-target tests, doctests and warning-free
docs for default features and `nip19`. Fresh consumers check default API imports
and execute nevent/naddr filter, verified-match and refusal controls. Cargo
metadata must resolve exactly the extracted Applecider source for each consumer.
Each Cargo test invocation must report a positive aggregate passed count,
including doctests. The pointer consumer must print its exact success marker.
Documentation warnings fail the candidate even with encoded rustdoc flags.

Candidate also copies the standalone `docs/feed` project, replaces its parsed
Applecider dependency with the extracted path, builds both binaries plus relay,
and runs `check.py`. It copies the packaged history and signed event fixtures
into `examples`. Public Git pin compatibility remains a separate check.

Clients require Linux x86-64 GNU host. Candidate never tags or publishes.

## Publish later

Authorize setup: protect environment `release` with reviewers/ref restrictions; confirm crates.io ownership; add environment secret `CARGO_REGISTRY_TOKEN` for Applecider only. Enable repo variable `RELEASE_PUBLISH_ENABLED=true`. Unsupported protection means leave disabled.

Approve release; create/push annotated `vVERSION` on candidate commit. Run **Publish release** with VERSION and successful candidate run ID. Workflow verifies identity/checksums; publishes crate then GitHub assets. Clients publish assets only.

Failure/timeout: inspect remote state before retry. If crate exists, verify source/version; finish GitHub release manually. Never overwrite versions or move released tags. Verify installed result.
