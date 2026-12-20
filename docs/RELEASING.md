# Releases

Library + SDK share version; clients version independently. Keep exact SDK pin and lockfile. [Compatibility policy](../CONTRIBUTING.md#api-compatibility).

## Candidate

1. Release PR updates manifest/lockfile; adds `## [VERSION]` to CHANGELOG.md. Note migrations, Rust/target requirements, limits. Versions: `X.Y.Z`, optional `-alpha.N`, `-beta.N`, `-rc.N`.
2. Pass [checks/review](../CONTRIBUTING.md#checks) and affected [downstream replays](TESTING.md#downstream-replay).
3. Run **Release candidate** on reviewed commit, VERSION without `v`. Metadata validation precedes CI/build. Inspect artifacts, `release.json`, `SHA256SUMS`. Retention: 30 days.

Local, clean checkout, Python 3.12+, Rust 1.100.1:

```sh
python3 dev/release.py VERSION --check
python3 dev/release.py VERSION /absolute/new/output
```

Clients require Linux x86-64 GNU host. Candidate never tags or publishes.

## Publish later

Authorize setup: protect environment `release` with reviewers/ref restrictions; confirm crates.io ownership; add environment secret `CARGO_REGISTRY_TOKEN` for Applecider only. Enable repo variable `RELEASE_PUBLISH_ENABLED=true`. Unsupported protection means leave disabled.

Approve release; create/push annotated `vVERSION` on candidate commit. Run **Publish release** with VERSION and successful candidate run ID. Workflow verifies identity/checksums; publishes crate then GitHub assets. Clients publish assets only.

Failure/timeout: inspect remote state before retry. If crate exists, verify source/version; finish GitHub release manually. Never overwrite versions or move released tags. Verify installed result.
