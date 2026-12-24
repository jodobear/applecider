# Pinning the CI helpers

Applecider maintains the selector, PR evidence checks and their common tests in
[shared](shared). Consumers own their workflows, job names, guide lists and
reviewed link destinations. The tooling pin is independent of Cargo and the SDK.

Guidance accepts a small vocabulary for coordination and review. An unfamiliar
word, including one in a link label, can send an ordinary edit through full
checks. Keep the original wording. Review vocabulary changes alongside
command examples, additions and removals before updating a pin.

Use inline Markdown links for local files and anchors. Both CI routes check
those destinations. Formatted paths in prose run full checks. Review the
rendered paths flagged in the verdict, especially where underscores could
mean emphasis or a literal filename. The scanner checks simple references
and cannot resolve every Markdown ambiguity.

## Update or roll back

Use a reviewed Applecider checkout containing the requested commit and the
consumer's current pin, if any. Set `REVISION` to the full target commit ID.
Set `CONSUMER` to the consumer root with an existing `dev` directory.
For a rollback use the previous reviewed tooling commit. Run in Applecider.

```sh
dev/export-shared "$REVISION" "$CONSUMER"
dev/export-shared --check "$REVISION" "$CONSUMER"
```

The exporter requires `dev/shared/pin.py` to match the requested commit
before loading it. Other modules come from committed blobs. Keep the
consumer's `dev/shared` directory exclusive to the export. Before replacement,
the exporter compares the existing files with their recorded source commit.
It refuses edits even when the local checksums have been rewritten.
If an edit or interrupted update prevents verification, preserve the changed
files and restore the last reviewed copy before retrying.

Compare the pin with the approved source commit using `--check` during review.
It compares every file without executing consumer code. Review the consumer
diff for changes outside the export and rerun the export to confirm a clean
diff after committing. Keep the generated files and pin together in one commit.

## Offline checks

Run in the consumer, including in a clean clone and a Git archive.

```sh
(cd dev/shared && sha256sum --check --strict SHA256SUMS)
python3 -IB dev/shared/pin.py
python3 -B dev/test-passed-pr.py
python3 -OB dev/test-passed-pr.py
```

The checksum list covers the full revision and all five modules. The local
verifier also checks the file set and modes. These checks detect drift.
Someone who edits both files and checksums can reproduce a consistent local
copy, so the independent source comparison remains necessary.

Keep bytecode caches outside the generated directory. Disable bytecode writes
before importing shared modules in the adapter. Run the offline checks before
adopting a pin. Preserve project tests alongside the common `PassedPr` and
`Guidance` cases. No consumer job needs an Applecider checkout or a download
to run these helpers.
