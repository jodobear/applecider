"""Stage the standalone feed reader against a local Applecider crate."""
import json
import shutil
import tomllib


def stage(crate, consumer):
    (consumer / "src/bin").mkdir(parents=True)
    (consumer / "examples").mkdir()
    guide = crate / "docs/feed"
    manifest = tomllib.loads((guide / "Cargo.toml.example").read_text())
    # Override the whole dependency table structurally. No pin-text substitution.
    manifest["dependencies"]["applecider"] = {"path": str(crate)}
    text = ""
    for section, values in manifest.items():
        text += "[" + section + "]\n"
        for key, value in values.items():
            if isinstance(value, dict):
                value = "{" + ",".join(k + "=" + json.dumps(v, ensure_ascii=False)
                                       for k, v in value.items()) + "}"
            else:
                value = json.dumps(value)
            text += key + "=" + value + "\n"
    (consumer / "Cargo.toml").write_text(text, encoding="utf-8")
    for source, destination in [
        (guide / "first.rs", "src/main.rs"), (guide / "live.rs", "src/bin/live.rs"),
        (guide / "relay.rs", "examples/relay.rs"), (guide / "check.py", "check.py"),
        (crate / "tests/profile_trace/sdk/history.json", "examples/history.json"),
        (crate / "dev/behavior/reference/events.json", "examples/events.json"),
        (crate / "rust-toolchain.toml", "rust-toolchain.toml"),
    ]:
        shutil.copy2(source, consumer / destination)
