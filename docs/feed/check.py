"""Check the local binaries produced by the standalone Linux build."""
import json
import os
from pathlib import Path
from select import select
import socket
import subprocess
import time

BIN = Path("target/debug")
AUTHOR = json.loads(Path("examples/events.json").read_text())
EXPECTED = """e873c0c18af7cd56ea046516f3b299c265fc23d3e493999def36f37a1f6afb47
d5465e6049939cdd09f384d553de81c97c81bad1393e7c9c107febd60b008d54
cd43ecf7b85195c1478a1d9ac2bc9e969654331c796ab15aa2394daef4e79781
"""


def line(stream, deadline):
    data = bytearray()
    while len(data) < 256:
        if not select([stream], [], [], max(0, deadline - time.monotonic()))[0]:
            break
        byte = os.read(stream.fileno(), 1)
        if not byte or time.monotonic() >= deadline:
            break
        if byte == b"\n":
            return data.decode()
        data.extend(byte)
    raise RuntimeError("missing complete output line before deadline")


def live_run(url, data, mode):
    ids = EXPECTED.splitlines()
    # Leave stdin open. Neither row can wait for EOF or the profile timeout.
    with subprocess.Popen([BIN / "live", url], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        try:
            child.stdin.write(data)
            child.stdin.flush()
            start = time.monotonic()
            deadline = start + 0.8
            if line(child.stdout, deadline) != "cached " + json.loads(data)["id"]:
                raise RuntimeError("wrong cached note")
            if mode == "refused":
                out, err = child.communicate(timeout=4)
                expected = b'Error: "live feed stopped, keep the cached note"\n'
                if child.returncode != 1 or out or err != expected:
                    raise RuntimeError("wrong result after refused subscription")
                return
            if mode == "silent":
                # Keep stdin open through the three-second feed deadline.
                child.wait(timeout=start + 4 - time.monotonic())
                elapsed = time.monotonic() - start
                out, err = child.communicate()
                expected = b'Error: "feed deadline expired, history unresolved, keep the last verified view"\n'
                if elapsed < 2.95 or child.returncode != 1 or out or err != expected:
                    raise RuntimeError("wrong silent feed deadline, output or diagnostic")
                return
            if line(child.stdout, deadline) != "live " + ids[0]:
                raise RuntimeError("wrong live note during refresh")
            out, err = child.communicate(timeout=4)
            if mode == "profile":
                if out != b'profile "alice-x"\nhistory unresolved\n':
                    raise RuntimeError("profile did not update on the live feed")
                if child.returncode or err:
                    raise RuntimeError("live feed failed during a successful refresh")
                return
            if mode == "closed" and b"live read incomplete" not in err:
                raise RuntimeError("profile timeout hid the live failure")
            if mode == "broken" and b"unreadable profile" not in err:
                raise RuntimeError("unreadable metadata went unreported")
            if (child.returncode != 1 or out != b"history unresolved\n"
                    or b"profile refresh timed out" not in err):
                raise RuntimeError("missing profile timeout or history gap")
        finally:
            if child.poll() is None:
                child.kill()


def check(mode, data=None):
    command = [BIN / "examples/relay"]
    if mode:
        command.append(mode)
    with subprocess.Popen(command, stdout=subprocess.PIPE) as peer:
        try:
            url = line(peer.stdout, time.monotonic() + 4)
            if not url.startswith("ws://127.0.0.1:"):
                raise RuntimeError("fixture did not supply its loopback URL")
            if data is not None:
                live_run(url, data, mode)
            else:
                run = subprocess.run([BIN / "feed", url], capture_output=True, text=True, timeout=4)
                expected = EXPECTED.splitlines()[1] + "\n" if mode == "partial" else EXPECTED
                if (run.returncode != int(bool(mode)) or run.stdout != expected
                        or ("incomplete feed" in run.stderr) != bool(mode)):
                    raise RuntimeError("wrong verified rows or diagnostic")
            if peer.wait(timeout=4):
                raise RuntimeError("fixture failed")
        finally:
            if peer.poll() is None:
                peer.kill()


def refused_cache(data):
    edited = json.loads(data)
    edited["content"] = "rejected payload"
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        url = f"ws://127.0.0.1:{listener.getsockname()[1]}/"
        with socket.create_connection(listener.getsockname(), timeout=1):
            listener.settimeout(1)
            listener.accept()[0].close()
        for raw, reason in [
            (json.dumps(edited), "cache verification failed (event id does not match its signed fields), restore the original signed note"),
            ('{"id":"bad","id":"bad"}', "cache decode failed, supply one signed note as JSON"),
            ('{"kind":2,' + data.decode().lstrip()[1:], "cache decode failed, supply one signed note as JSON"),
            ("x" * 65537, "cache line exceeds 64 KiB, supply one smaller signed note"),
            (json.dumps(AUTHOR["LOW_42"]), "expected cached note"),
        ]:
            run = subprocess.run([BIN / "live", url], input=raw, capture_output=True,
                                 text=True, timeout=4)
            if run.returncode != 1 or run.stdout or run.stderr != f'Error: "{reason}"\n':
                raise RuntimeError("wrong cache refusal or unsafe diagnostic")
            if select([listener], [], [], 0)[0]:
                raise RuntimeError("contact during cache refusal")


if __name__ == "__main__":
    cache = subprocess.check_output([BIN / "examples/relay", "cache"], timeout=4)
    refused_cache(cache)
    check(None)
    check("forged")
    check("partial")
    check("live", cache)
    check("initial", cache)
    check("immediate", cache)
    check("silent", cache)
    check("refused", cache)
    check("closed", cache)
    for mode in ("profile", "broken"):
        check(mode, (json.dumps(AUTHOR["NOTE_60"]) + "\n").encode())
    print("Finite, live, profile, interruption and cache refusal checks passed")
