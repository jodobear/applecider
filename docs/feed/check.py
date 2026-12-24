"""Check the local binaries produced by the standalone Linux build."""
import os
from pathlib import Path
from select import select
import subprocess
import time

BIN = Path("target/debug")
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


def check(mode):
    command = [BIN / "examples/relay"]
    if mode:
        command.append(mode)
    with subprocess.Popen(command, stdout=subprocess.PIPE) as peer:
        try:
            url = line(peer.stdout, time.monotonic() + 4)
            if not url.startswith("ws://127.0.0.1:"):
                raise RuntimeError("fixture did not supply its loopback URL")
            run = subprocess.run([BIN / "feed", url], capture_output=True, text=True, timeout=4)
            if (run.returncode != int(bool(mode)) or run.stdout != EXPECTED
                    or ("incomplete feed" in run.stderr) != bool(mode)):
                raise RuntimeError("wrong verified rows or diagnostic")
            if peer.wait(timeout=4):
                raise RuntimeError("fixture failed")
        finally:
            if peer.poll() is None:
                peer.kill()


if __name__ == "__main__":
    check(None)
    check("forged")
    print("Clean and forged responses passed")
