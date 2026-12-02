"""Run the VolumeKite control plane with its native client in a fresh local state directory."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import urllib.request


def run(binary, state):
    process = subprocess.Popen(
        [str(binary), "serve", "-state", str(state), "-listen", "127.0.0.1:0", "-interval", "0"],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        ready = process.stdout.readline().split()
        if len(ready) != 2 or ready[0] != "READY":
            raise RuntimeError("server did not report its address")
        endpoint = ready[1]

        def request(method, path, payload=None):
            request = urllib.request.Request(
                endpoint + "/v1" + path,
                method=method,
                data=json.dumps(payload).encode() if payload is not None else None,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(request, timeout=5) as response:
                return json.load(response)

        def client(command, *args):
            result = subprocess.run(
                [str(binary), command, "-endpoint", endpoint, *map(str, args)],
                check=True, capture_output=True, text=True, timeout=15,
            )
            return json.loads(result.stdout)

        client("configure", "-file", Path(__file__).with_name("topology.json"))
        request("PUT", "/claims/first", {"class": "fast", "bytes": 2048})
        request("PUT", "/claims/second", {"class": "fast", "bytes": 4096})
        request("PUT", "/claims/archive", {"class": "keep", "bytes": 4096})
        request("PUT", "/claims/striped", {
            "class": "fast", "bytes": 10000,
            "stripes": ["s-striped-a", "s-striped-b"], "stripeWidth": 4096,
        })
        initial = client("plan", "-claim", "first")
        assert initial["reason"] == "WaitingForConsumer"
        for name in ("first", "second", "striped"):
            request("PUT", f"/claims/{name}/consumer", {"node": "worker-a"})
        request("POST", "/tick")
        bindings = {name: request("GET", f"/claims/{name}/binding") for name in ("first", "second", "archive", "striped")}
        first_id = bindings["first"]["volume"]
        assert bindings["first"]["source"] == "Static" and bindings["second"]["source"] == "Dynamic"
        assert bindings["striped"]["stripes"] == [
            {"device": "s-striped-a", "pool": "east", "bytes": 8192},
            {"device": "s-striped-b", "pool": "east", "bytes": 8192},
        ]
        assert bindings["striped"]["bytes"] == 16384
        payload = state / "input"
        payload.write_bytes(b"VolumeKite\x00fixture\xff")
        first_session = state / "first-session.json"
        second_session = state / "second-session.json"
        start = client("connect", "-volume", first_id, "-node", "worker-a", "-session", first_session)
        write = client("write", "-session", first_session, "-offset", 8, "-file", payload)
        end = client(
            "connect", "-volume", first_id, "-node", "worker-b",
            "-previous", first_session, "-session", second_session,
        )
        output = state / "output"
        read = client("read", "-session", second_session, "-offset", 8, "-length", write["bytes"], "-file", output)
        assert end["epoch"] == start["epoch"] + 1
        assert read == write and output.read_bytes() == payload.read_bytes()

        # A striped volume round-trips a range spanning several stripe units,
        # and the bytes match one contiguous device.
        striped_volume = bindings["striped"]["volume"]
        striped_session = state / "striped-session.json"
        client("connect", "-volume", striped_volume, "-node", "worker-a", "-session", striped_session)
        spanning = bytes((index * 7) % 256 for index in range(9000))
        spanning_path = state / "spanning"
        spanning_path.write_bytes(spanning)
        striped_write = client("write", "-session", striped_session, "-offset", 5000, "-file", spanning_path)
        striped_read = client(
            "read", "-session", striped_session, "-offset", 5000,
            "-length", striped_write["bytes"], "-file", state / "striped-output",
        )
        assert striped_read == striped_write
        assert (state / "striped-output").read_bytes() == spanning

        assert request("POST", "/claims/first/release")["deleted"]
        assert request("POST", "/claims/archive/release")["policy"] == "Retain"
        striped_release = request("POST", "/claims/striped/release")
        assert striped_release["deleted"] and striped_release["detached"]
        capacity = request("GET", "/topology")["capacity"]
        # east: the two 8192-byte children are gone with the released striped
        # volume, leaving the dynamic 'second' volume and the retained archive.
        assert [pool["used"] for pool in capacity] == [4096, 4096]
        print(json.dumps({
            "waiting": initial["reason"],
            "sources": [bindings["first"]["source"], bindings["second"]["source"]],
            "stripedBytes": bindings["striped"]["bytes"],
            "stripedWrite": striped_write["bytes"],
            "handoffEpoch": end["epoch"],
            "verifiedBytes": read["bytes"],
            "sha256": read["sha256"],
            "capacity": capacity,
        }, indent=2))
    finally:
        process.terminate()
        process.wait(timeout=10)
        if process.stdout:
            process.stdout.close()


if __name__ == "__main__":
    binary = Path(sys.argv[1] if len(sys.argv) == 2 else "./volumekite").resolve()
    with tempfile.TemporaryDirectory(prefix="volumekite-demo-") as directory:
        os.chmod(directory, 0o700)
        run(binary, Path(directory))
