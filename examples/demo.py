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
        initial = client("plan", "-claim", "first")
        assert initial["reason"] == "WaitingForConsumer"
        for name in ("first", "second"):
            request("PUT", f"/claims/{name}/consumer", {"node": "worker-a"})
        request("POST", "/tick")
        bindings = {name: request("GET", f"/claims/{name}/binding") for name in ("first", "second", "archive")}
        first_id = bindings["first"]["volume"]
        assert bindings["first"]["source"] == "Static" and bindings["second"]["source"] == "Dynamic"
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
        assert request("POST", "/claims/first/release")["deleted"]
        assert request("POST", "/claims/archive/release")["policy"] == "Retain"

        # Shared-read class: independent readers coexist and cannot write.
        request("PUT", "/claims/shared", {"class": "readers", "bytes": 1024})
        request("POST", "/claims/shared/reconcile")
        shared_id = request("GET", "/claims/shared/binding")["volume"]
        seed = state / "seed"
        seed.write_bytes(b"shared content")
        seed_session = state / "seed-session.json"
        client("connect", "-volume", shared_id, "-node", "worker-a", "-session", seed_session)
        client("write", "-session", seed_session, "-file", seed)
        seed_credential = json.loads(seed_session.read_text())
        request("POST", f"/volumes/{shared_id}/detach", {
            "node": seed_credential["node"],
            "epoch": seed_credential["epoch"],
            "token": seed_credential["token"],
        })
        reader_sessions = [state / "reader-a.json", state / "reader-b.json"]
        readers = [
            client("connect", "-volume", shared_id, "-node", node, "-read-only", "-session", path)
            for node, path in (("worker-a", reader_sessions[0]), ("worker-b", reader_sessions[1]))
        ]
        reads = [
            client("read", "-session", path, "-length", 14, "-file", state / f"copy{index}")
            for index, path in enumerate(reader_sessions)
        ]
        assert all(read["bytes"] == 14 for read in reads)
        assert all((state / f"copy{index}").read_bytes() == seed.read_bytes() for index in range(2))
        try:
            client("write", "-session", reader_sessions[0], "-file", seed)
            raise AssertionError("read-only attachment accepted a write")
        except subprocess.CalledProcessError:
            pass

        capacity = request("GET", "/topology")["capacity"]
        assert [pool["used"] for pool in capacity] == [8192, 4096]
        print(json.dumps({
            "waiting": initial["reason"],
            "sources": [bindings["first"]["source"], bindings["second"]["source"]],
            "sharedReaders": [reader["node"] for reader in readers],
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
