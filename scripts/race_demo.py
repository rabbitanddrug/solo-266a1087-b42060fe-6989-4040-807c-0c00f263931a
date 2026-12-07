#!/usr/bin/env python3
"""Demonstrate the two documented orderings of mount vs source-delete.

Starts an in-process uvicorn server against a temp data dir with a deliberate
verification delay, then races a mount against deleting the source reference.

Usage:  python scripts/race_demo.py
"""
from __future__ import annotations

import hashlib
import os
import socket
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import uvicorn  # noqa: E402

from app.config import Settings  # noqa: E402
from app.main import create_app  # noqa: E402


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http(method, path, body=None, json_body=None, base=""):
    data = body
    headers = {}
    if json_body is not None:
        import json

        data = json.dumps(json_body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def run_case(name: str, expect_mount_win: bool, delete_after: float) -> None:
    data_dir = tempfile.mkdtemp(prefix="race-")
    payload = b"race demo layer " + name.encode()
    digest = "sha256:" + hashlib.sha256(payload).hexdigest()
    settings = Settings(
        data_dir=Path(data_dir),
        debug_verify_delay_seconds=0.6,
        debug_verify_delay_digest=digest,
    )
    app = create_app(settings, seed_samples=False)
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            if http("GET", "/healthz", base=base)[0] == 200:
                break
        except Exception:
            time.sleep(0.05)

    http("POST", "/v2/repositories/test/source/blobs/uploads/", payload, base=base)
    http("POST", "/v2/repositories/test/keep/blobs/uploads/", payload, base=base)

    barrier = threading.Barrier(2)
    result: dict[str, int] = {}

    def mount():
        barrier.wait()
        result["mount"] = http(
            "POST",
            "/v1/mounts",
            json_body={"source": "test/source", "target": "release/target", "digest": digest},
            base=base,
        )[0]

    def delete_source():
        barrier.wait()
        time.sleep(delete_after)
        result["delete"] = http(
            "DELETE", f"/v2/repositories/test/source/blobs/{digest}", base=base
        )[0]

    threads = [threading.Thread(target=mount), threading.Thread(target=delete_source)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    pull = http("GET", f"/v2/repositories/release/target/blobs/{digest}", base=base)
    print(f"\n== {name} ==")
    print(f"mount status      : {result['mount']}")
    print(f"delete-src status : {result['delete']}")
    print(f"target pull       : {pull[0]}, matches={pull[1] == payload if pull[0] == 200 else None}")
    if expect_mount_win:
        assert result["mount"] == 200, "mount should have won the race"
        assert pull[0] == 200 and pull[1] == payload, "target must stay pullable"
    else:
        assert result["mount"] == 409, "mount should have failed after source delete"
        assert pull[0] == 404, "target must be unchanged"
    server.should_exit = True
    thread.join(timeout=5)


def main() -> None:
    # Case 1: source delete lands while verification is still running -> the
    # post-verification re-check fails the mount and the target stays empty.
    run_case("source delete wins (during verification)", expect_mount_win=False, delete_after=0.05)
    # Case 2: delete is delayed until the mount has committed -> the mount
    # succeeds and the target keeps pulling even after the source is gone.
    run_case("mount wins, then source deleted", expect_mount_win=True, delete_after=0.9)
    print("\nAll race cases behaved as documented.")


if __name__ == "__main__":
    main()
