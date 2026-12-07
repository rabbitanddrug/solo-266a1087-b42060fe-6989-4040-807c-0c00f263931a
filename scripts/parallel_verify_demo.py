#!/usr/bin/env python3
"""Show that verifying one slow layer does not block other layers' operations.

Starts an in-process server where verification of layer A is delayed 1s, then
timestamps a mount and a delete of unrelated layer B.

Usage:  python scripts/parallel_verify_demo.py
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


def main() -> None:
    slow_payload = b"slow layer"
    slow = "sha256:" + hashlib.sha256(slow_payload).hexdigest()
    data_dir = Path(tempfile.mkdtemp(prefix="parallel-"))
    settings = Settings(
        data_dir=data_dir,
        debug_verify_delay_seconds=1.0,
        debug_verify_delay_digest=slow,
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

    http("POST", "/v2/repositories/test/source/blobs/uploads/", slow_payload, base=base)
    fast_payload = b"fast layer"
    fast = "sha256:" + hashlib.sha256(fast_payload).hexdigest()
    http("POST", "/v2/repositories/test/source/blobs/uploads/", fast_payload, base=base)

    results: dict[str, tuple[int, float]] = {}

    def slow_mount():
        t0 = time.monotonic()
        status, _ = http(
            "POST",
            "/v1/mounts",
            json_body={"source": "test/source", "target": "release/slow", "digest": slow},
            base=base,
        )
        results["slow"] = (status, time.monotonic() - t0)

    def fast_ops():
        time.sleep(0.1)  # let the slow mount enter verification
        t0 = time.monotonic()
        status, _ = http(
            "POST",
            "/v1/mounts",
            json_body={"source": "test/source", "target": "release/fast", "digest": fast},
            base=base,
        )
        results["fast_mount"] = (status, time.monotonic() - t0)
        t0 = time.monotonic()
        status, _ = http("DELETE", f"/v2/repositories/test/source/blobs/{fast}", base=base)
        results["fast_delete"] = (status, time.monotonic() - t0)

    t1 = threading.Thread(target=slow_mount)
    t2 = threading.Thread(target=fast_ops)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    for label, (status, elapsed) in sorted(results.items()):
        print(f"{label:12s}: status={status} elapsed={elapsed:.3f}s")
    print(f"\nslow-verify elapsed ~1s; fast mount {results['fast_mount'][1]:.3f}s, "
          f"fast delete {results['fast_delete'][1]:.3f}s")
    assert results["slow"][0] == 200
    assert results["fast_mount"][0] == 200
    assert results["fast_delete"][0] == 200
    assert results["fast_mount"][1] < 0.5, "fast mount blocked behind slow verify"
    assert results["fast_delete"][1] < 0.5, "fast delete blocked behind slow verify"
    server.should_exit = True
    thread.join(timeout=5)
    print("\nOK: unrelated mounts/deletes were not serialized behind verification.")


if __name__ == "__main__":
    main()
