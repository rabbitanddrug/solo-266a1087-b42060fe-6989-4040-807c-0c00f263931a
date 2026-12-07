#!/usr/bin/env python3
"""Runnable API example: digest-hex-named child repositories, both write orders.

Incident scenario
-----------------
The build machine names a *child* repository with the 64-hex part of the
layer's SHA-256 digest, so for ``sha256:<H>`` the child repository is literally
``<H>`` while the parent keeps a normal OCI name such as ``build/parent``.

Before the reference-conflict fix:

* parent-first: uploading or mounting the layer into the hex-named child while
  the parent already held it returned HTTP 500;
* child-first: both uploads returned success, but after a restart the parent
  could no longer pull the layer.

This script walks both orders through the real HTTP API and verifies pulls
from every repository that holds a reference.

Usage
-----
Against Docker Compose (``docker compose up --build``, API on :8000)::

    python scripts/hex_repo_demo.py http://127.0.0.1:8000

Only one order::

    python scripts/hex_repo_demo.py http://127.0.0.1:8000 --order child-first

Self-contained (boots uvicorn in a thread on a temp data volume; no Docker
needed)::

    python scripts/hex_repo_demo.py --local
"""

from __future__ import annotations

import argparse
import hashlib
import json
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


def http_call(method: str, path: str, body: bytes | None = None,
              json_body: dict | None = None, base: str = "") -> tuple[int, bytes]:
    data = body
    headers = {}
    if json_body is not None:
        data = json.dumps(json_body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for_health(base: str, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    last = b""
    while time.monotonic() < deadline:
        try:
            status, body = http_call("GET", "/healthz", base=base)
            if status == 200:
                return
            last = body
        except Exception as exc:  # server still starting
            last = str(exc).encode()
        time.sleep(0.1)
    raise RuntimeError(f"server did not become healthy: {last[:200]!r}")


class Checks:
    def __init__(self) -> None:
        self.failures: list[str] = []
        self.passes = 0

    def expect(self, label: str, condition: bool, detail: str = "") -> None:
        if condition:
            self.passes += 1
            print(f"  PASS  {label}")
        else:
            self.failures.append(f"{label}: {detail}")
            print(f"  FAIL  {label}  {detail}")

    def check_status(self, label: str, status: int, expected: int, body: bytes) -> bool:
        ok = status == expected
        self.expect(label, ok, f"expected {expected}, got {status}: {body[:200]!r}")
        return ok


def run_order(base: str, order: str, payload: bytes, parent: str, checks: Checks) -> None:
    hex_part = hashlib.sha256(payload).hexdigest()
    digest = f"sha256:{hex_part}"
    child = hex_part  # the build machine names the child with the digest hex

    print(f"\n=== order={order} layer={digest} ===")
    print(f"  parent repo : {parent}")
    print(f"  child repo  : {child}  (digest hex used as repository name)")

    if order == "parent-first":
        status, body = http_call(
            "POST", f"/v2/repositories/{parent}/blobs/uploads/", body=payload, base=base
        )
        if not checks.check_status("parent upload", status, 200, body):
            return
        checks.expect("parent upload digest", json.loads(body)["digest"] == digest, body[:200])

        # The exact failing call from the incident: hex-named child uploads
        # the same layer while the parent already has it.
        status, body = http_call(
            "POST", f"/v2/repositories/{child}/blobs/uploads/", body=payload, base=base
        )
        if not checks.check_status("hex-child upload (was 500)", status, 200, body):
            return
        checks.expect("child upload digest", json.loads(body)["digest"] == digest, body[:200])

        # And the explicit mount path into the hex-named child.
        status, body = http_call(
            "POST", "/v1/mounts",
            json_body={"source": parent, "target": child, "digest": digest},
            base=base,
        )
        checks.check_status("mount parent -> hex-child (was 500)", status, 200, body)
    else:
        # Incident order: child first, then parent. Both must succeed and the
        # parent must survive a restart (covered by the pytest restart cases).
        status, body = http_call(
            "POST", f"/v2/repositories/{child}/blobs/uploads/", body=payload, base=base
        )
        if not checks.check_status("hex-child upload first", status, 200, body):
            return
        checks.expect("child upload digest", json.loads(body)["digest"] == digest, body[:200])

        status, body = http_call(
            "POST", f"/v2/repositories/{parent}/blobs/uploads/", body=payload, base=base
        )
        if not checks.check_status("parent upload after child", status, 200, body):
            return
        checks.expect("parent upload digest", json.loads(body)["digest"] == digest, body[:200])

        # Mount from the hex child into a normal second repo as well.
        mount_target = f"{parent}-mounted"
        status, body = http_call(
            "POST", "/v1/mounts",
            json_body={"source": child, "target": mount_target, "digest": digest},
            base=base,
        )
        checks.check_status("mount hex-child -> normal repo", status, 200, body)
        status, body = http_call(
            "GET", f"/v2/repositories/{mount_target}/blobs/{digest}", base=base
        )
        checks.expect("mount target pulls bytes", status == 200 and body == payload,
                      f"status={status} len={len(body)}")

    # Every repository holding a reference must pull the exact bytes.
    for repo in (parent, child):
        status, body = http_call(
            "GET", f"/v2/repositories/{repo}/blobs/{digest}", base=base
        )
        checks.expect(f"pull {repo[:24]}...", status == 200 and body == payload,
                      f"status={status} bytes={len(body)} match={body == payload}")

    status, body = http_call("GET", f"/v1/layers/{digest}", base=base)
    if status == 200:
        refs = json.loads(body)["references"]
        checks.expect("layer reports both repositories",
                      parent in refs and child in refs, f"refs={refs}")
        print(f"  references  : {refs}")
    else:
        checks.expect("layer metadata", False, f"status={status} body={body[:200]!r}")


def start_local_server() -> tuple[str, object, threading.Thread, str]:
    import uvicorn

    from app.config import Settings
    from app.main import create_app

    data_dir = tempfile.mkdtemp(prefix="hex-repo-demo-")
    app = create_app(Settings(data_dir=Path(data_dir)), seed_samples=False)
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{port}"
    wait_for_health(base)
    print(f"Started in-process API on {base} (data volume: {data_dir})")
    return base, server, thread, data_dir


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("base", nargs="?", default="http://127.0.0.1:8000",
                        help="API base URL (default: http://127.0.0.1:8000)")
    parser.add_argument("--order", choices=("both", "parent-first", "child-first"),
                        default="both", help="which write order to exercise")
    parser.add_argument("--local", action="store_true",
                        help="boot an in-process uvicorn server on a temp volume")
    args = parser.parse_args()

    server = None
    thread = None
    data_dir = None
    base = args.base
    if args.local:
        base, server, thread, data_dir = start_local_server()

    checks = Checks()
    try:
        scenarios = [
            ("parent-first", b"hex-repo demo: parent uploads before hex child\n"),
            ("child-first", b"hex-repo demo: hex child uploads before parent\n"),
        ]
        for order, payload in scenarios:
            if args.order != "both" and args.order != order:
                continue
            parent = f"demo/{order}"
            run_order(base, order, payload, parent, checks)
    finally:
        if server is not None:
            server.should_exit = True
            thread.join(timeout=5)

    print(f"\n{'=' * 60}\nchecks passed: {checks.passes}")
    if checks.failures:
        print(f"checks FAILED: {len(checks.failures)}")
        for failure in checks.failures:
            print(f"  - {failure}")
        return 1
    print("All hex-named-repository API checks passed for the requested order(s).")
    if data_dir:
        print(f"(temp data volume left at {data_dir} for inspection)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
