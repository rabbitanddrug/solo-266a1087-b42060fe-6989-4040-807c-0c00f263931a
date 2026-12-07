#!/usr/bin/env python3
"""End-to-end demo against a running server.

Usage:
  python scripts/demo.py http://127.0.0.1:8000
"""
from __future__ import annotations

import hashlib
import json
import sys
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"


def call(method: str, path: str, body: bytes | None = None, json_body=None):
    data = body
    headers = {}
    if json_body is not None:
        data = json.dumps(json_body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def show(label, status, body):
    try:
        parsed = json.loads(body)
        print(f"{label}: {status} {json.dumps(parsed, ensure_ascii=False)}")
    except Exception:
        print(f"{label}: {status} ({len(body)} bytes)")
    return status, body


payload = b"demo layer payload\n"
digest = "sha256:" + hashlib.sha256(payload).hexdigest()

print(f"layer digest: {digest}")
print("1) upload into test/registry-a")
show("upload", *call("POST", "/v2/repositories/test/registry-a/blobs/uploads/", payload))

print("2) mount test/registry-a -> release/app")
show("mount", *call("POST", "/v1/mounts", json_body={
    "source": "test/registry-a", "target": "release/app", "digest": digest
}))

print("3) pull from target by digest")
st, body = call("GET", f"/v2/repositories/release/app/blobs/{digest}")
print(f"pull: {st}, {len(body)} bytes, matches={body == payload}")

print("4) delete source reference; target still pulls")
show("delete-src", *call("DELETE", f"/v2/repositories/test/registry-a/blobs/{digest}"))
st, body = call("GET", f"/v2/repositories/release/app/blobs/{digest}")
print(f"pull-after-delete: {st}, matches={body == payload}")

print("5) mount from a repo that doesn't hold it -> target stays empty")
show("bad-mount", *call("POST", "/v1/mounts", json_body={
    "source": "test/registry-b", "target": "release/empty", "digest": digest
}))
show("empty-target", *call("GET", "/v2/repositories/release/empty/blobs/"))

print("6) delete the last reference -> payload reclaimed")
show("delete-target", *call("DELETE", f"/v2/repositories/release/app/blobs/{digest}"))
show("layer-gone", *call("GET", f"/v1/layers/{digest}"))
