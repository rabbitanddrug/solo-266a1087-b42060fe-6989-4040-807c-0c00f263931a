"""Deterministic sample repositories so the API is runnable immediately."""

from __future__ import annotations

import hashlib

from .store import LayerStore

# Repo layout mirrors the build-cache story: two "test" repos already hold
# layers, one "release" repo is where the builder will mount them.
SAMPLE_REPOSITORIES: dict[str, list[bytes]] = {
    "test/registry-a": [
        b"layer: base image filesystem v1\n",
        b"layer: compiler toolchain v1\n",
        b"layer: shared runtime libraries v1\n",
    ],
    "test/registry-b": [
        b"layer: shared runtime libraries v1\n",  # same payload as registry-a
        b"layer: test fixtures v1\n",
    ],
    "release/app": [
        b"layer: builder scratch v1\n",
    ],
}


def digest_of(data: bytes) -> str:
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def seed(store: LayerStore) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for repo, payloads in SAMPLE_REPOSITORIES.items():
        for payload in payloads:
            blob = store.import_blob(payload)
            store.add_reference(repo, blob.digest)
        result[repo] = store.list_repo(repo)
    return result
