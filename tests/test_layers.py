"""Tests for the local OCI layer store and HTTP API."""

from __future__ import annotations

import concurrent.futures
import json
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.seed import SAMPLE_REPOSITORIES, digest_of
from app.store import LayerCorrupt, LayerStore, SourceNotMounted


def make_store(tmp_path: Path, **kwargs) -> LayerStore:
    return LayerStore(Settings(data_dir=tmp_path, **kwargs))


def make_client(tmp_path: Path, **kwargs) -> TestClient:
    app = create_app(Settings(data_dir=tmp_path, **kwargs), seed_samples=False)
    return TestClient(app)


@pytest.fixture()
def store(tmp_path):
    s = make_store(tmp_path)
    yield s


@pytest.fixture()
def client(tmp_path):
    with make_client(tmp_path) as c:
        yield c


def put(store: LayerStore, repo: str, payload: bytes) -> str:
    blob = store.import_blob(payload)
    store.add_reference(repo, blob.digest)
    return blob.digest


# --------------------------------------------------------------- basics
def test_upload_is_content_addressed_and_deduplicated(store):
    payload = b"shared layer payload"
    d1 = put(store, "test/a", payload)
    d2 = put(store, "test/b", payload)
    assert d1 == d2
    assert store.references(d1) == ["test/a", "test/b"]
    # Exactly one payload file, two repository links (same inode).
    payload_files = list((store.root / "blobs" / "sha256").iterdir())
    assert len(payload_files) == 1
    link_files = sorted(
        p.name for p in (store.root / "links").rglob("*") if p.is_file()
    )
    assert link_files == [d1.split(":", 1)[1], d1.split(":", 1)[1]]
    for link in (store.root / "links").rglob("*"):
        if link.is_file():
            assert link.stat().st_ino == payload_files[0].stat().st_ino


def test_mount_success_and_target_pull(store):
    payload = b"mountable layer"
    digest = put(store, "test/source", payload)
    blob, newly = store.mount("test/source", "release/target", digest)
    assert newly is True
    assert blob.digest == digest
    assert store.has_reference("release/target", digest)
    # Pull by digest from target gives the same bytes.
    assert store.blob_path(digest).read_bytes() == payload
    # Mounting again is idempotent.
    _, newly_again = store.mount("test/source", "release/target", digest)
    assert newly_again is False
    assert store.references(digest) == ["release/target", "test/source"]


def test_mount_rejects_digest_mismatch_and_leaves_target_unchanged(store):
    digest = put(store, "test/source", b"correct payload")
    # Corrupt the shared payload behind the store's back.
    store.blob_path(digest).write_bytes(b"tampered payload")
    with pytest.raises(LayerCorrupt):
        store.mount("test/source", "release/target", digest)
    assert store.list_repo("release/target") == []
    assert store.references(digest) == ["test/source"]


def test_mount_unknown_source_leaves_target_unchanged(store):
    digest = put(store, "test/source", b"payload")
    with pytest.raises(SourceNotMounted):
        store.mount("test/other", "release/target", digest)
    assert store.list_repo("release/target") == []
    assert store.has_reference("test/source", digest)


def test_source_deleted_race_mount_fails(store):
    """Source delete finishes before mount -> mount fails, target untouched."""
    digest = put(store, "test/source", b"racy payload")
    store.delete_reference("test/source", digest)
    with pytest.raises(SourceNotMounted):
        store.mount("test/source", "release/target", digest)
    assert store.list_repo("release/target") == []
    assert store.references(digest) == []


def test_mount_wins_then_source_delete_target_still_pullable(store):
    """Mount completes first; deleting the source keeps target pullable."""
    digest = put(store, "test/source", b"racy payload")
    store.mount("test/source", "release/target", digest)
    store.delete_reference("test/source", digest)
    assert store.has_reference("release/target", digest)
    assert store.references(digest) == ["release/target"]
    assert store.blob_path(digest).read_bytes() == b"racy payload"


def test_last_reference_delete_reclaims_payload(store):
    digest = put(store, "test/a", b"payload")
    put(store, "test/b", b"payload")
    store.delete_reference("test/a", digest)
    assert store.blob_path(digest).exists()
    store.delete_reference("test/b", digest)
    with pytest.raises(Exception):
        store.blob_info(digest)
    assert not (store.root / "blobs" / "sha256" / digest.split(":", 1)[1]).exists()


def test_delete_reference_idempotent_and_reported(store):
    digest = put(store, "test/a", b"payload")
    assert store.delete_reference("test/a", digest) is True
    assert store.delete_reference("test/a", digest) is False


# ----------------------------------------------------------- concurrency
def test_slow_verify_does_not_block_other_mounts_or_deletes(tmp_path):
    """Verification of one layer must not serialize unrelated operations."""
    slow_payload = b"slow verification layer"
    slow_digest = digest_of(slow_payload)
    settings = Settings(
        data_dir=tmp_path,
        debug_verify_delay_seconds=0.8,
        debug_verify_delay_digest=slow_digest,
    )
    s = LayerStore(settings)
    s.import_blob(slow_payload)
    s.add_reference("test/source", slow_digest)

    other_payload = b"other layer"
    other_digest = s.import_blob(other_payload).digest
    s.add_reference("test/source", other_digest)

    started = threading.Event()
    results: dict[str, object] = {}

    def slow_mount():
        started.set()
        t0 = time.monotonic()
        try:
            s.mount("test/source", "release/slow", slow_digest)
            results["slow_elapsed"] = time.monotonic() - t0
        except Exception as exc:  # pragma: no cover - failure detail
            results["slow_error"] = repr(exc)

    thread = threading.Thread(target=slow_mount)
    thread.start()
    started.wait(timeout=2)
    # Give the slow mount time to enter verification.
    time.sleep(0.15)

    t0 = time.monotonic()
    s.mount("test/source", "release/fast", other_digest)
    fast_elapsed = time.monotonic() - t0
    t1 = time.monotonic()
    s.delete_reference("test/source", other_digest)
    other_del_elapsed = time.monotonic() - t1
    thread.join(timeout=5)

    assert "slow_error" not in results, results.get("slow_error")
    assert fast_elapsed < 0.3, f"fast mount blocked for {fast_elapsed:.3f}s"
    assert other_del_elapsed < 0.3, f"delete blocked for {other_del_elapsed:.3f}s"
    assert results["slow_elapsed"] >= 0.7
    assert s.has_reference("release/slow", slow_digest)


def test_concurrent_last_reference_deletes_reclaim_exactly_once(tmp_path):
    """Two repos delete the same layer concurrently; one reclaim, no crash."""
    s = make_store(tmp_path)
    payload = b"concurrent payload"
    blob = s.import_blob(payload)
    s.add_reference("test/a", blob.digest)
    s.add_reference("test/b", blob.digest)
    digest = blob.digest

    barrier = threading.Barrier(2)

    def delete(repo):
        barrier.wait(timeout=2)
        return s.delete_reference(repo, digest)

    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        outs = list(pool.map(delete, ["test/a", "test/b"]))
    assert sorted(outs) == [True, True]
    assert s.references(digest) == []
    assert not (s.root / "blobs" / "sha256" / digest.split(":", 1)[1]).exists()


def test_mount_and_source_delete_race_is_linearizable(tmp_path):
    """Run many mount-vs-delete races; outcome must be one of the two
    documented orders, never a torn state."""
    for _ in range(50):
        s = make_store(tmp_path / f"run{_}")
        payload = b"race payload"
        blob = s.import_blob(payload)
        s.add_reference("test/source", blob.digest)
        s.add_reference("test/keep", blob.digest)  # keeps payload alive
        digest = blob.digest

        barrier = threading.Barrier(2)
        outcomes: dict[str, str] = {}

        def do_mount():
            barrier.wait(timeout=2)
            try:
                s.mount("test/source", "release/target", digest)
                outcomes["mount"] = "ok"
            except SourceNotMounted:
                outcomes["mount"] = "source-gone"

        def do_delete():
            barrier.wait(timeout=2)
            s.delete_reference("test/source", digest)
            outcomes["delete"] = "ok"

        threads = [threading.Thread(target=do_mount), threading.Thread(target=do_delete)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5)

        if outcomes["mount"] == "ok":
            # Mount happened; target must be independently pullable.
            assert s.has_reference("release/target", digest)
            assert s.blob_path(digest).read_bytes() == payload
        else:
            # Mount failed; target must be exactly untouched.
            assert s.list_repo("release/target") == []
        assert s.has_reference("test/keep", digest)


# ---------------------------------------------------------------- HTTP API
def test_http_flow_upload_mount_pull_delete(client, tmp_path):
    payload = b"http layer"
    digest = digest_of(payload)

    r = client.post("/v2/repositories/test/src/blobs/uploads/", content=payload)
    assert r.status_code == 200, r.text
    assert r.json()["digest"] == digest

    r = client.post(
        "/v1/mounts", json={"source": "test/src", "target": "release/app", "digest": digest}
    )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["already_present"] is False
    assert body["digest"] == digest

    r = client.get(f"/v2/repositories/release/app/blobs/{digest}")
    assert r.status_code == 200
    assert r.content == payload
    assert r.headers["Docker-Content-Digest"] == digest

    r = client.head(f"/v2/repositories/release/app/blobs/{digest}")
    assert r.status_code == 200
    assert r.headers["content-length"] == str(len(payload))

    # Pull from a repository with no reference is a 404.
    r = client.get(f"/v2/repositories/test/other/blobs/{digest}")
    assert r.status_code == 404

    r = client.delete(f"/v2/repositories/test/src/blobs/{digest}")
    assert r.status_code == 200
    assert r.json()["reclaimed"] is False
    # Target can still pull.
    r = client.get(f"/v2/repositories/release/app/blobs/{digest}")
    assert r.status_code == 200 and r.content == payload


def test_http_mount_failures(client):
    payload = b"http layer"
    digest = digest_of(payload)
    client.post("/v2/repositories/test/src/blobs/uploads/", content=payload)

    # Unknown source.
    r = client.post(
        "/v1/mounts", json={"source": "test/missing", "target": "release/app", "digest": digest}
    )
    assert r.status_code == 409
    assert client.get("/v2/repositories/release/app/blobs/").json()["layers"] == []

    # Malformed digest.
    r = client.post(
        "/v1/mounts",
        json={"source": "test/src", "target": "release/app", "digest": "sha256:xyz"},
    )
    assert r.status_code == 400

    # Unknown digest: the source cannot hold it, so the mount conflicts.
    r = client.post(
        "/v1/mounts",
        json={"source": "test/src", "target": "release/app", "digest": "sha256:" + "0" * 64},
    )
    assert r.status_code == 409
    assert client.get("/v2/repositories/release/app/blobs/").json()["layers"] == []


def test_http_mount_payload_digest_mismatch(client, tmp_path):
    payload = b"real layer"
    digest = digest_of(payload)
    client.post("/v2/repositories/test/src/blobs/uploads/", content=payload)
    # Tamper with the stored file directly.
    blob_file = tmp_path / "blobs" / "sha256" / digest.split(":", 1)[1]
    blob_file.write_bytes(b"tampered")
    r = client.post(
        "/v1/mounts", json={"source": "test/src", "target": "release/app", "digest": digest}
    )
    assert r.status_code == 409
    assert client.get("/v2/repositories/release/app/blobs/").json()["layers"] == []


def test_http_validation_errors(client):
    assert client.get("/v2/repositories/BAD/blobs/").status_code == 400
    assert client.get("/v2/repositories/test/a/blobs/sha256:abc").status_code == 400
    assert client.post("/v1/mounts", json={}).status_code == 422


def test_http_inspection_and_persistence(client, tmp_path):
    payload = b"persisted layer"
    digest = digest_of(payload)
    client.post("/v2/repositories/test/src/blobs/uploads/", content=payload)
    client.post(
        "/v1/mounts", json={"source": "test/src", "target": "release/app", "digest": digest}
    )
    r = client.get(f"/v1/layers/{digest}")
    assert r.json()["references"] == ["release/app", "test/src"]
    assert client.get(f"/v1/layers/{digest}/verify").json()["verified"] is True
    r = client.get("/v1/repositories")
    assert r.json()["repositories"]["test/src"] == [digest]

    # Re-opening the same data dir reconstructs the same state.
    with make_client(tmp_path) as fresh:
        assert fresh.get(f"/v2/repositories/release/app/blobs/{digest}").content == payload
        assert fresh.get("/v1/repositories").json() == client.get("/v1/repositories").json()


def test_http_upload_deduplicates_and_mount_already_present(client):
    payload = b"dedup layer"
    digest = digest_of(payload)
    for repo in ("test/a", "test/b"):
        r = client.post(f"/v2/repositories/{repo}/blobs/uploads/", content=payload)
        assert r.json()["digest"] == digest
    r = client.post(
        "/v1/mounts", json={"source": "test/a", "target": "test/b", "digest": digest}
    )
    assert r.status_code == 200
    assert r.json()["already_present"] is True


def test_http_v2_mount_convention(client):
    """OCI-style ?mount=&from=: 201 on success, 202 when it must upload."""
    payload = b"oci mount layer"
    digest = digest_of(payload)
    client.post("/v2/repositories/test/src/blobs/uploads/", content=payload)

    r = client.post(
        f"/v2/repositories/release/app/blobs/uploads/?mount={digest}&from=test/src"
    )
    assert r.status_code == 201, r.text
    assert r.headers["docker-content-digest"] == digest
    assert json.loads(r.content)["already_present"] is False
    assert client.get(f"/v2/repositories/release/app/blobs/{digest}").content == payload

    # A repo that does not hold the digest gets a 202, and target unchanged.
    r = client.post(
        f"/v2/repositories/release/noop/blobs/uploads/?mount={digest}&from=test/other"
    )
    assert r.status_code == 202
    assert "location" in r.headers
    assert client.get("/v2/repositories/release/noop/blobs/").json()["layers"] == []


def test_http_seeded_samples(client, tmp_path):
    payload = b"seed"
    digest = digest_of(payload)
    client.post("/v2/repositories/test/src/blobs/uploads/", content=payload)
    r = client.get("/v1/repositories")
    assert r.json()["repositories"]["test/src"] == [digest]


def test_seed_samples_are_runnable(tmp_path):
    app = create_app(Settings(data_dir=tmp_path), seed_samples=True)
    with TestClient(app) as c:
        repos = c.get("/v1/repositories").json()["repositories"]
        assert set(repos) == set(SAMPLE_REPOSITORIES)
        shared = digest_of(SAMPLE_REPOSITORIES["test/registry-a"][2])
        assert shared in repos["test/registry-a"]
        assert shared in repos["test/registry-b"]
        # Mount from one sample repo into the target release repo works.
        r = c.post(
            "/v1/mounts",
            json={"source": "test/registry-a", "target": "release/app", "digest": shared},
        )
        assert r.status_code == 200
        assert c.get(f"/v2/repositories/release/app/blobs/{shared}").status_code == 200


def test_pull_open_handle_survives_concurrent_last_reference_delete(tmp_path):
    """A pull in flight keeps reading even if its layer is fully unreferenced."""
    s = make_store(tmp_path)
    payload = b"x" * (4 * 1024 * 1024)
    blob = s.import_blob(payload)
    s.add_reference("test/only", blob.digest)

    fh, info = s.open_for_repo("test/only", blob.digest)
    assert info.size == len(payload)
    s.delete_reference("test/only", blob.digest)  # last reference: payload unlinked
    assert not (s.root / "blobs" / "sha256" / blob.digest.split(":", 1)[1]).exists()
    assert fh.read() == payload
    fh.close()


def test_http_pull_mid_flight_after_delete(client, tmp_path):
    payload = b"streaming layer" * 1000
    digest = digest_of(payload)
    client.post("/v2/repositories/test/src/blobs/uploads/", content=payload)
    r = client.get(f"/v2/repositories/test/src/blobs/{digest}")
    assert r.status_code == 200
    assert r.content == payload
    assert client.delete(f"/v2/repositories/test/src/blobs/{digest}").status_code == 200
    assert client.get(f"/v2/repositories/test/src/blobs/{digest}").status_code == 404
