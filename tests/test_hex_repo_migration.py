"""Regression tests for the digest-hex-named child repository conflict and
the legacy data-volume upgrade (including an interrupted first migration).

The production suite in ``test_layers.py`` covers the general store/API
semantics; these tests pin the exact incident from the task:

* the build machine names a child repository with the 64-hex part of a layer
  digest (``child == digest_hex``);
* parent-first and child-first write orders both succeed and stay pullable
  after restart;
* an old volume using the pre-fix reference encodings is upgraded in place;
* a migration killed halfway is resumed by the next startup on the same
  volume, preserving the original repository names.
"""

from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.migration import MigrationInterrupted, migrate_data_dir
from app.store import LayerStore


def make_client(tmp_path: Path) -> TestClient:
    app = create_app(Settings(data_dir=tmp_path), seed_samples=False)
    return TestClient(app)


@pytest.fixture()
def client(tmp_path):
    with make_client(tmp_path) as c:
        yield c


def sha_hex(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def digest(payload: bytes) -> str:
    return "sha256:" + sha_hex(payload)


# ------------------------------------------------------- hex-named repositories
def test_hex_named_child_parent_first_upload_and_mount(client):
    """Parent already holds the layer; hex-named child upload + mount work."""
    payload = b"parent-first hex child layer\n"
    h = sha_hex(payload)
    d = digest(payload)
    parent = "build/parent"
    child = h  # the build machine names the child with the digest hex

    r = client.post(f"/v2/repositories/{parent}/blobs/uploads/", content=payload)
    assert r.status_code == 200, r.text

    # Raw upload into the hex-named child must not 500.
    r = client.post(f"/v2/repositories/{child}/blobs/uploads/", content=payload)
    assert r.status_code == 200, r.text
    assert r.json()["digest"] == d

    # Explicit cross-repo mount into the hex-named child must also succeed.
    r = client.post(
        "/v1/mounts", json={"source": parent, "target": child, "digest": d}
    )
    assert r.status_code == 200, r.text
    assert r.json()["already_present"] is True

    for repo in (parent, child):
        r = client.get(f"/v2/repositories/{repo}/blobs/{d}")
        assert r.status_code == 200, r.text
        assert r.content == payload


def test_hex_named_child_child_first_then_parent_survives_restart(client, tmp_path):
    """The exact incident order: child (hex) upload first, parent after.

    Both requests succeed; after a restart the parent must still pull the
    layer (the old bug lost the parent reference on reload).
    """
    payload = b"child-first hex child layer\n" * 4
    h = sha_hex(payload)
    d = digest(payload)
    child = h
    parent = "build/parent"

    r = client.post(f"/v2/repositories/{child}/blobs/uploads/", content=payload)
    assert r.status_code == 200, r.text
    r = client.post(f"/v2/repositories/{parent}/blobs/uploads/", content=payload)
    assert r.status_code == 200, r.text

    assert client.get(f"/v2/repositories/{child}/blobs/{d}").content == payload
    assert client.get(f"/v2/repositories/{parent}/blobs/{d}").content == payload

    # Restart the service against the same volume.
    with make_client(tmp_path) as fresh:
        r = fresh.get(f"/v2/repositories/{parent}/blobs/{d}")
        assert r.status_code == 200, r.text
        assert r.content == payload
        r = fresh.get(f"/v2/repositories/{child}/blobs/{d}")
        assert r.status_code == 200, r.text
        assert r.content == payload
        repos = fresh.get("/v1/repositories").json()["repositories"]
        assert d in repos[parent]
        assert d in repos[child]


def test_hex_named_child_v2_mount_convention(client):
    payload = b"v2 mount into hex repo\n"
    h = sha_hex(payload)
    d = digest(payload)
    parent = "ci/parent"
    child = h

    assert client.post(
        f"/v2/repositories/{parent}/blobs/uploads/", content=payload
    ).status_code == 200

    r = client.post(
        f"/v2/repositories/{child}/blobs/uploads/?mount={d}&from={parent}"
    )
    assert r.status_code == 201, r.text
    assert r.headers["docker-content-digest"] == d
    assert client.get(f"/v2/repositories/{child}/blobs/{d}").content == payload


def test_hex_repo_reference_counting_and_reclamation(client):
    payload = b"hex refcount layer\n"
    h = sha_hex(payload)
    d = digest(payload)
    parent = "build/parent"
    child = h

    client.post(f"/v2/repositories/{parent}/blobs/uploads/", content=payload)
    client.post(f"/v2/repositories/{child}/blobs/uploads/", content=payload)

    # Delete the parent reference; the hex child still pulls.
    r = client.delete(f"/v2/repositories/{parent}/blobs/{d}")
    assert r.status_code == 200, r.text
    assert r.json()["reclaimed"] is False
    assert client.get(f"/v2/repositories/{child}/blobs/{d}").status_code == 200

    # Last reference gone -> payload reclaimed.
    r = client.delete(f"/v2/repositories/{child}/blobs/{d}")
    assert r.status_code == 200, r.text
    assert r.json()["reclaimed"] is True
    assert client.get(f"/v1/layers/{d}").status_code == 404


def test_migration_does_not_misread_canonical_hex_named_repo(tmp_path):
    """A canonical volume with repo <H1> holding digest <H2> must be untouched.

    The reversed-legacy decoder must not reinterpret the canonical tree
    ``links/<H1>/<H2>`` as ``repo=<H2>, digest=<H1>``.
    """
    s = LayerStore(Settings(data_dir=tmp_path))
    p1 = b"layer one"
    p2 = b"layer two, different bytes"
    d1, d2 = digest(p1), digest(p2)
    h1 = d1.split(":", 1)[1]

    s.import_blob(p1)
    s.add_reference("test/normal", d1)
    s.import_blob(p2)
    s.add_reference(h1, d2)  # repository named H1 holds the *other* layer

    report = migrate_data_dir(tmp_path)
    assert report.links_created == 0

    reopened = LayerStore(Settings(data_dir=tmp_path))
    assert reopened.list_repo(h1) == [d2]
    assert reopened.list_repo("test/normal") == [d1]
    assert reopened.references(d1) == ["test/normal"]
    assert reopened.references(d2) == [h1]


# ------------------------------------------------------------- legacy volumes
def build_legacy_volume(root: Path) -> dict[str, object]:
    """Create a volume in the pre-fix on-disk encodings.

    The fixture mixes every legacy reference encoding the upgrader supports
    and tells the incident story: a normal parent repo plus a child repo whose
    name is the layer's digest hex.
    """
    root.mkdir(parents=True, exist_ok=True)
    blob_dir = root / "blobs" / "sha256"
    blob_dir.mkdir(parents=True, exist_ok=True)

    payload_a = b"legacy shared layer A (parent + hex child)\n" * 2
    payload_b = b"legacy layer B (parent + refs tree)\n"
    payload_c = b"legacy layer C (flat anchor + manifest)\n"
    ha, hb, hc = sha_hex(payload_a), sha_hex(payload_b), sha_hex(payload_c)
    da, db, dc = f"sha256:{ha}", f"sha256:{hb}", f"sha256:{hc}"

    for h, data in ((ha, payload_a), (hb, payload_b), (hc, payload_c)):
        (blob_dir / h).write_bytes(data)

    def link(payload_hex: str, target: Path) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        os.link(blob_dir / payload_hex, target)

    # 1) Manifest index (the old JSON repository catalogue).
    import json

    (root / "index.json").write_text(
        json.dumps(
            {
                "repositories": {
                    "build/parent": [da, db],
                    ha: [da],  # hex-named child repository
                    "test/old-refs": [db],
                    "test/flat": [dc],
                }
            }
        ),
        encoding="utf-8",
    )

    # 2) Reversed link tree links/<digest-hex>/<repo-path...>.
    link(ha, root / "links" / ha / "build" / "parent")
    link(ha, root / "links" / ha / ha)  # hex child: dir hex == repo hex
    link(hb, root / "links" / hb / "build" / "parent")

    # 3) Alternate per-repo link root refs/<repo>/<hex>.
    link(hb, root / "refs" / "test" / "old-refs" / hb)

    # 4) Flat per-digest anchor links/<hex> (repo attribution via manifest).
    link(hc, root / "links" / hc)

    return {
        "payloads": {da: payload_a, db: payload_b, dc: payload_c},
        "repos": {
            "build/parent": [da, db],
            ha: [da],
            "test/old-refs": [db],
            "test/flat": [dc],
        },
    }


def test_legacy_volume_migration_upgrades_and_preserves_original_repo_names(tmp_path):
    root = tmp_path / "old-volume"
    fixture = build_legacy_volume(root)

    report = migrate_data_dir(root)
    assert report.references_found >= 5
    assert report.links_created >= 1
    assert "manifest:index.json" in report.sources
    assert "link-tree:reversed-links" in report.sources
    assert "link-tree:refs" in report.sources

    # Canonical links exist and share the payload inode (one stored copy).
    for repo, digests in fixture["repos"].items():  # type: ignore[union-attr]
        for d in digests:
            link_path = root / "links" / repo / d.split(":", 1)[1]
            assert link_path.is_file(), f"missing canonical link {link_path}"
            assert os.path.samefile(
                link_path, root / "blobs" / "sha256" / d.split(":", 1)[1]
            )

    # A fresh store opening the upgraded volume reconstructs every repo under
    # its original name and can pull exact bytes.
    store = LayerStore(Settings(data_dir=root))
    for repo, digests in fixture["repos"].items():  # type: ignore[union-attr]
        assert sorted(store.list_repo(repo)) == sorted(digests), repo
        for d in digests:
            fh, blob = store.open_for_repo(repo, d)
            try:
                assert fh.read() == fixture["payloads"][d]  # type: ignore[index]
                assert blob.size == len(fixture["payloads"][d])  # type: ignore[index]
            finally:
                fh.close()

    # Exactly one payload file per distinct digest.
    payload_files = [p.name for p in (root / "blobs" / "sha256").iterdir() if p.is_file()]
    assert sorted(payload_files) == sorted(
        d.split(":", 1)[1] for d in fixture["payloads"]  # type: ignore[union-attr]
    )


def test_legacy_migration_is_idempotent_across_restarts(tmp_path):
    root = tmp_path / "old-volume"
    fixture = build_legacy_volume(root)

    first = migrate_data_dir(root)
    assert first.links_created > 0

    # Startup (which runs migration again) must converge with no new links.
    store = LayerStore(Settings(data_dir=root))
    second = store.migration_report
    assert second.links_created == 0
    assert second.payload_missing == 0

    # Another restart still sees the full reference set.
    again = LayerStore(Settings(data_dir=root))
    for repo, digests in fixture["repos"].items():  # type: ignore[union-attr]
        assert sorted(again.list_repo(repo)) == sorted(digests)


def test_single_record_manifest_shape_is_parsed_not_misread(tmp_path):
    root = tmp_path / "record-volume"
    blob_dir = root / "blobs" / "sha256"
    blob_dir.mkdir(parents=True, exist_ok=True)
    payload = b"single record manifest layer\n"
    h = sha_hex(payload)
    d = f"sha256:{h}"
    (blob_dir / h).write_bytes(payload)
    import json

    (root / "record.json").write_text(
        json.dumps({"repo": "build/parent", "digest": d}), encoding="utf-8"
    )

    report = migrate_data_dir(root)
    assert report.malformed == 0
    store = LayerStore(Settings(data_dir=root))
    assert store.list_repo("build/parent") == [d]
    # The meta key "digest" must not become a phantom repository.
    assert store.list_repo("digest") == []
    assert store.list_repositories() == {"build/parent": [d]}


def test_legacy_text_marker_files_are_migrated(tmp_path):
    """Old builds that wrote ``links/<repo>`` marker files with hex tokens."""
    root = tmp_path / "marker-volume"
    blob_dir = root / "blobs" / "sha256"
    blob_dir.mkdir(parents=True, exist_ok=True)
    payload = b"marker file legacy layer\n"
    h = sha_hex(payload)
    d = f"sha256:{h}"
    (blob_dir / h).write_bytes(payload)

    marker = root / "links" / "ci" / "hex-child"
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text(f"# reference marker\n{d}\n", encoding="utf-8")

    report = migrate_data_dir(root)
    assert report.references_found >= 1
    assert "marker-files:links" in report.sources

    store = LayerStore(Settings(data_dir=root))
    assert store.list_repo("ci/hex-child") == [d]
    fh, _ = store.open_for_repo("ci/hex-child", d)
    try:
        assert fh.read() == payload
    finally:
        fh.close()


def test_interrupted_first_migration_resumes_with_same_volume(tmp_path):
    root = tmp_path / "old-volume"
    fixture = build_legacy_volume(root)

    # Simulate the first startup being killed after exactly one new canonical
    # link was materialised.  No rollback is performed; partial progress stays.
    with pytest.raises(MigrationInterrupted):
        migrate_data_dir(root, fault_after_links=1)

    canonical_link_files = [
        p for p in (root / "links").rglob("*")
        if p.is_file() and p.name != ".migration.lock"
    ]
    # The legacy tree alone already contains several files; the key invariant is
    # that the legacy sources are still present and the volume is on disk.
    assert (root / "index.json").is_file()
    assert (root / "blobs" / "sha256").is_dir()

    # Second startup with the SAME volume must complete migration and recover
    # every pre-upgrade reference under its original repository name.
    store = LayerStore(Settings(data_dir=root))
    for repo, digests in fixture["repos"].items():  # type: ignore[union-attr]
        assert sorted(store.list_repo(repo)) == sorted(digests), repo
        for d in digests:
            fh, _ = store.open_for_repo(repo, d)
            try:
                assert fh.read() == fixture["payloads"][d]  # type: ignore[index]
            finally:
                fh.close()

    # Reference counting still works after the upgrade.
    hex_child = next(r for r in fixture["repos"] if len(r) == 64)  # type: ignore[arg-type]
    child_digest = f"sha256:{hex_child}"
    assert store.delete_reference("build/parent", child_digest) is True
    # Hex child still pulls its layer.
    fh, _ = store.open_for_repo(hex_child, child_digest)
    fh.close()
