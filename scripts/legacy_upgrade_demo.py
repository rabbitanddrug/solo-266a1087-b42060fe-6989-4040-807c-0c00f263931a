#!/usr/bin/env python3
"""Drill: upgrade an old data volume, survive an interrupted first start,
restart on the same volume, and pull every pre-upgrade layer by original repo.

The script builds a volume in the *pre-fix* reference encodings (a JSON
manifest, the reversed ``links/<digest-hex>/<repo>`` tree, an alternate
``refs/<repo>/<hex>`` root and a flat ``links/<hex>`` anchor), then:

1. runs the migration with a checkpoint fault that emulates the first startup
   being killed after some canonical links were materialised;
2. reopens the volume with ``LayerStore`` (the same path as a service restart)
   and verifies every original repository name can pull exact bytes;
3. repeats the interruption with a real ``SIGKILL`` in a child process;
4. checks reference-count deletion semantics after the upgrade.

Usage:  python scripts/legacy_upgrade_demo.py
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.insert(0, PROJECT_ROOT)

from app.config import Settings  # noqa: E402
from app.migration import MigrationInterrupted, migrate_data_dir  # noqa: E402
from app.store import LayerStore  # noqa: E402


def sha_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def build_legacy_volume(root: Path) -> dict:
    """Write a volume shaped like the old (reference-conflict) deployment."""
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

    def hardlink(payload_hex: str, target: Path) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        os.link(blob_dir / payload_hex, target)

    # Old JSON repository catalogue.
    (root / "index.json").write_text(
        json.dumps(
            {
                "repositories": {
                    "build/parent": [da, db],
                    ha: [da],  # child repository named with the digest hex
                    "test/old-refs": [db],
                    "test/flat": [dc],
                }
            }
        ),
        encoding="utf-8",
    )

    # Reversed legacy tree: links/<digest-hex>/<repo-path...>.
    hardlink(ha, root / "links" / ha / "build" / "parent")
    hardlink(ha, root / "links" / ha / ha)
    hardlink(hb, root / "links" / hb / "build" / "parent")

    # Alternate per-repo link root.
    hardlink(hb, root / "refs" / "test" / "old-refs" / hb)

    # Flat per-digest anchor (repository attribution from the manifest).
    hardlink(hc, root / "links" / hc)

    return {
        "payloads": {da: payload_a, db: payload_b, dc: payload_c},
        "repos": {
            "build/parent": [da, db],
            ha: [da],
            "test/old-refs": [db],
            "test/flat": [dc],
        },
        "hex_child": ha,
        "digest_a": da,
    }


def verify_all_repos(store: LayerStore, fixture: dict, label: str) -> list[str]:
    failures: list[str] = []
    for repo, digests in fixture["repos"].items():
        listed = store.list_repo(repo)
        if sorted(listed) != sorted(digests):
            failures.append(f"[{label}] repo {repo!r}: listed {listed} != {digests}")
            continue
        for digest in digests:
            try:
                fh, info = store.open_for_repo(repo, digest)
            except Exception as exc:  # noqa: BLE001
                failures.append(f"[{label}] pull {repo!r} {digest}: {exc!r}")
                continue
            try:
                data = fh.read()
            finally:
                fh.close()
            if data != fixture["payloads"][digest]:
                failures.append(f"[{label}] bytes mismatch for {repo!r} {digest}")
            if info.size != len(fixture["payloads"][digest]):
                failures.append(f"[{label}] size mismatch for {digest}")
    return failures


KILL_DRIVER = """
import os, signal, sys
sys.path.insert(0, {project_root!r})
from app.migration import migrate_data_dir, MigrationInterrupted
root = sys.argv[1]
try:
    migrate_data_dir(root, fault_after_links=3)
except MigrationInterrupted:
    sys.stderr.write("kill-driver: migration checkpoint reached; sending SIGKILL\\n")
    sys.stderr.flush()
    os.kill(os.getpid(), signal.SIGKILL)
sys.stderr.write("kill-driver: migration completed without a fault\\n")
"""


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="legacy-upgrade-demo-"))
    print(f"Working directory: {work}")
    all_failures: list[str] = []

    # ------------------------------------------------- Drill 1: checkpoint fault
    vol1 = work / "volume-checkpoint"
    fixture1 = build_legacy_volume(vol1)
    print("\n[1] Built legacy volume with manifest + reversed + refs + flat layouts")

    try:
        migrate_data_dir(vol1, fault_after_links=1)
        all_failures.append("[1] expected MigrationInterrupted but migration completed")
    except MigrationInterrupted as exc:
        print(f"[1] First startup interrupted at checkpoint: {exc}")

    partial_canonical = [
        p for p in (vol1 / "links").rglob("*")
        if p.is_file() and _is_canonical_link(p, vol1)
    ]
    print(f"[1] Canonical links materialised before interruption: {len(partial_canonical)}")

    print("[1] Restarting service with the SAME volume (LayerStore init runs migration)...")
    store1 = LayerStore(Settings(data_dir=vol1))
    failures = verify_all_repos(store1, fixture1, "checkpoint-resume")
    all_failures.extend(failures)
    if not failures:
        print("[1] PASS: every original repository (including the hex-named child) pulls exact bytes")

    # Reference-count semantics after upgrade: drop parent's A reference; the
    # hex child must still pull; dropping the last reference reclaims the file.
    hex_child = fixture1["hex_child"]
    digest_a = fixture1["digest_a"]
    assert store1.delete_reference("build/parent", digest_a) is True
    fh, _ = store1.open_for_repo(hex_child, digest_a)
    fh.close()
    print("[1] PASS: after deleting the parent reference, the hex child still pulls")
    assert store1.delete_reference(hex_child, digest_a) is True
    payload_a_path = vol1 / "blobs" / "sha256" / digest_a.split(":", 1)[1]
    if payload_a_path.exists():
        all_failures.append("[1] last reference delete did not reclaim payload A")
    else:
        print("[1] PASS: deleting the last reference reclaimed the shared payload")

    # ------------------------------------------- Drill 2: real SIGKILL in a child
    vol2 = work / "volume-sigkill"
    fixture2 = build_legacy_volume(vol2)
    print("\n[2] Built a second legacy volume; launching first startup in a child process")

    env = dict(os.environ)
    env["PYTHONPATH"] = PROJECT_ROOT + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    proc = subprocess.run(
        [sys.executable, "-c", KILL_DRIVER.replace("{project_root!r}", repr(PROJECT_ROOT)), str(vol2)],
        capture_output=True, text=True, env=env,
    )
    print(f"[2] child exit code: {proc.returncode} (negative = killed by signal)")
    if proc.stderr.strip():
        print(f"[2] child stderr: {proc.stderr.strip().splitlines()[-1]}")
    if proc.returncode != -9:
        all_failures.append(f"[2] expected child killed by SIGKILL (-9), got {proc.returncode}")

    print("[2] Restarting with the same volume...")
    store2 = LayerStore(Settings(data_dir=vol2))
    failures = verify_all_repos(store2, fixture2, "sigkill-resume")
    all_failures.extend(failures)
    if not failures:
        print("[2] PASS: recovery after real SIGKILL; all repos pull by original names")

    # A third reopen proves the upgraded volume stays stable across restarts.
    store3 = LayerStore(Settings(data_dir=vol2))
    failures = verify_all_repos(store3, fixture2, "second-restart")
    all_failures.extend(failures)
    if not failures:
        print("[2] PASS: second restart remains fully consistent")

    print("\n" + "=" * 64)
    if all_failures:
        print(f"LEGACY UPGRADE DRILL FAILED ({len(all_failures)} issue(s)):")
        for failure in all_failures:
            print(f"  - {failure}")
        return 1
    print("Legacy upgrade + interruption recovery drill: ALL CHECKS PASSED")
    print(f"Volumes preserved under: {work}")
    return 0


def _is_canonical_link(path: Path, root: Path) -> bool:
    """Heuristic: a link file at links/<repo...>/<64hex> (not a legacy leaf)."""
    if not re.match(r"^[0-9a-f]{64}$", path.name):
        return False
    try:
        rel_parent = path.parent.relative_to(root / "links")
    except ValueError:
        return False
    return str(rel_parent) not in (".", "") and not _looks_like_reversed_leaf(path, root)


def _looks_like_reversed_leaf(path: Path, root: Path) -> bool:
    # In the reversed layout the digest is the top-level hex directory and the
    # link sits below it; canonical links have the repo path above the hex file.
    rel = path.relative_to(root / "links")
    return bool(re.match(r"^[0-9a-f]{64}$", rel.parts[0])) and len(rel.parts) >= 2


if __name__ == "__main__":
    raise SystemExit(main())
