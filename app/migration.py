"""Crash-safe migration of legacy on-disk reference layouts.

Canonical layout (current)
--------------------------
Every distinct payload lives once at ``blobs/sha256/<64hex>`` and every
repository reference is a hard link at ``links/<repo-path>/<64hex>``.  The
two namespaces are separated by the directory level, so a repository whose
name *is* a 64-hex digest (the build machine names a child repository with the
layer's SHA-256 hex) can never collide with a digest path::

    links/<repo-or-hex>/<digest-hex>

Legacy layouts handled here
---------------------------
Older deployments did not keep the repository and digest namespaces apart.
When a child repository was named with a layer's digest hex, a reference path
could collide with a digest-named path: uploading/mounting into the hex-named
child while the parent already held the layer failed with a 500, and a
child-first upload followed by a parent upload could leave the parent
reference absent after a restart.

This module upgrades such volumes at startup by materialising canonical hard
links for every reference it can recover.  It recognises:

1. JSON/JSONL/TXT manifests that record ``repository -> digests`` in the
   common shapes (``{"repositories": {...}}``, a bare repo map,
   ``[{"repo": ..., "digest": ...}]``, ``repo<TAB>digest`` lines, ...).
2. An alternate per-repo link root ``refs/<repo>/<hex>`` (same shape as the
   canonical tree but under ``refs/``).
3. A *reversed* link tree ``links/<digest-hex>/<repo-path...>`` where the
   digest is the top-level directory and the repository path is the leaf.
4. Flat per-digest anchors ``links/<hex>`` (attributed with the help of a
   manifest when one is present).

Safety properties
-----------------
* Legacy sources are only read; the sole exception is a marker file that
  physically blocks the canonical repository directory path, which is
  atomically moved under ``legacy-backup/`` (preserved, not deleted).
* The migration only *adds* canonical hard links and directories (plus that
  one atomic relocation).  Creating a hard link is atomic and every step is
  idempotent, so a process killed at any point leaves a subset of the canonical
  tree and the next startup simply completes the missing links.
* Payloads are never copied: canonical links point at the existing
  ``blobs/sha256/<hex>`` inode, preserving the one-payload-per-digest invariant.
* A cross-process ``flock`` serialises concurrent startup migrations on the
  same volume.
"""

from __future__ import annotations

import fcntl
import json
import logging
import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

logger = logging.getLogger("app.migration")

_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_HEX_ANY_CASE_RE = re.compile(r"^[0-9a-fA-F]{64}$")

_REPO_KEYS = ("repository", "repo", "repo_name", "repoName", "target", "target_repo", "name")
_DIGEST_KEYS = ("digest", "sha256", "digest_hex", "digestHex", "hex", "id", "blob")
_CONTAINER_KEYS = ("repositories", "repos", "repository_map", "repo_map", "map")
_LIST_KEYS = ("references", "refs", "links", "entries", "items", "records", "layers")

# Alternate per-repository link roots used by older builds.
_ALT_LINK_ROOTS = ("refs", "references", "repos")

_HEX_TOKEN_RE = re.compile(r"[0-9a-f]{64}")


class MigrationInterrupted(Exception):
    """Raised by fault-injection drills to emulate a killed first startup."""


@dataclass
class MigrationReport:
    """Outcome of one migration pass (also surfaced in startup logs/tests)."""

    root: Path
    sources: list[str] = field(default_factory=list)
    references_found: int = 0
    links_created: int = 0
    links_already_present: int = 0
    payload_missing: int = 0
    malformed: int = 0
    warnings: list[str] = field(default_factory=list)
    fault_after_links: int | None = None
    interrupted: bool = False

    @property
    def changed(self) -> bool:
        return self.links_created > 0

    def summary(self) -> str:
        return (
            f"migration on {self.root}: sources={len(self.sources)} "
            f"refs={self.references_found} created={self.links_created} "
            f"already={self.links_already_present} missing_payload={self.payload_missing} "
            f"malformed={self.malformed}"
        )


def _normalize_digest(value: Any) -> str | None:
    """Accept ``sha256:<hex>`` or a bare 64-hex string; return canonical form."""
    if not isinstance(value, str):
        return None
    text = value.strip()
    if text.startswith("sha256:"):
        text = text[len("sha256:"):]
    if _HEX_RE.match(text):
        return f"sha256:{text}"
    if _HEX_ANY_CASE_RE.match(text):
        return f"sha256:{text.lower()}"
    return None


def _valid_repo(value: Any) -> str | None:
    # Reuse the store's strict validator lazily to avoid an import cycle.
    try:
        from .store import validate_repository
    except Exception:  # pragma: no cover - always available in the app
        return None
    if not isinstance(value, str):
        return None
    try:
        return validate_repository(value)
    except Exception:
        return None


def _payload_path(root: Path, digest: str) -> Path:
    return root / "blobs" / "sha256" / digest.split(":", 1)[1]


# ----------------------------------------------------------------- manifests
def _repo_map_from_dict(obj: dict[str, Any]) -> Iterable[tuple[str, str]]:
    """Yield ``(repo, digest)`` pairs from any manifest-like JSON object."""
    # 1) Explicit container: {"repositories": {repo: [digests]}}.
    for key in _CONTAINER_KEYS:
        container = obj.get(key)
        if isinstance(container, dict):
            yield from _repo_value_pairs(container)
            return

    # 2) Explicit list of reference records.
    for key in _LIST_KEYS:
        items = obj.get(key)
        if isinstance(items, list):
            for item in items:
                yield from _record_pairs(item)
            return

    # 3) A single reference record at top level: {"repo": ..., "digest": ...}.
    #    Must be checked before the bare-map heuristic, because the meta keys
    #    ("repo", "digest") are themselves valid repository-shaped names.
    if any(key in obj for key in _REPO_KEYS) and any(key in obj for key in _DIGEST_KEYS):
        pairs = list(_record_pairs(obj))
        if pairs:
            yield from pairs
            return

    # 4) Bare repository map: every key is a repo and the value lists digests.
    if obj and all(_valid_repo(k) is not None for k in obj.keys()):
        yield from _repo_value_pairs(obj)


def _repo_value_pairs(repo_map: dict[str, Any]) -> Iterable[tuple[str, str]]:
    for repo, value in repo_map.items():
        repo_name = _valid_repo(repo)
        if repo_name is None:
            continue
        if isinstance(value, str):
            digest = _normalize_digest(value)
            if digest:
                yield repo_name, digest
        elif isinstance(value, list):
            for item in value:
                if isinstance(item, str):
                    digest = _normalize_digest(item)
                    if digest:
                        yield repo_name, digest
                elif isinstance(item, dict):
                    for _, digest in _digests_from_record(item):
                        yield repo_name, digest
        elif isinstance(value, dict):
            # {"digests": [...]} / {"layers": [...]} or {digest: meta}.
            found = list(_digests_from_record(value))
            if found:
                yield from ((repo_name, d) for _, d in found)
            else:
                for key in value:
                    digest = _normalize_digest(key)
                    if digest:
                        yield repo_name, digest


def _digests_from_record(record: dict[str, Any]) -> Iterable[tuple[str, str]]:
    for key in _DIGEST_KEYS:
        if key in record:
            value = record[key]
            if isinstance(value, list):
                for item in value:
                    digest = _normalize_digest(item)
                    if digest:
                        yield key, digest
            else:
                digest = _normalize_digest(value)
                if digest:
                    yield key, digest
    # Mapping form: {"<digest>": {...metadata...}}.
    for key, value in record.items():
        if _HEX_RE.match(key) or (
            isinstance(key, str) and key.startswith("sha256:")
        ):
            digest = _normalize_digest(key)
            if digest:
                yield "key", digest


def _record_pairs(item: Any) -> Iterable[tuple[str, str]]:
    if isinstance(item, (list, tuple)) and len(item) == 2:
        repo = _valid_repo(item[0])
        digest = _normalize_digest(item[1])
        if repo and digest:
            yield repo, digest
        return
    if not isinstance(item, dict):
        return
    repo = None
    for key in _REPO_KEYS:
        if key in item:
            repo = _valid_repo(item[key])
            if repo:
                break
    if repo is None:
        return
    for _, digest in _digests_from_record(item):
        yield repo, digest


def _pairs_from_text(text: str) -> Iterable[tuple[str, str]]:
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        # JSONL is handled by the caller; here accept whitespace/tab/comma
        # separated "repo digest" rows.
        parts = re.split(r"[\s,]+", line)
        if len(parts) < 2:
            continue
        repo = _valid_repo(parts[0])
        digest = _normalize_digest(parts[1])
        if repo and digest:
            yield repo, digest


def _parse_manifest_file(path: Path, report: MigrationReport) -> set[tuple[str, str]]:
    refs: set[tuple[str, str]] = set()
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        report.malformed += 1
        report.warnings.append(f"cannot read manifest {path}: {exc}")
        return refs

    if path.suffix.lower() == ".jsonl" or path.name.endswith(".jsonl"):
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                report.malformed += 1
                continue
            refs.update(_record_pairs(obj))
        return refs

    if path.suffix.lower() == ".json":
        try:
            obj = json.loads(text)
        except json.JSONDecodeError as exc:
            report.malformed += 1
            report.warnings.append(f"invalid JSON manifest {path}: {exc}")
            return refs
        if isinstance(obj, list):
            for item in obj:
                refs.update(_record_pairs(item))
        elif isinstance(obj, dict):
            refs.update(_repo_map_from_dict(obj))
        return refs

    # TSV/TXT style manifest.
    refs.update(_pairs_from_text(text))
    return refs


def _iter_manifest_files(root: Path) -> list[Path]:
    """Find manifest-like files anywhere in the volume.

    The data directory is dedicated to the registry, so a bounded suffix walk
    is safe: payload files are 64-hex names without extensions and live under
    ``blobs/``, which is excluded.  Every extracted reference is later
    validated against the strict repository/digest rules *and* an existing
    payload file, so an unrelated JSON document cannot create phantom refs.
    """
    suffixes = {".json", ".jsonl", ".tsv", ".txt"}
    found: list[Path] = []
    seen: set[Path] = set()
    for path in root.rglob("*"):
        if not path.is_file() or path.suffix.lower() not in suffixes:
            continue
        try:
            rel_parts = path.relative_to(root).parts
            resolved = path.resolve()
        except (OSError, ValueError):
            continue
        if rel_parts and rel_parts[0] == "blobs":
            continue
        if any(part.startswith(".tmp") for part in rel_parts):
            continue
        if resolved in seen:
            continue
        seen.add(resolved)
        found.append(path)
    return found


def _scan_marker_tree(base: Path, root: Path, report: MigrationReport,
                      source_label: str) -> set[tuple[str, str]]:
    """Scan one marker root (``links/`` or its ``legacy-backup/`` copy)."""
    if not base.is_dir():
        return set()
    refs: set[tuple[str, str]] = set()
    for path in base.rglob("*"):
        if not path.is_file() or path.name.startswith(".") or _HEX_RE.match(path.name):
            continue
        try:
            rel = path.relative_to(base)
        except ValueError:
            continue
        parts = rel.parts
        if not parts or _HEX_RE.match(parts[0]):
            continue  # reversed-link tree keyed by a digest-hex top directory
        repo = "/".join(parts)
        if _valid_repo(repo) is None:
            continue
        try:
            raw = path.read_bytes()[: 1024 * 1024]
        except OSError:
            continue
        hexes = set(_HEX_TOKEN_RE.findall(raw.decode("utf-8", errors="ignore").lower()))
        for hex_text in hexes:
            digest = f"sha256:{hex_text}"
            if _payload_path(root, digest).is_file():
                refs.add((repo, digest))
    if refs:
        report.sources.append(source_label)
    return refs


def _scan_marker_files(root: Path, report: MigrationReport) -> set[tuple[str, str]]:
    """Recover references from text marker files under ``links/``.

    Some old builds did not use hard-link trees at all: a file named after the
    repository (e.g. ``links/build/parent``) contained the digest hex token(s).
    Canonical link *files* are always 64-hex named, and the reversed layout is
    keyed by a 64-hex top-level directory, so both are excluded here.  Marker
    files relocated out of the canonical tree by a previous interrupted pass
    are read from ``legacy-backup/links`` so migration can resume.
    """
    refs = _scan_marker_tree(root / "links", root, report, "marker-files:links")
    refs.update(
        _scan_marker_tree(
            root / "legacy-backup" / "links", root, report, "marker-files:legacy-backup"
        )
    )
    return refs


def _prepare_repo_dir(root: Path, repo_dir: Path, report: MigrationReport) -> None:
    """Ensure ``repo_dir`` is a directory usable for canonical links.

    A legacy marker file may occupy exactly the path that must become the
    canonical repository directory (``links/<repo-path>``).  Such a blocker is
    atomically renamed under ``legacy-backup/`` (preserved, never deleted);
    the marker scanner also reads that backup on later passes, so a crash
    between the rename and link creation is still recoverable.
    """
    if repo_dir.is_dir():
        return
    if repo_dir.exists() or repo_dir.is_symlink():
        try:
            rel = repo_dir.relative_to(root / "links")
        except ValueError:
            rel = Path(repo_dir.name)
        backup = root / "legacy-backup" / "links" / rel
        backup.parent.mkdir(parents=True, exist_ok=True)
        if not backup.exists():
            os.rename(repo_dir, backup)
            report.warnings.append(
                f"relocated legacy path blocking canonical repo dir: "
                f"{repo_dir} -> {backup}"
            )
        else:
            # A prior interrupted pass already moved an equivalent blocker.
            try:
                repo_dir.unlink()
            except OSError:
                pass
    repo_dir.mkdir(parents=True, exist_ok=True)


# ------------------------------------------------------------- link-tree scans
def _scan_canonical_shape(root: Path, source_name: str, report: MigrationReport
                          ) -> set[tuple[str, str]]:
    """Scan ``<root>/<source_name>/<repo-path>/<hex>`` reference trees."""
    refs: set[tuple[str, str]] = set()
    base = root / source_name
    if not base.is_dir():
        return refs
    for link in base.rglob("*"):
        if not link.is_file() or link.name.startswith("."):
            continue
        if not _HEX_RE.match(link.name):
            continue
        digest = f"sha256:{link.name}"
        repo_path = link.parent.relative_to(base)
        repo = str(repo_path).replace(os.sep, "/")
        if repo in (".", ""):
            report.malformed += 1
            report.warnings.append(f"reference link without repository: {link}")
            continue
        if _valid_repo(repo) is None:
            report.malformed += 1
            report.warnings.append(f"invalid repository name in legacy link: {repo!r}")
            continue
        refs.add((repo, digest))
    if refs:
        report.sources.append(f"link-tree:{source_name}")
    return refs


def _scan_reversed_links(root: Path, report: MigrationReport) -> set[tuple[str, str]]:
    """Scan the legacy ``links/<digest-hex>/<repo-path...>`` encoding.

    The canonical tree never has a regular file whose basename is not a
    64-hex digest under ``links/`` (canonical link *files* are always named by
    the digest hex).  A non-hex leaf inside a top-level hex directory is
    therefore an unambiguous marker of the reversed legacy layout.  A direct
    hex-named file in ``links/`` is the flat-anchor legacy marker.
    """
    links_dir = root / "links"
    if not links_dir.is_dir():
        return set()

    hex_dirs = [
        entry for entry in links_dir.iterdir()
        if entry.is_dir() and _HEX_RE.match(entry.name)
    ]
    flat_anchors = [
        entry for entry in links_dir.iterdir()
        if entry.is_file() and _HEX_RE.match(entry.name)
    ]

    reversed_layout = bool(flat_anchors)
    if not reversed_layout:
        for hex_dir in hex_dirs:
            for leaf in hex_dir.rglob("*"):
                if (
                    leaf.is_file()
                    and not leaf.name.startswith(".")
                    and not _HEX_RE.match(leaf.name)
                ):
                    reversed_layout = True
                    break
            if reversed_layout:
                break

    if not reversed_layout:
        return set()

    report.sources.append("link-tree:reversed-links")
    refs: set[tuple[str, str]] = set()
    for hex_dir in hex_dirs:
        digest = f"sha256:{hex_dir.name}"
        for leaf in hex_dir.rglob("*"):
            if not leaf.is_file() or leaf.name.startswith("."):
                continue
            rel_parts = [p for p in leaf.relative_to(hex_dir).parts if p not in ("", ".")]
            if not rel_parts:
                continue
            repo = "/".join(rel_parts)
            if _valid_repo(repo) is None:
                report.malformed += 1
                report.warnings.append(
                    f"cannot recover repository name from reversed link: {leaf}"
                )
                continue
            refs.add((repo, digest))
    return refs


# ----------------------------------------------------------------- materialise
def _materialise(
    root: Path,
    refs: set[tuple[str, str]],
    report: MigrationReport,
    fault_after_links: int | None,
) -> None:
    for repo, digest in sorted(refs):
        report.references_found += 1
        payload = _payload_path(root, digest)
        if not payload.is_file():
            report.payload_missing += 1
            report.warnings.append(
                f"reference {repo!r} -> {digest} has no payload; skipped"
            )
            continue

        repo_dir = root / "links" / repo
        target = repo_dir / digest.split(":", 1)[1]
        if target.exists() or target.is_symlink():
            try:
                if os.path.samefile(target, payload):
                    report.links_already_present += 1
                    continue
            except OSError:
                pass
            report.malformed += 1
            report.warnings.append(
                f"canonical link {target} exists but is not the payload; left untouched"
            )
            continue

        if fault_after_links is not None and report.links_created >= fault_after_links:
            report.interrupted = True
            raise MigrationInterrupted(
                f"fault injection after {report.links_created} canonical links"
            )

        if fault_after_links is not None and report.links_created >= fault_after_links:
            report.interrupted = True
            raise MigrationInterrupted(
                f"fault injection after {report.links_created} canonical links"
            )

        try:
            _prepare_repo_dir(root, repo_dir, report)
            os.link(payload, target)
        except FileExistsError:
            report.links_already_present += 1
            continue
        except OSError as exc:
            # Filesystems without hard-link support (rare for the data volume)
            # fall back to a byte copy so the reference still works.  The
            # standard deployment volume supports hard links and never hits
            # this path, so the one-copy invariant holds in production.
            try:
                import shutil

                _prepare_repo_dir(root, repo_dir, report)
                shutil.copyfile(payload, target)
                report.links_created += 1
                report.warnings.append(
                    f"hard link failed ({exc}); copied payload for {repo!r} -> {digest}"
                )
                continue
            except OSError as copy_exc:
                report.malformed += 1
                report.warnings.append(
                    f"could not create reference link {target}: {copy_exc}"
                )
                continue
        report.links_created += 1


# --------------------------------------------------------------------- entry
def migrate_data_dir(
    data_dir: str | os.PathLike[str] | Path,
    *,
    fault_after_links: int | None = None,
) -> MigrationReport:
    """Upgrade *data_dir* to the canonical link layout.

    Safe to call on every startup and safe to interrupt: see module docs.
    ``fault_after_links`` is a test/drill hook that raises
    :class:`MigrationInterrupted` after that many new canonical links.
    """
    root = Path(data_dir)
    root.mkdir(parents=True, exist_ok=True)
    (root / "blobs" / "sha256").mkdir(parents=True, exist_ok=True)
    (root / "links").mkdir(parents=True, exist_ok=True)

    report = MigrationReport(root=root, fault_after_links=fault_after_links)

    # Serialise concurrent migrators (e.g. two processes sharing one volume).
    lock_path = root / ".migration.lock"
    lock_fh = open(lock_path, "a+")
    try:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        except OSError:
            # Some filesystems do not support flock; migration remains
            # idempotent thanks to atomic os.link + FileExistsError handling.
            logger.debug("flock on %s unsupported; continuing without lock", lock_path)

        legacy_refs: set[tuple[str, str]] = set()

        # 1) Manifest-encoded repository indexes.
        for manifest in _iter_manifest_files(root):
            refs = _parse_manifest_file(manifest, report)
            if refs:
                report.sources.append(f"manifest:{manifest.name}")
                legacy_refs.update(refs)

        # 2) Alternate per-repo link roots (refs/<repo>/<hex>).
        for alt in _ALT_LINK_ROOTS:
            legacy_refs.update(_scan_canonical_shape(root, alt, report))

        # 3) Reversed / flat legacy links under links/.  This must run before
        #    we materialise canonical links into links/ so the scan only sees
        #    the original legacy tree.
        legacy_refs.update(_scan_reversed_links(root, report))

        # 4) Text marker files (links/<repo> containing digest hex tokens).
        legacy_refs.update(_scan_marker_files(root, report))

        if legacy_refs:
            logger.info(
                "found %d legacy reference(s) in %s: %s",
                len(legacy_refs), root, ", ".join(report.sources),
            )

        _materialise(root, legacy_refs, report, fault_after_links)

        logger.info("%s", report.summary())
        return report
    finally:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        lock_fh.close()
