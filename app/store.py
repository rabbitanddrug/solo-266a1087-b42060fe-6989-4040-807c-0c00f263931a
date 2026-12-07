"""Content-addressed layer storage with per-repository references.

Design
------
* Every distinct layer payload is stored exactly once as a shared file at
  ``blobs/sha256/<hex>``.
* A repository "holds" a layer by having a hard link at
  ``links/<repo>/<hex>`` pointing at the same inode.  Links are cheap (no
  data copy) and reference counting is therefore exact.
* Deleting a reference removes that repository's link.  The shared payload
  file is unlinked only when the *last* repository link disappears.

Concurrency
-----------
Short critical sections (index lookups, reference insertion/removal, reclaim)
run under one lock.  SHA-256 verification reads the payload *outside* the
lock, so a slow verification of one layer never blocks mounting or deleting
other layers.  On POSIX an open file survives unlink, so verification also
stays coherent if the verified layer's last reference is removed mid-hash.

A mount (source -> target) is committed atomically under the lock after
verification: the source reference is re-checked and the target link is
inserted without releasing the lock.  Consequently either the mount wins
(target keeps the layer even if the source reference is deleted just
after) or the source delete wins (mount fails and the target is untouched).
"""

from __future__ import annotations

import hashlib
import os
import re
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from .config import Settings
from .migration import MigrationReport, migrate_data_dir

_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_REPO_COMPONENT_RE = re.compile(r"^[a-z0-9][a-z0-9._-]*$")
_REPO_RE = re.compile(r"^[a-z0-9][a-z0-9._/-]*$")


class InvalidDigest(Exception):
    pass


class InvalidRepository(Exception):
    pass


class LayerNotFound(Exception):
    pass


class SourceNotMounted(Exception):
    """Source repository does not hold the digest (possibly lost a race)."""


class LayerCorrupt(Exception):
    pass


@dataclass(frozen=True)
class Blob:
    digest: str
    size: int
    created_at: float


def validate_digest(value: str) -> str:
    if not isinstance(value, str) or not value.startswith("sha256:"):
        raise InvalidDigest("digest must be 'sha256:<64 lowercase hex>'")
    hex_part = value[len("sha256:"):]
    if not _HEX_RE.match(hex_part):
        raise InvalidDigest("digest must be 'sha256:<64 lowercase hex>'")
    return value


def validate_repository(value: str) -> str:
    if not isinstance(value, str) or len(value) > 255 or not _REPO_RE.match(value):
        raise InvalidRepository(
            "repository must be a lowercase OCI-style path, e.g. 'build/cache'"
        )
    for component in value.split("/"):
        if not _REPO_COMPONENT_RE.match(component):
            raise InvalidRepository(f"invalid repository path component: {component!r}")
    return value


def _hex(digest: str) -> str:
    return digest.split(":", 1)[1]


class LayerStore:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.root = Path(settings.data_dir)
        self.blobs_dir = self.root / "blobs" / "sha256"
        self.links_dir = self.root / "links"
        self._lock = threading.RLock()
        self._blobs: dict[str, Blob] = {}
        self._links: dict[str, set[str]] = {}
        self._ensure_dirs()
        # Upgrade any pre-fix on-disk reference layout (e.g. a volume where a
        # digest-hex-named child repository collided with digest paths) into
        # the canonical links/<repo>/<hex> tree.  Idempotent and resumable
        # after an interrupted first startup.
        self.migration_report: MigrationReport = migrate_data_dir(self.root)
        self._load()

    # ----------------------------------------------------------------- setup
    def _ensure_dirs(self) -> None:
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self.links_dir.mkdir(parents=True, exist_ok=True)

    def _repo_for_link(self, link_path: Path) -> str:
        return str(link_path.parent.relative_to(self.links_dir)).replace(os.sep, "/")

    def _load(self) -> None:
        with self._lock:
            for entry in self.blobs_dir.iterdir():
                if entry.is_file() and _HEX_RE.match(entry.name):
                    stat = entry.stat()
                    digest = f"sha256:{entry.name}"
                    self._blobs[digest] = Blob(digest, stat.st_size, stat.st_mtime)
            for link in sorted(self.links_dir.rglob("*")):
                if not link.is_file() or link.name.startswith("."):
                    continue
                if not _HEX_RE.match(link.name):
                    continue
                digest = f"sha256:{link.name}"
                if digest not in self._blobs:
                    # Orphaned link (payload lost); do not advertise it.
                    continue
                repo = self._repo_for_link(link)
                try:
                    validate_repository(repo)
                except InvalidRepository:
                    continue
                self._links.setdefault(repo, set()).add(digest)

    # --------------------------------------------------------------- queries
    def blob_info(self, digest: str) -> Blob:
        digest = validate_digest(digest)
        with self._lock:
            blob = self._blobs.get(digest)
        if blob is None:
            raise LayerNotFound(f"layer {digest} is not stored")
        return blob

    def blob_path(self, digest: str) -> Path:
        self.blob_info(digest)
        return self.blobs_dir / _hex(digest)

    def open_for_repo(self, repo: str, digest: str):
        """Open the payload while holding a repository reference.

        The file handle is opened under the lock that guards reference
        removal.  Once open, the payload stays readable even if the last
        reference is deleted concurrently (POSIX keeps the inode alive until
        the descriptor is closed), so a pull can never tear mid-stream.
        """
        repo = validate_repository(repo)
        digest = validate_digest(digest)
        with self._lock:
            if digest not in self._links.get(repo, set()):
                raise LayerNotFound(
                    f"repository {repo!r} has no reference to {digest}"
                )
            blob = self._blobs.get(digest)
            if blob is None:
                raise LayerNotFound(f"layer {digest} is not stored")
            try:
                fh = open(self.blobs_dir / _hex(digest), "rb")
            except FileNotFoundError:
                raise LayerNotFound(f"layer {digest} is not stored")
        return fh, blob

    def references(self, digest: str) -> list[str]:
        digest = validate_digest(digest)
        with self._lock:
            return sorted(repo for repo, links in self._links.items() if digest in links)

    def list_repositories(self) -> dict[str, list[str]]:
        with self._lock:
            return {repo: sorted(links) for repo, links in self._links.items()}

    def list_repo(self, repo: str) -> list[str]:
        repo = validate_repository(repo)
        with self._lock:
            return sorted(self._links.get(repo, set()))

    def has_reference(self, repo: str, digest: str) -> bool:
        repo = validate_repository(repo)
        digest = validate_digest(digest)
        with self._lock:
            return digest in self._links.get(repo, set())

    # -------------------------------------------------------------- mutation
    def import_blob(self, data: bytes) -> Blob:
        """Store payload once, content-addressed; return its metadata."""
        tmp = self.new_temp_path()
        try:
            with open(tmp, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            return self.import_file(tmp)
        finally:
            tmp.unlink(missing_ok=True)

    def new_temp_path(self) -> Path:
        return self.blobs_dir / (
            f".tmp-{os.getpid()}-{threading.get_ident()}-{time.monotonic_ns()}"
        )

    def import_file(self, tmp_path: Path) -> Blob:
        """Hash an already-written body file, then promote it atomically.

        Hashing runs without the global lock, so a large upload does not
        stall mounts or deletes of other layers.
        """
        return self._commit_temp(tmp_path)

    def _commit_temp(self, tmp_path: Path) -> Blob:
        hasher = hashlib.sha256()
        with open(tmp_path, "rb") as fh:
            while True:
                chunk = fh.read(self.settings.hash_chunk_size)
                if not chunk:
                    break
                hasher.update(chunk)
        digest = f"sha256:{hasher.hexdigest()}"
        final = self.blobs_dir / _hex(digest)
        with self._lock:
            existing = self._blobs.get(digest)
            if existing is not None:
                return existing
            os.replace(tmp_path, final)
            stat = final.stat()
            self._blobs[digest] = Blob(digest, stat.st_size, stat.st_mtime)
            return self._blobs[digest]

    def _link_into_repo_locked(self, repo: str, digest: str) -> None:
        """Insert a reference.  Caller must hold ``self._lock``."""
        if digest not in self._blobs:
            raise LayerNotFound(f"layer {digest} is not stored")
        repo_dir = self.links_dir / repo
        repo_dir.mkdir(parents=True, exist_ok=True)
        target = repo_dir / _hex(digest)
        if not target.exists():
            try:
                os.link(self.blobs_dir / _hex(digest), target)
            except FileExistsError:
                pass
            except FileNotFoundError:
                raise LayerNotFound(f"layer {digest} is no longer stored")
        self._links.setdefault(repo, set()).add(digest)

    def add_reference(self, repo: str, digest: str) -> bool:
        """Attach an existing stored layer to a repository (upload path)."""
        repo = validate_repository(repo)
        digest = validate_digest(digest)
        with self._lock:
            existed = digest in self._links.get(repo, set())
            self._link_into_repo_locked(repo, digest)
            return not existed

    def verify_blob(self, digest: str) -> None:
        """Rehash the payload and compare against the digest claim.

        Runs outside the lock on purpose; verification must not serialize
        mounts/deletes of other layers (or even of this one).
        """
        digest = validate_digest(digest)
        path = self.blob_path(digest)
        delay = self.settings.debug_verify_delay_seconds
        if delay > 0 and self.settings.debug_verify_delay_digest in (None, digest):
            time.sleep(delay)
        hasher = hashlib.sha256()
        try:
            with open(path, "rb") as fh:
                while True:
                    chunk = fh.read(self.settings.hash_chunk_size)
                    if not chunk:
                        break
                    hasher.update(chunk)
        except FileNotFoundError:
            raise LayerNotFound(f"layer {digest} is not stored")
        actual = f"sha256:{hasher.hexdigest()}"
        if actual != digest:
            raise LayerCorrupt(
                f"layer {digest} content hashes to {actual}; refusing to mount"
            )

    def mount(self, source: str, target: str, digest: str) -> tuple[Blob, bool]:
        """Attach source's layer to target, verifying ref and content.

        Returns ``(blob, newly_linked)``.  The source-reference re-check and
        target insert are one critical section, so a source delete either
        happens-before (mount fails, target unchanged) or happens-after
        (target keeps its own reference).
        """
        source = validate_repository(source)
        target = validate_repository(target)
        digest = validate_digest(digest)

        with self._lock:
            if digest not in self._links.get(source, set()):
                raise SourceNotMounted(
                    f"source repository {source!r} does not hold {digest}"
                )
            blob = self._blobs.get(digest)
        if blob is None:
            raise SourceNotMounted(f"layer {digest} is no longer stored")

        self.verify_blob(digest)

        with self._lock:
            # Re-check after the (possibly slow) verification: if the source
            # reference was deleted meanwhile, this mount must fail.
            if digest not in self._links.get(source, set()):
                raise SourceNotMounted(
                    f"source repository {source!r} no longer holds {digest}"
                )
            existed = digest in self._links.get(target, set())
            self._link_into_repo_locked(target, digest)
            return blob, not existed

    def delete_reference(self, repo: str, digest: str) -> bool:
        """Remove repo's reference; unlink shared payload when it was the last."""
        repo = validate_repository(repo)
        digest = validate_digest(digest)
        with self._lock:
            links = self._links.get(repo)
            if not links or digest not in links:
                return False
            links.discard(digest)
            if not links:
                self._links.pop(repo, None)
            (self.links_dir / repo / _hex(digest)).unlink(missing_ok=True)
            self._cleanup_empty_dirs(repo)
            # Reclaim decision is made under the same lock as the link removal
            # above, so two concurrent "last reference" deletes cannot both
            # reclaim and cannot double-unlink a re-created payload.
            if not any(digest in refs for refs in self._links.values()):
                self._blobs.pop(digest, None)
                (self.blobs_dir / _hex(digest)).unlink(missing_ok=True)
            return True

    def _cleanup_empty_dirs(self, repo: str) -> None:
        path = self.links_dir / repo
        while path != self.links_dir:
            try:
                path.rmdir()
            except OSError:
                break
            path = path.parent
