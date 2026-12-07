"""Runtime configuration for the local OCI layer registry."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    """Everything is local-disk based; no external services are required."""

    data_dir: Path
    hash_chunk_size: int = 1024 * 1024

    # Deliberately slowing down verification of one specific layer lets tests
    # and demos observe that unrelated layer operations are not serialized
    # behind a long hash.  Off by default.
    debug_verify_delay_seconds: float = 0.0
    debug_verify_delay_digest: str | None = None

    @classmethod
    def from_env(cls) -> "Settings":
        data_dir = Path(os.environ.get("LAYER_REGISTRY_DATA_DIR", "./data"))
        chunk_size = int(os.environ.get("LAYER_REGISTRY_HASH_CHUNK_SIZE", str(1024 * 1024)))
        delay = float(os.environ.get("DEBUG_VERIFY_DELAY_SECONDS", "0") or "0")
        delay_digest = os.environ.get("DEBUG_VERIFY_DELAY_DIGEST") or None
        return cls(
            data_dir=data_dir,
            hash_chunk_size=chunk_size,
            debug_verify_delay_seconds=delay,
            debug_verify_delay_digest=delay_digest,
        )


def seed_samples_from_env(default: bool = True) -> bool:
    return _env_bool("SEED_SAMPLES", default)
