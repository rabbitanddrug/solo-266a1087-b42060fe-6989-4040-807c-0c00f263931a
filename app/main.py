"""FastAPI application: local OCI layer registry + cross-repo mount API."""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from .config import Settings, seed_samples_from_env
from .store import (
    InvalidDigest,
    InvalidRepository,
    LayerCorrupt,
    LayerNotFound,
    LayerStore,
    SourceNotMounted,
    validate_digest,
    validate_repository,
)


class MountRequest(BaseModel):
    source: str = Field(..., description="Repository that already holds the layer")
    target: str = Field(..., description="Repository to attach the layer to")
    digest: str = Field(..., description="sha256:<hex> of the layer")


class MountResponse(BaseModel):
    digest: str
    size: int
    source: str
    target: str
    already_present: bool
    message: str


def _map_store_error(exc: Exception) -> HTTPException:
    if isinstance(exc, InvalidDigest):
        return HTTPException(status_code=400, detail=str(exc))
    if isinstance(exc, InvalidRepository):
        return HTTPException(status_code=400, detail=str(exc))
    if isinstance(exc, SourceNotMounted):
        return HTTPException(status_code=409, detail=str(exc))
    if isinstance(exc, LayerNotFound):
        return HTTPException(status_code=404, detail=str(exc))
    if isinstance(exc, LayerCorrupt):
        return HTTPException(status_code=409, detail=str(exc))
    return HTTPException(status_code=500, detail="internal error")


def get_store(request: Request) -> LayerStore:
    return request.app.state.store


async def _body_to_temp(request: Request, store: LayerStore) -> Path:
    """Stream the request body to disk without buffering it in memory."""
    tmp = store.new_temp_path()
    with open(tmp, "wb") as fh:
        async for chunk in request.stream():
            if chunk:
                fh.write(chunk)
        fh.flush()
        os.fsync(fh.fileno())
    return tmp


def _close_on_finish(fh):
    """Yield an open payload file in chunks, always closing it."""
    try:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            yield chunk
    finally:
        fh.close()


def create_app(
    settings: Settings | None = None,
    *,
    seed_samples: bool | None = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    if seed_samples is None:
        seed_samples = seed_samples_from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        store = LayerStore(settings)
        if seed_samples:
            from .seed import seed

            seed(store)
        app.state.store = store
        yield

    app = FastAPI(
        title="Local OCI layer registry",
        description=(
            "Content-addressed OCI layer storage. Layers are shared between "
            "repositories and can be mounted cross-repository without a "
            "re-upload. Implements the read/upload subset of the Docker "
            "Registry v2 blob API plus an explicit mount endpoint."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )

    @app.get("/healthz", tags=["meta"])
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    # ------------------------------------------------------------- v2 blobs
    @app.head("/v2/", include_in_schema=False)
    @app.get("/v2/", include_in_schema=False)
    def v2_root() -> Response:
        return Response(status_code=200)

    @app.post("/v2/repositories/{repo:path}/blobs/uploads/", tags=["blobs"])
    async def upload_layer(
        repo: str,
        request: Request,
        store: LayerStore = Depends(get_store),
        mount: str | None = None,
        from_: str | None = Query(default=None, alias="from"),
    ) -> Response:
        """Upload a layer, or mount it from another repo.

        Without query parameters this is a simple (non-chunked) upload: the
        raw layer is the body, is hashed server-side, and the repository
        receives a reference to the shared file.

        With ``?mount=<digest>&from=<repo>`` this follows the OCI
        cross-repository mount convention: 201 when the layer was mounted,
        202 (with an upload Location) when the caller should upload instead.
        Target state changes only on 201.
        """
        try:
            validate_repository(repo)
            if mount is not None:
                source = validate_repository(from_ or "")
                validate_digest(mount)
                try:
                    blob, newly = store.mount(source, repo, mount)
                except (SourceNotMounted, LayerNotFound):
                    return Response(
                        status_code=202,
                        headers={
                            "Location": f"/v2/repositories/{repo}/blobs/uploads/",
                            "Docker-Upload-UUID": "",
                        },
                    )
                return Response(
                    status_code=201,
                    headers={
                        "Location": f"/v2/repositories/{repo}/blobs/{blob.digest}",
                        "Docker-Content-Digest": blob.digest,
                    },
                    media_type="application/json",
                    content=MountResponse(
                        digest=blob.digest,
                        size=blob.size,
                        source=source,
                        target=repo,
                        already_present=not newly,
                        message="mounted",
                    ).model_dump_json(),
                )
            tmp = None
            try:
                tmp = await _body_to_temp(request, store)
                blob = store.import_file(tmp)
            finally:
                if tmp is not None:
                    tmp.unlink(missing_ok=True)
            store.add_reference(repo, blob.digest)
        except Exception as exc:  # noqa: BLE001 - translated to HTTP below
            if isinstance(exc, HTTPException):
                raise
            raise _map_store_error(exc) from exc
        return Response(
            status_code=200,
            media_type="application/json",
            content=json.dumps(
                {
                    "digest": blob.digest,
                    "size": blob.size,
                    "repository": repo,
                    "uploaded": True,
                }
            ),
            headers={"Docker-Content-Digest": blob.digest},
        )

    @app.get("/v2/repositories/{repo:path}/blobs/{digest}", tags=["blobs"])
    def download_layer(repo: str, digest: str, store: LayerStore = Depends(get_store)):
        """Serve a layer only if this repository holds a reference to it.

        The payload file is opened under the reference lock; an open
        descriptor keeps the bytes readable even if the last reference is
        deleted while the response is streaming (no torn download).
        """
        try:
            validate_repository(repo)
            validate_digest(digest)
            fh, blob = store.open_for_repo(repo, digest)
        except Exception as exc:
            raise _map_store_error(exc) from exc
        return StreamingResponse(
            _close_on_finish(fh),
            media_type="application/octet-stream",
            headers={
                "Docker-Content-Digest": digest,
                "Content-Length": str(blob.size),
            },
        )

    @app.head("/v2/repositories/{repo:path}/blobs/{digest}", tags=["blobs"])
    def head_layer(repo: str, digest: str, store: LayerStore = Depends(get_store)) -> Response:
        try:
            validate_repository(repo)
            validate_digest(digest)
            fh, blob = store.open_for_repo(repo, digest)
        except Exception as exc:
            raise _map_store_error(exc) from exc
        fh.close()
        return Response(
            status_code=200,
            headers={
                "Docker-Content-Digest": digest,
                "Content-Length": str(blob.size),
            },
        )

    @app.delete("/v2/repositories/{repo:path}/blobs/{digest}", tags=["blobs"])
    def delete_layer(repo: str, digest: str, store: LayerStore = Depends(get_store)) -> dict:
        """Remove this repository's reference.  Shared file goes away last."""
        try:
            validate_repository(repo)
            validate_digest(digest)
            removed = store.delete_reference(repo, digest)
        except Exception as exc:
            raise _map_store_error(exc) from exc
        if not removed:
            raise HTTPException(
                status_code=404,
                detail=f"repository {repo!r} has no reference to {digest}",
            )
        remaining = store.references(digest)
        return {
            "digest": digest,
            "repository": repo,
            "deleted": True,
            "remaining_references": remaining,
            "reclaimed": not remaining,
        }

    @app.get("/v2/repositories/{repo:path}/blobs/", tags=["blobs"])
    def list_layers(repo: str, store: LayerStore = Depends(get_store)) -> dict:
        try:
            validate_repository(repo)
        except Exception as exc:
            raise _map_store_error(exc) from exc
        return {"repository": repo, "layers": store.list_repo(repo)}

    # ---------------------------------------------------------- mount API
    @app.post("/v1/mounts", response_model=MountResponse, tags=["mount"])
    def mount_layer(payload: MountRequest, store: LayerStore = Depends(get_store)) -> MountResponse:
        """Mount a layer from source repo into target repo.

        The source reference and the stored payload are both verified:
        * source must currently reference the digest (re-checked atomically
          after hashing, so a racing delete makes this mount fail),
        * the shared file's actual SHA-256 must equal the digest.
        On success the target can pull by digest with no re-upload; on any
        failure the target's reference set is untouched.
        """
        try:
            blob, newly_linked = store.mount(payload.source, payload.target, payload.digest)
        except Exception as exc:
            raise _map_store_error(exc) from exc
        return MountResponse(
            digest=blob.digest,
            size=blob.size,
            source=payload.source,
            target=payload.target,
            already_present=not newly_linked,
            message="mount verified and target can pull by digest",
        )

    @app.get("/v1/layers/{digest}", tags=["inspect"])
    def layer_details(digest: str, store: LayerStore = Depends(get_store)) -> dict:
        try:
            validate_digest(digest)
            blob = store.blob_info(digest)
        except Exception as exc:
            raise _map_store_error(exc) from exc
        return {
            "digest": blob.digest,
            "size": blob.size,
            "references": store.references(digest),
        }

    @app.get("/v1/layers/{digest}/verify", tags=["inspect"])
    def verify_layer(digest: str, store: LayerStore = Depends(get_store)) -> dict:
        """Re-hash a layer on demand and report whether it is intact."""
        try:
            validate_digest(digest)
            store.verify_blob(digest)
        except Exception as exc:
            raise _map_store_error(exc) from exc
        return {"digest": digest, "verified": True}

    @app.get("/v1/repositories", tags=["inspect"])
    def all_repositories(store: LayerStore = Depends(get_store)) -> dict:
        return {"repositories": store.list_repositories()}

    return app


app = create_app()
