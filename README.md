# Local OCI layer registry with cross-repository mounts

A small FastAPI service that stores OCI image layers content-addressed on
local disk and lets a build machine **mount** a layer already present in one
repository into another repository, without re-uploading it.

## Why this shape

* The building machine submits source repository, target repository and a
  SHA-256 digest. A successful mount makes the target pullable by digest.
* Mounting verifies **both** that the source repository currently references
  the digest **and** that the shared payload actually hashes to that digest.
* All repositories share one payload file per digest. That file is removed only
  when the last repository reference disappears.
* A mount racing a source-reference deletion is linearizable: either the
  mount commits first (target keeps the layer, source may then disappear) or
  the delete commits first (mount fails and the target is unchanged).
* Verifying one layer never blocks mounts or deletes of other layers.

## Layout

```
app/
  config.py     environment settings (data dir, hash chunk size, debug delay)
  store.py      content-addressed store + per-repo hard-link references
  migration.py  crash-safe upgrade of pre-fix (hex-namespace-colliding) volumes
  main.py       FastAPI routes (Registry v2 blob subset + /v1/mounts)
  seed.py       deterministic sample repositories (test/registry-a, -b, release/app)
tests/
  test_layers.py               unit, HTTP and concurrency/race tests
  test_hex_repo_migration.py   hex-named child repos (both orders) + legacy migration
scripts/
  demo.py                       end-to-end HTTP walkthrough against a running server
  hex_repo_demo.py              hex-named child repo, both write orders (HTTP example)
  legacy_upgrade_demo.py        old-volume migration + interrupted-start recovery drill
  race_demo.py                  mount vs source-delete, both orderings
  parallel_verify_demo.py       slow verification of one layer vs other ops
Dockerfile
docker-compose.yml
requirements.txt / requirements-dev.txt
```

## Run with Docker Compose

```bash
docker compose up --build
```

The API is at `http://127.0.0.1:8000` (Swagger UI at `/docs`), and the data
volume is persisted as `layer-data`. Sample repositories are seeded on start
(`SEED_SAMPLES=true`).

## Run locally without Docker

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload
```

Then run the demo against it:

```bash
python scripts/demo.py http://127.0.0.1:8000
```

## API

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/v2/repositories/{repo}/blobs/uploads/` | Upload a layer (raw body, hashed server-side). |
| `POST` | `/v2/repositories/{repo}/blobs/uploads/?mount=<digest>&from=<source>` | OCI cross-repo mount: `201` on success, `202` if the caller must upload. |
| `POST` | `/v1/mounts` | Explicit mount API: JSON `{source, target, digest}`. |
| `GET`/`HEAD` | `/v2/repositories/{repo}/blobs/{digest}` | Pull a layer; only if the repo holds a reference. |
| `DELETE` | `/v2/repositories/{repo}/blobs/{digest}` | Drop this repo's reference (payload reclaimed when last). |
| `GET` | `/v2/repositories/{repo}/blobs/` | List digests referenced by a repo. |
| `GET` | `/v1/layers/{digest}` | Layer metadata + all referencing repos. |
| `GET` | `/v1/layers/{digest}/verify` | Re-hash the payload on demand. |
| `GET` | `/v1/repositories` | All repos and their digests. |

Repository names are OCI-style lowercase paths such as `test/registry-a`,
`release/app`.

### Example (curl)

```bash
# Upload a layer into the test registry.
DIGEST="sha256:$(sha256sum layer.tar | cut -d' ' -f1)"
curl -sS --data-binary @layer.tar \
  http://127.0.0.1:8000/v2/repositories/test/registry-a/blobs/uploads/

# Mount it into the release repo without re-uploading.
curl -sS -X POST http://127.0.0.1:8000/v1/mounts \
  -H 'Content-Type: application/json' \
  -d "{\"source\":\"test/registry-a\",\"target\":\"release/app\",\"digest\":\"$DIGEST\"}"

# Pull from the target.
curl -sS -o out.tar \
  http://127.0.0.1:8000/v2/repositories/release/app/blobs/$DIGEST

# Drop the source reference; the target remains pullable.
curl -sS -X DELETE \
  http://127.0.0.1:8000/v2/repositories/test/registry-a/blobs/$DIGEST

# Drop the last reference; the shared file is reclaimed.
curl -sS -X DELETE \
  http://127.0.0.1:8000/v2/repositories/release/app/blobs/$DIGEST
```

### Hex-named child repositories (the reference-conflict fix)

A build machine may name a **child** repository with the 64-hex part of a
layer digest, so for `sha256:<H>` the child repository is exactly `<H>` while
the parent keeps a normal name such as `build/parent`.  The on-disk layout
separates the two namespaces by directory level,

```
data/blobs/sha256/<H>                 # the single payload
data/links/<parent-repo>/<H>          # parent reference
data/links/<H>/<H>                   # hex-named child reference (same string
                                      # as repo and digest, but two path levels)
```

so even when the repository name and the digest hex are identical there is no
path collision.  With this layout both write orders work and survive restart:

* **parent first**: upload the layer to the parent, then upload *or* mount it
  into the hex-named child — both return `200`/`201` instead of `500`;
* **child first**: upload to the hex-named child first and then to the parent;
  both requests succeed and, after a restart, the parent still pulls by digest
  (the pre-fix scanner could lose that parent reference).

A runnable walkthrough of both orders over HTTP is shipped as
`scripts/hex_repo_demo.py` (against Compose or self-contained):

```bash
docker compose up --build                       # API on http://127.0.0.1:8000
python scripts/hex_repo_demo.py http://127.0.0.1:8000            # both orders
python scripts/hex_repo_demo.py http://127.0.0.1:8000 \
  --order child-first
python scripts/hex_repo_demo.py --local          # boots uvicorn on a temp volume
```

The equivalent curl for the child-first order (the one that lost the parent
after restart in the old build):

```bash
HEX="$(sha256sum layer.tar | cut -d' ' -f1)"
DIGEST="sha256:$HEX"
CHILD="$HEX"                                   # build machine's child repo name
curl -sS --data-binary @layer.tar \
  http://127.0.0.1:8000/v2/repositories/$CHILD/blobs/uploads/
curl -sS --data-binary @layer.tar \
  http://127.0.0.1:8000/v2/repositories/build/parent/blobs/uploads/
# restart the service / compose stack, then:
curl -sS -o out.tar \
  http://127.0.0.1:8000/v2/repositories/build/parent/blobs/$DIGEST
cmp layer.tar out.tar
```

### Upgrading an old data volume (crash-safe migration)

`app/migration.py` runs automatically at every startup **before** the index is
rebuilt, so the existing `layer-data` volume can be reused directly — no dump
or re-upload.  It recovers references from the pre-fix encodings that conflated
the repository and digest namespaces:

* JSON/JSONL/TXT manifests mapping repositories to digests
  (`{"repositories": {...}}`, bare `{repo: [digest...]}`,
  `[{"repo": ..., "digest": ...}]`, `repo<TAB>digest` rows, …);
* an alternate per-repo link root `refs/<repo>/<hex>` (and `repos/…`);
* the reversed link tree `links/<digest-hex>/<repo-path...>`;
* flat per-digest anchors `links/<hex>` together with a manifest;
* text marker files `links/<repo>` containing digest hex tokens.

Recovered references are materialised as canonical **hard links** to the
existing payload, so the one-payload-per-digest invariant is preserved and no
bytes are copied.  Migration is additive and idempotent:

* legacy sources are read-only (a marker file that blocks the canonical repo
  directory is atomically moved to `legacy-backup/`, never deleted);
* each canonical link creation is atomic and an `flock` serialises concurrent
  startup migrations;
* if the first upgraded startup is interrupted (process killed / host reset),
  the canonical tree contains only a subset of links; starting again with the
  **same volume** re-runs migration, completes every missing link, and all
  pre-upgrade repositories — including hex-named ones — pull under their
  original names.

The interruption-recovery drill builds a legacy volume, kills a migration
child with `SIGKILL` mid-upgrade, restarts on the same volume and verifies
every pull plus post-upgrade reference counting:

```bash
python scripts/legacy_upgrade_demo.py
```

## Semantics

### Shared storage and reference counting

A payload is stored once at `data/blobs/sha256/<hex>`. Each repository
reference is a hard link at `data/links/<repo>/<hex>` to the same inode. Mounts
and uploads only create links, so no bytes are copied. A delete removes only
that repository's link; the payload inode is unlinked when its last link
disappears. The reclaim decision and link removal happen under one lock, so
two concurrent "last reference" deletes reclaim exactly once and never
double-unlink a payload that is being re-uploaded.

### Mount verification and ordering

1. Validate names and digest.
2. Check the source currently references the digest.
3. Re-hash the payload file (outside the global lock) and compare with the
   digest claim. A mismatch aborts the mount and leaves the target untouched.
4. Under the lock, re-check the source reference and insert the target link
   atomically.

Because step 4 is one critical section:

* **Source delete wins** (deleted before step 4): the mount fails (HTTP `409`)
  and the target keeps exactly its previous state.
* **Mount wins** (committed in step 4): the target holds its own reference, so
  deleting the source afterwards leaves the target pullable.

### Concurrent work during verification

Hashing in steps 3 and uploads runs without the global lock, and pulls hold an
open file descriptor. So while a large/slow layer is being verified:

* other layers can be mounted and deleted normally;
* the layer being verified can also be deleted; the in-flight hash keeps
  reading the unlinked inode, and the post-verification re-check fails the
  mount cleanly;
* a pull that already opened the payload finishes streaming intact even if the
  last reference is deleted mid-response.

The `DEBUG_VERIFY_DELAY_SECONDS` / `DEBUG_VERIFY_DELAY_DIGEST` settings exist
only to make that behavior demonstrable; they are off by default.

### Persistence

The on-disk layout is authoritative; the in-memory index is rebuilt at
startup by scanning payload files and repository links.  Restarting with the
same data dir preserves repository contents and mount outcomes. An orphaned
link whose payload is missing is ignored rather than advertised.

On startup `app/migration.py` first upgrades any older volume layout into the
canonical `links/<repo>/<hex>` tree (see
[Hex-named child repositories and upgrading an old volume](#hex-named-child-repositories-the-reference-conflict-fix)).
The migration is idempotent and resumable after an interrupted first start,
and it never copies payload bytes or deletes legacy data.

## Tests

```bash
python -m pytest tests -q
```

The suite covers upload deduplication, successful mount + pull, digest-mismatch
and unknown-source failures leaving the target unchanged, both mount/delete
orderings, last-reference reclamation, concurrent last-reference deletes,
slow-verification non-blocking, pull-in-flight coherence, HTTP status codes
(`200/201/202/400/404/409/422`), persistence across restarts, and the seeded
sample repositories.  `tests/test_hex_repo_migration.py` additionally pins the
incident: hex-named child repos in both write orders over HTTP and across
restart, v2 mount into a hex repo, refcount deletion with a hex repo,
non-corruption of a canonical hex-repo tree, every legacy volume encoding,
idempotent re-migration, and resume after a fault-injected interrupted
migration.

Run the live demos:

```bash
python scripts/demo.py http://127.0.0.1:8000   # full HTTP walkthrough
python scripts/hex_repo_demo.py http://127.0.0.1:8000  # hex child, both orders
python scripts/hex_repo_demo.py --local        # same check with an in-process server
python scripts/legacy_upgrade_demo.py          # old-volume upgrade + SIGKILL recovery
python scripts/race_demo.py                    # both mount-vs-delete orderings
python scripts/parallel_verify_demo.py         # verify one layer, others proceed
```

## Not included

* No authentication/authorization, TLS, or multi-node coordination; it is a
  local single-process service.
* Only the simple (non-chunked) upload path of the v2 protocol is implemented;
  manifests, tags and chunked upload sessions are out of scope.
* Deletion is immediate, with no trash/undo; there is no periodic GC job
  (reference counting makes reclamation immediate instead).
* Uploads use atomic temp-file rename/link promotion: a crash between writing
  the temp body and promoting it leaves only a `.tmp-*` file, which is ignored
  on load.  Legacy-volume migration is deliberately additive and resumable
  (see above); there is no journal for in-place delete/reclaim operations,
  whose critical sections are guarded by the process lock and atomic unlink.
* No multi-node coordination: the service is single-process; the migration
  `flock` only serialises startup migrators sharing one volume.
