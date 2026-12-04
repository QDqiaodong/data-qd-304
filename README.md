# Artifact activation after matching rebuilds

`Releases.publish(builder, source)` runs the same trusted Python builder twice in separate temporary working directories with identical `input.bin` bytes. The builder must write `artifact.bin`. Publication compares the actual bytes and atomically installs a new active revision in SQLite only if both processes succeed and the outputs match. `active()` returns the revision, builder digest, source digest, artifact digest and artifact bytes. A failed build or different bytes leaves the previous release active.

Builders run on one host with the same inherited process environment. Separate directories exercise location-dependent output but offer no filesystem or network sandbox. Use trusted, self-contained builders. The direct subprocess limit is five seconds per build, and accepted inputs and outputs are each capped at 1 MiB. Revision order follows successful commit order. Only the active release is retained.

## Portable dual-station releases

`Releases.publish_portable(builder, source, *, lock_digest, workers)` targets the migration scenario: two build stations (exactly two distinct 1–32 character ASCII worker names) rebuild the same deployment body from the same locked dependency bytes. Each station runs in its own real working directory and receives, besides the usual `builder.py` and `input.bin`, its own `deps.bin` and a `worker.txt` containing only the station name. Both dependency payloads must hash to `lock_digest` (lowercase SHA-256 hex); otherwise the result status is `dependency mismatch` and the previous release is untouched. Bad arguments raise `ValueError`.

Each station writes `artifact.bin` as an envelope:

```text
ASCII "RBL1" | 2-byte big-endian record length (0..1024) | worker record | deployment body
```

The body must contain one or more whole 4096-byte blocks. Envelopes that cannot be parsed return `invalid envelope`; bodies that differ return `different artifacts`. Bodies that are byte-identical while only the worker records differ are accepted, so the two raw envelope digests (reported in `Result.digests`) may differ. On success, the body and its block manifest switch in one SQLite commit under the shared revision sequence, and `active()` returns the body as the artifact.

`Manifest(revision, lock_digest, digest, blocks)` is a frozen dataclass; `blocks` is the tuple of per-position SHA-256 block digests (duplicates allowed). `Releases.manifest()` returns the active portable manifest, or `None` for an empty database or an active strict (`publish`) release — a strict release always withdraws any portable manifest in the same commit. `Releases.block(revision, digest)` serves a block of the active portable release and raises `KeyError` on unknown revisions or digests. Every rejection, station failure or commit failure leaves the previous active release and its manifest unchanged.

## Resumable offline installation

`Installer(path)` stores one installed version plus at most one unfinished target in SQLite (WAL mode, so independent readers always see a complete previous version while downloads are in flight). `apply(manifest, *, required_lock_digest, max_download_bytes, fetch)` returns the installed revision or raises `InstallError`, whose `code` is one of:

| code | meaning |
| --- | --- |
| `ineligible` | the manifest's lock differs from the device's `required_lock_digest`; zero fetches occur |
| `conflict` | lower revision than installed, same revision with a different manifest, or a different unfinished target exists |
| `budget` | completing the install needs more than `max_download_bytes`; checked before the first fetch |
| `unavailable` | `fetch` raised `OSError` or `KeyError` |
| `integrity` | fetched bytes are not exactly one 4096-byte block, the block digest mismatches, or the assembled body digest mismatches |

Each `fetch(revision, block_digest)` call bills one 4096-byte block. Blocks already present from the installed version are reused at any position, a block appearing multiple times is fetched at most once, and every verified block is committed before the next fetch begins, so a process exit mid-install resumes without refetching. The body digest is verified only after every block is present, and `current()` switches in a single commit. Bad manifests or arguments raise `ValueError`; the check order is format, then device lock, then conflicts, then budget.

`current()` returns `(revision, lock_digest, digest, payload)` or `None` and works from an independent process. `stored_payload_bytes()` counts only persisted payload bytes (digests, metadata and SQLite internals are excluded); after activation at most the complete new body's unique blocks remain. `discard()` drops the unfinished target and any blocks it alone referenced, is repeatable, and never removes the installed version.

## Run locally

Python 3.9+ and the standard library. The demo and walk-through use synthetic inputs and included builder snippets.

```sh
python3 -B -m unittest discover -v
python3 -B demo.py
python3 -B example_walkthrough.py
```

Expected demonstration output

```text
identical_rebuilds=published path_dependent=blocked active_revision=1 payload=RELEASE_ONE
```

The walk-through prints a portable dual-station publication, an `ineligible` lock refusal and a `budget` refusal with zero fetches, an `unavailable` link failure followed by a resuming retry, and a zero-fetch re-apply of the identical manifest.

### Minimal example

```python
import hashlib
from installer import Installer, InstallError
from rebuild import Releases

lock_digest = hashlib.sha256(locked_dependency_bytes).hexdigest()
releases = Releases('releases.db')
result = releases.publish_portable(
    builder, source, lock_digest=lock_digest,
    workers=(('station-a', locked_dependency_bytes),
             ('station-b', locked_dependency_bytes)))
if result.status != 'published':
    ...  # 'dependency mismatch', 'invalid envelope', 'different artifacts', builder failure ...

manifest = releases.manifest()
installer = Installer('device.db')

def fetch(revision, block_digest):          # one call == one billed 4096-byte block
    return releases.block(revision, block_digest)

try:
    revision = installer.apply(
        manifest, required_lock_digest=device_lock_digest,
        max_download_bytes=255 * 4096, fetch=fetch)
except InstallError as error:
    if error.code == 'ineligible':
        pass          # operator policy: do not install this lock; old version stays readable
    elif error.code == 'budget':
        pass          # raise the allowance; nothing was fetched
    elif error.code == 'unavailable':
        pass          # retry later: verified blocks are already persisted and reused
    elif error.code == 'integrity':
        installer.discard()   # bad bytes never entered the reusable store; restart cleanly
```
