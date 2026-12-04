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

## Local build queue across dispatcher restarts

`BuildQueue(path, capacity)` is a persistent, on-host build queue. `capacity`
(1–8 slot units) is fixed when the directory is first created; reopening the
same directory with another capacity raises `ValueError`. Each queue owns its
directory, so separate queues never share quota.

`submit(job_id, builder, source, *, slots)` queues a trusted Python build.
`job_id` is 1–32 ASCII letters, digits or hyphens and is case-sensitive;
`builder` and `source` are byte strings of at most 1 MiB each; `slots` is an
integer from 1 to `capacity` (booleans are rejected). The first successful
submission fixes a job's parameters: an identical repeat is a harmless no-op,
while changing any parameter (even after the job ended) raises `ValueError`.
A queue retains at most 64 jobs, finished ones included.

`dispatch()` performs one non-blocking round and returns the tuple of jobs it
newly reserved, in submission order. It reserves the head job whenever its
full `slots` fit, then moves to the next; a head job that does not fit blocks
every later job regardless of size. Reservations commit in a single SQLite
transaction, so concurrent `dispatch()` calls in different processes are
equivalent to running in some serial order — no double dispatch, no
over-quota allocation. Reopening the queue and calling `dispatch()` again
adopts any reservation whose dispatcher died instead of letting it hold slots
forever, and never starts a build a second time.

Each attempt runs in its own real working directory as
`python -I -B builder.py` with stdin closed and stderr discarded. The builder
reads `input.bin` and writes a regular, non-symlink `artifact.bin` of at most
1 MiB. Every build has a 15-second wall-clock limit measured from process
start. Persisted stdout across the queue directory and the working directory
never exceeds 256 KiB per unfinished job; after delivery only the first 32
KiB are retained. `log_payload_bytes(job_id)` reports the currently persisted
stdout bytes (counting surviving copies; pipe buffers and SQLite internals do
not count) and raises `KeyError` for unknown ids.

Builds run in detached sessions: killing the process that called
`dispatch()` never kills a build, and a build still completes and publishes
its report even with no dispatcher running. `inspect(job_id)` therefore works
from any independent process and returns:

| state | meaning | `status` / `log` / `artifact` |
| --- | --- | --- |
| `queued` | waiting for slots, never started | `None`, `b''`, `None` |
| `running` | slots reserved or the build is in flight; no result yet | `None`, `b''`, `None` |
| `finished` | the single actual execution reported | status, first 32 KiB of stdout, artifact bytes or `None` |

A finished `status` is `built` (with the full artifact) or one of
`builder exit N`, `builder timeout`, `missing artifact`,
`artifact too large` (with `artifact=None`). The report is only published once
the exit result, log prefix and artifact are all fully readable, and the
slots are released in the same commit; ordinary storage I/O errors propagate
to the caller rather than looking like a success.

### Minimal example

```python
from build_queue import BuildQueue

builder = (
    b'from pathlib import Path\n'
    b"Path('artifact.bin').write_bytes(b'built: ' + Path('input.bin').read_bytes())\n"
    b"print('hello from the builder')\n"
)

queue = BuildQueue('ci-queue', capacity=3)
queue.submit('compile', builder, b'project-source', slots=2)
newly_reserved = queue.dispatch()      # e.g. ('compile',)

# This may run in another process long after the dispatching process exited.
viewer = BuildQueue('ci-queue', 3)     # same capacity to reopen
state, status, log, artifact = viewer.inspect('compile')

if state in ('queued', 'running'):
    ...          # still waiting/in flight: status is None, nothing to deploy
elif status == 'built':
    ...          # success: artifact holds the exact output bytes
else:
    ...          # a failed build: status explains why, artifact is None
```

A `queued` job has never run; a `running` job holds slots but has not yet
delivered a report (a half-written `artifact.bin` is deliberately not visible).
Only a `finished` tuple carries a usable `status`, `log` and `artifact`, so a
reporter that polls after a restart simply waits for `state == 'finished'`.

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
