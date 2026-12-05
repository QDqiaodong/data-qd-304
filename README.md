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

### Live output tracing and test-gated artifact admission

`submit_live(job_id, builder, source, *, slots)` commits a job with the same
id, recipe, quota, queue-size, timeout, exit-result and `artifact.bin`
conventions as `submit`, plus two extra capabilities. The submission mode is
part of a job's identity: a live commit and a classic commit under the same id
cannot impersonate one another's retries, and changing the mode on an existing
id raises `ValueError` exactly like changing any other parameter. Existing
queue databases reopen unchanged; `submit`, `inspect`, `read_recipe` and the
log accounting keep working for both modes, and a finished live job still
delivers the developer report with the first real 32 KiB of stdout.

`tail(job_id, offset, *, limit=8192)` lets an independent process follow a
live job while it runs. All positions are absolute byte offsets from the first
byte of that execution's actual stdout; `offset` is a non-negative integer and
`limit` an integer from 1 to 8192 (booleans are rejected). It returns
`(first, data, observed_end, closed)`:

* `observed_end` is the length of one continuously observed output span;
  `first` is `max(offset, earliest-still-readable-position)`, so
  `first - offset` is the exact number of bytes the ring had to skip and the
  reader resumes at `first + len(data)`;
* `data` is genuine, contiguous bytes of that single observation — a call that
  races a ring rotation retries against a newer observation and reports the
  accurate skip, it never splices bytes from two eras;
* `closed` is true once the final report is delivered, and the remaining tail
  stays readable afterwards;
* before the first byte, `tail(id, 0)` returns `(0, b"", 0, False)`. An offset
  past the observed upper bound, a bad argument, or a `tail` on a classic job
  raises `ValueError`; an unknown id raises `KeyError`.

A flushed-then-paused segment is visible from another process. The trace keeps
the most recent `min(observed_end, 65536)` bytes continuously readable (a ring
of fixed 1 KiB segments sized so even a one-byte-newest-segment observation
covers the full window), never offers one new reader more than 96 KiB, and a
paused reader cannot block collection or force retention of history it never
read. Across all stages a live job persists at most 144 KiB of raw stdout in
total (32 KiB exact prefix, the trace ring, staging and any unlinked segment
still held open by an in-flight reader); `log_payload_bytes(job_id)` reports
the live count. Builders may emit up to 4 MiB of stdout.

Builders may write `@CI-RESULT <group> PASS\n` or
`@CI-RESULT <group> FAIL\n` at the start of a line (single ASCII spaces,
newline-terminated, `group` following the job-id character and length rules).
Markers are parsed from the whole stream incrementally, so a marker split
across read boundaries is recognized and ordinary text is never mistaken for
one. A line with the full `@CI-RESULT ` prefix that is malformed — including a
marker never terminated by a newline — is invalid evidence, as are more than
16 distinct groups, more than 128 marker-prefixed records, and contradictory
results for one group; repeated identical results are valid. The parsed
verdict is stored as compact structured evidence (at most 16 KiB) that cannot
reconstruct the raw log, so it does not count against the raw-byte budget.

`qualified_artifact(job_id, required_groups)` returns the finished live job's
exact artifact bytes only when the build succeeded and every one of the 1–16
distinct required groups (a tuple) has a passing result for that execution.
Bad arguments raise `ValueError` and an unknown id raises `KeyError`; other
refusals raise `QualificationError(code)` in this order: `unchecked` (a classic
job), `not-ready` (still queued or running — the gate never passes before the
final report), `execution` (the build did not deliver a success), `evidence`
(the full evidence was not received, its trusted completion marker is missing,
or it is invalid), `missing` (a required group has no result) and `failed` (a
required group failed). A `FAIL` for a group not required does not block the
call, and the same finished job can answer many different policies without
rerunning or altering the developer report. Evidence appearing after the live
window has scrolled — even after the report prefix — still participates, and
runner succession never borrows another execution's evidence.

## Independent diagnostic library for delivered artifacts

`diagnostic_store.py` exports `DiagnosticStore(path, capacity_blocks)` and
`DiagnosticError` (with `.code`). The library owns one directory (created or
reopened) with a fixed capacity of 1–1024 blocks of 4096 bytes; reopening the
same directory with another capacity raises `ValueError`, and booleans are
rejected for every integer parameter. One process writes; other processes may
open the same directory and query while ingest or retirement is in progress
(SQLite WAL metadata plus per-position body files under `body/`).

`ingest(queue, job_id)` reads the finished successful report through the
queue's existing `inspect(job_id)` contract — the store never dispatches a
build and keeps no reference to the queue afterwards, so deleting the queue's
working directory and database leaves the library fully servable. The artifact
must be 1–256 whole 4096-byte blocks; source unknown/not finished/failed/without
an artifact raises `DiagnosticError(code='unavailable')`, a wrong size raises
`code='size'`. A known active id with identical bytes is a free no-op; the same
id with different bytes, or any ingest of a retired id, is `code='conflict'`.
At most 128 successful ids are remembered; the 129th new id, or insufficient
billed capacity, is `code='capacity'`.

`retain(job_id, consumer, offsets)` reserves 1–2 distinct ordered block positions
for a 1–32 char ASCII `A-Za-z0-9-` consumer. Identical repeated reservations
are idempotent; changed positions or order are `conflict`. Each artifact allows
at most 16 concurrent consumers and at most two distinct held positions in
total (a position shared by several consumers bills once); breaking either
limit is `capacity` and leaves existing reservations untouched. `sample`
returns `((offset, bytes), ...)` in the requested order, `release` removes one
consumer's reservation (repeat/unknown calls are no-ops), and `retire` switches
the artifact to retired atomically: `full` then raises `KeyError`, while every
still-reserved block remains readable with identical bytes and order.
Retirement prepares persistent per-block copies, runs the optional
`before_commit()` callback exactly once while the old full artifact is still
served (an independent opener can read the old state and call `usage()`), and
only then commits the state switch. If the callback raises `OSError` or the
process exits inside it, reopening shows the complete pre-retirement state;
leftover staging is reconciled on the next write and a normal retry completes
the retirement.

`usage()` counts every persisted body copy in the library directory — full
artifacts, retired sample blocks, retire staging and pending temp bodies — but
not the SQLite metadata/WAL or free pages. After settled writes an active
artifact bills its full length (its samples add no separate space); a retired
artifact bills exactly one block per distinct position still held. Admission
uses those effective bytes, so a retired id never reserves its former full
length. Normal body bytes stay within `capacity_blocks * 4096`; the only extra
is at most two blocks of retirement staging (including crash residue), which
can never be used for a new ingest, and the hard ceiling is
`(capacity_blocks + 2) * 4096`. Freed blocks are unlinked before `release`/
`retire` returns, so an independent `usage()` and the next `ingest` observe
the space immediately.

### Minimal example: queue artifact → samples → post-retire reads

```python
from build_queue import BuildQueue
from diagnostic_store import DiagnosticStore

# Existing local queues with finished successful reports (the queue section
# above shows how to submit, dispatch and wait for them).  Queue one made
# 'compile' (256 blocks); queue two made 'symbols' (255) and 'map' (1).
queue = BuildQueue('ci-queue-one', capacity=4)
queue_two = BuildQueue('ci-queue-two', capacity=4)
compile_report = queue.inspect('compile')
assert compile_report[0] == 'finished' and compile_report[1] == 'built'

# The diagnostic library is independent of the queues from this point on.
store = DiagnosticStore('diagnostic-lib', capacity_blocks=256)
store.ingest(queue, 'compile')                 # None; copies the real bytes
assert store.usage() == 256 * 4096

store.retain('compile', 'alpha', (2, 250))     # two ordered samples
store.retain('compile', 'beta', (250,))        # shares position 250

alpha_samples = store.sample('compile', 'alpha')
# ((2, block_2_bytes), (250, block_250_bytes)), order preserved
beta_samples = store.sample('compile', 'beta')

# Operator retires the whole artifact; reserved blocks survive.
store.retire('compile')
try:
    store.full('compile')                      # KeyError: whole gone
except KeyError:
    pass
assert store.sample('compile', 'alpha') == alpha_samples
assert store.sample('compile', 'beta') == beta_samples
assert store.usage() == 2 * 4096               # positions 2 and 250 only

store.release('compile', 'alpha')              # frees position 2
assert store.usage() == 4096                   # beta still holds 250
store.release('compile', 'beta')               # frees the last block
assert store.usage() == 0

# When can the next artifact be received?  Admission bills the effective
# occupancy: active artifacts at full length, retired ones only at still-held
# distinct blocks (sample reservations inside an active artifact cost nothing
# extra).  The next ingest succeeds exactly when
#     effective_usage_blocks + artifact_blocks <= capacity_blocks
# Retirement staging (up to +2 blocks) is transient headroom and is never
# counted as free capacity.  With the library empty again, the 255-block
# 'symbols' and then the 1-block 'map' fill the 256-block library exactly.
store.ingest(queue_two, 'symbols')             # 0 + 255 <= 256
assert store.usage() == 255 * 4096
store.ingest(queue_two, 'map')                 # 255 + 1 == 256
assert store.usage() == 256 * 4096
```

The acceptance suite `test_diagnostic_store.py` reproduces the full local
checklist — three real trusted builds in two independent queues (`compile`
256 blocks, `symbols` 255, `map` 1), the conflict/capacity rejections, deleting
the first queue, a retire process killed with `os._exit` inside
`before_commit`, reopen/retry/retire accounting and the release/receive
sequence, plus the `OSError` callback case. It totals 31 tests: the two
checklist tests (one driving the crash subprocess), one isolated subprocess
crash-recovery test, and 28 focused branch tests covering validation, source
rejection codes, the 128-id limit, the 16-consumer/two-position caps and
exact usage accounting:

```sh
python3 -B -m unittest test_diagnostic_store -v
```

## Target-pruned build graph with intermediate quota

`build_graph.py` adds a scheduler on top of the same trusted-builder
convention.  A graph is a dict of at most 10 stage names (1–32 ASCII letters,
digits or hyphens, case-sensitive) to `Stage(builder, source, deps, blocks,
replayable)`:

* `builder`/`source` are bytes of at most 1 MiB each;
* `deps` is the ordered, duplicate-free tuple of direct dependency stage names
  (order is meaningful and is written to `deps.json`);
* the finished artifact is exactly `blocks * 4096` bytes with `blocks` in
  1..256;
* `replayable` allows one more actual execution of the stage inside this run,
  and the replay is accepted downstream only when its SHA-256 equals the
  stage's first successful artifact.

```python
from build_graph import Stage, build

stages = {
    'prepare': Stage(PREPARE_BUILDER, b'hello', (), blocks=2, replayable=False),
    'pack': Stage(PACK_BUILDER, b'pack-source', ('prepare',),
                  blocks=1, replayable=False),
}
result = build(stages, ('pack',), scratch_blocks=4, max_starts=4)
```

`build(stages, targets, *, scratch_blocks, max_starts, queue=None,
candidates=None)` validates the whole graph first — unknown stages, cycles and
malformed declarations raise `ValueError` before any script starts — and then
touches only the targets and their transitive dependencies.  `scratch_blocks`
(1..2560) bounds the blocks of artifacts retained at any moment, including the
full reservation of a stage whose start is in flight and including the final
targets; `max_starts` (1..20) bounds actual script launches (booleans are
rejected for both integer parameters).  The scheduler searches the exact
scheduling state (retained artifacts, stages already started, starts used) for
any plan satisfying both quotas, dropping non-target artifacts when needed and
re-running replayable stages when a plan needs it; it never needs to minimize
peak or starts.

Every actual start gets a fresh temporary working directory containing
`builder.py`, `input.bin`, and `deps/<dependency-stage>.bin` for each direct
dependency plus `deps.json` (a UTF-8 JSON array of dependency names in order),
and runs `python -I -B builder.py` with stdin closed, stdout/stderr discarded
and a 5 second timeout.  Success requires a regular, non-symlink
`artifact.bin` of exactly the declared length.  Reusing a retained artifact
always hands downstream scripts the same complete dependency bytes.

The returned `BuildResult` has:

* `status`: `'built'` (with `outputs` the `(stage_name, artifact_bytes)` tuples
  in `targets` order), `'budget'` when no quota-feasible plan exists (then
  `outputs=()`, `events=()`, `peak_blocks=0` and zero scripts ran), or a
  failure string — `builder timeout`, `builder exit N`, `missing artifact`,
  `artifact too large`, `size mismatch` (declared length wrong), or
  `replay mismatch` (a replay changed bytes).  On failure `outputs` is empty
  and `events`/`peak_blocks` cover the actions actually performed, including
  the failed start's reservation; ordinary storage I/O errors propagate.
* `events`: the chronological tuple of `(action, stage_name)` with actions
  `start` (quota reserved and script launched), `load` (a queue candidate
  occupied quota), or `drop` (a retained non-target artifact released).  From
  `events` plus the stage declarations a caller can recompute the quota peak,
  dependency readiness at every start and the actual start count.
* `peak_blocks`: the highest occupied block count reached, including
  in-flight reservations.

### Reusing finished queue builds

`queue` may be an existing `BuildQueue`.  `candidates` is an optional dict of at
most 10 entries mapping **dependency-free** stage names to legal queue job ids;
a non-empty mapping requires a queue.  A candidate is adopted (`load` event,
never a `start`) only when the queue record is `finished` with status `built`,
has a complete artifact of the declared length, and its committed `builder`
and `source` are byte-identical to the stage's.  Queue `slots`, the job name,
artifact bytes or even the artifact digest never substitute for that exact
recipe equality; unknown, queued, running, failed or recipe-mismatched records
are misses.  The graph only reads queue records (via the added
`BuildQueue.read_recipe(job_id)` path) and never dispatches jobs; a matched
artifact may be loaded, dropped and loaded again, with every load and
retention billing the stage's blocks.  Adopting or rejecting a candidate leaves
the queue's report untouched.

### Minimal runnable example

`graph_example.py` is a complete, runnable version of the snippet below
(`python3 -B graph_example.py`); it builds a two-stage graph, shows a `budget`
refusal with zero starts, and a `builder exit 2` failure:

```python
from build_graph import Stage, build

prepare_builder = (
    b'from pathlib import Path\n'
    b"seed = Path('input.bin').read_bytes()\n"
    b"payload = b'prepare:' + seed\n"
    b"Path('artifact.bin').write_bytes(payload + b'p' * (2 * 4096 - len(payload)))\n"
)
pack_builder = (
    b'import json\n'
    b'from pathlib import Path\n'
    b"deps = json.loads(Path('deps.json').read_text(encoding='utf-8'))\n"
    b"upstream = Path('deps', deps[0] + '.bin').read_bytes()\n"
    b"payload = b'pack:' + upstream[:24]\n"
    b"Path('artifact.bin').write_bytes(payload + b'k' * (4096 - len(payload)))\n"
)

stages = {
    'prepare': Stage(prepare_builder, b'hello', (), blocks=2, replayable=False),
    'pack': Stage(pack_builder, b'pack-source', ('prepare',), blocks=1,
                  replayable=False),
}

result = build(stages, ('pack',), scratch_blocks=4, max_starts=4)
if result.status == 'built':
    print(result.outputs[0][1], result.peak_blocks, result.events)
elif result.status == 'budget':
    # No plan fits both quotas: nothing was started.  Raise the allowances,
    # restructure the graph, or supply a matching queue candidate.
    print('no feasible plan; events=', result.events)
else:
    # result.status is e.g. 'builder exit 2' / 'size mismatch' /
    # 'replay mismatch'; result.events shows exactly what ran first.
    print('build failed:', result.status, result.events)
```

The acceptance suite `test_build_graph.py` reproduces the dual-station
verification graph (a replayable 4-block `common`, two 3→5→1 block branches
and a 1-block `package` that consumes both): `scratch_blocks=11,
max_starts=8` delivers the same `package` bytes with `common` started once at
peak 11; `scratch_blocks=9, max_starts=9` reruns `common` twice at peak 9 and
delivers identical bytes; `scratch_blocks=9, max_starts=8` returns zero-start
`budget` (script-written run markers prove no execution); a matching queue
candidate at 9/8 replaces both `common` runs with visible `load` events and no
`common` start, while a source-changed candidate with identical artifact bytes
and failed/queued/unknown records all fall back to zero-start `budget`;
replay-byte changes return `replay mismatch` without starting `package`, and a
correct-sized artifact followed by a non-zero exit returns `builder exit N`.

## Run locally

Python 3.9+ and the standard library. The demo and walk-through use synthetic inputs and included builder snippets.

```sh
python3 -B -m unittest discover -v
python3 -B -m unittest test_build_queue_live -v   # live trace + runner succession
python3 -B demo.py
python3 -B example_walkthrough.py
python3 -B graph_example.py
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
