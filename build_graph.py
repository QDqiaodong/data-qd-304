"""Target-pruned build graph with a shared intermediate-artifact quota.

``build(stages, targets, ...)`` validates the whole graph up front (unknown
stages, cycles and malformed declarations raise :class:`ValueError` and no
script is ever started), searches for an action plan that fits both the
``scratch_blocks`` artifact quota and the ``max_starts`` execution budget, and
then replays that plan with the same trusted-Python execution convention as
``build_queue`` / ``rebuild``:

* a fresh real working directory per actual start;
* ``builder.py`` and ``input.bin`` written from the stage declaration;
* direct dependency artifacts in ``deps/<stage-name>.bin`` and their ordered
  names as UTF-8 JSON in ``deps.json``;
* ``python -I -B builder.py`` with closed stdin and a 5 second limit;
* ``artifact.bin`` must be a regular non-symlink file of exactly
  ``blocks * 4096`` bytes.

A matched finished ``BuildQueue`` record (exact committed builder/source and
matching length) can be adopted through a ``load`` action; adopting never
starts a script but still bills the stage's blocks against the quota.

The planner is a memoized depth-first search over the exact scheduling state
(which artifacts are retained, which stages have already started, how many
starts are used), so whenever any plan satisfies the two quotas the search
finds one; an exhausted search yields a ``budget`` result with zero events.
"""
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

try:  # the module lives next to build_queue.py in the project
    from build_queue import MAX_ARTIFACT_BYTES, BuildQueue
except ImportError:  # pragma: no cover - support import from another cwd
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from build_queue import MAX_ARTIFACT_BYTES, BuildQueue

BLOCK_SIZE = 4096
MAX_STAGES = 10
MAX_BLOCKS_PER_STAGE = 256
MAX_SCRATCH_BLOCKS = 2560
MAX_STARTS_LIMIT = 20
MAX_INPUT_BYTES = 1024 * 1024
BUILD_TIMEOUT_SECONDS = 5.0

_NAME_RE = re.compile(r'^[A-Za-z0-9-]{1,32}$')

START = 'start'
LOAD = 'load'
DROP = 'drop'


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


@dataclass(frozen=True)
class Stage:
    """One graph stage.

    ``builder``/``source`` are the trusted Python builder bytes and its
    ``input.bin`` bytes; ``deps`` is the ordered tuple of direct dependency
    stage names; the finished artifact is exactly ``blocks * 4096`` bytes;
    ``replayable`` permits a second actual execution within one ``build`` run
    (whose output must then have the same SHA-256 as the first success).
    """

    builder: bytes
    source: bytes
    deps: tuple
    blocks: int
    replayable: bool


@dataclass(frozen=True)
class BuildResult:
    """Outcome of one :func:`build` call.

    ``status`` is ``'built'`` on delivery, ``'budget'`` when no quota-feasible
    plan exists (with empty ``events`` and ``peak_blocks == 0``), or one of the
    execution failure strings (``'builder timeout'``, ``'builder exit N'``,
    ``'missing artifact'``, ``'artifact too large'``, ``'size mismatch'``,
    ``'replay mismatch'``).  ``outputs`` is the ordered target list of
    ``(stage name, artifact bytes)`` and is empty unless every target was
    delivered.  ``events`` is the chronological tuple of ``(action, stage)``
    pairs; ``peak_blocks`` is the highest quota occupancy reached, including
    the reservation of a start in flight.
    """

    status: str
    outputs: tuple
    events: tuple
    peak_blocks: int


def _validate_arguments(stages, targets, scratch_blocks, max_starts,
                       queue, candidates):
    if not _is_int(scratch_blocks) or not 1 <= scratch_blocks <= MAX_SCRATCH_BLOCKS:
        raise ValueError('scratch_blocks must be an integer between 1 and 2560')
    if not _is_int(max_starts) or not 1 <= max_starts <= MAX_STARTS_LIMIT:
        raise ValueError('max_starts must be an integer between 1 and 20')
    if not isinstance(stages, dict) or not 1 <= len(stages) <= MAX_STAGES:
        raise ValueError('stages must be a dict with between 1 and 10 stages')

    for name, stage in stages.items():
        if not isinstance(name, str) or _NAME_RE.fullmatch(name) is None:
            raise ValueError(
                'stage names must be 1-32 ASCII letters, digits or hyphens: %r'
                % (name,))
        if not isinstance(stage, Stage):
            raise ValueError('stage %r must be a Stage instance' % name)
        if not isinstance(stage.builder, bytes) or len(stage.builder) > MAX_INPUT_BYTES:
            raise ValueError('stage %r: builder must be bytes of at most 1 MiB' % name)
        if not isinstance(stage.source, bytes) or len(stage.source) > MAX_INPUT_BYTES:
            raise ValueError('stage %r: source must be bytes of at most 1 MiB' % name)
        deps = stage.deps
        if not isinstance(deps, tuple) or not all(isinstance(dep, str) for dep in deps):
            raise ValueError('stage %r: deps must be a tuple of stage name strings' % name)
        if len(set(deps)) != len(deps):
            raise ValueError('stage %r: deps must not contain duplicates' % name)
        for dep in deps:
            if _NAME_RE.fullmatch(dep) is None or dep not in stages:
                raise ValueError('stage %r: unknown dependency %r' % (name, dep))
        if not _is_int(stage.blocks) or not 1 <= stage.blocks <= MAX_BLOCKS_PER_STAGE:
            raise ValueError('stage %r: blocks must be an integer between 1 and 256' % name)
        if not isinstance(stage.replayable, bool):
            raise ValueError('stage %r: replayable must be a boolean' % name)

    if not isinstance(targets, tuple) or len(targets) == 0:
        raise ValueError('targets must be a non-empty tuple of stage names')
    if not all(isinstance(target, str) and _NAME_RE.fullmatch(target) is not None
               for target in targets):
        raise ValueError('targets must contain only valid stage name strings')
    if len(set(targets)) != len(targets):
        raise ValueError('targets must not contain duplicates')
    for target in targets:
        if target not in stages:
            raise ValueError('unknown target stage %r' % target)

    # Whole-graph cycle check (every declared stage, not only the reachable set).
    color = {name: 0 for name in stages}

    def visit(name):
        color[name] = 1
        for dep in stages[name].deps:
            if color[dep] == 1:
                raise ValueError('dependency cycle detected at stage %r' % name)
            if color[dep] == 0:
                visit(dep)
        color[name] = 2

    for name in stages:
        if color[name] == 0:
            visit(name)

    if candidates is None:
        candidates = {}
    if not isinstance(candidates, dict) or len(candidates) > MAX_STAGES:
        raise ValueError('candidates must be a dict with at most 10 entries')
    cleaned = {}
    for name, job_id in candidates.items():
        if not isinstance(name, str) or _NAME_RE.fullmatch(name) is None \
                or name not in stages:
            raise ValueError('candidate key %r is not a known stage name' % (name,))
        if stages[name].deps:
            raise ValueError('candidates may only name dependency-free stages: %r' % name)
        if not isinstance(job_id, str) or _NAME_RE.fullmatch(job_id) is None:
            raise ValueError('candidate job_id for %r must be 1-32 ASCII '
                             'letters, digits or hyphens' % name)
        cleaned[name] = job_id

    if cleaned and queue is None:
        raise ValueError('a non-empty candidates mapping requires a BuildQueue')
    if queue is not None and not isinstance(queue, BuildQueue):
        raise ValueError('queue must be a BuildQueue instance')
    return cleaned


def _reachable_names(stages, targets):
    needed = set()
    pending = list(targets)
    while pending:
        name = pending.pop()
        if name in needed:
            continue
        needed.add(name)
        pending.extend(stages[name].deps)
    return needed


def _topological_order(stages, needed):
    """Deterministic topological order of the reachable subgraph.

    Ties are broken by declaration order, which keeps the search's first
    feasible plan stable across runs.
    """
    declared_index = {name: i for i, name in enumerate(stages)}
    remaining = set(needed)
    order = []
    while remaining:
        ready = [name for name in remaining
                 if all(dep in order or dep not in needed
                        for dep in stages[name].deps)]
        if not ready:  # pragma: no cover - cycles were rejected up front
            raise ValueError('dependency cycle detected')
        chosen = min(ready, key=lambda name: declared_index[name])
        order.append(chosen)
        remaining.remove(chosen)
    return order


def _resolve_candidates(queue, candidates, stages, needed):
    """Read every candidate record; return stage name -> matched artifact bytes.

    Anything that is not a finished ``built`` report with exact builder/source
    equality and the declared length is a miss (unknown ids raise KeyError in
    the read path and are caught here).  Storage errors propagate.
    """
    matches = {}
    if queue is None:
        return matches
    for name, job_id in candidates.items():
        if name not in needed:
            continue
        stage = stages[name]
        try:
            state, status, builder, source, artifact = queue.read_recipe(job_id)
        except KeyError:
            continue
        if state != 'finished' or status != 'built' or artifact is None:
            continue
        if builder != stage.builder or source != stage.source:
            continue
        if len(artifact) != stage.blocks * BLOCK_SIZE:
            continue
        matches[name] = artifact
    return matches


def _find_plan(stages, needed, targets, matches, scratch_blocks, max_starts):
    """Memoized DFS for any legal action sequence reaching all targets.

    State is ``(held_mask, started_mask, starts_used)``.  ``held`` names the
    stages whose artifact is currently retained (a start's reservation is
    part of the atomic action); ``started`` records stages that have already
    had an actual start (non-replayable stages are then barred from another);
    ``starts`` is the run-wide actual-start count.
    """
    order = _topological_order(stages, needed)
    bit_of = {name: 1 << i for i, name in enumerate(order)}
    block_of = {name: stages[name].blocks for name in order}
    target_mask = 0
    for target in targets:
        target_mask |= bit_of[target]
    target_names = set(targets)

    # Reverse dependency map used only for drop-action ordering.
    consumers = {name: [] for name in order}
    for name in order:
        for dep in stages[name].deps:
            if dep in consumers:
                consumers[dep].append(name)

    seen = set()

    def blocks_held(mask):
        total = 0
        for name in order:
            if mask & bit_of[name]:
                total += block_of[name]
        return total

    def dfs(held, started, starts):
        state_key = (held, started, starts)
        if state_key in seen:
            return None
        seen.add(state_key)
        if (held & target_mask) == target_mask:
            return ()

        used = blocks_held(held)
        actions = []

        for index, name in enumerate(order):
            bit = bit_of[name]
            stage = stages[name]
            if held & bit:
                # Target artifacts stay retained until delivery.
                if name in target_names:
                    continue
                all_consumers_started = all(
                    started & bit_of[consumer] for consumer in consumers[name])
                # Safe drops (every consumer has already been started) come
                # first; among the rest, release the largest block count.
                drop_rank = 0 if all_consumers_started else 1
                sort_key = (1, drop_rank, -block_of[name], index)
                actions.append((sort_key, (DROP, name),
                                held ^ bit, started, starts))
                continue

            dependencies_ready = all(held & bit_of[dep] for dep in stage.deps)
            if not dependencies_ready or used + stage.blocks > scratch_blocks:
                continue

            if name in matches:
                # A verified queue candidate is used as the sole acquisition
                # path for this stage: load has the same retention/quota effect
                # as a start but costs no start budget and needs no replay.
                # This never removes feasibility: any plan that starts a
                # candidate-matched stage can replace that start by the same
                # load transition (candidate stages are dependency-free), and
                # a dropped candidate can be re-taken by another load.
                sort_key = (0, 0, index)
                actions.append((sort_key, (LOAD, name),
                                held | bit, started, starts))
                continue

            if starts < max_starts and (stage.replayable or not (started & bit)):
                # Actual execution costs a start and marks the stage started.
                sort_key = (0, 1, index)
                actions.append((sort_key, (START, name),
                                held | bit, started | bit, starts + 1))

        actions.sort(key=lambda item: item[0])
        for _key, action, next_held, next_started, next_starts in actions:
            suffix = dfs(next_held, next_started, next_starts)
            if suffix is not None:
                return (action,) + suffix
        return None

    return dfs(0, 0, 0)


def _run_stage(stage, dependency_artifacts):
    """Execute one stage in a fresh working directory.

    Returns ``(status, artifact_bytes)`` where status is ``'built'`` only when
    the artifact passes every check.  Mirrors the queue/rebuild execution
    conventions plus the graph's ``deps/`` contract.
    """
    expected = stage.blocks * BLOCK_SIZE
    with tempfile.TemporaryDirectory(prefix='build-graph-') as folder:
        work = Path(folder)
        (work / 'builder.py').write_bytes(stage.builder)
        (work / 'input.bin').write_bytes(stage.source)
        deps_dir = work / 'deps'
        deps_dir.mkdir()
        for dep in stage.deps:
            (deps_dir / (dep + '.bin')).write_bytes(dependency_artifacts[dep])
        (work / 'deps.json').write_text(
            json.dumps(list(stage.deps), ensure_ascii=False),
            encoding='utf-8')

        try:
            completed = subprocess.run(
                [sys.executable, '-I', '-B', 'builder.py'],
                cwd=str(work),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=BUILD_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            return 'builder timeout', None

        if completed.returncode != 0:
            return 'builder exit %d' % completed.returncode, None

        output = work / 'artifact.bin'
        if output.is_symlink() or not output.is_file():
            return 'missing artifact', None
        with output.open('rb') as stream:
            artifact = stream.read(MAX_ARTIFACT_BYTES + 1)
        if len(artifact) > MAX_ARTIFACT_BYTES:
            return 'artifact too large', None
        if len(artifact) != expected:
            return 'size mismatch', None
        return 'built', artifact


def _execute_plan(stages, targets, matches, plan, scratch_blocks):
    events = []
    artifacts = {}        # stage name -> complete retained artifact bytes
    reserved_blocks = {}  # stage name -> declared blocks currently billed
    first_digest = {}     # stage name -> SHA-256 of its first success
    peak_blocks = 0

    for action in plan:
        kind, name = action
        stage = stages[name]

        if kind == DROP:
            events.append((DROP, name))
            artifacts.pop(name, None)
            reserved_blocks.pop(name, None)
            continue

        # Reserve the new product's full block count before the action; the
        # stage's direct dependencies remain in reserved_blocks for the whole
        # synchronous start.
        used = sum(reserved_blocks.values())
        if used + stage.blocks > scratch_blocks:  # pragma: no cover - planner
            raise RuntimeError('internal planner/executor quota mismatch')
        reserved_blocks[name] = stage.blocks
        peak_blocks = max(peak_blocks, sum(reserved_blocks.values()))

        if kind == LOAD:
            # The candidate record was read and recipe-checked during planning;
            # occupying the quota above is the load's reservation.
            events.append((LOAD, name))
            artifact = matches[name]
            artifacts[name] = artifact
            digest = hashlib.sha256(artifact).hexdigest()
            first_digest.setdefault(name, digest)
            continue

        events.append((START, name))
        status, artifact = _run_stage(stage, artifacts)
        if status != 'built':
            # The failed start already billed its blocks and counted a start;
            # report the actual prefix of events and the reached peak.
            return BuildResult(status, (), tuple(events), peak_blocks)

        digest = hashlib.sha256(artifact).hexdigest()
        if stage.replayable and name in first_digest \
                and first_digest[name] != digest:
            return BuildResult('replay mismatch', (), tuple(events), peak_blocks)
        first_digest.setdefault(name, digest)
        artifacts[name] = artifact

    outputs = tuple((name, artifacts[name]) for name in targets)
    return BuildResult('built', outputs, tuple(events), peak_blocks)


def build(stages, targets, *, scratch_blocks, max_starts, queue=None,
          candidates=None):
    """Build the target-pruned graph under the scratch/start quotas.

    See the module docstring and :class:`BuildResult` for the contract.  All
    graph/candidate arguments are validated before any script runs; an
    infeasible plan returns ``BuildResult('budget', (), (), 0)`` with zero
    actual starts.  Execution failures return the corresponding status string
    with empty outputs and the actions actually performed so far.  Ordinary
    storage I/O errors from queue reads propagate to the caller.
    """
    cleaned_candidates = _validate_arguments(
        stages, targets, scratch_blocks, max_starts, queue, candidates)
    needed = _reachable_names(stages, targets)
    matches = _resolve_candidates(queue, cleaned_candidates, stages, needed)
    plan = _find_plan(stages, needed, targets, matches,
                      scratch_blocks, max_starts)
    if plan is None:
        return BuildResult('budget', (), (), 0)
    return _execute_plan(stages, targets, matches, plan, scratch_blocks)


__all__ = ['Stage', 'BuildResult', 'build', 'BLOCK_SIZE', 'START', 'LOAD', 'DROP']
