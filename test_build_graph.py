"""Acceptance and regression tests for build_graph.

The scenarios mirror the local verification brief: one shared 4-block
replayable ``common`` stage feeding two three-stage branches and a final
``package`` target, with real subprocess builders that read their upstream
artifacts.  Every event stream is independently recomputed for quota,
dependency readiness and start counts.
"""
import hashlib
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from build_graph import BLOCK_SIZE, BuildResult, Stage, build
from build_queue import BuildQueue

PROJECT_DIR = Path(__file__).resolve().parent
COMMON_SOURCE = b'common-source-v1'

GRAPH_NAMES = (
    'common', 'left-work', 'left-expand', 'left',
    'right-work', 'right-expand', 'right', 'package',
)


def wait_finished(queue, job_id, timeout=20.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        report = queue.inspect(job_id)
        if report[0] == 'finished':
            return report
        time.sleep(0.02)
    raise AssertionError('job %s did not finish within %.1fs' % (job_id, timeout))


def marker_count(marker_dir, name):
    path = Path(marker_dir) / ('runs-' + name)
    return path.read_bytes().count(b'x') if path.is_file() else 0


def stable_common_builder(marker_dir):
    """Fixed 4-block common artifact that is independent of input.bin.

    Source-independence is deliberate: the source-mismatch candidate test needs
    a queue record that changed only its committed source while delivering the
    exact same artifact bytes as the matching candidate.
    """
    source = (
        'from pathlib import Path\n'
        'mk = Path(%r)\n'
        'mk.mkdir(parents=True, exist_ok=True)\n'
        'with (mk / "runs-common").open("ab") as handle:\n'
        '    handle.write(b"x")\n'
        'payload = b"COMMON-V1|fixed-common-body"\n'
        'Path("artifact.bin").write_bytes('
        'payload + bytes([67]) * (4 * 4096 - len(payload)))\n'
    ) % str(Path(marker_dir))
    return source.encode('utf-8')


def counter_common_builder(marker_dir):
    """Common builder whose second run emits same-length different bytes."""
    source = (
        'from pathlib import Path\n'
        'mk = Path(%r)\n'
        'mk.mkdir(parents=True, exist_ok=True)\n'
        'with (mk / "runs-common").open("ab") as handle:\n'
        '    handle.write(b"x")\n'
        'counter = mk / "counter-common"\n'
        'count = int(counter.read_text()) if counter.exists() else 0\n'
        'counter.write_text(str(count + 1))\n'
        'payload = b"COMMON-REPLAY-" + str(count).encode("ascii") + b"|body"\n'
        'Path("artifact.bin").write_bytes('
        'payload + bytes([67]) * (4 * 4096 - len(payload)))\n'
    ) % str(Path(marker_dir))
    return source.encode('utf-8')


def chain_builder(label, blocks, fill_byte, marker_name, marker_dir):
    """Deterministic fixed-size builder that consumes its direct deps.

    It reads ``deps.json`` and every ``deps/<name>.bin``, propagates labels,
    SHA-256 digests and prefixes into the artifact so downstream ``package``
    bytes provably carry both branches' distinguishable content.  Each actual
    execution appends one ``x`` to ``runs-<marker_name>``.
    """
    source = (
        'import hashlib, json\n'
        'from pathlib import Path\n'
        'mk = Path(%r)\n'
        'mk.mkdir(parents=True, exist_ok=True)\n'
        'with (mk / %r).open("ab") as handle:\n'
        '    handle.write(b"x")\n'
        'deps = json.loads(Path("deps.json").read_text(encoding="utf-8"))\n'
        'parts = [%r]\n'
        'for name in deps:\n'
        '    chunk = Path("deps", name + ".bin").read_bytes()\n'
        '    parts.append(name.encode("ascii"))\n'
        '    parts.append(hashlib.sha256(chunk).hexdigest().encode("ascii"))\n'
        '    parts.append(chunk[:256])\n'
        'payload = b"|".join(parts)\n'
        'assert len(payload) <= %d\n'
        'Path("artifact.bin").write_bytes('
        'payload + bytes([%d]) * (%d - len(payload)))\n'
    ) % (str(Path(marker_dir)), 'runs-' + marker_name, label,
         blocks * BLOCK_SIZE, fill_byte, blocks * BLOCK_SIZE)
    return source.encode('utf-8')


def make_graph(marker_dir, *, common_builder=None, left_builder=None,
              include_extra=False):
    marker_dir = Path(marker_dir)
    common = common_builder or stable_common_builder(marker_dir)
    stages = {
        'common': Stage(common, COMMON_SOURCE, (), blocks=4, replayable=True),
        'left-work': Stage(
            chain_builder(b'LEFT-WORK', 3, 76, 'left-work', marker_dir),
            b'left-work-source', ('common',), blocks=3, replayable=False),
        'left-expand': Stage(
            chain_builder(b'LEFT-EXPAND', 5, 69, 'left-expand', marker_dir),
            b'left-expand-source', ('left-work',), blocks=5, replayable=False),
        'left': Stage(
            left_builder or chain_builder(b'LEFT-FINAL', 1, 88, 'left', marker_dir),
            b'left-source', ('left-expand',), blocks=1, replayable=False),
        'right-work': Stage(
            chain_builder(b'RIGHT-WORK', 3, 82, 'right-work', marker_dir),
            b'right-work-source', ('common',), blocks=3, replayable=False),
        'right-expand': Stage(
            chain_builder(b'RIGHT-EXPAND', 5, 69, 'right-expand', marker_dir),
            b'right-expand-source', ('right-work',), blocks=5, replayable=False),
        'right': Stage(
            chain_builder(b'RIGHT-FINAL', 1, 89, 'right', marker_dir),
            b'right-source', ('right-expand',), blocks=1, replayable=False),
        'package': Stage(
            chain_builder(b'PACKAGE-V1', 1, 80, 'package', marker_dir),
            b'package-source', ('left', 'right'), blocks=1, replayable=False),
    }
    if include_extra:
        stages['extra'] = Stage(
            chain_builder(b'EXTRA-STAGE', 1, 90, 'extra', marker_dir),
            b'extra-source', (), blocks=1, replayable=False)
    return stages


def recompute_events(testcase, result, stages, targets, scratch_blocks):
    """Replay the event stream against the quota/dependency rules.

    Returns ``(peak_blocks, starts_by_stage)``.  Raises via assertions if the
    recorded stream violates readiness, quota or the one-artifact rule.
    """
    held_blocks = {}
    starts = {}
    peak = 0
    for action, name in result.events:
        testcase.assertIn(action, ('start', 'load', 'drop'))
        blocks = stages[name].blocks
        if action == 'drop':
            testcase.assertIn(name, held_blocks,
                              'drop of unheld stage %r' % name)
            del held_blocks[name]
            continue
        testcase.assertNotIn(name, held_blocks,
                             '%s of already retained %r' % (action, name))
        if action == 'start':
            for dep in stages[name].deps:
                testcase.assertIn(dep, held_blocks,
                                  'start %s before dependency %s ready' % (name, dep))
            starts[name] = starts.get(name, 0) + 1
        held_blocks[name] = blocks
        current = sum(held_blocks.values())
        testcase.assertLessEqual(current, scratch_blocks,
                                 'quota exceeded after %s %s: %d > %d'
                                 % (action, name, current, scratch_blocks))
        peak = max(peak, current)
    for target in targets:
        testcase.assertIn(target, held_blocks, 'target %r not retained at end' % target)
    testcase.assertEqual(peak, result.peak_blocks,
                         'reported peak %d disagrees with event recomputation %d'
                         % (result.peak_blocks, peak))
    return peak, starts


class CoreScheduleTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_two_budgets_deliver_identical_package_with_expected_reruns(self):
        marker_dir = self.tmp / 'markers'
        stages = make_graph(marker_dir)

        # Generous station: the shared 4-block common is started once and the
        # schedule peaks at exactly 11 blocks.
        first = build(stages, ('package',), scratch_blocks=11, max_starts=8)
        self.assertEqual(first.status, 'built', first.events)
        peak, starts = recompute_events(self, first, stages, ('package',), 11)
        self.assertEqual(peak, 11)
        self.assertEqual(sum(starts.values()), 8)
        self.assertEqual(starts['common'], 1)
        for name in GRAPH_NAMES:
            self.assertEqual(starts.get(name), 1, name)
        self.assertEqual(first.outputs[0][0], 'package')
        package_one = first.outputs[0][1]
        self.assertEqual(len(package_one), BLOCK_SIZE)
        self.assertIn(b'PACKAGE-V1', package_one)
        self.assertIn(b'LEFT-FINAL', package_one)
        self.assertIn(b'RIGHT-FINAL', package_one)
        self.assertEqual(
            first.events,
            (('start', 'common'),
             ('start', 'left-work'),
             ('start', 'right-work'),
             ('drop', 'common'),
             ('start', 'left-expand'),
             ('drop', 'left-work'),
             ('start', 'left'),
             ('drop', 'left-expand'),
             ('start', 'right-expand'),
             ('start', 'right'),
             ('start', 'package')))
        # Script-written markers independently count one execution per stage.
        for name in GRAPH_NAMES:
            self.assertEqual(marker_count(marker_dir, name), 1, name)

        # Tight station: 9 blocks / 9 starts forces a second common run, but
        # the deterministic common builder reproduces its bytes and the same
        # package is delivered.
        second = build(stages, ('package',), scratch_blocks=9, max_starts=9)
        self.assertEqual(second.status, 'built', second.events)
        peak2, starts2 = recompute_events(self, second, stages, ('package',), 9)
        self.assertEqual(peak2, 9)
        self.assertEqual(sum(starts2.values()), 9)
        self.assertEqual(starts2['common'], 2)
        for name in GRAPH_NAMES[1:]:
            self.assertEqual(starts2.get(name), 1, name)
        self.assertEqual(second.outputs, (('package', package_one),))
        self.assertEqual(hashlib.sha256(second.outputs[0][1]).digest(),
                         hashlib.sha256(package_one).digest())
        # Marker deltas: common ran two more times, every other stage once more.
        self.assertEqual(marker_count(marker_dir, 'common'), 3)
        for name in GRAPH_NAMES[1:]:
            self.assertEqual(marker_count(marker_dir, name), 2, name)

    def test_tight_quota_and_start_cap_returns_zero_start_budget(self):
        marker_dir = self.tmp / 'markers'
        stages = make_graph(marker_dir)
        result = build(stages, ('package',), scratch_blocks=9, max_starts=8)
        self.assertEqual(result.status, 'budget')
        self.assertEqual(result.outputs, ())
        self.assertEqual(result.events, ())
        self.assertEqual(result.peak_blocks, 0)
        # The script-written run markers prove no builder process executed.
        self.assertFalse(marker_dir.exists())
        for name in GRAPH_NAMES:
            self.assertEqual(marker_count(marker_dir, name), 0)

    def test_only_target_and_transitive_dependencies_are_touched(self):
        marker_dir = self.tmp / 'markers'
        stages = make_graph(marker_dir, include_extra=True)
        result = build(stages, ('package',), scratch_blocks=11, max_starts=8)
        self.assertEqual(result.status, 'built', result.events)
        self.assertNotIn('extra', [name for _action, name in result.events])
        self.assertEqual(marker_count(marker_dir, 'extra'), 0)
        recompute_events(self, result, stages, ('package',), 11)


class QueueCandidateTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.marker_dir = self.tmp / 'markers'
        self.queue_dir = self.tmp / 'queue'
        self.queue = BuildQueue(self.queue_dir, capacity=4)

    def tearDown(self):
        self._tmp.cleanup()

    def _submit_built_common(self, job_id, source=COMMON_SOURCE, builder=None):
        builder = builder or stable_common_builder(self.marker_dir)
        self.queue.submit(job_id, builder, source, slots=1)
        self.queue.dispatch()
        return wait_finished(self.queue, job_id)

    def test_matching_candidate_is_loaded_twice_and_common_never_started(self):
        reference_dir = self.tmp / 'reference-markers'
        reference = build(make_graph(reference_dir), ('package',),
                          scratch_blocks=11, max_starts=8)
        self.assertEqual(reference.status, 'built', reference.events)
        expected_package = reference.outputs[0][1]

        report = self._submit_built_common('common-ready')
        self.assertEqual((report[0], report[1]), ('finished', 'built'))
        candidate_artifact = report[3]
        self.assertEqual(len(candidate_artifact), 4 * BLOCK_SIZE)
        # The queue's own execution used the same marker path: one common run.
        self.assertEqual(marker_count(self.marker_dir, 'common'), 1)

        stages = make_graph(self.marker_dir)
        result = build(stages, ('package',), scratch_blocks=9, max_starts=8,
                       queue=self.queue, candidates={'common': 'common-ready'})
        self.assertEqual(result.status, 'built', result.events)
        peak, starts = recompute_events(self, result, stages, ('package',), 9)
        self.assertEqual(peak, 9)
        self.assertNotIn('common', starts)
        self.assertEqual(starts, {name: 1 for name in GRAPH_NAMES[1:]})
        self.assertEqual([name for action, name in result.events if action == 'load'],
                         ['common', 'common'])
        self.assertEqual(
            result.events,
            (('load', 'common'),
             ('start', 'left-work'),
             ('drop', 'common'),
             ('start', 'left-expand'),
             ('start', 'left'),
             ('drop', 'left-expand'),
             ('load', 'common'),
             ('drop', 'left-work'),
             ('start', 'right-work'),
             ('drop', 'common'),
             ('start', 'right-expand'),
             ('drop', 'right-work'),
             ('start', 'right'),
             ('start', 'package')))
        self.assertEqual(result.outputs, (('package', expected_package),))
        # During the graph run common was only re-taken from the queue; the
        # other seven stages each really executed once.
        self.assertEqual(marker_count(self.marker_dir, 'common'), 1)
        for name in GRAPH_NAMES[1:]:
            self.assertEqual(marker_count(self.marker_dir, name), 1, name)
        # The queue report and artifact are untouched by candidate reads.
        again = self.queue.inspect('common-ready')
        self.assertEqual((again[0], again[1]), ('finished', 'built'))
        self.assertEqual(again[3], candidate_artifact)
        recipe = self.queue.read_recipe('common-ready')
        self.assertEqual(recipe[2], stages['common'].builder)
        self.assertEqual(recipe[3], stages['common'].source)

    def test_source_mismatch_with_identical_artifact_is_a_miss(self):
        good = self._submit_built_common('common-good')
        changed = self._submit_built_common(
            'common-source-changed', source=b'common-source-CHANGED')
        self.assertEqual(changed[1], 'built')
        # The source-changed record deliberately produces the same bytes.
        self.assertEqual(changed[3], good[3])
        self.assertNotEqual(
            self.queue.read_recipe('common-source-changed')[3],
            make_graph(self.marker_dir)['common'].source)

        stages = make_graph(self.marker_dir)
        result = build(stages, ('package',), scratch_blocks=9, max_starts=8,
                       queue=self.queue,
                       candidates={'common': 'common-source-changed'})
        self.assertEqual(result.status, 'budget')
        self.assertEqual(result.outputs, ())
        self.assertEqual(result.events, ())
        self.assertEqual(result.peak_blocks, 0)
        # Only the two queue-side common executions wrote markers; the graph
        # itself started nothing.
        self.assertEqual(marker_count(self.marker_dir, 'common'), 2)
        for name in GRAPH_NAMES[1:]:
            self.assertEqual(marker_count(self.marker_dir, name), 0, name)

        # Swapping back to the exact-recipe candidate delivers the package.
        ok = build(make_graph(self.marker_dir), ('package',),
                   scratch_blocks=9, max_starts=8, queue=self.queue,
                   candidates={'common': 'common-good'})
        self.assertEqual(ok.status, 'built', ok.events)
        self.assertNotIn('common',
                         [name for action, name in ok.events if action == 'start'])

    def test_failed_queued_and_unknown_candidates_are_misses_and_no_dispatch(self):
        failing_builder = (
            b'from pathlib import Path\n'
            b"Path('artifact.bin').write_bytes(b'written anyway')\n"
            b'raise SystemExit(3)\n'
        )
        failed_report = self._submit_built_common(
            'common-failed', builder=failing_builder)
        self.assertEqual(failed_report[1], 'builder exit 3')

        # Submitted but deliberately never dispatched.
        self.queue.submit('common-queued',
                          stable_common_builder(self.marker_dir),
                          COMMON_SOURCE, slots=1)
        self.assertEqual(self.queue.inspect('common-queued')[0], 'queued')

        for job_id in ('common-failed', 'common-queued', 'common-ghost'):
            result = build(make_graph(self.marker_dir), ('package',),
                           scratch_blocks=9, max_starts=8, queue=self.queue,
                           candidates={'common': job_id})
            self.assertEqual(result.status, 'budget', job_id)
            self.assertEqual(result.events, (), job_id)
            self.assertEqual(result.peak_blocks, 0, job_id)

        # The graph never dispatched anything: the queued record is still
        # queued and the failed report is unchanged.
        self.assertEqual(self.queue.inspect('common-queued')[0], 'queued')
        self.assertEqual(self.queue.inspect('common-failed')[1], 'builder exit 3')
        for name in GRAPH_NAMES[1:]:
            self.assertEqual(marker_count(self.marker_dir, name), 0, name)

    def test_candidates_require_queue_and_validate_job_ids(self):
        stages = make_graph(self.marker_dir)
        with self.assertRaises(ValueError):
            build(stages, ('package',), scratch_blocks=9, max_starts=8,
                  candidates={'common': 'common-ready'})
        with self.assertRaises(ValueError):
            build(stages, ('package',), scratch_blocks=9, max_starts=8,
                  queue=object(), candidates={'common': 'j'})
        for bad_job in ('', 'bad_id', 'x' * 33, 'with space'):
            with self.assertRaises(ValueError):
                build(stages, ('package',), scratch_blocks=9, max_starts=8,
                      queue=self.queue, candidates={'common': bad_job})
        # A candidate key naming a stage with dependencies is rejected.
        with self.assertRaises(ValueError):
            build(stages, ('package',), scratch_blocks=11, max_starts=8,
                  queue=self.queue, candidates={'left-work': 'job'})
        with self.assertRaises(ValueError):
            build(stages, ('package',), scratch_blocks=11, max_starts=8,
                  queue=self.queue, candidates={'ghost': 'job'})
        with self.assertRaises(ValueError):
            build(stages, ('package',), scratch_blocks=11, max_starts=8,
                  queue=self.queue, candidates=[])


class RuntimeFailureTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_replay_content_change_rejects_delivery_and_skips_package(self):
        marker_dir = self.tmp / 'replay-markers'
        stages = make_graph(marker_dir, common_builder=counter_common_builder(marker_dir))
        result = build(stages, ('package',), scratch_blocks=9, max_starts=9)
        self.assertEqual(result.status, 'replay mismatch')
        self.assertEqual(result.outputs, ())
        self.assertEqual(result.peak_blocks, 9)
        self.assertEqual(result.events[-1], ('start', 'common'))
        self.assertNotIn(('start', 'package'), result.events)
        # Quota/dependency invariants still hold over the partial prefix.
        held = {}
        peak = 0
        for action, name in result.events:
            if action == 'start':
                for dep in stages[name].deps:
                    self.assertIn(dep, held)
                held[name] = stages[name].blocks
            elif action == 'drop':
                del held[name]
            peak = max(peak, sum(held.values()))
        self.assertEqual(peak, result.peak_blocks)
        # The counter builder really executed twice with same-length output.
        self.assertEqual(marker_count(marker_dir, 'common'), 2)
        self.assertEqual((marker_dir / 'counter-common').read_text(), '2')
        self.assertEqual(marker_count(marker_dir, 'package'), 0)

    def test_nonzero_exit_after_correct_artifact_blocks_package(self):
        marker_dir = self.tmp / 'exit-markers'
        failing_left = (
            'from pathlib import Path\n'
            'mk = Path(%r)\n'
            'mk.mkdir(parents=True, exist_ok=True)\n'
            'with (mk / "runs-left").open("ab") as handle:\n'
            '    handle.write(b"x")\n'
            # Correct declared length, then a non-zero exit before delivery.
            'Path("artifact.bin").write_bytes(b"L" * 4096)\n'
            'raise SystemExit(7)\n'
        ) % str(marker_dir)
        stages = make_graph(marker_dir, left_builder=failing_left.encode('utf-8'))
        result = build(stages, ('package',), scratch_blocks=11, max_starts=8)
        self.assertEqual(result.status, 'builder exit 7')
        self.assertEqual(result.outputs, ())
        self.assertEqual(result.peak_blocks, 11)
        self.assertEqual(result.events[-1], ('start', 'left'))
        self.assertNotIn(('start', 'package'), result.events)
        self.assertEqual(marker_count(marker_dir, 'package'), 0)
        self.assertEqual(marker_count(marker_dir, 'left'), 1)
        # Stages before the failure ran as scheduled.
        self.assertEqual(marker_count(marker_dir, 'common'), 1)

    def test_size_mismatch_and_missing_artifact_statuses(self):
        marker_dir = self.tmp / 'smoke-markers'

        def graph_with(builder):
            return {
                'a': Stage(builder, b's', (), blocks=1, replayable=False),
                'b': Stage(chain_builder(b'B', 1, 80, 'b', marker_dir),
                           b's', ('a',), blocks=1, replayable=False),
            }
        wrong_size = b'from pathlib import Path\nPath("artifact.bin").write_bytes(b"too short")\n'
        result = build(graph_with(wrong_size), ('b',), scratch_blocks=4, max_starts=4)
        self.assertEqual(result.status, 'size mismatch')
        self.assertEqual(result.outputs, ())
        self.assertEqual([n for _a, n in result.events], ['a'])

        missing = b'print("no artifact at all")\n'
        result = build(graph_with(missing), ('b',), scratch_blocks=4, max_starts=4)
        self.assertEqual(result.status, 'missing artifact')
        self.assertEqual(result.outputs, ())
        self.assertEqual([n for _a, n in result.events], ['a'])

    def test_timeout_status(self):
        stages = {
            'slow': Stage(b'import time\ntime.sleep(30)\n', b'', (),
                          blocks=1, replayable=False),
        }
        started = time.time()
        result = build(stages, ('slow',), scratch_blocks=2, max_starts=1)
        elapsed = time.time() - started
        self.assertEqual(result.status, 'builder timeout')
        self.assertEqual(result.outputs, ())
        self.assertEqual(result.events, (('start', 'slow'),))
        self.assertGreaterEqual(elapsed, 4.5)
        self.assertLess(elapsed, 10.0)


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def _marker_graph(self, name='markers'):
        return make_graph(self.tmp / name)

    def test_scalar_parameter_rules(self):
        stages = self._marker_graph()
        for bad_scratch in (0, 2561, True, False, 1.5, '9'):
            with self.assertRaises(ValueError):
                build(stages, ('package',), scratch_blocks=bad_scratch, max_starts=8)
        for bad_starts in (0, 21, True, False, 1.0, '8'):
            with self.assertRaises(ValueError):
                build(stages, ('package',), scratch_blocks=11, max_starts=bad_starts)
        # No script may run while arguments are invalid.
        self.assertFalse((self.tmp / 'markers').exists())

    def test_stage_and_target_validation(self):
        good = self._marker_graph()
        bad_stage_names = ('', 'a' * 33, 'under_score', 'white space', 'slash/x',
                           'dot.name', 'uni-é')
        for bad_name in bad_stage_names:
            with self.assertRaises(ValueError):
                build({bad_name: Stage(b'b', b's', (), 1, False)},
                      (bad_name if bad_name else 'x',),
                      scratch_blocks=4, max_starts=2)
        with self.assertRaises(ValueError):
            build([], ('package',), scratch_blocks=11, max_starts=8)
        with self.assertRaises(ValueError):
            build({'ok': object()}, ('ok',), scratch_blocks=4, max_starts=2)
        with self.assertRaises(ValueError):
            build({'ok': Stage('not-bytes', b's', (), 1, False)},
                  ('ok',), scratch_blocks=4, max_starts=2)
        with self.assertRaises(ValueError):
            build({'ok': Stage(b'b', b's', (), 0, False)},
                  ('ok',), scratch_blocks=4, max_starts=2)
        with self.assertRaises(ValueError):
            build({'ok': Stage(b'b', b's', (), 257, False)},
                  ('ok',), scratch_blocks=4, max_starts=2)
        with self.assertRaises(ValueError):
            build({'ok': Stage(b'b', b's', (), True, False)},
                  ('ok',), scratch_blocks=4, max_starts=2)
        with self.assertRaises(ValueError):
            build({'ok': Stage(b'b', b's', (), 1, 1)},
                  ('ok',), scratch_blocks=4, max_starts=2)
        with self.assertRaises(ValueError):
            build({'ok': Stage(b'b', b's', ['ok'], 1, False)},
                  ('ok',), scratch_blocks=4, max_starts=2)
        with self.assertRaises(ValueError):
            build({'ok': Stage(b'b', b's', ('missing',), 1, False)},
                  ('ok',), scratch_blocks=4, max_starts=2)
        with self.assertRaises(ValueError):
            build({'ok': Stage(b'b', b's', ('ok', 'ok'), 1, False)},
                  ('ok',), scratch_blocks=4, max_starts=2)
        # Targets rules.
        with self.assertRaises(ValueError):
            build(good, (), scratch_blocks=11, max_starts=8)
        with self.assertRaises(ValueError):
            build(good, ('package', 'package'), scratch_blocks=11, max_starts=8)
        with self.assertRaises(ValueError):
            build(good, ('ghost',), scratch_blocks=11, max_starts=8)
        with self.assertRaises(ValueError):
            build(good, ['package'], scratch_blocks=11, max_starts=8)
        # More than ten stages.
        many = {'s%02d' % i: Stage(b'b', b's', (), 1, False) for i in range(11)}
        with self.assertRaises(ValueError):
            build(many, ('s00',), scratch_blocks=10, max_starts=2)

    def test_cycles_are_rejected_before_any_execution(self):
        marker = self.tmp / 'cycle-markers'
        cyclic = {
            'a': Stage(chain_builder(b'A', 1, 65, 'a', marker), b's',
                       ('b',), 1, False),
            'b': Stage(chain_builder(b'B', 1, 66, 'b', marker), b's',
                       ('a',), 1, False),
        }
        with self.assertRaises(ValueError):
            build(cyclic, ('a',), scratch_blocks=4, max_starts=4)
        self.assertFalse(marker.exists())
        self.assertEqual(marker_count(marker, 'a'), 0)
        self.assertEqual(marker_count(marker, 'b'), 0)

        self_cycle = {'a': Stage(b'b', b's', ('a',), 1, False)}
        with self.assertRaises(ValueError):
            build(self_cycle, ('a',), scratch_blocks=4, max_starts=2)

    def test_builder_and_source_size_limits(self):
        big = b'x' * (1024 * 1024 + 1)
        with self.assertRaises(ValueError):
            build({'a': Stage(big, b'', (), 1, False)}, ('a',),
                  scratch_blocks=2, max_starts=1)
        with self.assertRaises(ValueError):
            build({'a': Stage(b'', big, (), 1, False)}, ('a',),
                  scratch_blocks=2, max_starts=1)

    def test_result_is_a_build_result_with_attributes(self):
        stages = {'a': Stage(b'from pathlib import Path\n'
                             b'Path("artifact.bin").write_bytes(b"a"*4096)\n',
                             b'', (), 1, False)}
        result = build(stages, ('a',), scratch_blocks=2, max_starts=1)
        self.assertIsInstance(result, BuildResult)
        self.assertEqual(result.status, 'built')
        self.assertEqual(result.outputs, (('a', b'a' * 4096),))
        self.assertEqual(result.events, (('start', 'a'),))
        self.assertEqual(result.peak_blocks, 1)


class ExampleEntryPointTests(unittest.TestCase):
    def test_graph_example_runs_from_public_entry(self):
        script = PROJECT_DIR / 'graph_example.py'
        completed = subprocess.run(
            [sys.executable, '-B', str(script)],
            cwd=str(PROJECT_DIR), stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60)
        self.assertEqual(completed.returncode, 0, completed.stderr.decode())
        output = completed.stdout.decode('utf-8')
        self.assertIn('graph_example ok', output)
        self.assertIn("status=budget", output)
        self.assertIn('builder exit 2', output)


if __name__ == '__main__':
    unittest.main()
