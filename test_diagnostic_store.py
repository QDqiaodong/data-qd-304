"""Acceptance and regression tests for the independent diagnostic library.

The headline scenario reproduces the operator checklist from the task: three
real trusted builds in two independent local BuildQueues (``compile`` = 256
blocks in queue one; ``symbols`` = 255 and ``map`` = 1 block in queue two),
sample reservations, the conflict/capacity rejections, deletion of the first
queue, a real retire process killed (``os._exit``) inside ``before_commit``,
reopen/retry/retire accounting, and the final receive sequence.  A second
subprocess test exercises crash residue recovery in isolation; the fast
unit tests cover every validation and rejection branch with a queue-shaped
fake.
"""
import json
import os
import shutil
import subprocess
import sys
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from build_queue import BuildQueue
from diagnostic_store import (
    BLOCK_SIZE,
    DiagnosticError,
    DiagnosticStore,
)

PROJECT_DIR = Path(__file__).resolve().parent


def wait_for(predicate, timeout=40.0, interval=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(interval)
    raise AssertionError('condition not met within %s seconds' % timeout)


def wait_for_finished(queue_dir, job_id, capacity=4, timeout=45.0):
    def probe():
        report = BuildQueue(queue_dir, capacity).inspect(job_id)
        return report if report[0] == 'finished' else None
    return wait_for(probe, timeout=timeout)


def block_content(prefix, index):
    """Deterministic, independently checkable content for one 4096-byte block."""
    head = ('%s-POSITION-%04d-' % (prefix, index)).encode('ascii')
    return head + bytes((index + k) & 0xff for k in range(BLOCK_SIZE - len(head)))


def block_builder(prefix, count):
    """Trusted builder snippet that writes ``count`` distinct whole blocks."""
    return (
        'from pathlib import Path\n'
        'BLOCK = 4096\n'
        'PREFIX = %r\n'
        'COUNT = %d\n'
        'chunks = []\n'
        'for i in range(COUNT):\n'
        '    head = (PREFIX + "-POSITION-" + ("%%04d" %% i) + "-").encode("ascii")\n'
        '    tail = bytes(((i + k) & 255) for k in range(BLOCK - len(head)))\n'
        '    chunks.append(head + tail)\n'
        "Path('artifact.bin').write_bytes(b''.join(chunks))\n"
    ) % (prefix, count)


class FakeQueue:
    """Queue-shaped source returning scripted finished reports."""

    def __init__(self, reports=None):
        self.reports = dict(reports or {})

    def inspect(self, job_id):
        if job_id not in self.reports:
            raise KeyError(job_id)
        report = self.reports[job_id]
        if isinstance(report, BaseException):
            raise report
        return report


def finished(artifact):
    return ('finished', 'built', b'build log', artifact)


WORKER_TEMPLATE = '''
import json, os, sys
from pathlib import Path
sys.path.insert(0, "__PROJECT_DIR__")
from diagnostic_store import DiagnosticStore

store = DiagnosticStore("__STORE_DIR__", __CAPACITY__)
result_path = Path("__RESULT_PATH__")
job = "__JOB_ID__"
checks = __CHECKS__
mode = "__MODE__"

def before_commit():
    reader = DiagnosticStore("__STORE_DIR__", __CAPACITY__)
    info = {"usage": reader.usage(), "full_len": len(reader.full(job))}
    samples = {}
    for consumer, expected in checks:
        got = reader.sample(job, consumer)
        offsets = [offset for offset, _block in got]
        assert offsets == list(expected), (consumer, offsets, expected)
        samples[consumer] = offsets
    info["samples"] = samples
    result_path.write_text(json.dumps(info))
    if mode == "exit":
        os._exit(0)
    raise OSError("simulated before_commit failure")

store.retire(job, before_commit=before_commit)
Path("__DONE_PATH__").write_text("retired")
'''


def write_retire_worker(script_path, *, store_dir, capacity, job_id,
                        checks, result_path, mode='exit', done_path=None):
    script = WORKER_TEMPLATE
    replacements = {
        '__PROJECT_DIR__': str(PROJECT_DIR),
        '__STORE_DIR__': str(store_dir),
        '__CAPACITY__': str(capacity),
        '__RESULT_PATH__': str(result_path),
        '__DONE_PATH__': str(done_path or (Path(str(result_path)) .with_suffix('.done'))),
        '__JOB_ID__': job_id,
        '__CHECKS__': repr([[consumer, list(offsets)] for consumer, offsets in checks]),
        '__MODE__': mode,
    }
    for token, value in replacements.items():
        script = script.replace(token, value)
    Path(script_path).write_text(script)
    return Path(script_path)


def run_worker(script_path, timeout=90):
    return subprocess.run(
        [sys.executable, '-I', '-B', str(script_path)],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE, text=True, timeout=timeout)


class ConstructionAndValidationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_capacity_bounds_and_bool_rejection(self):
        for bad in (0, -1, 1025, True, False, 256.0, '256', None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                DiagnosticStore(self.tmp / ('lib-%r' % (bad,)), bad)
        DiagnosticStore(self.tmp / 'min', 1)
        DiagnosticStore(self.tmp / 'max', 1024)

    def test_reopen_with_different_capacity_is_value_error(self):
        path = self.tmp / 'lib'
        DiagnosticStore(path, 256)
        with self.assertRaises(ValueError):
            DiagnosticStore(path, 255)
        # Same capacity reopens fine and keeps working.
        store = DiagnosticStore(path, 256)
        self.assertEqual(store.capacity_blocks, 256)

    def test_bad_job_and_consumer_identifiers(self):
        store = DiagnosticStore(self.tmp / 'lib', 4)
        art = b'x' * BLOCK_SIZE
        store.ingest(FakeQueue({'j': finished(art)}), 'j')
        bad_ids = ('', 'a' * 33, 'bad id', 'under_score', 'café', 7)
        for bad_id in bad_ids:
            with self.assertRaises(ValueError):
                store.full(bad_id)
            with self.assertRaises(ValueError):
                store.retain(bad_id, 'alpha', (0,))
            with self.assertRaises(ValueError):
                store.sample(bad_id, 'alpha')
        for bad_consumer in ('', 'a' * 33, 'bad consumer', 'under_score',
                             'café', 1):
            with self.assertRaises(ValueError):
                store.retain('j', bad_consumer, (0,))
            with self.assertRaises(ValueError):
                store.sample('j', bad_consumer)
            with self.assertRaises(ValueError):
                store.release('j', bad_consumer)

    def test_bad_offsets_shapes_and_values(self):
        store = DiagnosticStore(self.tmp / 'lib', 4)
        store.ingest(FakeQueue({'j': finished(b'x' * BLOCK_SIZE)}), 'j')
        for bad in ((), [], [0], (1, 2, 3), (-1,), (0, -1), (1.0,),
                    (True,), (0, False), (0, 0), (2, 2), '01', None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                store.retain('j', 'alpha', bad)

    def test_offset_beyond_artifact_length_is_value_error(self):
        store = DiagnosticStore(self.tmp / 'lib', 4)
        store.ingest(FakeQueue({'j': finished(b'x' * BLOCK_SIZE)}), 'j')
        with self.assertRaises(ValueError):
            store.retain('j', 'alpha', (1,))
        with self.assertRaises(ValueError):
            store.retain('j', 'alpha', (0, 1))
        # Valid boundary position works.
        store.retain('j', 'alpha', (0,))


class SourceRejectionTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.store = DiagnosticStore(self.tmp / 'lib', 16)

    def tearDown(self):
        self._tmp.cleanup()

    def expect_unavailable(self, queue, job_id='job'):
        with self.assertRaises(DiagnosticError) as caught:
            self.store.ingest(queue, job_id)
        self.assertEqual(caught.exception.code, 'unavailable')

    def test_unknown_job_is_unavailable(self):
        self.expect_unavailable(FakeQueue())

    def test_unfinished_reports_are_unavailable(self):
        self.expect_unavailable(FakeQueue({
            'queued': ('queued', None, b'', None),
            'running': ('running', None, b'', None),
        }), 'queued')
        self.expect_unavailable(FakeQueue({
            'running': ('running', None, b'', None),
        }), 'running')

    def test_failed_build_and_missing_artifact_are_unavailable(self):
        self.expect_unavailable(FakeQueue({
            'fail': ('finished', 'builder exit 7', b'log', None),
        }), 'fail')
        self.expect_unavailable(FakeQueue({
            'missing': ('finished', 'missing artifact', b'', None),
        }), 'missing')
        self.expect_unavailable(FakeQueue({
            'noart': ('finished', 'built', b'', None),
        }), 'noart')

    def test_artifact_sizes_must_be_whole_blocks_in_1_256(self):
        bad_sizes = (0, 1, BLOCK_SIZE - 1, BLOCK_SIZE + 1,
                     2 * BLOCK_SIZE + 7, 256 * BLOCK_SIZE + 1,
                     257 * BLOCK_SIZE, 1024 * BLOCK_SIZE)
        for index, size in enumerate(bad_sizes):
            job_id = 'size-%d' % index
            queue = FakeQueue({job_id: finished(b'\xab' * size)})
            with self.assertRaises(DiagnosticError) as caught:
                self.store.ingest(queue, job_id)
            self.assertEqual(caught.exception.code, 'size',
                             'size=%d' % size)
        # Boundaries are accepted by the size check (capacity may still refuse
        # the 256-block artifact in this small library, so use a big one).
        big = DiagnosticStore(self.tmp / 'big', 1024)
        big.ingest(FakeQueue({'ok': finished(b'c' * (256 * BLOCK_SIZE))}), 'ok')


class IngestIdentityAndCapacityTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_ingest_full_read_reopen_and_usage(self):
        store = DiagnosticStore(self.tmp / 'lib', 8)
        artifact = block_content('ingest', 0) + block_content('ingest', 1)
        queue = FakeQueue({'job': finished(artifact)})
        self.assertIsNone(store.ingest(queue, 'job'))
        self.assertEqual(store.usage(), 2 * BLOCK_SIZE)
        self.assertEqual(store.full('job'), artifact)
        # A fresh independent instance sees the same committed library.
        reopened = DiagnosticStore(self.tmp / 'lib', 8)
        self.assertEqual(reopened.full('job'), artifact)
        self.assertEqual(reopened.usage(), 2 * BLOCK_SIZE)

    def test_identical_active_retry_is_free_noop(self):
        path = self.tmp / 'lib'
        store = DiagnosticStore(path, 8)
        artifact = b'same-bytes-padded' * (BLOCK_SIZE // len(b'same-bytes-padded'))
        artifact = artifact + b'x' * (BLOCK_SIZE - len(artifact))
        queue = FakeQueue({'job': finished(artifact)})
        store.ingest(queue, 'job')
        usage_before = store.usage()
        store.ingest(queue, 'job')
        store.ingest(queue, 'job')
        self.assertEqual(store.usage(), usage_before)
        self.assertEqual(
            len(list((path / 'body' / 'full').glob('*.bin'))), 1)
        self.assertEqual(store.full('job'), artifact)

    def test_same_id_different_bytes_active_conflicts(self):
        store = DiagnosticStore(self.tmp / 'lib', 8)
        store.ingest(FakeQueue({'job': finished(b'f' * BLOCK_SIZE)}), 'job')
        with self.assertRaises(DiagnosticError) as caught:
            store.ingest(FakeQueue({'job': finished(b's' * BLOCK_SIZE)}), 'job')
        self.assertEqual(caught.exception.code, 'conflict')
        # The original body is untouched.
        self.assertEqual(store.full('job'), b'f' * BLOCK_SIZE)

    def test_retired_id_never_reuses_identity_even_same_bytes(self):
        store = DiagnosticStore(self.tmp / 'lib', 8)
        artifact = b'retire-me-padded!' * (BLOCK_SIZE // len(b'retire-me-padded!'))
        artifact = artifact + b'y' * (BLOCK_SIZE - len(artifact))
        queue = FakeQueue({'job': finished(artifact)})
        store.ingest(queue, 'job')
        store.retire('job')
        with self.assertRaises(DiagnosticError) as caught:
            store.ingest(queue, 'job')
        self.assertEqual(caught.exception.code, 'conflict')

    def test_library_remembers_at_most_128_ids(self):
        store = DiagnosticStore(self.tmp / 'lib', 1024)
        reports = {
            'job-%03d' % i: finished(bytes([i & 255]) * BLOCK_SIZE)
            for i in range(128)
        }
        queue = FakeQueue(reports)
        for job_id in reports:
            store.ingest(queue, job_id)
        self.assertEqual(
            len(list((self.tmp / 'lib' / 'body' / 'full').glob('*.bin'))), 128)
        with self.assertRaises(DiagnosticError) as caught:
            store.ingest(FakeQueue({'job-128': finished(b'z' * BLOCK_SIZE)}),
                         'job-128')
        self.assertEqual(caught.exception.code, 'capacity')
        self.assertFalse((self.tmp / 'lib' / 'body' / 'full' / 'job-128.bin').exists())

    def test_capacity_admission_billing_and_no_eviction(self):
        path = self.tmp / 'lib'
        store = DiagnosticStore(path, 4)
        three = b'a' * (3 * BLOCK_SIZE)
        store.ingest(FakeQueue({'three': finished(three)}), 'three')
        # 3 + 2 > 4: refused, existing artifact untouched.
        with self.assertRaises(DiagnosticError) as caught:
            store.ingest(FakeQueue({'two': finished(b'b' * (2 * BLOCK_SIZE))}),
                         'two')
        self.assertEqual(caught.exception.code, 'capacity')
        self.assertEqual(store.full('three'), three)
        self.assertEqual(store.usage(), 3 * BLOCK_SIZE)
        # A 1-block artifact fits exactly.
        store.ingest(FakeQueue({'one': finished(b'c' * BLOCK_SIZE)}), 'one')
        self.assertEqual(store.usage(), 4 * BLOCK_SIZE)
        # Nothing else fits.
        with self.assertRaises(DiagnosticError) as caught:
            store.ingest(FakeQueue({'more': finished(b'd' * BLOCK_SIZE)}),
                         'more')
        self.assertEqual(caught.exception.code, 'capacity')

    def test_rejected_ingest_does_not_leave_body_copy(self):
        store = DiagnosticStore(self.tmp / 'lib', 1)
        with self.assertRaises(DiagnosticError):
            store.ingest(FakeQueue({'big': finished(b'x' * (2 * BLOCK_SIZE))}),
                         'big')
        self.assertEqual(store.usage(), 0)
        self.assertEqual(list((self.tmp / 'lib' / 'body' / 'tmp').iterdir()), [])


class ReservationRulesTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.artifact = b''.join(block_content('res', i) for i in range(3))
        self.blocks = [self.artifact[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE]
                       for i in range(3)]
        self.store = DiagnosticStore(self.tmp / 'lib', 16)
        self.store.ingest(FakeQueue({'job': finished(self.artifact)}), 'job')

    def tearDown(self):
        self._tmp.cleanup()

    def test_retain_sample_order_and_bytes(self):
        self.store.retain('job', 'alpha', (2, 0))
        self.assertEqual(
            self.store.sample('job', 'alpha'),
            ((2, self.blocks[2]), (0, self.blocks[0])))
        # Unknown job and consumer without reservation are KeyError.
        with self.assertRaises(KeyError):
            self.store.sample('missing', 'alpha')
        with self.assertRaises(KeyError):
            self.store.sample('job', 'nobody')

    def test_identical_retain_idempotent_but_order_or_position_conflicts(self):
        self.store.retain('job', 'alpha', (0, 1))
        self.assertIsNone(self.store.retain('job', 'alpha', (0, 1)))
        with self.assertRaises(DiagnosticError) as caught:
            self.store.retain('job', 'alpha', (1, 0))
        self.assertEqual(caught.exception.code, 'conflict')
        with self.assertRaises(DiagnosticError) as caught:
            self.store.retain('job', 'alpha', (0, 2))
        self.assertEqual(caught.exception.code, 'conflict')
        # The original reservation is unchanged.
        self.assertEqual([o for o, _ in self.store.sample('job', 'alpha')], [0, 1])

    def test_sixteen_consumer_limit(self):
        small = DiagnosticStore(self.tmp / 'small', 16)
        small.ingest(FakeQueue({'j': finished(b'q' * (2 * BLOCK_SIZE))}), 'j')
        for index in range(16):
            small.retain('j', 'consumer-%02d' % index, (0,))
        with self.assertRaises(DiagnosticError) as caught:
            small.retain('j', 'consumer-16', (0,))
        self.assertEqual(caught.exception.code, 'capacity')
        # Existing reservations remain readable.
        self.assertEqual(small.sample('j', 'consumer-00'),
                         ((0, b'q' * BLOCK_SIZE),))

    def test_two_distinct_position_limit_counts_shared_once(self):
        self.store.retain('job', 'alpha', (0, 1))  # saturates {0,1}
        self.store.retain('job', 'beta', (0,))     # shares position 0
        # A third distinct position is refused...
        with self.assertRaises(DiagnosticError) as caught:
            self.store.retain('job', 'gamma', (2,))
        self.assertEqual(caught.exception.code, 'capacity')
        # ...and the refused consumer left no reservation.
        with self.assertRaises(KeyError):
            self.store.sample('job', 'gamma')
        # Existing reservations are intact.
        self.assertEqual([o for o, _ in self.store.sample('job', 'alpha')], [0, 1])
        self.assertEqual([o for o, _ in self.store.sample('job', 'beta')], [0])
        # Sharing an already held position by a new consumer is allowed even
        # though the union is saturated.
        self.store.retain('job', 'delta', (1,))
        self.assertEqual(self.store.sample('job', 'delta'),
                         ((1, self.blocks[1]),))

    def test_retain_on_retired_is_retired_even_for_duplicate(self):
        self.store.retain('job', 'alpha', (0, 1))
        self.store.retire('job')
        with self.assertRaises(DiagnosticError) as caught:
            self.store.retain('job', 'alpha', (0, 1))
        self.assertEqual(caught.exception.code, 'retired')
        with self.assertRaises(DiagnosticError) as caught:
            self.store.retain('job', 'newcomer', (0,))
        self.assertEqual(caught.exception.code, 'retired')

    def test_release_active_is_noop_to_body_and_allows_re_retain(self):
        self.store.retain('job', 'alpha', (0,))
        self.store.release('job', 'alpha')
        # Repeated release and unknown job release return normally.
        self.store.release('job', 'alpha')
        self.store.release('never-seen', 'alpha')
        self.assertEqual(self.store.full('job'), self.artifact)
        self.assertEqual(self.store.usage(), 3 * BLOCK_SIZE)
        with self.assertRaises(KeyError):
            self.store.sample('job', 'alpha')
        # Same consumer identity can reserve again while active.
        self.store.retain('job', 'alpha', (2, 1))
        self.assertEqual([o for o, _ in self.store.sample('job', 'alpha')], [2, 1])


class RetireAndUsageTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_retire_without_reservations_frees_everything_and_is_idempotent(self):
        store = DiagnosticStore(self.tmp / 'lib', 8)
        store.ingest(FakeQueue({'job': finished(b'a' * (2 * BLOCK_SIZE))}), 'job')
        calls = []
        store.retire('job', before_commit=lambda: calls.append(1))
        self.assertEqual(calls, [1])
        self.assertEqual(store.usage(), 0)
        with self.assertRaises(KeyError):
            store.full('job')
        with self.assertRaises(KeyError):
            store.sample('job', 'alpha')
        # Repeat retire is a normal no-op and never calls the callback.
        store.retire('job', before_commit=lambda: calls.append(1))
        self.assertEqual(calls, [1])
        with self.assertRaises(KeyError):
            store.retire('missing')

    def test_identical_block_bytes_are_billed_per_position(self):
        store = DiagnosticStore(self.tmp / 'lib', 8)
        same = b'Z' * (2 * BLOCK_SIZE)
        store.ingest(FakeQueue({'job': finished(same)}), 'job')
        store.retain('job', 'alpha', (0, 1))
        store.retire('job')
        # Two distinct positions => two separate persisted block copies.
        self.assertEqual(store.usage(), 2 * BLOCK_SIZE)
        part_dir = self.tmp / 'lib' / 'body' / 'part' / 'job'
        self.assertTrue((part_dir / '0.bin').is_file())
        self.assertTrue((part_dir / '1.bin').is_file())
        self.assertEqual(store.sample('job', 'alpha'),
                         ((0, b'Z' * BLOCK_SIZE), (1, b'Z' * BLOCK_SIZE)))

    def test_release_after_retire_frees_only_unshared_blocks(self):
        store = DiagnosticStore(self.tmp / 'lib', 8)
        artifact = b''.join(block_content('share', i) for i in range(2))
        blocks = [artifact[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE] for i in range(2)]
        store.ingest(FakeQueue({'job': finished(artifact)}), 'job')
        # The library-wide-per-artifact position cap is two distinct positions,
        # so alpha holds both and beta shares position 1.
        store.retain('job', 'alpha', (0, 1))
        store.retain('job', 'beta', (1,))
        store.retire('job')
        self.assertEqual(store.usage(), 2 * BLOCK_SIZE)
        # Release alpha: position 0 is freed; position 1 stays because beta
        # still holds it.
        store.release('job', 'alpha')
        self.assertEqual(store.usage(), BLOCK_SIZE)
        self.assertFalse((self.tmp / 'lib' / 'body' / 'part' / 'job' / '0.bin').exists())
        self.assertTrue((self.tmp / 'lib' / 'body' / 'part' / 'job' / '1.bin').is_file())
        self.assertEqual(store.sample('job', 'beta'), ((1, blocks[1]),))
        with self.assertRaises(KeyError):
            store.sample('job', 'alpha')
        # Release beta: the last holder of position 1 -> everything freed.
        store.release('job', 'beta')
        self.assertEqual(store.usage(), 0)
        self.assertFalse((self.tmp / 'lib' / 'body' / 'part' / 'job').exists())
        with self.assertRaises(KeyError):
            store.sample('job', 'beta')

    def test_callback_reader_sees_full_pre_state_and_measurement(self):
        store = DiagnosticStore(self.tmp / 'lib', 8)
        artifact = b''.join(block_content('cb', i) for i in range(2))
        store.ingest(FakeQueue({'job': finished(artifact)}), 'job')
        store.retain('job', 'alpha', (0, 1))
        observed = {}

        def before_commit():
            reader = DiagnosticStore(self.tmp / 'lib', 8)
            observed['full'] = reader.full('job')
            observed['samples'] = reader.sample('job', 'alpha')
            observed['usage'] = reader.usage()

        store.retire('job', before_commit=before_commit)
        self.assertEqual(observed['full'], artifact)
        self.assertEqual([o for o, _ in observed['samples']], [0, 1])
        # During the callback: full 2 blocks + staged copies of both held
        # positions (2 blocks) = 4 blocks.
        self.assertEqual(observed['usage'], 4 * BLOCK_SIZE)
        self.assertEqual(store.usage(), 2 * BLOCK_SIZE)

    def test_callback_oserror_rolls_back_and_retry_succeeds(self):
        store = DiagnosticStore(self.tmp / 'lib', 8)
        artifact = b''.join(block_content('oe', i) for i in range(2))
        blocks = [artifact[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE] for i in range(2)]
        store.ingest(FakeQueue({'job': finished(artifact)}), 'job')
        store.retain('job', 'alpha', (0, 1))

        def boom():
            raise OSError('simulated operator interruption')

        with self.assertRaises(OSError):
            store.retire('job', before_commit=boom)
        # Complete pre-state: full artifact, samples and normal accounting.
        self.assertEqual(store.full('job'), artifact)
        self.assertEqual(store.sample('job', 'alpha'),
                         ((0, blocks[0]), (1, blocks[1])))
        self.assertEqual(store.usage(), 2 * BLOCK_SIZE)
        self.assertEqual(list((self.tmp / 'lib' / 'body' / 'stage').iterdir()), [])
        # Normal retry completes the switch.
        store.retire('job')
        self.assertEqual(store.usage(), 2 * BLOCK_SIZE)
        with self.assertRaises(KeyError):
            store.full('job')
        self.assertEqual(store.sample('job', 'alpha'),
                         ((0, blocks[0]), (1, blocks[1])))

    def test_before_commit_must_be_callable(self):
        store = DiagnosticStore(self.tmp / 'lib', 8)
        store.ingest(FakeQueue({'job': finished(b'x' * BLOCK_SIZE)}), 'job')
        with self.assertRaises(ValueError):
            store.retire('job', before_commit='not-callable')


class CrashSubprocessRecoveryTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.store_dir = self.tmp / 'lib'
        self.workers = self.tmp / 'workers'
        self.workers.mkdir()

    def tearDown(self):
        self._tmp.cleanup()

    def test_process_exit_in_callback_is_recoverable_within_extra_bound(self):
        store = DiagnosticStore(self.store_dir, 8)
        artifact = b''.join(block_content('crash', i) for i in range(2))
        blocks = [artifact[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE] for i in range(2)]
        store.ingest(FakeQueue({'crash-job': finished(artifact)}), 'crash-job')
        store.retain('crash-job', 'alpha', (0, 1))
        store.retain('crash-job', 'beta', (1,))

        result_path = self.workers / 'result.json'
        script = write_retire_worker(
            self.workers / 'crash.py', store_dir=self.store_dir, capacity=8,
            job_id='crash-job',
            checks=[('alpha', (0, 1)), ('beta', (1,))],
            result_path=result_path, mode='exit')
        proc = run_worker(script)
        self.assertEqual(proc.returncode, 0,
                         'stdout=%s\nstderr=%s' % (proc.stdout, proc.stderr))
        info = json.loads(result_path.read_text())
        self.assertEqual(info['full_len'], 2 * BLOCK_SIZE)
        self.assertEqual(info['samples'], {'alpha': [0, 1], 'beta': [1]})
        # Full 2 blocks plus at most the two staged retained blocks.
        self.assertEqual(info['usage'], 4 * BLOCK_SIZE)
        self.assertLessEqual(info['usage'], (8 + 2) * BLOCK_SIZE)

        # Reopen in the driver: retirement never took effect.
        reopened = DiagnosticStore(self.store_dir, 8)
        self.assertEqual(reopened.full('crash-job'), artifact)
        self.assertEqual(reopened.sample('crash-job', 'alpha'),
                         ((0, blocks[0]), (1, blocks[1])))
        self.assertEqual(reopened.sample('crash-job', 'beta'),
                         ((1, blocks[1]),))
        self.assertEqual(reopened.usage(), 4 * BLOCK_SIZE)
        self.assertLessEqual(reopened.usage(), (8 + 2) * BLOCK_SIZE)

        # Retry via the normal path (with a measuring callback) stays inside
        # the same bound and then completes the switch.
        peak = {}

        def measure():
            probe = DiagnosticStore(self.store_dir, 8)
            peak['usage'] = probe.usage()

        reopened.retire('crash-job', before_commit=measure)
        self.assertEqual(peak['usage'], 4 * BLOCK_SIZE)
        self.assertEqual(reopened.usage(), 2 * BLOCK_SIZE)
        with self.assertRaises(KeyError):
            reopened.full('crash-job')
        self.assertEqual(reopened.sample('crash-job', 'alpha'),
                         ((0, blocks[0]), (1, blocks[1])))
        self.assertEqual(reopened.sample('crash-job', 'beta'),
                         ((1, blocks[1]),))
        # Reopen once more from a brand-new instance after a clean completion.
        final = DiagnosticStore(self.store_dir, 8)
        self.assertEqual(final.usage(), 2 * BLOCK_SIZE)
        self.assertEqual(final.sample('crash-job', 'alpha'),
                         ((0, blocks[0]), (1, blocks[1])))


class LocalChecklistAcceptanceTests(unittest.TestCase):
    """The exact operator checklist from the task, against real queues."""

    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.queue_one = self.tmp / 'queue-one'
        self.queue_two = self.tmp / 'queue-two'
        self.store_dir = self.tmp / 'diagnostic-library'
        self.workers = self.tmp / 'workers'
        self.workers.mkdir()

    def tearDown(self):
        self._tmp.cleanup()

    def test_three_real_builds_two_queues_full_checklist(self):
        # --- First independent queue: compile, 256 distinct blocks. --------
        q1 = BuildQueue(self.queue_one, capacity=4)
        q1.submit('compile', block_builder('compile', 256).encode(),
                  b'compile-source', slots=1)
        q1.dispatch()
        compile_report = wait_for_finished(self.queue_one, 'compile')
        self.assertEqual(compile_report[1], 'built', compile_report)
        compile_artifact = compile_report[3]
        self.assertEqual(len(compile_artifact), 256 * BLOCK_SIZE)
        expected_compile = b''.join(block_content('compile', i) for i in range(256))
        # The queue delivered the actual raw builder bytes, block by block.
        self.assertEqual(compile_artifact, expected_compile)
        compile_blocks = [
            compile_artifact[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE]
            for i in range(256)]
        self.assertEqual(len(set(compile_blocks)), 256)

        # --- Second independent queue: symbols (255) and map (1). ----------
        q2 = BuildQueue(self.queue_two, capacity=4)
        q2.submit('symbols', block_builder('symbols', 255).encode(),
                  b'symbols-source', slots=1)
        q2.submit('map', block_builder('map', 1).encode(),
                  b'map-source', slots=1)
        q2.dispatch()
        symbols_report = wait_for_finished(self.queue_two, 'symbols')
        map_report = wait_for_finished(self.queue_two, 'map')
        self.assertEqual(symbols_report[1], 'built', symbols_report)
        self.assertEqual(map_report[1], 'built', map_report)
        symbols_artifact = symbols_report[3]
        map_artifact = map_report[3]
        self.assertEqual(len(symbols_artifact), 255 * BLOCK_SIZE)
        self.assertEqual(len(map_artifact), BLOCK_SIZE)
        self.assertEqual(
            symbols_artifact,
            b''.join(block_content('symbols', i) for i in range(255)))
        self.assertEqual(map_artifact, block_content('map', 0))

        # --- Receive compile into a 256-block diagnostic library. -----------
        store = DiagnosticStore(self.store_dir, 256)
        self.assertIsNone(store.ingest(q1, 'compile'))
        self.assertEqual(store.usage(), 256 * BLOCK_SIZE)
        self.assertEqual(store.full('compile'), compile_artifact)

        self.assertIsNone(store.retain('compile', 'alpha', (2, 250)))
        self.assertIsNone(store.retain('compile', 'beta', (250,)))
        self.assertEqual(
            store.sample('compile', 'alpha'),
            ((2, compile_blocks[2]), (250, compile_blocks[250])))
        self.assertEqual(
            store.sample('compile', 'beta'),
            ((250, compile_blocks[250]),))
        # Reservations share the full artifact: no extra persisted blocks.
        self.assertEqual(store.usage(), 256 * BLOCK_SIZE)

        # beta changing its position set is a conflict...
        with self.assertRaises(DiagnosticError) as caught:
            store.retain('compile', 'beta', (2,))
        self.assertEqual(caught.exception.code, 'conflict')
        # ...a fresh consumer asking for a third distinct position hits the
        # two-position cap with capacity and changes nothing.
        with self.assertRaises(DiagnosticError) as caught:
            store.retain('compile', 'gamma', (100,))
        self.assertEqual(caught.exception.code, 'capacity')
        self.assertEqual(
            [offset for offset, _ in store.sample('compile', 'alpha')],
            [2, 250])
        self.assertEqual(
            [offset for offset, _ in store.sample('compile', 'beta')],
            [250])
        with self.assertRaises(KeyError):
            store.sample('compile', 'gamma')

        # symbols (255 blocks) cannot fit beside the full 256-block compile.
        with self.assertRaises(DiagnosticError) as caught:
            store.ingest(q2, 'symbols')
        self.assertEqual(caught.exception.code, 'capacity')
        with self.assertRaises(KeyError):
            store.full('symbols')
        self.assertEqual(store.usage(), 256 * BLOCK_SIZE)

        # --- Remove every file of the first queue; the store is independent.
        shutil.rmtree(self.queue_one)
        self.assertFalse(self.queue_one.exists())
        independent = DiagnosticStore(self.store_dir, 256)
        self.assertEqual(independent.full('compile'), compile_artifact)
        self.assertEqual(
            independent.sample('compile', 'alpha'),
            ((2, compile_blocks[2]), (250, compile_blocks[250])))
        self.assertEqual(
            independent.sample('compile', 'beta'),
            ((250, compile_blocks[250]),))

        # --- Independent retire process dies inside before_commit. -----------
        crash_result = self.workers / 'crash-result.json'
        crash_script = write_retire_worker(
            self.workers / 'crash-retire.py', store_dir=self.store_dir,
            capacity=256, job_id='compile',
            checks=[('alpha', (2, 250)), ('beta', (250,))],
            result_path=crash_result, mode='exit')
        proc = run_worker(crash_script, timeout=120)
        self.assertEqual(proc.returncode, 0,
                         'stdout=%s\nstderr=%s' % (proc.stdout, proc.stderr))
        crash_info = json.loads(crash_result.read_text())
        self.assertEqual(crash_info['full_len'], 256 * BLOCK_SIZE)
        self.assertEqual(
            crash_info['samples'], {'alpha': [2, 250], 'beta': [250]})
        self.assertEqual(crash_info['usage'], 258 * BLOCK_SIZE)
        self.assertLessEqual(crash_info['usage'], (256 + 2) * BLOCK_SIZE)

        # Reopen: the switch never took effect; full artifact and both samples
        # are intact and occupancy is at most 258 blocks.
        recovered = DiagnosticStore(self.store_dir, 256)
        self.assertEqual(recovered.full('compile'), compile_artifact)
        self.assertEqual(
            recovered.sample('compile', 'alpha'),
            ((2, compile_blocks[2]), (250, compile_blocks[250])))
        self.assertEqual(
            recovered.sample('compile', 'beta'),
            ((250, compile_blocks[250]),))
        self.assertEqual(recovered.usage(), 258 * BLOCK_SIZE)
        self.assertLessEqual(recovered.usage(), (256 + 2) * BLOCK_SIZE)

        # A write retry keeps the (capacity + 2) bound and completes retire.
        peak = {}

        def retry_callback():
            probe = DiagnosticStore(self.store_dir, 256)
            peak['usage'] = probe.usage()
            self.assertEqual(probe.full('compile'), compile_artifact)

        recovered.retire('compile', before_commit=retry_callback)
        self.assertEqual(peak['usage'], 258 * BLOCK_SIZE)
        self.assertLessEqual(peak['usage'], (256 + 2) * BLOCK_SIZE)

        # --- Post-retire verification from a reopened instance. --------------
        retired = DiagnosticStore(self.store_dir, 256)
        with self.assertRaises(KeyError):
            retired.full('compile')
        with self.assertRaises(DiagnosticError) as caught:
            retired.retain('compile', 'alpha', (2,))
        self.assertEqual(caught.exception.code, 'retired')
        self.assertEqual(
            retired.sample('compile', 'alpha'),
            ((2, compile_blocks[2]), (250, compile_blocks[250])))
        self.assertEqual(
            retired.sample('compile', 'beta'),
            ((250, compile_blocks[250]),))
        self.assertEqual(retired.usage(), 2 * BLOCK_SIZE)

        # symbols is still refused even though 255 < 256 and compile shrank
        # to two blocks: 2 + 255 > 256.
        with self.assertRaises(DiagnosticError) as caught:
            retired.ingest(q2, 'symbols')
        self.assertEqual(caught.exception.code, 'capacity')

        # Release alpha: only position 2 is freed; beta keeps position 250.
        retired.release('compile', 'alpha')
        self.assertEqual(retired.usage(), BLOCK_SIZE)
        with self.assertRaises(KeyError):
            retired.sample('compile', 'alpha')
        self.assertEqual(
            retired.sample('compile', 'beta'),
            ((250, compile_blocks[250]),))
        self.assertTrue(
            (self.store_dir / 'body' / 'part' / 'compile' / '250.bin').is_file())
        self.assertFalse(
            (self.store_dir / 'body' / 'part' / 'compile' / '2.bin').exists())

        # Now symbols (255 blocks) fits together with the one held block and
        # fills the library exactly; map (1 block) is still refused.
        self.assertIsNone(retired.ingest(q2, 'symbols'))
        self.assertEqual(retired.usage(), 256 * BLOCK_SIZE)
        self.assertEqual(retired.full('symbols'), symbols_artifact)
        with self.assertRaises(DiagnosticError) as caught:
            retired.ingest(q2, 'map')
        self.assertEqual(caught.exception.code, 'capacity')

        # Release beta: compile's last block goes; reopen and receive map.
        retired.release('compile', 'beta')
        self.assertEqual(retired.usage(), 255 * BLOCK_SIZE)
        self.assertFalse((self.store_dir / 'body' / 'part' / 'compile').exists())

        final_store = DiagnosticStore(self.store_dir, 256)
        self.assertIsNone(final_store.ingest(q2, 'map'))
        self.assertEqual(final_store.usage(), 256 * BLOCK_SIZE)
        self.assertEqual(final_store.full('map'), map_artifact)

        # Both old consumers' samples are gone...
        with self.assertRaises(KeyError):
            final_store.sample('compile', 'alpha')
        with self.assertRaises(KeyError):
            final_store.sample('compile', 'beta')
        # ...and compile's identity can never be received again.  Queue one
        # was deleted, so the real captured bytes are delivered through a
        # queue-shaped source (the library only depends on the report shape).
        captured_queue_one = FakeQueue(
            {'compile': ('finished', 'built', b'', compile_artifact)})
        with self.assertRaises(DiagnosticError) as caught:
            final_store.ingest(captured_queue_one, 'compile')
        self.assertEqual(caught.exception.code, 'conflict')

    def test_callback_oserror_preserves_full_pre_state_and_allows_retry(self):
        store = DiagnosticStore(self.tmp / 'oserror-library', 16)
        artifact = b''.join(block_content('oserror', i) for i in range(2))
        blocks = [artifact[i * BLOCK_SIZE:(i + 1) * BLOCK_SIZE] for i in range(2)]
        queue = FakeQueue({'compile': finished(artifact)})
        store.ingest(queue, 'compile')
        store.retain('compile', 'alpha', (0, 1))

        def raising_callback():
            # A second independent reader still sees the complete old state.
            reader = DiagnosticStore(self.tmp / 'oserror-library', 16)
            self.assertEqual(reader.full('compile'), artifact)
            self.assertEqual(
                reader.sample('compile', 'alpha'),
                ((0, blocks[0]), (1, blocks[1])))
            raise OSError('operator interrupted the retire commit')

        with self.assertRaises(OSError):
            store.retire('compile', before_commit=raising_callback)

        reopened = DiagnosticStore(self.tmp / 'oserror-library', 16)
        self.assertEqual(reopened.full('compile'), artifact)
        self.assertEqual(
            reopened.sample('compile', 'alpha'),
            ((0, blocks[0]), (1, blocks[1])))
        self.assertEqual(reopened.usage(), 2 * BLOCK_SIZE)

        # Normal retry completes the retirement with the same samples.
        reopened.retire('compile')
        self.assertEqual(reopened.usage(), 2 * BLOCK_SIZE)
        with self.assertRaises(KeyError):
            reopened.full('compile')
        self.assertEqual(
            reopened.sample('compile', 'alpha'),
            ((0, blocks[0]), (1, blocks[1])))


if __name__ == '__main__':
    unittest.main(verbosity=2)
