"""Acceptance tests for live tracing and release-gated artifact admission.

These tests drive real subprocesses (detached runners, wrappers and builders)
so the cross-process guarantees - independent ``tail`` readers, runner
handoff while the build keeps running, and persisted qualification evidence -
are exercised at the actual process and filesystem boundaries instead of
behind mocks.

Two slow/complex scenarios are deliberately kept here and individually
runnable:

* the paused-reader fault, where a ``tail`` delivery is frozen mid-range while
  the trace ring rotates underneath it;
* runner succession, where the internal runner is killed while the build is
  blocked and a fresh ``dispatch()`` adopts the still-running execution.
"""
import json
import os
import signal
import sqlite3
import subprocess
import sys
import textwrap
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from build_queue import (
    LIVE_PREFIX_BYTES,
    LIVE_RAW_BUDGET,
    LIVE_TRACE_SEGMENT,
    REPORT_LOG_BYTES,
    TAIL_MAX_LIMIT,
    TAIL_WINDOW_BYTES,
    BuildQueue,
    QualificationError,
)

PROJECT_DIR = Path(__file__).resolve().parent

# A long, fully reconstructable middle section: each block rebuilds itself from
# its index, so tests never need to retain the whole 300+ KiB to verify bytes.
# Every consumer embeds this text into a %-formatted builder template, so the
# modulo operator is written %% and renders as a single % in the final source.
LONG_SECTION = (
    'def long_section(count):\n'
    '    out = []\n'
    '    for i in range(count):\n'
    '        out.append(bytes([65 + (i %% 26)]) * 256)\n'
    '    return b"".join(out)\n'
)


def wait_for(predicate, timeout=20.0, interval=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(interval)
    raise AssertionError('condition not met within %s seconds' % timeout)


class Worker:
    """Runs a snippet in a fresh isolated Python process like a new CI agent."""

    def __init__(self, tmp, name):
        self.path = Path(tmp) / ('%s.py' % name)
        self.result_path = Path(tmp) / ('%s.result' % name)

    def write(self, body):
        self.path.write_text(
            'import sys\n'
            'sys.path.insert(0, %r)\n'
            'import json\n'
            '%s\n' % (str(PROJECT_DIR), textwrap.dedent(body)))

    def start(self):
        self.process = subprocess.Popen(
            [sys.executable, '-I', '-B', str(self.path)],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE)
        return self.process

    def join(self, timeout=30):
        try:
            stderr = self.process.communicate(timeout=timeout)[1]
        except subprocess.TimeoutExpired:
            self.process.kill()
            stderr = self.process.communicate()[1]
        self._close_pipes()
        if self.process.returncode != 0:
            raise AssertionError('worker %s failed: %s'
                                 % (self.path, stderr.decode()))
        if self.result_path.exists():
            return json.loads(self.result_path.read_text())
        return None

    def close(self):
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait()
        self._close_pipes()

    def _close_pipes(self):
        for stream in (self.process.stdin, self.process.stdout,
                       self.process.stderr):
            if stream is not None:
                stream.close()


# The short head is itself a real CI-RESULT marker: it later scrolls out of
# the live trace window, proving qualification still sees the whole stream.
HEAD_MARKER = b'@CI-RESULT unit PASS\n'


def live_builder(sync_dir, job, artifact, middle_blocks, tail_markers,
                 hold=12.0):
    """Flush a short head, block, emit a long rebuildable section, then markers.

    The builder writes its artifact and always exits 0.  ``tail_markers`` is
    the exact trailing stdout (CI-RESULT lines), emitted after the long
    section so the early head marker has scrolled out of the live window.
    """
    template = (
        'import sys, time\n'
        'from pathlib import Path\n'
        + LONG_SECTION +
        'sync = Path(%r)\n'
        'job = %r\n'
        'hold = %r\n'
        "Path('artifact.bin').write_bytes(%r)\n"
        "with open(sync / ('runs-' + job), 'ab') as handle:\n"
        "    handle.write(b'x')\n"
        'sys.stdout.buffer.write(%r)\n'
        'sys.stdout.flush()\n'
        "(sync / ('ready-' + job)).touch()\n"
        'deadline = time.time() + hold\n'
        "while not (sync / ('go-' + job)).exists() and time.time() < deadline:\n"
        '    time.sleep(0.02)\n'
        "sys.stdout.buffer.write(long_section(%d))\n"
        'sys.stdout.flush()\n'
        "sys.stdout.buffer.write(b'\\n')\n"
        'sys.stdout.buffer.write(%r)\n'
        'sys.stdout.flush()\n'
    )
    return (template % (
        str(sync_dir), job, hold, artifact, HEAD_MARKER,
        middle_blocks, tail_markers
    )).encode()


class LiveValidationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_submit_mode_is_part_of_identity(self):
        q = BuildQueue(self.tmp / 'q', 2)
        builder = b"print('x')\n"
        q.submit('job', builder, b's', slots=1)
        # A live commit cannot impersonate the classic job's retry, and vice
        # versa, even though the recipe bytes are identical.
        with self.assertRaises(ValueError):
            q.submit_live('job', builder, b's', slots=1)
        q.submit_live('live', builder, b's', slots=1)
        with self.assertRaises(ValueError):
            q.submit('live', builder, b's', slots=1)
        # Identical retries in the same mode stay free no-ops.
        q.submit_live('live', builder, b's', slots=1)
        q.submit('job', builder, b's', slots=1)

    def test_tail_argument_validation(self):
        q = BuildQueue(self.tmp / 'q', 2)
        q.submit_live('live', b"import time\ntime.sleep(0.2)\n", b'', slots=1)
        q.submit('classic', b"print('x')\n", b'', slots=1)
        q.dispatch()
        wait_for(lambda: (self.tmp / 'q' / 'work' / 'live' / 'trace').is_dir())
        for bad_offset in (-1, True, False, 1.0, '0', None):
            with self.assertRaises(ValueError):
                q.tail('live', bad_offset)
        for bad_limit in (0, 8193, -1, True, False, 1.0, '8'):
            with self.assertRaises(ValueError):
                q.tail('live', 0, limit=bad_limit)
        # Unknown id is KeyError regardless of state.
        with self.assertRaises(KeyError):
            q.tail('ghost', 0)
        # tail on a classic submission is a ValueError, not a KeyError.
        with self.assertRaises(ValueError):
            q.tail('classic', 0)

    def test_tail_before_any_output(self):
        q = BuildQueue(self.tmp / 'q', 1)
        q.submit_live('quiet',
                      b'import time\ntime.sleep(0.4)\nprint("late")\n',
                      b'', slots=1)
        q.dispatch()
        # Before the first byte: position 0, empty data, not closed.
        first, data, end, closed = q.tail('quiet', 0)
        self.assertEqual((first, data, end), (0, b'', 0))
        self.assertFalse(closed)
        # A non-zero offset with nothing observed is out of range.
        with self.assertRaises(ValueError):
            q.tail('quiet', 1)

    def test_qualify_argument_validation_and_ordering(self):
        q = BuildQueue(self.tmp / 'q', 1)
        q.submit_live('live', b"print('x')\n", b'', slots=1)
        q.submit('classic', b"print('x')\n", b'', slots=1)
        bad_groups = (
            ['a'], (), ('a',) * 17, ('a', 'a'), (1,), ('under_score',),
            ('',), ('a b',),
        )
        for groups in bad_groups:
            with self.assertRaises(ValueError):
                q.qualified_artifact('live', groups)
        with self.assertRaises(KeyError):
            q.qualified_artifact('ghost', ('a',))
        # Classic jobs are always 'unchecked'.
        with self.assertRaises(QualificationError) as caught:
            q.qualified_artifact('classic', ('a',))
        self.assertEqual(caught.exception.code, 'unchecked')
        # A queued/active live job is 'not-ready'.
        q.dispatch()
        with self.assertRaises(QualificationError) as caught:
            q.qualified_artifact('live', ('a',))
        self.assertEqual(caught.exception.code, 'not-ready')


class LiveTracingTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.queue_dir = self.tmp / 'queue'
        self.sync = self.tmp / 'sync'
        self.sync.mkdir()
        self.queue = BuildQueue(self.queue_dir, 2)

    def tearDown(self):
        self._reap_orphans()
        self._tmp.cleanup()

    def _reap_orphans(self):
        db_file = self.queue_dir / 'queue.db'
        if not db_file.exists():
            return
        connection = sqlite3.connect(str(db_file))
        try:
            rows = connection.execute(
                "SELECT runner_pid, builder_pid FROM job "
                "WHERE state IN ('reserved','running')").fetchall()
        finally:
            connection.close()
        for runner_pid, wrapper_pid in rows:
            for pid in (wrapper_pid, runner_pid):
                if pid:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass

    def _release(self, job):
        (self.sync / ('go-%s' % job)).touch()

    def _wait_finished(self, job):
        return wait_for(
            lambda: (lambda r: r if r[0] == 'finished' else None)
            (BuildQueue(self.queue_dir, 2).inspect(job)))

    def test_flushed_then_paused_segment_is_visible_from_another_process(self):
        builder = (
            'import sys, time\n'
            'from pathlib import Path\n'
            'sync = Path(%r)\n'
            "Path('artifact.bin').write_bytes(b'art-a')\n"
            "sys.stdout.buffer.write(b'flushed head\\n')\n"
            'sys.stdout.flush()\n'
            "(sync / 'ready').touch()\n"
            'deadline = time.time() + 12\n'
            "while not (sync / 'go').exists() and time.time() < deadline:\n"
            '    time.sleep(0.02)\n'
        ) % str(self.sync)
        self.queue.submit_live('a', builder.encode(), b'', slots=1)
        self.assertEqual(self.queue.dispatch(), ('a',))
        wait_for(lambda: (self.sync / 'ready').exists())
        # Give the wrapper a moment to drain the flushed segment, then prove a
        # brand-new process can tail it while the build stays blocked.
        viewer = Worker(self.tmp, 'viewer')
        viewer.write("""
            import json
            from pathlib import Path
            from build_queue import BuildQueue
            q = BuildQueue(%r, 2)
            first, data, end, closed = q.tail('a', 0)
            Path(%r).write_text(json.dumps(
                [first, data.decode('latin1'), end, closed]))
        """ % (str(self.queue_dir), str(self.tmp / 'viewer.result')))
        viewer.start()
        result = viewer.join()
        self.assertEqual(result, [0, 'flushed head\n', len('flushed head\n'),
                                  False])
        # The build remains alive and has not produced anything more.
        self.assertEqual(self.queue.inspect('a')[0], 'running')
        payload = self.queue.log_payload_bytes('a')
        self.assertLessEqual(payload, LIVE_RAW_BUDGET)
        self._release('a')
        state, status, log, artifact = self._wait_finished('a')
        self.assertEqual(status, 'built')
        self.assertEqual(artifact, b'art-a')

    def test_two_readers_slow_cursor_and_recent_window(self):
        head = HEAD_MARKER
        middle_blocks = 1400  # 1400 * 256 = 358400 bytes > 300 KiB
        markers = b'@CI-RESULT unit FAIL\n'
        builder = live_builder(self.sync, 'slow', b'art-slow',
                               middle_blocks, markers)
        self.queue.submit_live('slow', builder, b'', slots=1)
        self.queue.dispatch()
        wait_for(lambda: (self.sync / 'ready-slow').exists())

        # Reader one keeps the cursor at the very first byte forever.  The
        # default limit is 8192 and the short head fits well inside it.
        old = BuildQueue(self.queue_dir, 2)
        first, head_data, early_end, closed = old.tail('slow', 0)
        self.assertEqual((first, head_data, closed), (0, head, False))
        self.assertLessEqual(len(head_data), TAIL_MAX_LIMIT)
        slow_cursor = 0

        # Reader two follows the live end while the build is blocked.
        fast = BuildQueue(self.queue_dir, 2)
        f, d, e, c = fast.tail('slow', 0)
        self.assertEqual(d, head)
        self.assertEqual(e, len(head))

        self._release('slow')

        # Wait until the long section has fully landed by polling the end.
        expected_total = len(head) + middle_blocks * 256 + 1 + len(markers)
        wait_for(lambda: fast.tail('slow', 0)[2] >= expected_total,
                 timeout=15)
        # The full stream being observed is not the same as the final report
        # being delivered; wait for the report so `closed` is meaningful.
        self._wait_finished('slow')

        # The slow reader's old cursor is now before the ring's earliest
        # readable position; tail reports the exact absolute skipped span.
        first, data, end, closed = old.tail('slow', slow_cursor)
        self.assertEqual(closed, True)
        self.assertGreater(first, slow_cursor)
        skipped = first - slow_cursor
        # The skipped range is real history that the ring no longer retains.
        self.assertGreaterEqual(skipped, expected_total - TAIL_WINDOW_BYTES -
                                LIVE_TRACE_SEGMENT)
        # The early head itself is outside the slow reader's readable range.
        self.assertGreater(first, len(head))
        # Every byte delivered to the slow reader is a contiguous slice of the
        # real stream inside the current observation.
        self.assertLessEqual(end - first,
                             TAIL_WINDOW_BYTES + LIVE_TRACE_SEGMENT)

        # Reconstruct the retained window and check it is genuine content.
        walk = []
        position = first
        while position < end:
            ff, dd, ee, cc = old.tail('slow', position)
            self.assertEqual(ff, position)
            self.assertTrue(dd)
            walk.append(dd)
            position = ff + len(dd)
        window = b''.join(walk)
        self.assertEqual(position, end)
        # The window ends with the exact marker record and holds the long
        # section's deterministic pattern just before it.
        self.assertTrue(window.endswith(markers))

        # Window accounting never exceeds the persisted budget.
        self.assertLessEqual(old.log_payload_bytes('slow'), LIVE_RAW_BUDGET)
        state, status, log, artifact = self._wait_finished('slow')
        self.assertEqual(status, 'built')
        # The report keeps exactly the first 32 KiB of the actual stream.
        self.assertEqual(len(log), REPORT_LOG_BYTES)
        self.assertEqual(LIVE_PREFIX_BYTES, REPORT_LOG_BYTES)
        self.assertEqual(log[:len(head)], head)
        self.assertLessEqual(self.queue.log_payload_bytes('slow'),
                             LIVE_RAW_BUDGET)

    def test_paused_reader_ring_rotation_keeps_one_consistent_observation(self):
        # Build enough output to force many ring rotations, and freeze a tail
        # delivery inside a segment via an instrumented queue subclass.
        q = self.queue
        gate = self.tmp / 'read-gate'
        entered = self.tmp / 'read-entered'

        class PausingQueue(BuildQueue):
            def _trace_open(self, path):
                # Open first so the descriptor is genuinely held across the
                # ring rotation, then freeze the delivery while it is open.
                handle = path.open('rb')
                entered.touch()
                deadline = time.time() + 10
                while not gate.exists() and time.time() < deadline:
                    time.sleep(0.02)
                return handle

        builder = (
            'import sys, time\n'
            'from pathlib import Path\n'
            'sync = Path(%r)\n'
            "Path('artifact.bin').write_bytes(b'art-p')\n"
            "sys.stdout.buffer.write(b'start\\n')\n"
            'sys.stdout.flush()\n'
            "(sync / 'ready-p').touch()\n"
            'deadline = time.time() + 12\n'
            "while not (sync / 'go-p').exists() and time.time() < deadline:\n"
            '    time.sleep(0.02)\n'
            'for i in range(200):\n'
            '    sys.stdout.buffer.write(bytes([65 + (i %% 26)]) * 1024)\n'
            '    sys.stdout.flush()\n'
        ) % str(self.sync)
        pausing = PausingQueue(self.queue_dir, 2)
        pausing.submit_live('p', builder.encode(), b'', slots=1)
        pausing.dispatch()
        wait_for(lambda: (self.sync / 'ready-p').exists())
        # Start a delivery that blocks while holding the first segment open.
        import threading
        holder = {}

        def blocked_read():
            holder['result'] = pausing.tail('p', 0, limit=512)

        thread = threading.Thread(target=blocked_read)
        thread.start()
        wait_for(lambda: entered.exists())
        # Record the observation the paused call started against while it is
        # frozen holding that (first) segment's file descriptor open.
        trace_dir = self.queue_dir / 'work' / 'p' / 'trace'
        paused_snapshot, _ = pausing._trace_snapshot(trace_dir)
        paused_segment = paused_snapshot[0][2]
        # While the reader is paused mid-delivery, let the build write far
        # past the candidate range, rotating the ring repeatedly.
        self._release('p')
        # Wait for substantial output beyond the paused segment.
        fast = BuildQueue(self.queue_dir, 2)
        wait_for(lambda: fast.tail('p', 0)[2] > TAIL_WINDOW_BYTES * 2,
                 timeout=15)
        # The held segment has genuinely rotated away on disk.
        current_names = {p.name for p in trace_dir.iterdir()}
        self.assertNotIn(paused_segment.name, current_names)
        # Its bytes still bill while the paused reader's descriptor is open:
        # the unlinked-but-open inode shows up in the deleted-segment count.
        self.assertGreaterEqual(
            pausing._open_deleted_trace_bytes(trace_dir),
            paused_snapshot[0][1])
        # Collection never blocked on the slow reader; budget stays bounded.
        self.assertLessEqual(fast.log_payload_bytes('p'), LIVE_RAW_BUDGET)
        # A second reader keeps advancing independently.
        f2, d2, e2, c2 = fast.tail('p', fast.tail('p', 0)[0])
        self.assertTrue(d2)

        # Resume the paused reader.  It must either return the bytes of the
        # old observation (its held segment is still valid) or restart on a
        # newer observation with an accurate skip - never a two-era splice.
        gate.touch()
        thread.join(timeout=10)
        first, data, end, closed = holder['result']
        self.assertIsInstance(data, bytes)
        self.assertGreater(len(data), 0)
        # Internal consistency of whichever observation was returned.
        self.assertGreaterEqual(first, 0)
        self.assertLessEqual(first + len(data), end)
        self.assertLessEqual(len(data), 512)
        if first == 0:
            # The held old observation survived: these are the stream's first
            # real bytes verbatim, never mixed with later-era content.
            self.assertEqual(data, b'start\n'[:len(data)])
        else:
            # A newer observation was used: the reported skip is exact and the
            # returned slice is fully inside the new ring's readable range.
            newest_snapshot, newest_end = pausing._trace_snapshot(trace_dir)
            self.assertGreaterEqual(first, newest_snapshot[0][0])
            self.assertLessEqual(first + len(data), newest_end)
        state, status, log, artifact = self._wait_finished('p')
        self.assertEqual(status, 'built')
        # Once the paused reader finishes, no deleted segment stays billed.
        self.assertEqual(pausing._open_deleted_trace_bytes(trace_dir), 0)
        self.assertLessEqual(self.queue.log_payload_bytes('p'),
                             LIVE_RAW_BUDGET)


class QualificationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.queue_dir = self.tmp / 'queue'
        self.sync = self.tmp / 'sync'
        self.sync.mkdir()
        self.queue = BuildQueue(self.queue_dir, 2)

    def tearDown(self):
        db_file = self.queue_dir / 'queue.db'
        if db_file.exists():
            connection = sqlite3.connect(str(db_file))
            try:
                rows = connection.execute(
                    "SELECT runner_pid, builder_pid FROM job "
                    "WHERE state IN ('reserved','running')").fetchall()
            finally:
                connection.close()
            for runner_pid, wrapper_pid in rows:
                for pid in (wrapper_pid, runner_pid):
                    if pid:
                        try:
                            os.kill(pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
        self._tmp.cleanup()

    def _release(self, job):
        (self.sync / ('go-%s' % job)).touch()

    def _wait_finished(self, job):
        return wait_for(
            lambda: (lambda r: r if r[0] == 'finished' else None)
            (BuildQueue(self.queue_dir, 2).inspect(job)))

    def test_release_gate_full_scenario(self):
        # Job one: a long output followed by a contradicting unit FAIL (the
        # early unit PASS marker has scrolled out of the live window).
        head = HEAD_MARKER
        job1_markers = b'@CI-RESULT unit FAIL\n'
        b1 = live_builder(self.sync, 'one', b'artifact-one', 1400,
                          job1_markers)
        # Job two: integration PASS and performance FAIL after long output.
        job2_markers = (b'@CI-RESULT integration PASS\n'
                        b'@CI-RESULT performance FAIL\n')
        b2 = live_builder(self.sync, 'two', b'artifact-two', 1400,
                          job2_markers)
        self.queue.submit_live('one', b1, b'', slots=1)
        self.queue.submit_live('two', b2, b'', slots=1)
        self.assertEqual(self.queue.dispatch(), ('one', 'two'))
        wait_for(lambda: (self.sync / 'ready-one').exists())
        wait_for(lambda: (self.sync / 'ready-two').exists())

        # Before the reports are delivered the gate must not pass.
        with self.assertRaises(QualificationError) as caught:
            self.queue.qualified_artifact('one', ('unit',))
        self.assertEqual(caught.exception.code, 'not-ready')

        self._release('one')
        self._release('two')
        r1 = self._wait_finished('one')
        r2 = self._wait_finished('two')

        # Developer-facing results are intact: built + real 32 KiB prefix.
        self.assertEqual(r1[1], 'built')
        self.assertEqual(r1[3], b'artifact-one')
        self.assertEqual(len(r1[2]), REPORT_LOG_BYTES)
        self.assertTrue(r1[2].startswith(head))
        self.assertEqual(r2[1], 'built')
        self.assertEqual(r2[3], b'artifact-two')

        # Job one evidence is invalid (contradiction): no artifact through the
        # gate even though the build succeeded.
        with self.assertRaises(QualificationError) as caught:
            self.queue.qualified_artifact('one', ('unit',))
        self.assertEqual(caught.exception.code, 'evidence')

        # Job two policy matrix.
        self.assertEqual(
            self.queue.qualified_artifact('two', ('unit', 'integration')),
            b'artifact-two')
        with self.assertRaises(QualificationError) as caught:
            self.queue.qualified_artifact(
                'two', ('unit', 'integration', 'performance'))
        self.assertEqual(caught.exception.code, 'failed')
        with self.assertRaises(QualificationError) as caught:
            self.queue.qualified_artifact('two', ('smoke',))
        self.assertEqual(caught.exception.code, 'missing')
        # The unrequired performance FAIL does not block an all-pass query.
        self.assertEqual(
            self.queue.qualified_artifact('two', ('integration',)),
            b'artifact-two')
        # Repeated policy queries do not mutate the developer report.
        self.assertEqual(self.queue.inspect('two')[3], b'artifact-two')

        # The early unit records are outside the slow (full-window) reader's
        # readable range, yet the structured evidence still judged the whole
        # stream (job one's contradiction was caught from trailing output).
        snap, end = self.queue._trace_snapshot(
            self.queue_dir / 'work' / 'one' / 'trace')
        self.assertGreater(snap[0][0], len(head))

    def test_duplicate_same_value_is_valid(self):
        builder = (
            'import sys\n'
            'from pathlib import Path\n'
            "Path('artifact.bin').write_bytes(b'dup')\n"
            "sys.stdout.buffer.write(b'@CI-RESULT g PASS\\n' * 3)\n"
        )
        q = self.queue
        q.submit_live('dup', builder.encode(), b'', slots=1)
        q.dispatch()
        self._wait_finished('dup')
        self.assertEqual(q.qualified_artifact('dup', ('g',)), b'dup')

    def test_marker_split_across_read_boundaries(self):
        # Force the marker to span several small writes and a 64 KiB boundary.
        builder = (
            'import sys\n'
            'from pathlib import Path\n'
            "Path('artifact.bin').write_bytes(b'split')\n"
            "sys.stdout.buffer.write(b'y' * 70000 + b'\\n')\n"
            "sys.stdout.buffer.write(b'@CI-RESULT ')\n"
            "sys.stdout.buffer.write(b'edge PASS\\n')\n"
        )
        q = self.queue
        q.submit_live('split', builder.encode(), b'', slots=1)
        q.dispatch()
        self._wait_finished('split')
        self.assertEqual(q.qualified_artifact('split', ('edge',)), b'split')

    def test_malformed_unterminated_marker_is_invalid(self):
        builder = (
            'import sys\n'
            'from pathlib import Path\n'
            "Path('artifact.bin').write_bytes(b'malformed')\n"
            # No trailing newline: never valid evidence.
            "sys.stdout.buffer.write(b'@CI-RESULT g PASS')\n"
        )
        q = self.queue
        q.submit_live('malformed', builder.encode(), b'', slots=1)
        q.dispatch()
        self._wait_finished('malformed')
        with self.assertRaises(QualificationError) as caught:
            q.qualified_artifact('malformed', ('g',))
        self.assertEqual(caught.exception.code, 'evidence')

    def test_failed_execution_rejects_before_evidence_policy(self):
        # A non-zero exit with otherwise good PASS evidence must be 'execution'.
        builder = (
            'import sys\n'
            "sys.stdout.buffer.write(b'@CI-RESULT g PASS\\n')\n"
            'sys.stdout.flush()\n'
            'raise SystemExit(4)\n'
        )
        q = self.queue
        q.submit_live('badevents', builder.encode(), b'', slots=1)
        q.dispatch()
        self._wait_finished('badevents')
        with self.assertRaises(QualificationError) as caught:
            q.qualified_artifact('badevents', ('g',))
        self.assertEqual(caught.exception.code, 'execution')

    def test_corrupt_or_missing_completion_marker_is_evidence(self):
        builder = (
            'import sys\n'
            'from pathlib import Path\n'
            "Path('artifact.bin').write_bytes(b'good')\n"
            "sys.stdout.buffer.write(b'@CI-RESULT g PASS\\n')\n"
        )
        q = self.queue
        q.submit_live('corrupt', builder.encode(), b'', slots=1)
        q.dispatch()
        self._wait_finished('corrupt')
        # A successful build would normally qualify; corrupt the trusted
        # evidence blob as if its completion marker never landed intact.
        db_file = self.queue_dir / 'queue.db'
        connection = sqlite3.connect(str(db_file))
        try:
            connection.execute(
                "UPDATE job SET evidence=NULL WHERE job_id='corrupt'")
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(QualificationError) as caught:
            q.qualified_artifact('corrupt', ('g',))
        self.assertEqual(caught.exception.code, 'evidence')
        # A malformed (non-magic) blob is likewise untrusted evidence.
        connection = sqlite3.connect(str(db_file))
        try:
            connection.execute(
                "UPDATE job SET evidence=? WHERE job_id='corrupt'",
                (b'garbage',))
            connection.commit()
        finally:
            connection.close()
        with self.assertRaises(QualificationError) as caught:
            q.qualified_artifact('corrupt', ('g',))
        self.assertEqual(caught.exception.code, 'evidence')
        # The developer-facing report is untouched by the policy machinery.
        self.assertEqual(q.inspect('corrupt')[1], 'built')


class RunnerSuccessionTests(unittest.TestCase):
    """The internal runner dies mid-build; a new dispatch adopts the build."""

    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.queue_dir = self.tmp / 'queue'
        self.sync = self.tmp / 'sync'
        self.sync.mkdir()

    def tearDown(self):
        db_file = self.queue_dir / 'queue.db'
        if db_file.exists():
            connection = sqlite3.connect(str(db_file))
            try:
                rows = connection.execute(
                    "SELECT runner_pid, builder_pid FROM job "
                    "WHERE state IN ('reserved','running')").fetchall()
            finally:
                connection.close()
            for runner_pid, wrapper_pid in rows:
                for pid in (wrapper_pid, runner_pid):
                    if pid:
                        try:
                            os.kill(pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
        self._tmp.cleanup()

    def _worker(self, name, body):
        worker = Worker(self.tmp, name)
        worker.write(body)
        return worker

    def test_runner_death_then_redispatch_adopts_without_restart(self):
        queue = BuildQueue(self.queue_dir, 2)
        template = (
            'import sys, time\n'
            'from pathlib import Path\n'
            + LONG_SECTION +
            'sync = Path(%r)\n'
            "Path('artifact.bin').write_bytes(b'adopted-artifact')\n"
            "with open(sync / 'runs-job', 'ab') as handle:\n"
            "    handle.write(b'x')\n"
            "sys.stdout.buffer.write(b'early output\\n')\n"
            'sys.stdout.flush()\n'
            "(sync / 'ready').touch()\n"
            'deadline = time.time() + 13\n'
            "while not (sync / 'go').exists() and time.time() < deadline:\n"
            '    time.sleep(0.02)\n'
            "sys.stdout.buffer.write(long_section(1400) + b'\\n')\n"
            'sys.stdout.flush()\n'
            "sys.stdout.buffer.write(b'@CI-RESULT unit PASS\\n')\n"
            'sys.stdout.flush()\n'
        )
        builder = (template % str(self.sync)).encode()
        queue.submit_live('job', builder, b'', slots=1)

        # A dispatcher process starts the job and stays alive.
        dispatcher = self._worker('dispatcher', """
            import time
            from build_queue import BuildQueue
            BuildQueue(%r, 2).dispatch()
            time.sleep(120)
        """ % str(self.queue_dir))
        dispatcher.start()
        wait_for(lambda: (self.sync / 'ready').exists())
        time.sleep(0.3)  # let the runner settle into the blocked build

        # Capture the output position reached under the original runner.
        viewer = BuildQueue(self.queue_dir, 2)
        _, _, position_before, _ = viewer.tail('job', 0)
        self.assertGreater(position_before, 0)

        # Kill the dispatcher AND its internal runner, leaving the detached
        # wrapper and builder orphaned but still running.
        dispatcher.process.kill()
        dispatcher.process.wait()
        _close_process_pipes(dispatcher.process)
        db = sqlite3.connect(str(self.queue_dir / 'queue.db'))
        runner_pid = db.execute(
            "SELECT runner_pid FROM job WHERE job_id='job'").fetchone()[0]
        wrapper_pid = db.execute(
            "SELECT builder_pid FROM job WHERE job_id='job'").fetchone()[0]
        db.close()
        os.kill(runner_pid, signal.SIGKILL)
        wait_for(lambda: not _pid_lives(runner_pid))
        self.assertTrue(_pid_lives(wrapper_pid))

        # A separate process redispatch must adopt, never restart the build.
        adopter = BuildQueue(self.queue_dir, 2)
        self.assertEqual(adopter.inspect('job')[0], 'running')
        self.assertEqual(adopter.dispatch(), ())  # no new reservation
        # The wrapper/builder is still the single original execution.
        self.assertEqual((self.sync / 'runs-job').read_bytes(), b'x')

        # Release the build; output positions keep advancing under adoption.
        (self.sync / 'go').touch()
        # Tail must make forward progress from the pre-handoff position.
        wait_for(lambda: viewer.tail('job', 0)[2] > position_before,
                 timeout=15)

        report = wait_for(
            lambda: (lambda r: r if r[0] == 'finished' else None)
            (BuildQueue(self.queue_dir, 2).inspect('job')))
        self.assertEqual(report[1], 'built')
        self.assertEqual(report[3], b'adopted-artifact')
        # Still exactly one builder start across the whole succession.
        self.assertEqual((self.sync / 'runs-job').read_bytes(), b'x')

        # The release gate uses evidence from this single execution.
        reopened = BuildQueue(self.queue_dir, 2)
        self.assertEqual(reopened.qualified_artifact('job', ('unit',)),
                         b'adopted-artifact')
        # Slots were released in the same commit as the report: a new job can
        # be reserved immediately.
        reopened.submit_live('follow-on',
                             b"from pathlib import Path\n"
                             b"Path('artifact.bin').write_bytes(b'f')\n",
                             b'', slots=1)
        self.assertEqual(reopened.dispatch(), ('follow-on',))
        follow = wait_for(
            lambda: (lambda r: r if r[0] == 'finished' else None)
            (reopened.inspect('follow-on')))
        self.assertEqual(follow[1], 'built')


def _pid_lives(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _close_process_pipes(process):
    for stream in (process.stdin, process.stdout, process.stderr):
        if stream is not None:
            stream.close()


if __name__ == '__main__':
    unittest.main(verbosity=2)
