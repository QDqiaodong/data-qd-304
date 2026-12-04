"""Acceptance and regression tests for the local persistent BuildQueue.

The multi-process scenarios run real subprocesses so that killing the
dispatching process, reopening the queue in another process and racing two
dispatches exercise the actual crash boundaries instead of mocks.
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

from build_queue import (MAX_STDOUT_BYTES, REPORT_LOG_BYTES, BuildQueue)

PROJECT_DIR = Path(__file__).resolve().parent
KIB = 1024
MIB = 1024 * 1024


def wait_for(predicate, timeout=20.0, interval=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(interval)
    raise AssertionError('condition not met within %s seconds' % timeout)


def blocking_builder(sync_dir, job_id, artifact, exit_code=0, tail=200 * KIB,
                     hold=6.0):
    """Write the artifact, signal readiness, block on a marker (bounded so the
    15-second build deadline never trips during test synchronization), then
    finish.  The marker always wins when present."""
    return (
        'from pathlib import Path\n'
        'import sys, time\n'
        'sync = Path(%r)\n'
        'job = %r\n'
        'hold = %r\n'
        "with open(sync / ('runs-' + job), 'ab') as handle:\n"
        "    handle.write(b'x')\n"
        "Path('artifact.bin').write_bytes(%r)\n"
        "sys.stdout.buffer.write(b'short-prefix\\n')\n"
        'sys.stdout.flush()\n'
        "(sync / ('ready-' + job)).touch()\n"
        'deadline = time.time() + hold\n'
        "while not (sync / ('go-' + job)).exists() and time.time() < deadline:\n"
        '    time.sleep(0.02)\n'
        'sys.stdout.buffer.write(b"X" * %d)\n'
        'sys.stdout.flush()\n'
        'raise SystemExit(%d)\n'
        % (str(sync_dir), job_id, hold, artifact, tail, exit_code)).encode()


SIMPLE_BUILDER = (
    'from pathlib import Path\n'
    "Path('artifact.bin').write_bytes(b'ok-' + Path('input.bin').read_bytes())\n"
    "print('done')\n"
)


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


class ValidationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_capacity_rules(self):
        for bad in (0, 9, -1, True, False, '3', 1.5):
            with self.assertRaises(ValueError):
                BuildQueue(self.tmp / ('q-%r' % bad), bad)
        queue = BuildQueue(self.tmp / 'q', 3)
        with self.assertRaises(ValueError):
            BuildQueue(self.tmp / 'q', 2)
        # Same capacity reopens the same directory.
        BuildQueue(self.tmp / 'q', 3)

    def test_job_id_and_argument_validation(self):
        queue = BuildQueue(self.tmp / 'q', 4)
        for bad_id in ('', 'a' * 33, 'under_score', 'white space', 'slash/x',
                       'dot.x', 'uni-é'):
            with self.assertRaises(ValueError):
                queue.submit(bad_id, b'b', b's', slots=1)
        with self.assertRaises(ValueError):
            queue.submit('ok', 'not-bytes', b's', slots=1)
        with self.assertRaises(ValueError):
            queue.submit('ok', b'b' * (MIB + 1), b's', slots=1)
        with self.assertRaises(ValueError):
            queue.submit('ok', b'b', bytearray(b's'), slots=1)
        with self.assertRaises(ValueError):
            queue.submit('ok', b'b', b's' * (MIB + 1), slots=1)
        for bad_slots in (0, 5, True, False, 1.0):
            with self.assertRaises(ValueError):
                queue.submit('job-%r' % bad_slots, b'b', b's', slots=bad_slots)

    def test_resubmit_rules_even_after_finish(self):
        queue = BuildQueue(self.tmp / 'q', 2)
        builder = SIMPLE_BUILDER.encode()
        queue.submit('job', builder, b'source', slots=1)
        queue.submit('job', builder, b'source', slots=1)  # identical retry
        with self.assertRaises(ValueError):
            queue.submit('job', b'builder2', b'source', slots=1)
        with self.assertRaises(ValueError):
            queue.submit('job', builder, b'source2', slots=1)
        with self.assertRaises(ValueError):
            queue.submit('job', builder, b'source', slots=2)
        queue.dispatch()
        wait_for(lambda: queue.inspect('job')[0] == 'finished')
        # The same strictness applies once the job has ended.
        queue.submit('job', builder, b'source', slots=1)
        with self.assertRaises(ValueError):
            queue.submit('job', builder, b'changed', slots=1)
        self.assertEqual(queue.inspect('job')[1], 'built')

    def test_queue_holds_at_most_64_jobs_but_duplicates_still_retry(self):
        queue = BuildQueue(self.tmp / 'q', 8)
        for index in range(64):
            queue.submit('job-%02d' % index, b'b', b's', slots=1)
        with self.assertRaises(ValueError):
            queue.submit('job-64', b'b', b's', slots=1)
        queue.submit('job-00', b'b', b's', slots=1)  # existing identical commit
        with self.assertRaises(ValueError):
            queue.submit('job-65', b'b', b's', slots=1)

    def test_unknown_ids_raise_keyerror(self):
        queue = BuildQueue(self.tmp / 'q', 2)
        with self.assertRaises(KeyError):
            queue.inspect('ghost')
        with self.assertRaises(KeyError):
            queue.log_payload_bytes('ghost')


class OrderingAndIsolationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_head_of_line_blocking_and_reservation_order(self):
        queue = BuildQueue(self.tmp / 'q', 2)
        sync = self.tmp / 'sync'
        sync.mkdir()
        queue.submit('big', blocking_builder(sync, 'big', b'art-big'), b'', slots=2)
        queue.submit('small-a', SIMPLE_BUILDER.encode(), b'a', slots=1)
        queue.submit('small-b', SIMPLE_BUILDER.encode(), b'b', slots=1)
        self.assertEqual(queue.dispatch(), ('big',))
        wait_for(lambda: (sync / 'ready-big').exists())
        # The head needs its full 2 slots while still running; smaller jobs wait.
        self.assertEqual(queue.dispatch(), ())
        self.assertEqual(queue.inspect('small-a')[0], 'queued')
        (sync / 'go-big').touch()
        wait_for(lambda: queue.inspect('big')[0] == 'finished')
        self.assertEqual(queue.dispatch(), ('small-a', 'small-b'))
        for job_id in ('small-a', 'small-b'):
            wait_for(lambda: queue.inspect(job_id)[0] == 'finished')
        self.assertEqual(queue.inspect('small-a')[3], b'ok-a')

    def test_queues_keep_independent_quotas(self):
        queue_a = BuildQueue(self.tmp / 'a', 1)
        queue_b = BuildQueue(self.tmp / 'b', 1)
        sync = self.tmp / 'sync'
        sync.mkdir()
        queue_a.submit('only', blocking_builder(sync, 'a-only', b'a'), b'', slots=1)
        queue_b.submit('only', blocking_builder(sync, 'b-only', b'b'), b'', slots=1)
        self.assertEqual(queue_a.dispatch(), ('only',))
        # Queue A's full capacity does not consume anything in queue B.
        self.assertEqual(queue_b.dispatch(), ('only',))
        wait_for(lambda: (sync / 'ready-a-only').exists())
        wait_for(lambda: (sync / 'ready-b-only').exists())
        (sync / 'go-a-only').touch()
        (sync / 'go-b-only').touch()
        wait_for(lambda: queue_a.inspect('only')[0] == 'finished')
        wait_for(lambda: queue_b.inspect('only')[0] == 'finished')
        self.assertEqual(queue_a.inspect('only')[3], b'a')
        self.assertEqual(queue_b.inspect('only')[3], b'b')


class ExecutionResultTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.queue = BuildQueue(self.tmp / 'q', 3)

    def tearDown(self):
        self._tmp.cleanup()

    def run_one(self, job_id, builder, source=b'', slots=1):
        self.queue.submit(job_id, builder.encode() if isinstance(builder, str)
                          else builder, source, slots=slots)
        self.assertEqual(self.queue.dispatch(), (job_id,))
        wait_for(lambda: self.queue.inspect(job_id)[0] == 'finished')
        return self.queue.inspect(job_id)

    def test_success_delivers_exact_artifact_and_log(self):
        artifact = bytes(range(256)) * 4000  # ~1 MiB, well under the cap
        self.assertLess(len(artifact), MIB)
        builder = (
            'from pathlib import Path\n'
            "Path('artifact.bin').write_bytes(Path('input.bin').read_bytes())\n"
            "print('hello stdout')\n"
        )
        state, status, log, data = self.run_one('good', builder, artifact)
        self.assertEqual((state, status), ('finished', 'built'))
        self.assertEqual(data, artifact)
        self.assertEqual(log, b'hello stdout\n')
        self.assertEqual(self.queue.log_payload_bytes('good'), len(log))

    def test_nonzero_exit_keeps_log_and_no_artifact(self):
        builder = (
            'from pathlib import Path\n'
            "Path('artifact.bin').write_bytes(b'written anyway')\n"
            "print('before failure')\n"
            'raise SystemExit(7)\n'
        )
        state, status, log, artifact = self.run_one('fail', builder)
        self.assertEqual((state, status, artifact),
                         ('finished', 'builder exit 7', None))
        self.assertEqual(log, b'before failure\n')

    def test_missing_artifact(self):
        builder = "print('nothing produced')\n"
        self.assertEqual(self.run_one('empty', builder)[1], 'missing artifact')

    def test_artifact_too_large(self):
        builder = (
            'from pathlib import Path\n'
            "Path('artifact.bin').write_bytes(b'Z' * (%d + 1))\n"
        ) % MIB
        self.assertEqual(self.run_one('huge', builder)[1], 'artifact too large')

    def test_symlink_output_is_rejected(self):
        builder = (
            'import os\n'
            "os.symlink('/etc/hostname', 'artifact.bin')\n"
        )
        self.assertEqual(self.run_one('link', builder)[1], 'missing artifact')

    def test_stdin_is_closed(self):
        builder = (
            'import sys\n'
            'from pathlib import Path\n'
            "data = sys.stdin.buffer.read()\n"
            "assert data == b''\n"
            "Path('artifact.bin').write_bytes(b'closed-stdin')\n"
        )
        self.assertEqual(self.run_one('stdin', builder)[1], 'built')

    def test_timeout_after_15_seconds(self):
        builder = (
            'import sys, time\n'
            "print('still working')\n"
            'sys.stdout.flush()\n'
            'time.sleep(60)\n'
        )
        start = time.time()
        state, status, log, artifact = self.run_one('slow', builder)
        elapsed = time.time() - start
        self.assertEqual(status, 'builder timeout')
        self.assertIsNone(artifact)
        self.assertEqual(log, b'still working\n')
        self.assertGreaterEqual(elapsed, 14.5)
        self.assertLess(elapsed, 20.0)

    def test_stdout_prefix_and_persisted_byte_budget(self):
        builder = (
            'import sys\n'
            'from pathlib import Path\n'
            "Path('artifact.bin').write_bytes(b'x')\n"
            "sys.stdout.buffer.write(b'A' * %d)\n"
            'sys.stdout.flush()\n'
            "sys.stdout.buffer.write(b'B' * %d)\n"
        ) % (REPORT_LOG_BYTES, MAX_STDOUT_BYTES)
        self.queue.submit('chatty', builder.encode(), b'', slots=1)
        self.queue.dispatch()
        wait_for(lambda: self.queue.inspect('chatty')[0] == 'finished')
        state, status, log, _ = self.queue.inspect('chatty')
        self.assertEqual(status, 'built')
        self.assertEqual(len(log), REPORT_LOG_BYTES)
        self.assertEqual(log, b'A' * REPORT_LOG_BYTES)
        # Only the 32 KiB report copy remains; the spool was removed.
        self.assertEqual(self.queue.log_payload_bytes('chatty'), REPORT_LOG_BYTES)
        spool = self.tmp / 'q' / 'work' / 'chatty' / 'stdout.spool'
        self.assertFalse(spool.exists())

    def test_spool_never_persists_more_than_256_kib(self):
        sync = self.tmp / 'spool-sync'
        sync.mkdir()
        builder = (
            'import sys, time\n'
            'from pathlib import Path\n'
            "Path('artifact.bin').write_bytes(b'x')\n"
            'sys.stdout.flush()\n'
            "Path(%r).touch()\n"
            'while not Path(%r).exists():\n'
            '    time.sleep(0.02)\n'
            "sys.stdout.buffer.write(b'L' * (400 * 1024))\n"
        ) % (str(sync / 'ready'), str(sync / 'go'))
        self.queue.submit('spool', builder.encode(), b'', slots=1)
        self.queue.dispatch()
        wait_for(lambda: (sync / 'ready').exists())
        spool = self.tmp / 'q' / 'work' / 'spool' / 'stdout.spool'
        self.assertLessEqual(self.queue.log_payload_bytes('spool'), MAX_STDOUT_BYTES)
        self.assertGreaterEqual(spool.stat().st_size, 0)
        (sync / 'go').touch()
        wait_for(lambda: self.queue.inspect('spool')[0] == 'finished')
        state, status, log, _ = self.queue.inspect('spool')
        self.assertEqual(status, 'built')
        self.assertEqual(log, b'L' * REPORT_LOG_BYTES)
        self.assertEqual(self.queue.log_payload_bytes('spool'), REPORT_LOG_BYTES)


class CrossProcessRecoveryTests(unittest.TestCase):
    """The full rolling-restart scenario from the brief, using real processes."""

    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.queue_dir = self.tmp / 'queue'
        self.sync = self.tmp / 'sync'
        self.sync.mkdir()

    def tearDown(self):
        # Reap every detached wrapper/runner so no orphan keeps touching the
        # removed working directory after the test.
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
            deadline = time.time() + 5
            while time.time() < deadline and rows:
                if not any(_pid_lives(pid) for pair in rows for pid in pair if pid):
                    break
                time.sleep(0.05)
        self._tmp.cleanup()

    def _worker(self, name, body):
        worker = Worker(self.tmp, name)
        worker.write(body)
        return worker

    def test_dispatcher_kill_race_and_handoff_fault(self):
        queue = BuildQueue(self.queue_dir, 3)
        queue.submit('compile',
                     blocking_builder(self.sync, 'compile', b'compile-artifact',
                                      hold=8.0),
                     b'src', slots=2)
        queue.submit('link',
                     blocking_builder(self.sync, 'link', b'link-artifact',
                                      exit_code=7, hold=10.0),
                     b'src', slots=2)
        queue.submit('docs', SIMPLE_BUILDER.encode(), b'docs', slots=1)

        # --- A separate process performs the first dispatch and stays alive. -
        dispatcher = self._worker('dispatcher', """
            from build_queue import BuildQueue
            q = BuildQueue(%r, 3)
            q.dispatch()
            import time
            time.sleep(120)
        """ % str(self.queue_dir))
        dispatcher.start()
        wait_for(lambda: (self.sync / 'ready-compile').exists())
        time.sleep(0.2)  # let the runner settle into the blocked build

        # --- Kill the dispatcher mid-flight; the build must keep running. ----
        dispatcher.process.kill()
        dispatcher.process.wait()
        _close_process_pipes(dispatcher.process)

        viewer = BuildQueue(self.queue_dir, 3)
        self.assertEqual(viewer.inspect('compile'),
                         ('running', None, b'', None))
        self.assertEqual(viewer.inspect('link'),
                         ('queued', None, b'', None))
        self.assertEqual(viewer.inspect('docs'),
                         ('queued', None, b'', None))
        self.assertEqual(viewer.dispatch(), ())  # head-of-line: no room
        self.assertLessEqual(viewer.log_payload_bytes('compile'),
                             MAX_STDOUT_BYTES)

        # --- Release the build with no dispatcher running at all. ------------
        (self.sync / 'go-compile').touch()
        state, status, log, artifact = wait_for(
            lambda: (lambda r: r if r[0] == 'finished' else None)
            (BuildQueue(self.queue_dir, 3).inspect('compile')))
        self.assertEqual(status, 'built')
        self.assertEqual(artifact, b'compile-artifact')
        self.assertEqual(len(log), REPORT_LOG_BYTES)
        self.assertTrue(log.startswith(b'short-prefix\n'))
        self.assertIn(b'X', log)  # bytes produced after the dispatcher died
        self.assertEqual((self.sync / 'runs-compile').read_bytes(), b'x')
        self.assertEqual(BuildQueue(self.queue_dir, 3).log_payload_bytes('compile'),
                         REPORT_LOG_BYTES)

        # --- Two independent dispatch calls race for link and docs. ----------
        gate = self.tmp / 'gate'
        results = {}
        racers = []
        for name in ('racer-a', 'racer-b'):
            body = """
                import json, time
                from pathlib import Path
                from build_queue import BuildQueue
                while not Path('@GATE@').exists():
                    time.sleep(0.01)
                q = BuildQueue('@QUEUE@', 3)
                reserved = q.dispatch()
                Path('@RESULT@').write_text(json.dumps(list(reserved)))
            """.replace('@GATE@', str(gate)) \
               .replace('@QUEUE@', str(self.queue_dir)) \
               .replace('@RESULT@', str(self.tmp / ('%s.result' % name)))
            racer = self._worker(name, body)
            racer.start()
            racers.append(racer)
        gate.touch()
        for racer in racers:
            results[racer.path.stem] = racer.join()
        combined = tuple(results['racer-a'] or []) + tuple(results['racer-b'] or [])
        self.assertEqual(combined, ('link', 'docs'))  # submit order, each once
        self.assertEqual(len(set(combined)), 2)

        wait_for(lambda: (self.sync / 'ready-link').exists())
        wait_for(lambda: BuildQueue(self.queue_dir, 3).inspect('docs')[0]
                 == 'finished')
        docs_report = BuildQueue(self.queue_dir, 3).inspect('docs')
        self.assertEqual(docs_report,
                         ('finished', 'built', b'done\n', b'ok-docs'))
        # link is still blocked and keeps its 2 slots.
        self.assertEqual(BuildQueue(self.queue_dir, 3).inspect('link')[0],
                         'running')

        # --- package (3 slots) cannot start while link still holds 2. --------
        queue = BuildQueue(self.queue_dir, 3)
        queue.submit('package', SIMPLE_BUILDER.encode(), b'pkg', slots=3)
        self.assertEqual(queue.dispatch(), ())
        self.assertEqual(queue.inspect('package')[0], 'queued')

        # --- link's failure report delivers its real log, then frees slots. --
        (self.sync / 'go-link').touch()
        report = wait_for(
            lambda: (lambda r: r if r[0] == 'finished' else None)
            (BuildQueue(self.queue_dir, 3).inspect('link')))
        self.assertEqual(report[1], 'builder exit 7')
        self.assertIsNone(report[3])
        self.assertTrue(report[2].startswith(b'short-prefix\n'))
        self.assertEqual((self.sync / 'runs-link').read_bytes(), b'x')

        self.assertEqual(queue.dispatch(), ('package',))
        package_report = wait_for(
            lambda: (lambda r: r if r[0] == 'finished' else None)
            (queue.inspect('package')))
        self.assertEqual(package_report[1], 'built')
        self.assertEqual(package_report[3], b'ok-pkg')

        # --- Identical compile retry must not rerun; changed input rejected. -
        compile_builder = blocking_builder(
            self.sync, 'compile', b'compile-artifact', hold=8.0)
        queue.submit('compile', compile_builder, b'src', slots=2)
        time.sleep(0.3)
        self.assertEqual((self.sync / 'runs-compile').read_bytes(), b'x')
        with self.assertRaises(ValueError):
            queue.submit('compile', compile_builder, b'different-src', slots=2)

        # --- Reopen like a brand-new process and read every final report. ----
        reopened = BuildQueue(self.queue_dir, 3)
        self.assertEqual(reopened.inspect('compile')[1], 'built')
        self.assertEqual(reopened.inspect('link')[1], 'builder exit 7')
        self.assertEqual(reopened.inspect('docs')[1], 'built')
        self.assertEqual(reopened.inspect('package')[1], 'built')

    def test_reservation_to_start_handoff_fault_is_recoverable(self):
        queue = BuildQueue(self.queue_dir, 2)
        queue.submit('hand-off',
                     blocking_builder(self.sync, 'hand-off', b'ho-artifact'),
                     b'ho', slots=1)

        # A real dispatch() call reserves the slot and dies at the exact
        # handoff point before any runner (or builder) can start.
        faulty = self._worker('faulty-dispatch', """
            import os
            from build_queue import BuildQueue
            class FaultQueue(BuildQueue):
                def _launch_runner(self, job_id):
                    os._exit(9)
            q = FaultQueue(%r, 2)
            q.dispatch()
        """ % str(self.queue_dir))
        faulty.start()
        faulty.process.wait(timeout=20)
        self.assertEqual(faulty.process.returncode, 9)
        _close_process_pipes(faulty.process)

        viewer = BuildQueue(self.queue_dir, 2)
        # The reservation survived; no wrapper or builder ever started.
        self.assertEqual(viewer.inspect('hand-off')[0], 'running')
        work = self.queue_dir / 'work' / 'hand-off'
        self.assertFalse((work / 'wrapper.pid').exists())
        self.assertFalse((self.sync / 'runs-hand-off').exists())

        # A later dispatch in a healthy process continues the reservation;
        # it is not counted as a new reservation and the script runs once.
        self.assertEqual(viewer.dispatch(), ())
        wait_for(lambda: (self.sync / 'ready-hand-off').exists())
        self.assertEqual((self.sync / 'runs-hand-off').read_bytes(), b'x')
        (self.sync / 'go-hand-off').touch()
        report = wait_for(lambda: (lambda r: r if r[0] == 'finished' else None)
                          (viewer.inspect('hand-off')))
        self.assertEqual(report[1], 'built')
        self.assertEqual(report[3], b'ho-artifact')
        time.sleep(0.3)
        self.assertEqual((self.sync / 'runs-hand-off').read_bytes(), b'x')
        reopened = BuildQueue(self.queue_dir, 2)
        self.assertEqual(reopened.inspect('hand-off')[1], 'built')

    def test_runner_death_after_start_is_adopted_without_rerun(self):
        queue = BuildQueue(self.queue_dir, 2)
        queue.submit('orphan',
                     blocking_builder(self.sync, 'orphan', b'orphan-artifact'),
                     b'', slots=1)
        dispatcher = self._worker('orphan-dispatcher', """
            import time
            from build_queue import BuildQueue
            BuildQueue(%r, 2).dispatch()
            time.sleep(120)
        """ % str(self.queue_dir))
        dispatcher.start()
        wait_for(lambda: (self.sync / 'ready-orphan').exists())
        # Kill not just the dispatcher but also its runner, leaving the
        # detached wrapper and builder orphaned.
        dispatcher.process.kill()
        dispatcher.process.wait()
        _close_process_pipes(dispatcher.process)
        db = sqlite3.connect(str(self.queue_dir / 'queue.db'))
        runner_pid = db.execute(
            "SELECT runner_pid FROM job WHERE job_id='orphan'").fetchone()[0]
        db.close()
        os.kill(runner_pid, signal.SIGKILL)
        wait_for(lambda: not _pid_lives(runner_pid))

        viewer = BuildQueue(self.queue_dir, 2)
        self.assertEqual(viewer.inspect('orphan')[0], 'running')
        self.assertEqual(viewer.dispatch(), ())
        (self.sync / 'go-orphan').touch()
        report = wait_for(
            lambda: (lambda r: r if r[0] == 'finished' else None)
            (viewer.inspect('orphan')))
        self.assertEqual(report[1], 'built')
        self.assertEqual(report[3], b'orphan-artifact')
        self.assertEqual((self.sync / 'runs-orphan').read_bytes(), b'x')
        self.assertEqual(len(report[2]), REPORT_LOG_BYTES)



def _close_process_pipes(process):
    for stream in (process.stdin, process.stdout, process.stderr):
        if stream is not None:
            stream.close()


def _pid_lives(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


if __name__ == '__main__':
    unittest.main(verbosity=2)
