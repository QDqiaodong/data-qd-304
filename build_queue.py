"""Persistent local build queue with crash-resilient dispatch and delivery.

A ``BuildQueue`` owns one directory.  Job metadata lives in a SQLite database
(WAL mode, so independent processes always see committed state); every job
runs in its own real working directory under ``work/<job_id>/``.

Dispatch only reserves slots and starts detached *runner* processes.  Each
runner is double-forked into its own session, so killing the process that
called :meth:`BuildQueue.dispatch` never kills a runner or a build.  The
runner starts a detached wrapper that supervises the builder and keeps
draining its stdout even if the runner itself disappears; the wrapper leaves
``builder.pid``, ``started.at`` and ``exit.code`` evidence in the working
directory so a later runner can adopt the orphaned execution and publish its
report without ever starting the builder a second time.
"""
import fcntl
import os
import re
import signal
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path

MAX_INPUT_BYTES = 1024 * 1024
MAX_ARTIFACT_BYTES = 1024 * 1024
MAX_STDOUT_BYTES = 256 * 1024
REPORT_LOG_BYTES = 32 * 1024
BUILD_TIMEOUT_SECONDS = 15.0
ADOPT_GRACE_SECONDS = 5.0
MAX_JOBS = 64
MIN_CAPACITY = 1
MAX_CAPACITY = 8

_JOB_ID_RE = re.compile(r'[A-Za-z0-9-]{1,32}')
_ACTIVE_STATES = ('reserved', 'running')

# Runs inside the job working directory in its own session.  The wrapper owns
# the 15-second deadline: on timeout it kills only the builder's process group,
# then keeps draining stdout, flushes the spool and records the outcome.  It
# therefore finishes correctly even when its parent runner has disappeared.
_WRAPPER_SOURCE = (
    'import os, signal, subprocess, sys, threading, time\n'
    'from pathlib import Path\n'
    'limit = %d\n'
    'deadline = time.time() + %r\n'
    'Path("wrapper.pid").write_text(str(os.getpid()))\n'
    'Path("started.at").write_text(repr(time.time()))\n'
    'child = subprocess.Popen([sys.executable, "-I", "-B", "builder.py"],\n'
    '                         stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,\n'
    '                         stderr=subprocess.DEVNULL, start_new_session=True)\n'
    'Path("builder.pid").write_text(str(child.pid))\n'
    'timed_out = threading.Event()\n'
    'def watchdog():\n'
    '    delay = deadline - time.time()\n'
    '    if delay > 0:\n'
    '        time.sleep(delay)\n'
    '    if child.poll() is None:\n'
    '        timed_out.set()\n'
    '        try:\n'
    '            os.killpg(child.pid, signal.SIGKILL)\n'
    '        except ProcessLookupError:\n'
    '            pass\n'
    'threading.Thread(target=watchdog, daemon=True).start()\n'
    'total = 0\n'
    'with open("stdout.spool", "wb") as spool:\n'
    '    while True:\n'
    '        chunk = child.stdout.read(65536)\n'
    '        if not chunk:\n'
    '            break\n'
    '        if total < limit:\n'
    '            piece = chunk[:limit - total]\n'
    '            spool.write(piece)\n'
    '            spool.flush()\n'
    '            total += len(piece)\n'
    'child.wait()\n'
    'Path("exit.code").write_text(str(child.returncode))\n'
    'Path("outcome").write_text("timeout" if timed_out.is_set() else "exit")\n'
    'raise SystemExit(0)\n'
) % (MAX_STDOUT_BYTES, BUILD_TIMEOUT_SECONDS)


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


class BuildQueue:
    """Persistent queue of local builder executions with a fixed slot quota."""

    def __init__(self, path, capacity):
        if not _is_int(capacity) or not MIN_CAPACITY <= capacity <= MAX_CAPACITY:
            raise ValueError('capacity must be an integer between 1 and 8')
        self.path = Path(path)
        self.capacity = capacity
        self._db_path = self.path / 'queue.db'
        self._work_root = self.path / 'work'
        self._lock_root = self.path / 'locks'
        self.path.mkdir(parents=True, exist_ok=True)
        self._work_root.mkdir(exist_ok=True)
        self._lock_root.mkdir(exist_ok=True)
        with self._connect() as db, db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE IF NOT EXISTS meta ('
                       'key TEXT PRIMARY KEY, value INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS job ('
                       'job_id TEXT PRIMARY KEY, seq INTEGER NOT NULL UNIQUE,'
                       ' builder BLOB NOT NULL, source BLOB NOT NULL,'
                       ' slots INTEGER NOT NULL, state TEXT NOT NULL,'
                       ' status TEXT, log BLOB, artifact BLOB,'
                       ' runner_pid INTEGER, builder_pid INTEGER,'
                       ' started_at REAL)')
            row = db.execute('SELECT value FROM meta WHERE key=?', ('capacity',)).fetchone()
            if row is None:
                db.execute('INSERT INTO meta VALUES (?,?)', ('capacity', capacity))
            elif row[0] != capacity:
                raise ValueError('capacity does not match the persisted queue')

    # ------------------------------------------------------------------ storage
    def _connect(self):
        connection = sqlite3.connect(str(self._db_path), timeout=10)
        connection.execute('PRAGMA busy_timeout=10000')
        return closing(connection)

    def _work_dir(self, job_id):
        return self._work_root / job_id

    def _lock_file(self, job_id):
        return self._lock_root / (job_id + '.lock')

    def _runner_is_live(self, job_id):
        """flock is released by the kernel when a runner dies, so PID reuse
        can never make a dead runner look alive."""
        with self._lock_file(job_id).open('a+b') as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                return True
            fcntl.flock(handle, fcntl.LOCK_UN)
        return False

    # ---------------------------------------------------------------- submission
    def submit(self, job_id, builder, source, *, slots):
        if not isinstance(job_id, str) or _JOB_ID_RE.fullmatch(job_id) is None:
            raise ValueError('job_id must be 1-32 ASCII letters, digits or hyphens')
        if not isinstance(builder, bytes) or len(builder) > MAX_INPUT_BYTES:
            raise ValueError('builder must be bytes of at most 1 MiB')
        if not isinstance(source, bytes) or len(source) > MAX_INPUT_BYTES:
            raise ValueError('source must be bytes of at most 1 MiB')
        if not _is_int(slots) or not 1 <= slots <= self.capacity:
            raise ValueError('slots must be an integer between 1 and capacity')

        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute(
                'SELECT builder, source, slots FROM job WHERE job_id=?',
                (job_id,)).fetchone()
            if row is not None:
                # Identical retries are free; any change is rejected, even for
                # jobs that already finished.
                if row != (builder, source, slots):
                    raise ValueError('job_id is already committed with different parameters')
                return None
            count = db.execute('SELECT COUNT(*) FROM job').fetchone()[0]
            if count >= MAX_JOBS:
                raise ValueError('queue already holds the maximum of 64 jobs')
            seq = db.execute('SELECT COALESCE(MAX(seq), 0) + 1 FROM job').fetchone()[0]
            db.execute(
                'INSERT INTO job (job_id, seq, builder, source, slots, state)'
                ' VALUES (?,?,?,?,?,?)',
                (job_id, seq, builder, source, slots, 'queued'))
        return None

    # ------------------------------------------------------------------ dispatch
    def dispatch(self):
        """Run one non-blocking dispatch round.

        Reservations commit in one ``BEGIN IMMEDIATE`` transaction, so
        concurrent rounds are equivalent to some serial ordering.  Runner
        processes are started only after the transaction releases, which keeps
        a crash between reservation and start recoverable: the reservation is
        visible to every process while no build has run yet.
        """
        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            rows = db.execute(
                'SELECT job_id, slots, state FROM job ORDER BY seq').fetchall()
            used = sum(slots for _job, slots, state in rows
                       if state in _ACTIVE_STATES)
            reserved_now = []
            for job_id, slots, state in rows:
                if state != 'queued':
                    continue
                if used + slots > self.capacity:
                    break  # head-of-line blocking: smaller jobs wait too
                db.execute(
                    "UPDATE job SET state='reserved' WHERE job_id=? AND state='queued'",
                    (job_id,))
                reserved_now.append(job_id)
                used += slots

        with self._connect() as db:
            active = [row[0] for row in db.execute(
                "SELECT job_id FROM job WHERE state IN ('reserved','running')"
                ' ORDER BY seq')]
        for job_id in active:
            if not self._runner_is_live(job_id):
                # A brand-new reservation, or a handoff abandoned by a
                # dispatcher that died before its runner took over.
                self._launch_runner(job_id)
        return tuple(reserved_now)

    def _launch_runner(self, job_id):
        """Start a fully detached runner in its own session.

        Double fork means the runner is reparented to init immediately: it
        survives the death of the dispatching process and leaves no zombie.
        The grandchild redirects its standard streams to ``/dev/null`` and
        closes every other inherited descriptor, so it never holds a pipe or
        database file open in the dispatching process.  Tests may override
        this hook to inject a fault at the reservation-to-start handoff.
        """
        module = str(Path(__file__).resolve())
        queue_dir = str(self.path)
        pid = os.fork()
        if pid != 0:
            os.waitpid(pid, 0)
            return
        try:
            os.setsid()
            grandchild = os.fork()
            if grandchild == 0:
                # Detach standard streams so inherited pipes cannot keep a
                # parent's communicate()/read() blocked.
                devnull = os.open(os.devnull, os.O_RDWR)
                for descriptor in (0, 1, 2):
                    os.dup2(devnull, descriptor)
                if devnull > 2:
                    os.close(devnull)
                # Drop every remaining inherited descriptor (DB WAL files,
                # lock files, pipes) before loading the runner.
                max_fd = os.sysconf('SC_OPEN_MAX')
                if max_fd < 0 or max_fd > 1024:
                    max_fd = 1024
                for descriptor in range(3, max_fd):
                    try:
                        os.close(descriptor)
                    except OSError:
                        pass
                os.execv(sys.executable,
                         [sys.executable, '-I', '-B', module,
                          '--runner', queue_dir, job_id])
                os._exit(127)
            os._exit(0)
        except BaseException:  # pragma: no cover - defensive child path
            os._exit(127)

    # -------------------------------------------------------------------- queries
    def inspect(self, job_id):
        with self._connect() as db:
            row = db.execute(
                'SELECT state, status, log, artifact FROM job WHERE job_id=?',
                (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        state, status, log, artifact = row
        if state == 'queued':
            return 'queued', None, b'', None
        if state in _ACTIVE_STATES:
            # A spool file may already exist, but nothing is delivered before
            # the report of the actual execution is complete.
            return 'running', None, b'', None
        return 'finished', status, bytes(log), (None if artifact is None else bytes(artifact))

    def read_recipe(self, job_id):
        """Read the committed recipe and delivered report for graph reuse.

        Unlike :meth:`inspect`, this also returns the committed ``builder`` and
        ``source`` bytes so a target-pruned build graph can verify exact recipe
        equality before adopting a finished artifact.  Returns
        ``(state, status, builder, source, artifact)`` with byte copies;
        unknown ids raise ``KeyError``.  The read never dispatches anything.
        """
        with self._connect() as db:
            row = db.execute(
                'SELECT state, status, builder, source, artifact '
                'FROM job WHERE job_id=?', (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        state, status, builder, source, artifact = row
        return (state, status, bytes(builder), bytes(source),
                None if artifact is None else bytes(artifact))

    def log_payload_bytes(self, job_id):
        """Persisted stdout bytes for the job, counting every surviving copy.

        Includes the working-directory spool while the job is active and the
        database report copy once delivered.  Pipe buffers and SQLite internals
        do not count.
        """
        with self._connect() as db:
            row = db.execute(
                'SELECT state, log FROM job WHERE job_id=?', (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        total = 0
        spool = self._work_dir(job_id) / 'stdout.spool'
        if spool.is_file():
            total += spool.stat().st_size
        if row[0] == 'finished' and row[1] is not None:
            total += len(row[1])
        return total

    # --------------------------------------------------------------- runner side
    @classmethod
    def _run_as_process(cls, queue_dir, job_id):
        queue = cls(Path(queue_dir), _capacity_of(queue_dir))
        lock = queue._lock_file(job_id).open('a+b')
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return  # another live runner owns this job
        try:
            with queue._connect() as db:
                row = db.execute(
                    'SELECT state FROM job WHERE job_id=?', (job_id,)).fetchone()
            if row is None:
                return
            state = row[0]
            if state == 'reserved':
                # Evidence of a wrapper that a dead runner already started
                # means this is an orphaned execution, not a fresh reservation.
                if (queue._work_dir(job_id) / 'wrapper.pid').is_file():
                    queue._adopt(job_id)
                else:
                    queue._run_fresh(job_id)
            elif state == 'running':
                queue._adopt(job_id)
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)
            lock.close()

    def _run_fresh(self, job_id):
        with self._connect() as db, db:
            row = db.execute(
                'SELECT builder, source FROM job WHERE job_id=? AND state=?',
                (job_id, 'reserved')).fetchone()
            if row is None:
                return  # another runner already took it, or it was finalized
            builder, source = row
            db.execute('UPDATE job SET runner_pid=? WHERE job_id=?',
                       (os.getpid(), job_id))

        work = self._work_dir(job_id)
        work.mkdir(parents=True, exist_ok=True)
        builder_path = work / 'builder.py'
        input_path = work / 'input.bin'
        if not builder_path.exists():
            builder_path.write_bytes(builder)
        if not input_path.exists():
            input_path.write_bytes(source)

        process = subprocess.Popen(
            [sys.executable, '-I', '-B', '-c', _WRAPPER_SOURCE],
            cwd=work, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, start_new_session=True)
        # The wrapper itself writes wrapper.pid/started.at before it spawns the
        # builder, so a crash here leaves on-disk evidence for an adopting
        # runner and the build can never start twice.
        started_at = time.time()
        with self._connect() as db, db:
            db.execute(
                "UPDATE job SET state='running', builder_pid=?, started_at=? "
                'WHERE job_id=?', (process.pid, started_at, job_id))

        # The wrapper enforces the 15-second deadline and always exits on its
        # own; this outer wait is only a safety net for a wedged wrapper.
        try:
            process.wait(timeout=BUILD_TIMEOUT_SECONDS + ADOPT_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            _kill_group(process.pid)
            process.wait()
        self._finalize(job_id)

    def _adopt(self, job_id):
        """Supervise an execution started by a disappeared runner.

        Never starts a builder: it either waits for the orphaned wrapper to
        finish or enforces the original 15-second deadline.
        """
        work = self._work_dir(job_id)
        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute(
                'SELECT state, builder_pid, started_at FROM job WHERE job_id=?',
                (job_id,)).fetchone()
            if row is None or row[0] not in _ACTIVE_STATES:
                return
            state, wrapper_pid, started_at = row
            if wrapper_pid is None:
                pid_file = work / 'wrapper.pid'
                wrapper_pid = int(pid_file.read_text().strip())
            if started_at is None:
                started_at = float((work / 'started.at').read_text().strip())
            db.execute("UPDATE job SET state='running', builder_pid=?, started_at=? "
                       'WHERE job_id=?', (wrapper_pid, started_at, job_id))

        deadline = started_at + BUILD_TIMEOUT_SECONDS
        # The detached wrapper enforces the deadline itself and exits after
        # draining the pipe; an adopter only waits, with a small grace window
        # for the wrapper to finish its bookkeeping.  The on-disk outcome is
        # the authoritative completion signal, which avoids acting on a PID
        # that the kernel has since recycled.
        outcome_file = work / 'outcome'
        outer = deadline + ADOPT_GRACE_SECONDS
        while not outcome_file.is_file() and time.time() < outer:
            if not _pid_alive(wrapper_pid):
                # Wrapper vanished; wait briefly for its final files.
                grace = time.time() + ADOPT_GRACE_SECONDS
                while not outcome_file.is_file() and time.time() < grace:
                    time.sleep(0.02)
                break
            time.sleep(0.05)
        if not outcome_file.is_file() and _pid_alive(wrapper_pid):
            # A genuinely wedged wrapper past its deadline: reclaim its session.
            _kill_group(wrapper_pid)
            time.sleep(0.05)
        self._finalize(job_id)

    def _finalize(self, job_id):
        work = self._work_dir(job_id)
        artifact = None
        outcome_file = work / 'outcome'
        exit_code = work / 'exit.code'
        if outcome_file.is_file() and outcome_file.read_text().strip() == 'timeout':
            status = 'builder timeout'
        elif exit_code.is_file():
            try:
                return_code = int(exit_code.read_text().strip())
            except ValueError:  # pragma: no cover - defensive
                return_code = 1
            if return_code != 0:
                status = 'builder exit %d' % return_code
            else:
                output = work / 'artifact.bin'
                if output.is_symlink() or not output.is_file():
                    status = 'missing artifact'
                else:
                    with output.open('rb') as stream:
                        data = stream.read(MAX_ARTIFACT_BYTES + 1)
                    if len(data) > MAX_ARTIFACT_BYTES:
                        status = 'artifact too large'
                    else:
                        status = 'built'
                        artifact = data
        else:
            # The wrapper was killed before it could record an outcome.
            status = 'builder timeout'

        spool = work / 'stdout.spool'
        spool_bytes = spool.read_bytes() if spool.is_file() else b''
        log_prefix = spool_bytes[:REPORT_LOG_BYTES]

        # All evidence is fully read first; only then publish the report and
        # release the slots in one committed transaction.  A plain storage I/O
        # error propagates instead of masquerading as a successful delivery.
        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute(
                'SELECT state FROM job WHERE job_id=?', (job_id,)).fetchone()
            if row is None or row[0] != 'running':
                return  # already delivered (or never started properly)
            db.execute(
                "UPDATE job SET state='finished', status=?, log=?, artifact=? "
                'WHERE job_id=?', (status, log_prefix, artifact, job_id))
        try:
            spool.unlink()
        except FileNotFoundError:
            pass


def _kill_group(pid):
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:  # pragma: no cover - process exists under another user
        return True
    return True


def _capacity_of(queue_dir):
    db_path = Path(queue_dir) / 'queue.db'
    with closing(sqlite3.connect(str(db_path), timeout=10)) as db:
        row = db.execute('SELECT value FROM meta WHERE key=?', ('capacity',)).fetchone()
    return row[0]


def _main(argv):
    if len(argv) == 4 and argv[1] == '--runner':
        BuildQueue._run_as_process(argv[2], argv[3])
        return 0
    raise SystemExit('usage: build_queue.py --runner <queue-dir> <job-id>')


if __name__ == '__main__':
    raise SystemExit(_main(sys.argv))
