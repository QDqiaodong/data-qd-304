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

# Live (submit_live) jobs trade the classic 256 KiB spool for a rotating trace
# ring plus a fixed first-32 KiB prefix copy.  The ring keeps sixty-five 1 KiB
# segments: even with the newest segment holding a single byte, the other
# sixty-four full segments plus it cover 65537 bytes, so the most recent
# min(observed_end, 65536) bytes are always continuously readable.  A
# sixty-sixth segment only exists for the instant between creating a new
# segment and unlinking the oldest, so the working directory holds at most
# 32 KiB prefix + 66 KiB trace = 98 KiB while active and 130 KiB once the
# 32 KiB database report copy is delivered (a paused reader can keep at most
# one extra 1 KiB unlinked segment open): inside the 144 KiB raw-stdout budget
# at every stage.  A new reader never sees more than the retained 65 KiB,
# below the 96 KiB per-observation ceiling.
LIVE_MAX_STDOUT_BYTES = 4 * 1024 * 1024
LIVE_PREFIX_BYTES = REPORT_LOG_BYTES
LIVE_TRACE_SEGMENT = 1024
LIVE_TRACE_RETAIN = 65
LIVE_RAW_BUDGET = 144 * 1024
LIVE_EVIDENCE_BUDGET = 16 * 1024
TAIL_WINDOW_BYTES = 64 * 1024
TAIL_MAX_LIMIT = 8192
MAX_QUALIFY_GROUPS = 16
MAX_MARKER_RECORDS = 128
EVIDENCE_MAGIC = b'LVE1'

# The retained segments must cover the full 64 KiB window once the newest
# segment holds at least one byte: (RETAIN-1) full segments plus that byte.
assert ((LIVE_TRACE_RETAIN - 1) * LIVE_TRACE_SEGMENT + 1
        >= TAIL_WINDOW_BYTES)
# The whole working set (prefix + ring + one rotating segment + report copy)
# must stay inside the 144 KiB raw-stdout budget.
assert (LIVE_PREFIX_BYTES
        + (LIVE_TRACE_RETAIN + 1) * LIVE_TRACE_SEGMENT
        + REPORT_LOG_BYTES) <= LIVE_RAW_BUDGET
# One observation never exposes more than the 96 KiB per-reader ceiling.
assert LIVE_TRACE_RETAIN * LIVE_TRACE_SEGMENT <= 96 * 1024

_JOB_ID_RE = re.compile(r'[A-Za-z0-9-]{1,32}')
_GROUP_NAME_RE = re.compile(r'[A-Za-z0-9-]{1,32}\Z')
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

# Live-mode wrapper.  Like the classic wrapper it owns the deadline, survives
# its parent runner and always drains stdout to EOF before recording the
# outcome.  In addition it maintains:
#   stdout.prefix      - exact first LIVE_PREFIX_BYTES of the stream
#   trace/seg-XXXXXXXX - rotating ring of LIVE_TRACE_RETAIN fixed-size segments
#   evidence.tmp/final - compact structured CI-RESULT evidence for the whole
#                        stream, parsed incrementally so no line is retained
#                        except the short one being checked.
# Ring rotation creates the new segment before unlinking the oldest, and the
# oldest segment is fully written at that point; an observed set of segments
# therefore always covers one contiguous byte range.
_LIVE_WRAPPER_SOURCE = (
    'import os, re, signal, subprocess, sys, threading, time\n'
    'from pathlib import Path\n'
    'LIMIT = __LIMIT__\n'
    'PREFIX_LIMIT = __PREFIX__\n'
    'SEGMENT = __SEGMENT__\n'
    'KEEP = __KEEP__\n'
    'DEADLINE = time.time() + __DEADLINE__\n'
    'MARK = b"@CI-RESULT "\n'
    'GROUP_RE = re.compile(rb"[A-Za-z0-9-]{1,32}\\Z")\n'
    'Path("wrapper.pid").write_text(str(os.getpid()))\n'
    'Path("started.at").write_text(repr(time.time()))\n'
    'trace = Path("trace")\n'
    'trace.mkdir(exist_ok=True)\n'
    'child = subprocess.Popen([sys.executable, "-I", "-B", "builder.py"],\n'
    '                         stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,\n'
    '                         stderr=subprocess.DEVNULL, start_new_session=True)\n'
    'Path("builder.pid").write_text(str(child.pid))\n'
    'timed_out = threading.Event()\n'
    'def watchdog():\n'
    '    delay = DEADLINE - time.time()\n'
    '    if delay > 0:\n'
    '        time.sleep(delay)\n'
    '    if child.poll() is None:\n'
    '        timed_out.set()\n'
    '        try:\n'
    '            os.killpg(child.pid, signal.SIGKILL)\n'
    '        except ProcessLookupError:\n'
    '            pass\n'
    'threading.Thread(target=watchdog, daemon=True).start()\n'
    'position = 0\n'
    'prefix_written = 0\n'
    'prefix = open("stdout.prefix", "wb")\n'
    'seg_index = 0\n'
    'seg_used = 0\n'
    'segment = None\n'
    'def open_segment(index):\n'
    '    return open(trace / ("seg-%010d" % index), "wb")\n'
    'def rotate():\n'
    '    # Create the replacement first so readers always see a complete ring;\n'
    '    # only then unlink the oldest segment.\n'
    '    global segment, seg_index, seg_used\n'
    '    nxt = open_segment(seg_index + 1)\n'
    '    stale = seg_index + 1 - KEEP\n'
    '    if stale >= 0:\n'
    '        try:\n'
    '            (trace / ("seg-%010d" % stale)).unlink()\n'
    '        except FileNotFoundError:\n'
    '            pass\n'
    '    segment.close()\n'
    '    segment = nxt\n'
    '    seg_index += 1\n'
    '    seg_used = 0\n'
    'segment = open_segment(0)\n'
    'import select\n'
    'records = 0\n'
    'verdict = {}\n'
    'valid = True\n'
    'line = b""\n'
    'def check_line(full):\n'
    '    global records, valid\n'
    '    if not full.startswith(MARK):\n'
    '        return\n'
    '    records += 1\n'
    '    if records > __MAX_RECORDS__:\n'
    '        valid = False\n'
    '        return\n'
    '    parts = full.split(b" ")\n'
    '    if len(parts) != 3 or parts[0] != b"@CI-RESULT":\n'
    '        valid = False\n'
    '        return\n'
    '    group, result = parts[1], parts[2]\n'
    '    if GROUP_RE.fullmatch(group) is None or result not in (b"PASS", b"FAIL"):\n'
    '        valid = False\n'
    '        return\n'
    '    name = group.decode("ascii")\n'
    '    if name in verdict and verdict[name] != result:\n'
    '        valid = False\n'
    '        return\n'
    '    if len(verdict) >= __MAX_GROUPS__ and name not in verdict:\n'
    '        valid = False\n'
    '        return\n'
    '    verdict[name] = result\n'
    'def feed(chunk):\n'
    '    global line, valid\n'
    '    work = line + chunk\n'
    '    while True:\n'
    '        nl = work.find(b"\\n")\n'
    '        if nl < 0:\n'
    '            line = work\n'
    '            if len(line) > len(MARK) and not line.startswith(MARK):\n'
    '                # A long ordinary line can never become a marker, and a\n'
    '                # marker only starts at a line start, so nothing here is\n'
    '                # worth retaining.\n'
    '                line = b""\n'
    '            elif len(line) > 96:\n'
    '                # A real marker line is at most 48 bytes; a longer\n'
    '                # marker-prefixed fragment is malformed evidence.\n'
    '                valid = False\n'
    '                line = b""\n'
    '            return\n'
    '        check_line(work[:nl])\n'
    '        work = work[nl + 1:]\n'
    'total = 0\n'
    'stdout_fd = child.stdout.fileno()\n'
    'os.set_blocking(stdout_fd, False)\n'
    'eof = False\n'
    'while not eof:\n'
    '    try:\n'
    '        chunk = os.read(stdout_fd, 65536)\n'
    '    except BlockingIOError:\n'
    '        # No bytes are buffered right now: wait for new output or the\n'
    '        # child exit so a flushed-then-paused segment stays visible\n'
    '        # without spinning, and collection never blocks on a slow reader.\n'
    '        if child.poll() is not None:\n'
    '            # Drain any final bytes the kernel still holds.\n'
    '            try:\n'
    '                chunk = os.read(stdout_fd, 65536)\n'
    '            except BlockingIOError:\n'
    '                chunk = b""\n'
    '            if not chunk:\n'
    '                eof = True\n'
    '                continue\n'
    '        else:\n'
    '            select.select([stdout_fd], [], [], 0.1)\n'
    '            continue\n'
    '    if not chunk:\n'
    '        eof = True\n'
    '        continue\n'
    '    if total < LIMIT:\n'
    '        piece = chunk[:LIMIT - total]\n'
    '        total += len(piece)\n'
    '        if prefix_written < PREFIX_LIMIT:\n'
    '            head_bytes = piece[:PREFIX_LIMIT - prefix_written]\n'
    '            prefix.write(head_bytes)\n'
    '            prefix.flush()\n'
    '            prefix_written += len(head_bytes)\n'
    '        rest_piece = piece\n'
    '        while rest_piece:\n'
    '            room = SEGMENT - seg_used\n'
    '            head = rest_piece[:room]\n'
    '            segment.write(head)\n'
    '            segment.flush()\n'
    '            os.fsync(segment.fileno())\n'
    '            seg_used += len(head)\n'
    '            position += len(head)\n'
    '            rest_piece = rest_piece[len(head):]\n'
    '            if seg_used == SEGMENT:\n'
    '                rotate()\n'
    '    # Evidence is parsed from the complete stream, including bytes beyond\n'
    '    # the retained 4 MiB trace view; only short candidate lines are held.\n'
    '    feed(chunk)\n'
    'if line:\n'
    '    # A marker-looking fragment never terminated by newline is not evidence.\n'
    '    if line.startswith(MARK):\n'
    '        valid = False\n'
    'prefix.close()\n'
    'segment.close()\n'
    'child.wait()\n'
    'Path("exit.code").write_text(str(child.returncode))\n'
    'Path("outcome").write_text("timeout" if timed_out.is_set() else "exit")\n'
    'if len(verdict) > __MAX_GROUPS__:\n'
    '    valid = False\n'
    'blob = bytearray(b"LVE1")\n'
    'blob += b"V" if valid else b"I"\n'
    'for name in sorted(verdict):\n'
    '    blob += name.encode("ascii") + b" " + verdict[name] + b"\\n"\n'
    'if len(blob) > __EVIDENCE_BUDGET__:\n'
    '    # Structured evidence has its own 16 KiB ceiling and must never be\n'
    '    # used to retain additional raw output; an overflow invalidates it.\n'
    '    blob = b"LVE1I"\n'
    'tmp = Path("evidence.tmp")\n'
    'tmp.write_bytes(bytes(blob))\n'
    'os.replace(tmp, "evidence.final")\n'
    'raise SystemExit(0)\n'
).replace('__LIMIT__', str(LIVE_MAX_STDOUT_BYTES)) \
 .replace('__PREFIX__', str(LIVE_PREFIX_BYTES)) \
 .replace('__SEGMENT__', str(LIVE_TRACE_SEGMENT)) \
 .replace('__KEEP__', str(LIVE_TRACE_RETAIN)) \
 .replace('__DEADLINE__', repr(BUILD_TIMEOUT_SECONDS)) \
 .replace('__MAX_RECORDS__', str(MAX_MARKER_RECORDS)) \
 .replace('__MAX_GROUPS__', str(MAX_QUALIFY_GROUPS)) \
 .replace('__EVIDENCE_BUDGET__', str(LIVE_EVIDENCE_BUDGET))


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


class QualificationError(Exception):
    """The release gate refuses a job; ``code`` names the reason."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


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
                       ' started_at REAL, mode TEXT NOT NULL DEFAULT '
                       "'classic', evidence BLOB)")
            # Migrate queues created before the live-trace feature.
            columns = {row[1] for row in db.execute('PRAGMA table_info(job)')}
            if 'mode' not in columns:
                db.execute("ALTER TABLE job ADD COLUMN mode TEXT NOT NULL "
                           "DEFAULT 'classic'")
            if 'evidence' not in columns:
                db.execute('ALTER TABLE job ADD COLUMN evidence BLOB')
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
        return self._submit(job_id, builder, source, slots, 'classic')

    def submit_live(self, job_id, builder, source, *, slots):
        """Commit a live-trace job.

        Live jobs keep the same id, recipe, quota, timeout, exit-result and
        ``artifact.bin`` conventions, but their stdout is additionally exposed
        through :meth:`tail` while the build runs and parsed into structured
        CI-RESULT evidence for :meth:`qualified_artifact`.  The submission mode
        is part of a job's identity: a live commit and a classic commit with
        the same id can never impersonate one another's retries.
        """
        return self._submit(job_id, builder, source, slots, 'live')

    def _submit(self, job_id, builder, source, slots, mode):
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
                'SELECT builder, source, slots, mode FROM job WHERE job_id=?',
                (job_id,)).fetchone()
            if row is not None:
                # Identical retries are free; any change (including the
                # submission mode) is rejected, even for finished jobs.
                if row != (builder, source, slots, mode):
                    raise ValueError('job_id is already committed with different parameters')
                return None
            count = db.execute('SELECT COUNT(*) FROM job').fetchone()[0]
            if count >= MAX_JOBS:
                raise ValueError('queue already holds the maximum of 64 jobs')
            seq = db.execute('SELECT COALESCE(MAX(seq), 0) + 1 FROM job').fetchone()[0]
            db.execute(
                'INSERT INTO job (job_id, seq, builder, source, slots, state, mode)'
                ' VALUES (?,?,?,?,?,?,?)',
                (job_id, seq, builder, source, slots, 'queued', mode))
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
        """Persisted raw stdout bytes for the job, counting every surviving copy.

        Classic jobs count the working-directory spool while active and the
        database report copy once delivered.  Live jobs count the fixed
        prefix file, every surviving trace-ring segment (including an
        unlinked segment still held open by a paused reader) and the database
        report copy.  Pipe buffers and SQLite internals do not count; parsed
        evidence is structured data, not raw stdout, and is excluded.
        """
        with self._connect() as db:
            row = db.execute(
                'SELECT state, mode, log FROM job WHERE job_id=?',
                (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        state, mode, log = row
        work = self._work_dir(job_id)
        total = 0
        if mode == 'live':
            prefix = work / 'stdout.prefix'
            if prefix.is_file():
                total += prefix.stat().st_size
            trace = work / 'trace'
            if trace.is_dir():
                for segment in trace.iterdir():
                    if segment.name.startswith('seg-'):
                        try:
                            if segment.is_file():
                                total += segment.stat().st_size
                        except FileNotFoundError:
                            # The wrapper unlinked this segment between the
                            # directory listing and the stat; its bytes no
                            # longer count.
                            pass
                total += self._open_deleted_trace_bytes(trace)
        else:
            spool = work / 'stdout.spool'
            if spool.is_file():
                total += spool.stat().st_size
        if state == 'finished' and log is not None:
            total += len(log)
        return total

    # ------------------------------------------------------------- live tracing
    def tail(self, job_id, offset, *, limit=8192):
        """Read a consistent slice of a live job's actual stdout.

        Returns ``(first, data, observed_end, closed)`` with absolute stream
        positions measured from the first byte.  The returned bytes always
        belong to one observation: if the trace ring rotates between choosing
        the candidate range and delivering it, the call restarts against a
        newer observation and reports the accurate skipped span through
        ``first``.
        """
        if not _is_int(offset) or offset < 0:
            raise ValueError('offset must be a non-negative integer')
        if not _is_int(limit) or not 1 <= limit <= TAIL_MAX_LIMIT:
            raise ValueError('limit must be an integer between 1 and 8192')
        with self._connect() as db:
            row = db.execute(
                'SELECT state, mode FROM job WHERE job_id=?',
                (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        state, mode = row
        if mode != 'live':
            raise ValueError('tail is only available for submit_live jobs')
        work = self._work_dir(job_id)
        trace = work / 'trace'
        closed = state == 'finished'
        # Retry on a newer observation rather than ever splicing bytes from
        # two eras.  A finished job's ring is static, so this loop always
        # terminates; for an active job each retry re-reads the current ring.
        while True:
            snapshot, observed_end = self._trace_snapshot(trace)
            if offset > observed_end:
                raise ValueError('offset is beyond the observed stream')
            if not snapshot:
                # No output produced (or retained) yet: offset 0 is the only
                # legal value, validated by the bounds check above.
                return 0, b'', 0, closed
            earliest = snapshot[0][0]
            first = max(offset, earliest)
            if first >= observed_end:
                # Nothing readable in this observation; report the accurate
                # skipped span so the caller can continue at first.
                return first, b'', observed_end, closed
            wanted = min(limit, observed_end - first)
            try:
                data = self._trace_read(snapshot, first, wanted)
            except _TraceRotated:
                continue
            if len(data) != wanted:  # pragma: no cover - defensive
                continue
            return first, data, observed_end, closed

    def _open_deleted_trace_bytes(self, trace):
        """Bytes of unlinked trace segments still held open by any process.

        A paused reader may sit inside a ``tail`` delivery with a segment file
        descriptor open while the wrapper rotates and unlinks that segment.
        On Linux the surviving inode is visible through ``/proc/*/fd`` as a
        ``(deleted)`` symlink; each distinct inode bills one segment.  On
        platforms without ``/proc`` the structural ring bound (at most one
        extra segment per in-flight reader, two readers) keeps the job inside
        the budget anyway.
        """
        proc = Path('/proc')
        if not proc.is_dir():
            return 0
        target = str(trace) + os.sep
        seen = set()
        total = 0
        for proc_path in proc.iterdir():
            if not proc_path.name.isdigit():
                continue
            fd_dir = proc_path / 'fd'
            try:
                descriptors = list(fd_dir.iterdir())
            except (FileNotFoundError, PermissionError):
                continue
            for descriptor in descriptors:
                try:
                    link = os.readlink(descriptor)
                except OSError:
                    continue
                if not link.startswith(target) or '(deleted)' not in link \
                        or not os.path.basename(link).startswith('seg-'):
                    continue
                try:
                    stat = os.stat(descriptor)
                except OSError:
                    continue
                identity = (stat.st_dev, stat.st_ino)
                if identity in seen:
                    continue
                seen.add(identity)
                total += stat.st_size
        return total

    def _trace_snapshot(self, trace):
        """Snapshot current segments as ``[(start, size, path), ...]``.

        Segments are fixed-size files named by their index; the newest segment
        may still be growing.  A segment visible in a listing with size S
        always holds its first S bytes durably because the wrapper flushes and
        fsyncs every write before advancing the stream position.
        """
        entries = []
        if not trace.is_dir():
            return entries, 0
        for path in trace.iterdir():
            if not path.name.startswith('seg-'):
                continue
            try:
                index = int(path.name[4:])
                size = path.stat().st_size
            except ValueError:
                continue
            except FileNotFoundError:
                # The wrapper rotated and unlinked this segment between the
                # directory listing and the stat; skip it.  The resulting gap
                # makes the read validation raise _TraceRotated and the tail
                # loop retries against a fresh observation.
                continue
            entries.append((index, size, path))
        entries.sort()
        snapshot = []
        for index, size, path in entries:
            start = index * LIVE_TRACE_SEGMENT
            snapshot.append((start, size, path))
        observed_end = (snapshot[-1][0] + snapshot[-1][1]) if snapshot else 0
        return snapshot, observed_end

    def _trace_open(self, path):
        """Open one trace segment.  Tests override this to pause a delivery."""
        return path.open('rb')

    def _trace_read(self, snapshot, first, wanted):
        data = bytearray()
        remaining = wanted
        position = first
        for start, size, path in snapshot:
            end = start + size
            if position >= end:
                continue
            if position < start:
                raise _TraceRotated()
            local = position - start
            take = min(remaining, end - position)
            try:
                with self._trace_open(path) as handle:
                    handle.seek(local)
                    piece = handle.read(take)
            except FileNotFoundError:
                raise _TraceRotated()
            if len(piece) != take:
                raise _TraceRotated()
            data.extend(piece)
            position += len(piece)
            remaining -= len(piece)
            if remaining == 0:
                break
        if remaining:
            raise _TraceRotated()
        return bytes(data)

    # -------------------------------------------------------- release qualification
    def qualified_artifact(self, job_id, required_groups):
        """Return the artifact bytes only when every required group passed.

        Rejection order after argument validation: unknown id (``KeyError``),
        a classic job (``unchecked``), unfinished (``not-ready``), an
        unsuccessful execution (``execution``), incomplete/invalid evidence
        (``evidence``), a required group with no result (``missing``) and a
        required group that failed (``failed``).
        """
        if (not isinstance(required_groups, tuple) or not required_groups
                or len(required_groups) > MAX_QUALIFY_GROUPS
                or any(not isinstance(group, str)
                       or _GROUP_NAME_RE.fullmatch(group) is None
                       for group in required_groups)
                or len(set(required_groups)) != len(required_groups)):
            raise ValueError(
                'required_groups must be 1-16 distinct valid group names in a tuple')
        with self._connect() as db:
            row = db.execute(
                'SELECT state, mode, status, artifact, evidence '
                'FROM job WHERE job_id=?', (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        state, mode, status, artifact, evidence_blob = row
        if mode != 'live':
            raise QualificationError('unchecked')
        if state != 'finished':
            raise QualificationError('not-ready')
        if status != 'built' or artifact is None:
            raise QualificationError('execution')
        valid, results = _parse_evidence(evidence_blob)
        if not valid:
            raise QualificationError('evidence')
        for group in required_groups:
            if group not in results:
                raise QualificationError('missing')
        for group in required_groups:
            if results[group] != 'PASS':
                raise QualificationError('failed')
        return bytes(artifact)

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
                'SELECT builder, source, mode FROM job WHERE job_id=? AND state=?',
                (job_id, 'reserved')).fetchone()
            if row is None:
                return  # another runner already took it, or it was finalized
            builder, source, mode = row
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

        wrapper_source = _LIVE_WRAPPER_SOURCE if mode == 'live' else _WRAPPER_SOURCE
        process = subprocess.Popen(
            [sys.executable, '-I', '-B', '-c', wrapper_source],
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
        with self._connect() as db:
            mode = db.execute(
                'SELECT mode FROM job WHERE job_id=?', (job_id,)).fetchone()[0]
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

        if mode == 'live':
            # The prefix file holds the exact first 32 KiB of actual stdout.
            prefix_path = work / 'stdout.prefix'
            log_prefix = (prefix_path.read_bytes()[:REPORT_LOG_BYTES]
                          if prefix_path.is_file() else b'')
            evidence_path = work / 'evidence.final'
            if evidence_path.is_file():
                evidence_blob = evidence_path.read_bytes()
            else:
                # No trusted completion marker: the stream/evidence was not
                # fully received, so qualification must refuse with 'evidence'.
                evidence_blob = None
        else:
            spool = work / 'stdout.spool'
            spool_bytes = spool.read_bytes() if spool.is_file() else b''
            log_prefix = spool_bytes[:REPORT_LOG_BYTES]
            evidence_blob = None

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
                "UPDATE job SET state='finished', status=?, log=?, artifact=?, "
                'evidence=? WHERE job_id=?',
                (status, log_prefix, artifact, evidence_blob, job_id))
        if mode == 'classic':
            spool = work / 'stdout.spool'
            try:
                spool.unlink()
            except FileNotFoundError:
                pass
            # Live jobs intentionally keep prefix + trace ring so tail() stays
            # servable after the report is delivered; total raw bytes remain
            # within the 144 KiB budget at every stage.


def _kill_group(pid):
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


class _TraceRotated(Exception):
    """The trace ring changed underneath a tail call; retry the observation."""


def _parse_evidence(blob):
    """Decode the wrapper's compact evidence blob.

    Returns ``(valid, {group: 'PASS'|'FAIL'})``.  Any blob that is missing,
    truncated, malformed or explicitly marked invalid yields ``(False, {})``;
    the structured record can never reconstruct the original raw output.
    """
    if not isinstance(blob, (bytes, bytearray)) or len(blob) < 5:
        return False, {}
    blob = bytes(blob)
    if blob[:4] != EVIDENCE_MAGIC or blob[4] not in (ord('V'), ord('I')):
        return False, {}
    valid = blob[4] == ord('V')
    results = {}
    for line in blob[5:].split(b'\n'):
        if not line:
            continue
        parts = line.split(b' ')
        if len(parts) != 2 or parts[1] not in (b'PASS', b'FAIL'):
            return False, {}
        try:
            name = parts[0].decode('ascii')
        except UnicodeDecodeError:
            return False, {}
        if _GROUP_NAME_RE.fullmatch(name) is None:
            return False, {}
        results[name] = parts[1].decode('ascii')
    return valid, results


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
