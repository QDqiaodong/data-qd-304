"""Independent diagnostic library for completed CI build artifacts.

``DiagnosticStore(path, capacity_blocks)`` owns one directory and keeps the
real bytes delivered by a finished :class:`build_queue.BuildQueue` report.
A library has a fixed capacity of 1..1024 blocks of 4096 bytes.  Exactly one
process writes; other processes may open the same directory and query while a
writer is ingesting or retiring.

Storage layout (all body bytes stay inside the library directory; the SQLite
metadata file and its WAL are metadata and never counted by :meth:`usage`):

``body/full/<job_id>.bin``
    The complete artifact while the job is active, sized ``nblocks*4096``.
``body/part/<job_id>/<offset>.bin``
    Individual retained blocks of a retired artifact; each distinct held
    position is one 4096-byte file even when two positions hold identical
    bytes.
``body/stage/<job_id>/<offset>.bin``
    Persistent copies prepared by ``retire`` before its commit callback.
    They are the only allowed extra space (at most two blocks per retire).
``body/tmp/``
    Atomic-ingest temporary bodies and other pending cleanup copies.

The retire switch is a single SQLite state transition performed only after
the retained blocks are durable at their final part paths.  A crash or a
callback failure before that transition leaves the active full artifact and
all samples readable; recovery reconciles leftover staging/temp files on the
next write operation.
"""
import fcntl
import hashlib
import os
import re
import shutil
import sqlite3
import stat
from contextlib import contextmanager, closing
from pathlib import Path

BLOCK_SIZE = 4096
MIN_CAPACITY_BLOCKS = 1
MAX_CAPACITY_BLOCKS = 1024
MIN_ARTIFACT_BLOCKS = 1
MAX_ARTIFACT_BLOCKS = 256
MAX_REMEMBERED_IDS = 128
MAX_CONSUMERS_PER_JOB = 16
MAX_DISTINCT_POSITIONS = 2
MAX_SAMPLE_OFFSETS = 2

_JOB_ID_RE = re.compile(r'[A-Za-z0-9-]{1,32}\Z')
_CONSUMER_RE = re.compile(r'[A-Za-z0-9-]{1,32}\Z')

# DiagnosticError codes exposed to callers.
CODE_UNAVAILABLE = 'unavailable'
CODE_SIZE = 'size'
CODE_CONFLICT = 'conflict'
CODE_CAPACITY = 'capacity'
CODE_RETIRED = 'retired'

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS job (
    job_id TEXT PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('active', 'retired')),
    nblocks INTEGER NOT NULL CHECK (nblocks BETWEEN 1 AND 256),
    digest TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS reservation (
    job_id TEXT NOT NULL,
    consumer TEXT NOT NULL,
    ord INTEGER NOT NULL CHECK (ord IN (0, 1)),
    offset_pos INTEGER NOT NULL CHECK (offset_pos >= 0),
    PRIMARY KEY (job_id, consumer, ord)
);
CREATE INDEX IF NOT EXISTS idx_reservation_job
    ON reservation(job_id, consumer);
"""


class DiagnosticError(Exception):
    """A business rejection of a diagnostic-library operation.

    ``code`` is one of ``unavailable``, ``size``, ``conflict``,
    ``capacity`` or ``retired``.  Malformed arguments raise ``ValueError``
    instead; ordinary storage I/O errors propagate.
    """

    def __init__(self, code, message=None):
        super().__init__(message or code)
        self.code = code


def _is_int(value):
    # Booleans are integers in Python but never accepted as integer parameters.
    return isinstance(value, int) and not isinstance(value, bool)


def _check_job_id(job_id):
    if not isinstance(job_id, str) or _JOB_ID_RE.fullmatch(job_id) is None:
        raise ValueError(
            'job_id must be 1-32 ASCII letters, digits or hyphens')


def _check_consumer(consumer):
    if not isinstance(consumer, str) or _CONSUMER_RE.fullmatch(consumer) is None:
        raise ValueError(
            'consumer must be 1-32 ASCII letters, digits or hyphens')


def _check_offsets(offsets):
    if not isinstance(offsets, tuple) or not 1 <= len(offsets) <= MAX_SAMPLE_OFFSETS:
        raise ValueError('offsets must be a tuple of 1 or 2 block positions')
    seen = set()
    for offset in offsets:
        if not _is_int(offset) or offset < 0:
            raise ValueError('offsets must be non-negative integers')
        if offset in seen:
            raise ValueError('offsets must be pairwise distinct')
        seen.add(offset)
    return offsets


class DiagnosticStore:
    """Persistent diagnostic library backed by a directory and SQLite metadata."""

    def __init__(self, path, capacity_blocks):
        if not _is_int(capacity_blocks) \
                or not MIN_CAPACITY_BLOCKS <= capacity_blocks <= MAX_CAPACITY_BLOCKS:
            raise ValueError(
                'capacity_blocks must be an integer between 1 and 1024')
        self.path = Path(path)
        self.capacity_blocks = capacity_blocks
        self.db_path = self.path / 'diagnostic.db'
        self.lock_path = self.path / 'locks' / 'writer.lock'
        self.body_root = self.path / 'body'
        self.full_dir = self.body_root / 'full'
        self.part_dir = self.body_root / 'part'
        self.stage_dir = self.body_root / 'stage'
        self.tmp_dir = self.body_root / 'tmp'
        self.path.mkdir(parents=True, exist_ok=True)
        for directory in (self.full_dir, self.part_dir, self.stage_dir,
                          self.tmp_dir, self.lock_path.parent):
            directory.mkdir(parents=True, exist_ok=True)
        with self._connect() as db, db:
            db.execute('PRAGMA busy_timeout=10000')
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript(_SCHEMA)
            row = db.execute(
                'SELECT value FROM meta WHERE key=?',
                ('capacity_blocks',)).fetchone()
            if row is None:
                db.execute('INSERT INTO meta(key, value) VALUES (?, ?)',
                           ('capacity_blocks', capacity_blocks))
            elif int(row[0]) != capacity_blocks:
                raise ValueError(
                    'capacity_blocks does not match the persisted diagnostic '
                    'library')

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def close(self):
        # Connections are opened per operation and closed by ``_connect``;
        # this hook exists for explicit lifetime management.
        return None

    # ------------------------------------------------------------------ plumbing
    def _connect(self):
        connection = sqlite3.connect(str(self.db_path), timeout=10)
        connection.execute('PRAGMA busy_timeout=10000')
        return closing(connection)

    @contextmanager
    def _writer_lock(self):
        """Serialize write operations across processes.

        The contract allows a single writing process; the lock mainly makes
        crash recovery ownership unambiguous and keeps a live writer's staging
        directory from being reconciled by another writer.  The kernel releases
        the flock when a process exits (even via ``os._exit``).
        """
        handle = self.lock_path.open('a+b')
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            finally:
                handle.close()

    @staticmethod
    def _fsync_dir(directory):
        try:
            descriptor = os.open(str(directory), os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(descriptor)
        except OSError:
            # Directory fsync is best-effort on some local filesystems; the
            # process-exit crash model does not require power-loss durability.
            pass
        finally:
            os.close(descriptor)

    @staticmethod
    def _read_exact_block(path, offset):
        with open(str(path), 'rb') as stream:
            stream.seek(offset * BLOCK_SIZE)
            block = stream.read(BLOCK_SIZE)
        if len(block) != BLOCK_SIZE:
            raise OSError('block %d in %s is not a full %d-byte block'
                          % (offset, path, BLOCK_SIZE))
        return block

    def _state_of(self, job_id):
        with self._connect() as db:
            row = db.execute(
                'SELECT state, nblocks FROM job WHERE job_id=?',
                (job_id,)).fetchone()
        return None if row is None else (row[0], int(row[1]))

    # ------------------------------------------------------------- crash recovery
    def _recover(self):
        """Reconcile body files with committed metadata.

        Runs while the writer lock is held, at the start of every mutating
        operation.  A retire that died before its state commit leaves the job
        ``active`` with its full file intact; its prepared staging and any
        pre-commit part renames are orphan copies and are removed.  A retire
        that committed before its full file was unlinked has a stale full
        copy removed.  Ingest temp files and files belonging to unknown ids
        are always leftovers.
        """
        with self._connect() as db:
            jobs = {
                job_id: (state, nblocks)
                for job_id, state, nblocks in db.execute(
                    'SELECT job_id, state, nblocks FROM job')
            }
            held_positions = {
                job_id: {int(row[0]) for row in db.execute(
                    'SELECT DISTINCT offset_pos FROM reservation '
                    'WHERE job_id=?', (job_id,))}
                for job_id, (state, _nblocks) in jobs.items()
                if state == 'retired'
            }

        for path in self.tmp_dir.iterdir():
            if path.is_symlink() or path.is_file():
                path.unlink()

        for path in self.full_dir.glob('*.bin'):
            job_id = path.name[:-len('.bin')]
            info = jobs.get(job_id)
            if info is None or info[0] == 'retired':
                path.unlink()

        for directory in self.stage_dir.iterdir():
            if directory.is_dir() and not directory.is_symlink():
                shutil.rmtree(directory)

        for directory in self.part_dir.iterdir():
            if not directory.is_dir() or directory.is_symlink():
                continue
            info = jobs.get(directory.name)
            if info is None or info[0] == 'active':
                # Renamed-but-uncommitted retire copies (or unknown ids).
                shutil.rmtree(directory)
                continue
            # Retired job: drop blocks whose reservation release committed but
            # whose unlink was interrupted, then remove an empty directory.
            held = held_positions.get(directory.name, set())
            for path in directory.glob('*.bin'):
                try:
                    offset = int(path.stem)
                except ValueError:
                    continue
                if offset not in held:
                    path.unlink()
            try:
                directory.rmdir()
            except OSError:
                pass

    def _effective_bytes(self, db):
        """Billed body bytes under the admission rules.

        Active artifacts are billed at their full length (samples live inside
        that file and add nothing).  Retired artifacts are billed one block per
        distinct position still held by at least one consumer reservation.
        Staging and temp copies are extra space and never count toward quota.
        """
        total = 0
        rows = db.execute('SELECT job_id, state, nblocks FROM job').fetchall()
        for job_id, state, nblocks in rows:
            if state == 'active':
                total += int(nblocks) * BLOCK_SIZE
            else:
                held = db.execute(
                    'SELECT COUNT(DISTINCT offset_pos) FROM reservation '
                    'WHERE job_id=?', (job_id,)).fetchone()[0]
                total += int(held) * BLOCK_SIZE
        return total

    # ------------------------------------------------------------------ ingest
    def ingest(self, queue, job_id):
        """Receive the real artifact of a finished successful queue report.

        Returns ``None`` on success (including an identical active retry).
        Rejects source problems with :class:`DiagnosticError` codes
        ``unavailable``/``size`` and identity conflicts with ``conflict``
        or ``capacity``.
        """
        _check_job_id(job_id)
        try:
            report = queue.inspect(job_id)
        except KeyError:
            raise DiagnosticError(
                CODE_UNAVAILABLE,
                'queue has no report for job_id %r' % job_id)
        try:
            state, status, _log, artifact = report
        except (TypeError, ValueError):
            raise DiagnosticError(
                CODE_UNAVAILABLE,
                'queue report for %r is not a complete report tuple' % job_id)
        if state != 'finished' or status != 'built' \
                or not isinstance(artifact, (bytes, bytearray)):
            raise DiagnosticError(
                CODE_UNAVAILABLE,
                'job %r has no finished successful artifact '
                '(state=%r status=%r)' % (job_id, state, status))
        data = bytes(artifact)
        nblocks, remainder = divmod(len(data), BLOCK_SIZE)
        if remainder != 0 or not MIN_ARTIFACT_BLOCKS <= nblocks <= MAX_ARTIFACT_BLOCKS:
            raise DiagnosticError(
                CODE_SIZE,
                'artifact %r is %d bytes: need 1..256 whole %d-byte blocks'
                % (job_id, len(data), BLOCK_SIZE))
        digest = hashlib.sha256(data).hexdigest()

        with self._writer_lock():
            self._recover()
            with self._connect() as db, db:
                db.execute('BEGIN IMMEDIATE')
                row = db.execute(
                    'SELECT state, digest FROM job WHERE job_id=?',
                    (job_id,)).fetchone()
                if row is not None:
                    old_state, old_digest = row
                    if old_state == 'retired':
                        raise DiagnosticError(
                            CODE_CONFLICT,
                            'job_id %r was retired; its identity is never '
                            'reused' % job_id)
                    if old_digest != digest:
                        raise DiagnosticError(
                            CODE_CONFLICT,
                            'job_id %r was already received with different '
                            'bytes' % job_id)
                    # Identical active retry: no new occupancy, no new record.
                    return None
                remembered = db.execute('SELECT COUNT(*) FROM job').fetchone()[0]
                if remembered >= MAX_REMEMBERED_IDS:
                    raise DiagnosticError(
                        CODE_CAPACITY,
                        'library remembers at most %d received job ids'
                        % MAX_REMEMBERED_IDS)
                needed = len(data)
                if self._effective_bytes(db) + needed \
                        > self.capacity_blocks * BLOCK_SIZE:
                    raise DiagnosticError(
                        CODE_CAPACITY,
                        'insufficient diagnostic capacity for %d-byte '
                        'artifact %r' % (needed, job_id))
                # Durably publish the body before the metadata commit.  A
                # crash in between leaves an orphan full file that recovery
                # removes because no job row exists yet.
                final_path = self.full_dir / (job_id + '.bin')
                temporary = self.tmp_dir / (
                    '%s.bin.%d.tmp' % (job_id, os.getpid()))
                with open(str(temporary), 'wb') as stream:
                    stream.write(data)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(str(temporary), str(final_path))
                self._fsync_dir(self.full_dir)
                db.execute(
                    'INSERT INTO job(job_id, state, nblocks, digest) '
                    'VALUES (?, ?, ?, ?)',
                    (job_id, 'active', nblocks, digest))
        return None

    # -------------------------------------------------------------------- reads
    def full(self, job_id):
        """Return the complete artifact bytes for an active received job.

        Raises ``KeyError`` for never-received or retired ids.
        """
        _check_job_id(job_id)
        info = self._state_of(job_id)
        if info is None or info[0] == 'retired':
            raise KeyError(job_id)
        path = self.full_dir / (job_id + '.bin')
        try:
            with open(str(path), 'rb') as stream:
                data = stream.read()
        except FileNotFoundError:
            # The retire switch may have committed and removed the full file
            # after our state snapshot: linearize this query after the switch.
            current = self._state_of(job_id)
            if current is None or current[0] == 'retired':
                raise KeyError(job_id)
            raise
        expected = info[1] * BLOCK_SIZE
        if len(data) != expected:
            raise OSError('full artifact %r has %d bytes, expected %d'
                          % (job_id, len(data), expected))
        return data

    def sample(self, job_id, consumer):
        """Return ``((offset, block_bytes), ...)`` for this consumer's reserve.

        Order matches the reserved offsets and is stable across retirement.
        Raises ``KeyError`` for unknown jobs or consumers without a valid
        reservation.  A consumer can only ever read positions it reserved.
        """
        _check_job_id(job_id)
        _check_consumer(consumer)
        with self._connect() as db:
            job = db.execute(
                'SELECT state FROM job WHERE job_id=?', (job_id,)).fetchone()
            if job is None:
                raise KeyError(job_id)
            rows = db.execute(
                'SELECT offset_pos FROM reservation '
                'WHERE job_id=? AND consumer=? ORDER BY ord',
                (job_id, consumer)).fetchall()
        if not rows:
            raise KeyError(consumer)
        state = job[0]
        offsets = [int(row[0]) for row in rows]
        result = []
        for offset in offsets:
            result.append((offset, self._load_sample_block(
                job_id, consumer, state, offset)))
        return tuple(result)

    def _load_sample_block(self, job_id, consumer, state, offset):
        if state == 'active':
            path = self.full_dir / (job_id + '.bin')
            try:
                return self._read_exact_block(path, offset)
            except FileNotFoundError:
                current = self._state_of(job_id)
                if current is not None and current[0] == 'retired':
                    return self._read_part_block(job_id, offset)
                raise
        try:
            return self._read_part_block(job_id, offset)
        except FileNotFoundError:
            # A release of this consumer (or of the last other holder) may have
            # committed and removed the block after our reservation snapshot.
            with self._connect() as db:
                still = db.execute(
                    'SELECT 1 FROM reservation WHERE job_id=? AND consumer=? '
                    'AND offset_pos=?',
                    (job_id, consumer, offset)).fetchone()
            if still is None:
                raise KeyError(consumer)
            raise

    def _read_part_block(self, job_id, offset):
        # A part file stores exactly one block at byte zero; the offset only
        # names the position inside the original artifact.
        return self._read_exact_block(
            self.part_dir / job_id / ('%d.bin' % offset), 0)

    def usage(self):
        """Total persisted body bytes owned by this library.

        Counts every actual body copy: complete artifacts, retained sample
        blocks, retire staging copies and pending temp bodies.  SQLite files,
        transaction logs and free pages are metadata and excluded.
        """
        total = 0
        for root, _dirs, files in os.walk(str(self.body_root)):
            for name in files:
                try:
                    stat_result = os.lstat(os.path.join(root, name))
                except FileNotFoundError:
                    continue
                if stat.S_ISREG(stat_result.st_mode):
                    total += stat_result.st_size
        return total

    # ---------------------------------------------------------------- retainers
    def retain(self, job_id, consumer, offsets):
        """Reserve sample positions for a consumer.

        Identical repeated requests for the same consumer are idempotent;
        changing positions or order is a ``conflict``.  The per-job limits
        (16 consumers and at most two distinct held positions) are enforced
        with ``capacity`` and leave existing reservations untouched.
        """
        _check_job_id(job_id)
        _check_consumer(consumer)
        offsets = _check_offsets(offsets)

        info = self._state_of(job_id)
        if info is None:
            raise KeyError(job_id)
        nblocks = info[1]
        for offset in offsets:
            if offset >= nblocks:
                raise ValueError(
                    'offset %d is beyond artifact %r length of %d blocks'
                    % (offset, job_id, nblocks))
        if info[0] == 'retired':
            # Retirement rejection wins even for an identical repeat of an
            # existing reservation.
            raise DiagnosticError(
                CODE_RETIRED,
                'job_id %r is retired; no new reservations are accepted'
                % job_id)

        with self._writer_lock():
            self._recover()
            with self._connect() as db, db:
                db.execute('BEGIN IMMEDIATE')
                state_row = db.execute(
                    'SELECT state, nblocks FROM job WHERE job_id=?',
                    (job_id,)).fetchone()
                if state_row is None:
                    raise KeyError(job_id)
                if state_row[0] == 'retired':
                    raise DiagnosticError(
                        CODE_RETIRED,
                        'job_id %r is retired; no new reservations are accepted'
                        % job_id)
                existing = db.execute(
                    'SELECT offset_pos FROM reservation '
                    'WHERE job_id=? AND consumer=? ORDER BY ord',
                    (job_id, consumer)).fetchall()
                existing_offsets = tuple(int(row[0]) for row in existing)
                if existing_offsets:
                    if existing_offsets == offsets:
                        return None
                    raise DiagnosticError(
                        CODE_CONFLICT,
                        'consumer %r already reserved %r for job %r; '
                        'a different position set or order conflicts'
                        % (consumer, existing_offsets, job_id))
                consumer_count = db.execute(
                    'SELECT COUNT(DISTINCT consumer) FROM reservation '
                    'WHERE job_id=?', (job_id,)).fetchone()[0]
                if consumer_count >= MAX_CONSUMERS_PER_JOB:
                    raise DiagnosticError(
                        CODE_CAPACITY,
                        'job %r already has %d concurrent consumers'
                        % (job_id, MAX_CONSUMERS_PER_JOB))
                held = {int(row[0]) for row in db.execute(
                    'SELECT DISTINCT offset_pos FROM reservation '
                    'WHERE job_id=?', (job_id,))}
                if len(held | set(offsets)) > MAX_DISTINCT_POSITIONS:
                    raise DiagnosticError(
                        CODE_CAPACITY,
                        'job %r may hold at most %d distinct sample positions'
                        % (job_id, MAX_DISTINCT_POSITIONS))
                for ordinal, offset in enumerate(offsets):
                    db.execute(
                        'INSERT INTO reservation'
                        '(job_id, consumer, ord, offset_pos) '
                        'VALUES (?, ?, ?, ?)',
                        (job_id, consumer, ordinal, offset))
        return None

    def release(self, job_id, consumer):
        """Remove one consumer's reservation; repeat/unknown calls are no-ops.

        In an active artifact the full body is untouched.  In a retired
        artifact, blocks no longer held by any consumer are deleted before
        this call returns, so the freed space is observable through
        :meth:`usage` and a subsequent :meth:`ingest`.
        """
        _check_job_id(job_id)
        _check_consumer(consumer)
        with self._writer_lock():
            self._recover()
            with self._connect() as db, db:
                db.execute('BEGIN IMMEDIATE')
                job = db.execute(
                    'SELECT state FROM job WHERE job_id=?',
                    (job_id,)).fetchone()
                if job is None:
                    return None
                state = job[0]
                db.execute(
                    'DELETE FROM reservation WHERE job_id=? AND consumer=?',
                    (job_id, consumer))
                remaining = {int(row[0]) for row in db.execute(
                    'SELECT DISTINCT offset_pos FROM reservation '
                    'WHERE job_id=?', (job_id,))}
            if state == 'retired':
                part_job_dir = self.part_dir / job_id
                if part_job_dir.is_dir():
                    for path in part_job_dir.glob('*.bin'):
                        try:
                            offset = int(path.stem)
                        except ValueError:
                            continue
                        if offset not in remaining:
                            path.unlink()
                    try:
                        part_job_dir.rmdir()
                    except OSError:
                        # Other non-block entries or a concurrent reader do not
                        # block the accounting; the block files themselves are
                        # what usage bills.
                        pass
                    self._fsync_dir(part_job_dir)
                    self._fsync_dir(self.part_dir)
        return None

    # ------------------------------------------------------------------ retire
    def retire(self, job_id, *, before_commit=None):
        """Retire the complete artifact while preserving reserved blocks.

        The metadata switch is atomic.  ``before_commit`` runs once after the
        retained blocks are durably staged and before the switch; a callback
        failure or process exit leaves the previous active state fully
        readable.  Repeating retire on an already retired id returns without
        invoking the callback.  Unknown ids raise ``KeyError``.
        """
        _check_job_id(job_id)
        if before_commit is not None and not callable(before_commit):
            raise ValueError('before_commit must be callable or None')

        with self._writer_lock():
            self._recover()
            info = self._state_of(job_id)
            if info is None:
                raise KeyError(job_id)
            if info[0] == 'retired':
                return None

            with self._connect() as db:
                held_offsets = [int(row[0]) for row in db.execute(
                    'SELECT DISTINCT offset_pos FROM reservation '
                    'WHERE job_id=? ORDER BY offset_pos', (job_id,))]

            full_path = self.full_dir / (job_id + '.bin')
            stage_job_dir = self.stage_dir / job_id
            stage_job_dir.mkdir(parents=True, exist_ok=True)
            prepared = []  # (offset, durable stage path)
            try:
                for offset in held_offsets:
                    block = self._read_exact_block(full_path, offset)
                    stage_path = stage_job_dir / ('%d.bin' % offset)
                    temporary = stage_job_dir / (
                        '%d.bin.%d.tmp' % (offset, os.getpid()))
                    with open(str(temporary), 'wb') as stream:
                        stream.write(block)
                        stream.flush()
                        os.fsync(stream.fileno())
                    os.replace(str(temporary), str(stage_path))
                    prepared.append((offset, stage_path))
                self._fsync_dir(stage_job_dir)

                # The retirement is prepared but not yet externally switched:
                # metadata still says active and the full file is untouched.
                if before_commit is not None:
                    before_commit()
            except BaseException:
                # Callback failure (including OSError): roll the persistent
                # staging back so the pre-state accounting is exact, then let
                # the original exception propagate.  A hard process exit cannot
                # run this cleanup; _recover() handles the residual on reopen.
                for _offset, stage_path in prepared:
                    try:
                        stage_path.unlink()
                    except FileNotFoundError:
                        pass
                for leftover in stage_job_dir.glob('*.tmp'):
                    try:
                        leftover.unlink()
                    except FileNotFoundError:
                        pass
                try:
                    stage_job_dir.rmdir()
                except OSError:
                    pass
                raise

            # Publish retained blocks at their authoritative part paths before
            # the metadata switch, so a post-commit reader always finds them.
            part_job_dir = self.part_dir / job_id
            part_job_dir.mkdir(parents=True, exist_ok=True)
            for offset, stage_path in prepared:
                target = part_job_dir / ('%d.bin' % offset)
                os.replace(str(stage_path), str(target))
            self._fsync_dir(part_job_dir)
            self._fsync_dir(self.part_dir)

            with self._connect() as db, db:
                db.execute('BEGIN IMMEDIATE')
                cursor = db.execute(
                    "UPDATE job SET state='retired' "
                    "WHERE job_id=? AND state='active'", (job_id,))
                if cursor.rowcount != 1:
                    raise DiagnosticError(
                        CODE_CONFLICT,
                        'job_id %r changed state during retirement' % job_id)

            # Post-switch cleanup: the complete body is no longer delivered
            # and its space must be observable before retire returns.
            try:
                full_path.unlink()
            except FileNotFoundError:
                pass
            self._fsync_dir(self.full_dir)
            shutil.rmtree(stage_job_dir, ignore_errors=True)
            self._fsync_dir(self.stage_dir)
        return None
