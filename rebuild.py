"""Gate artifact activation on agreement between independent local rebuilds."""
import hashlib
import json
import re
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory


MAX_BYTES = 1024 * 1024
BLOCK_SIZE = 4096
MAX_RECORD_BYTES = 1024
ENVELOPE_MAGIC = b'RBL1'
_WORKER_NAME = re.compile(r'[A-Za-z0-9-]{1,32}')
_DIGEST_HEX = re.compile(r'[0-9a-f]{64}')


@dataclass(frozen=True)
class Result:
    status: str
    digests: tuple
    revision: int = 0


@dataclass(frozen=True)
class Manifest:
    revision: int
    lock_digest: str
    digest: str
    blocks: tuple


class Releases:
    def __init__(self, database):
        self.path = database
        with self._connect() as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS release (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'revision INTEGER NOT NULL, builder_digest TEXT NOT NULL, source_digest TEXT NOT NULL, '
                       'digest TEXT NOT NULL, artifact BLOB NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS portable_manifest (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'revision INTEGER NOT NULL, lock_digest TEXT NOT NULL, digest TEXT NOT NULL, '
                       'blocks TEXT NOT NULL)')

    def _connect(self):
        return closing(sqlite3.connect(self.path, timeout=2))

    @staticmethod
    def _digest(data):
        return hashlib.sha256(data).hexdigest()

    @staticmethod
    def _build(work, builder, source):
        work.mkdir()
        (work / 'builder.py').write_bytes(builder)
        (work / 'input.bin').write_bytes(source)
        try:
            child = subprocess.run([sys.executable, '-I', '-B', 'builder.py'], cwd=work, timeout=5,
                                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except subprocess.TimeoutExpired:
            return 'builder timeout', None
        if child.returncode:
            return f'builder exit {child.returncode}', None
        output = work / 'artifact.bin'
        if output.is_symlink() or not output.is_file():
            return 'missing artifact', None
        with output.open('rb') as stream:
            artifact = stream.read(MAX_BYTES + 1)
        if len(artifact) > MAX_BYTES:
            return 'artifact too large', None
        return 'built', artifact

    @staticmethod
    def _build_worker(work, builder, source, dependencies, worker_name):
        work.mkdir()
        (work / 'builder.py').write_bytes(builder)
        (work / 'input.bin').write_bytes(source)
        (work / 'deps.bin').write_bytes(dependencies)
        (work / 'worker.txt').write_bytes(worker_name.encode('ascii'))
        try:
            child = subprocess.run([sys.executable, '-I', '-B', 'builder.py'], cwd=work, timeout=5,
                                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except subprocess.TimeoutExpired:
            return 'builder timeout', None
        if child.returncode:
            return f'builder exit {child.returncode}', None
        output = work / 'artifact.bin'
        if output.is_symlink() or not output.is_file():
            return 'missing artifact', None
        with output.open('rb') as stream:
            artifact = stream.read(MAX_BYTES + 1)
        if len(artifact) > MAX_BYTES:
            return 'artifact too large', None
        return 'built', artifact

    @staticmethod
    def _parse_envelope(artifact):
        if len(artifact) < 6 or artifact[:4] != ENVELOPE_MAGIC:
            return None
        record_len = int.from_bytes(artifact[4:6], 'big')
        record_end = 6 + record_len
        if record_len > MAX_RECORD_BYTES or len(artifact) < record_end:
            return None
        record = artifact[6:record_end]
        body = artifact[record_end:]
        if not body or len(body) % BLOCK_SIZE:
            return None
        return record, body

    def publish(self, builder, source):
        if any(not isinstance(data, bytes) or len(data) > MAX_BYTES for data in (builder, source)):
            raise ValueError('builder and source must fit the byte limit')
        with TemporaryDirectory() as folder:
            root = Path(folder)
            first_status, first = self._build(root / 'build-a', builder, source)
            if first is None:
                return Result(first_status, ())
            second_status, second = self._build(root / 'build-b', builder, source)
            digest = self._digest(first)
            if second is None:
                return Result(second_status, (digest,))
            digests = (digest, self._digest(second))
            if first != second:
                return Result('different artifacts', digests)
        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT revision FROM release').fetchone()
            revision = row[0] + 1 if row else 1
            db.execute('INSERT OR REPLACE INTO release VALUES (1,?,?,?,?,?)',
                       (revision, self._digest(builder), self._digest(source), digest, first))
            # A strict release always withdraws any portable manifest.
            db.execute('DELETE FROM portable_manifest')
        return Result('published', digests, revision)

    def publish_portable(self, builder, source, *, lock_digest, workers):
        if any(not isinstance(data, bytes) or len(data) > MAX_BYTES for data in (builder, source)):
            raise ValueError('builder and source must fit the byte limit')
        if not isinstance(lock_digest, str) or _DIGEST_HEX.fullmatch(lock_digest) is None:
            raise ValueError('lock_digest must be a lowercase SHA-256 hex string')
        if not isinstance(workers, (tuple, list)) or len(workers) != 2:
            raise ValueError('workers must contain exactly two (worker_id, dependency_bytes) pairs')
        clean_workers = []
        names = set()
        for worker in workers:
            if not isinstance(worker, tuple) or len(worker) != 2:
                raise ValueError('each worker must be a (worker_id, dependency_bytes) pair')
            worker_id, dependencies = worker
            if not isinstance(worker_id, str) or _WORKER_NAME.fullmatch(worker_id) is None:
                raise ValueError('worker_id must be 1-32 ASCII letters, digits or hyphens')
            if not isinstance(dependencies, bytes) or len(dependencies) > MAX_BYTES:
                raise ValueError('dependency bytes must fit the byte limit')
            if worker_id in names:
                raise ValueError('worker names must be distinct')
            names.add(worker_id)
            clean_workers.append((worker_id, dependencies))
        if any(self._digest(dependencies) != lock_digest for _, dependencies in clean_workers):
            return Result('dependency mismatch', ())
        with TemporaryDirectory() as folder:
            root = Path(folder)
            first_name, first_deps = clean_workers[0]
            first_status, first = self._build_worker(
                root / first_name, builder, source, first_deps, first_name)
            if first is None:
                return Result(first_status, ())
            first_digest = self._digest(first)
            second_name, second_deps = clean_workers[1]
            second_status, second = self._build_worker(
                root / second_name, builder, source, second_deps, second_name)
            if second is None:
                return Result(second_status, (first_digest,))
            digests = (first_digest, self._digest(second))
            first_parsed = self._parse_envelope(first)
            second_parsed = self._parse_envelope(second)
            # Both artifact files were read: both raw envelope digests survive
            # the rejection even when one envelope cannot be parsed.
            if first_parsed is None or second_parsed is None:
                return Result('invalid envelope', digests)
            _, first_body = first_parsed
            _, second_body = second_parsed
            if first_body != second_body:
                return Result('different artifacts', digests)
            body = first_body
            block_digests = tuple(self._digest(body[offset:offset + BLOCK_SIZE])
                                  for offset in range(0, len(body), BLOCK_SIZE))
            body_digest = self._digest(body)
        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            row = db.execute('SELECT revision FROM release').fetchone()
            revision = row[0] + 1 if row else 1
            db.execute('INSERT OR REPLACE INTO release VALUES (1,?,?,?,?,?)',
                       (revision, self._digest(builder), self._digest(source), body_digest, body))
            db.execute('INSERT OR REPLACE INTO portable_manifest VALUES (1,?,?,?,?)',
                       (revision, lock_digest, body_digest, json.dumps(block_digests)))
        return Result('published', digests, revision)

    def active(self):
        with self._connect() as db:
            return db.execute(
                'SELECT revision, builder_digest, source_digest, digest, artifact FROM release').fetchone()

    def _portable_row(self, db):
        return db.execute(
            'SELECT m.revision, m.lock_digest, m.digest, m.blocks, r.artifact '
            'FROM portable_manifest m JOIN release r ON r.revision = m.revision').fetchone()

    def manifest(self):
        with self._connect() as db:
            row = self._portable_row(db)
        if row is None:
            return None
        revision, lock, digest, blocks_json, _artifact = row
        return Manifest(revision, lock, digest, tuple(json.loads(blocks_json)))

    def block(self, revision, digest):
        with self._connect() as db:
            row = self._portable_row(db)
            if row is None:
                raise KeyError((revision, digest))
            active_revision, _lock, _digest, _blocks, body = row
            if revision != active_revision:
                raise KeyError((revision, digest))
            for offset in range(0, len(body), BLOCK_SIZE):
                chunk = body[offset:offset + BLOCK_SIZE]
                if self._digest(chunk) == digest:
                    return chunk
        raise KeyError((revision, digest))
