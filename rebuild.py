"""Gate artifact activation on agreement between independent local rebuilds."""
import hashlib
import sqlite3
import subprocess
import sys
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory


MAX_BYTES = 1024 * 1024


@dataclass(frozen=True)
class Result:
    status: str
    digests: tuple
    revision: int = 0


class Releases:
    def __init__(self, database):
        self.path = database
        with self._connect() as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS release (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'revision INTEGER NOT NULL, builder_digest TEXT NOT NULL, source_digest TEXT NOT NULL, '
                       'digest TEXT NOT NULL, artifact BLOB NOT NULL)')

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
        return Result('published', digests, revision)

    def active(self):
        with self._connect() as db:
            return db.execute('SELECT revision, builder_digest, source_digest, digest, artifact FROM release').fetchone()
