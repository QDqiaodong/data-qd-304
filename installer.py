"""Resumable, budgeted offline installation of block-addressed releases."""
import hashlib
import json
import sqlite3
from contextlib import closing

from rebuild import BLOCK_SIZE, Manifest


class InstallError(Exception):
    def __init__(self, code, message=None):
        super().__init__(message or code)
        self.code = code


def _sha256(data):
    return hashlib.sha256(data).hexdigest()


def _validate_manifest(manifest):
    if not isinstance(manifest, Manifest):
        raise ValueError('manifest must be a rebuild.Manifest instance')
    if not isinstance(manifest.revision, int) or isinstance(manifest.revision, bool) \
            or manifest.revision <= 0:
        raise ValueError('manifest revision must be a positive integer')
    if not isinstance(manifest.lock_digest, str) or len(manifest.lock_digest) != 64 \
            or any(ch not in '0123456789abcdef' for ch in manifest.lock_digest):
        raise ValueError('lock_digest must be a lowercase SHA-256 hex string')
    if not isinstance(manifest.digest, str) or len(manifest.digest) != 64 \
            or any(ch not in '0123456789abcdef' for ch in manifest.digest):
        raise ValueError('digest must be a lowercase SHA-256 hex string')
    if not isinstance(manifest.blocks, tuple) or not 1 <= len(manifest.blocks) <= 255:
        raise ValueError('manifest must carry between 1 and 255 block digests')
    for block_digest in manifest.blocks:
        if not isinstance(block_digest, str) or len(block_digest) != 64 \
                or any(ch not in '0123456789abcdef' for ch in block_digest):
            raise ValueError('block digests must be lowercase SHA-256 hex strings')


class Installer:
    def __init__(self, path):
        self.path = path
        with self._connect() as db, db:
            # WAL lets independent readers keep reading the installed version
            # while block downloads commit in the background.
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE IF NOT EXISTS installed (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'revision INTEGER NOT NULL, lock_digest TEXT NOT NULL, digest TEXT NOT NULL, '
                       'blocks TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS pending (id INTEGER PRIMARY KEY CHECK(id=1), '
                       'revision INTEGER NOT NULL, lock_digest TEXT NOT NULL, digest TEXT NOT NULL, '
                       'blocks TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS block (digest TEXT PRIMARY KEY, payload BLOB NOT NULL)')

    def _connect(self):
        return closing(sqlite3.connect(self.path, timeout=5))

    @staticmethod
    def _row(db, table):
        row = db.execute(
            f'SELECT revision, lock_digest, digest, blocks FROM {table}').fetchone()
        if row is None:
            return None
        revision, lock, digest, blocks_json = row
        return {'revision': revision, 'lock_digest': lock, 'digest': digest,
                'blocks': json.loads(blocks_json)}

    def current(self):
        with self._connect() as db:
            state = self._row(db, 'installed')
            if state is None:
                return None
            body = self._assemble(db, state['blocks'])
            return state['revision'], state['lock_digest'], state['digest'], body

    @staticmethod
    def _assemble(db, blocks):
        parts = []
        for block_digest in blocks:
            row = db.execute('SELECT payload FROM block WHERE digest=?', (block_digest,)).fetchone()
            if row is None:  # pragma: no cover - invariants guarantee the blocks exist
                raise KeyError(block_digest)
            parts.append(row[0])
        return b''.join(parts)

    def apply(self, manifest, *, required_lock_digest, max_download_bytes, fetch):
        _validate_manifest(manifest)
        if not isinstance(required_lock_digest, str) or len(required_lock_digest) != 64 \
                or any(ch not in '0123456789abcdef' for ch in required_lock_digest):
            raise ValueError('required_lock_digest must be a lowercase SHA-256 hex string')
        if not isinstance(max_download_bytes, int) or isinstance(max_download_bytes, bool) \
                or max_download_bytes < 0:
            raise ValueError('max_download_bytes must be a non-negative integer')
        if not callable(fetch):
            raise ValueError('fetch must be callable')

        # 1. Device-side lock eligibility, before any state conflict or budget work.
        if manifest.lock_digest != required_lock_digest:
            raise InstallError('ineligible')

        target_blocks = list(manifest.blocks)
        unique_target = list(dict.fromkeys(target_blocks))
        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            installed = self._row(db, 'installed')
            pending = self._row(db, 'pending')

            # 2. Identity conflicts.
            if installed is not None:
                if manifest.revision < installed['revision']:
                    raise InstallError('conflict')
                if manifest.revision == installed['revision'] and (
                        manifest.lock_digest != installed['lock_digest']
                        or manifest.digest != installed['digest']
                        or target_blocks != installed['blocks']):
                    raise InstallError('conflict')
                if manifest.revision == installed['revision']:
                    # The identical manifest is already installed: zero-download retry.
                    return manifest.revision
            if pending is not None and (
                    pending['revision'] != manifest.revision
                    or pending['lock_digest'] != manifest.lock_digest
                    or pending['digest'] != manifest.digest
                    or pending['blocks'] != target_blocks):
                raise InstallError('conflict')

            available = {row[0] for row in db.execute('SELECT digest FROM block')}
            needed = [digest for digest in unique_target if digest not in available]

            # 3. Download budget: the full completion cost is checked before the first fetch.
            if len(needed) * BLOCK_SIZE > max_download_bytes:
                raise InstallError('budget')

            if pending is None:
                # Committed separately before any fetch: a crash leaves a resumable
                # target while 'installed' still serves the complete previous version.
                db.execute('INSERT OR REPLACE INTO pending VALUES (1,?,?,?,?)',
                           (manifest.revision, manifest.lock_digest, manifest.digest,
                            json.dumps(target_blocks)))

        # 4. Fetch and verify; every good block is committed before the next fetch begins,
        #    so verified progress survives process termination and is reusable on retry.
        for block_digest in needed:
            try:
                payload = fetch(manifest.revision, block_digest)
            except (OSError, KeyError) as exc:
                raise InstallError('unavailable') from exc
            if not isinstance(payload, bytes) or len(payload) != BLOCK_SIZE \
                    or _sha256(payload) != block_digest:
                raise InstallError('integrity')
            with self._connect() as db, db:
                db.execute('INSERT OR IGNORE INTO block VALUES (?,?)', (block_digest, payload))

        # 5. Assemble and verify the whole body, then switch current() in one commit.
        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            try:
                body = self._assemble(db, target_blocks)
            except KeyError as exc:  # a verified block vanished from local storage
                raise InstallError('integrity') from exc
            if _sha256(body) != manifest.digest:
                raise InstallError('integrity')
            db.execute('INSERT OR REPLACE INTO installed VALUES (1,?,?,?,?)',
                       (manifest.revision, manifest.lock_digest, manifest.digest,
                        json.dumps(target_blocks)))
            db.execute('DELETE FROM pending')
            db.execute('DELETE FROM block WHERE digest NOT IN (%s)'
                       % ','.join('?' * len(unique_target)), unique_target)
        return manifest.revision

    def discard(self):
        with self._connect() as db, db:
            db.execute('BEGIN IMMEDIATE')
            pending = self._row(db, 'pending')
            if pending is None:
                return
            installed = self._row(db, 'installed')
            keep = set(installed['blocks']) if installed is not None else set()
            db.execute('DELETE FROM pending')
            if keep:
                db.execute('DELETE FROM block WHERE digest NOT IN (%s)'
                           % ','.join('?' * len(keep)), tuple(keep))
            else:
                db.execute('DELETE FROM block')

    def stored_payload_bytes(self):
        with self._connect() as db:
            return sum(len(row[0]) for row in db.execute('SELECT payload FROM block'))
