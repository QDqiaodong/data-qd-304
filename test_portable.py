import hashlib
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from rebuild import BLOCK_SIZE, MAX_RECORD_BYTES, Manifest, Releases


LOCK_ONE = hashlib.sha256(b'locked-deps-one').hexdigest()
LOCK_TWO = hashlib.sha256(b'locked-deps-two').hexdigest()

# Body comes only from input; the worker record carries only worker.txt.
# The builder also proves the exact locked dependency bytes were delivered.
ENVELOPE_BUILDER = b'''
from pathlib import Path
import hashlib
expected = Path("input.bin").read_text().strip()
deps = Path("deps.bin").read_bytes()
assert hashlib.sha256(deps).hexdigest() == expected, "wrong deps delivered"
worker = Path("worker.txt").read_bytes()
assert b"\\n" not in worker and 1 <= len(worker) <= 32
body = deps and Path("input.bin").read_bytes() or b""
body = (body + b"P" * ((4096 - len(body) % 4096) % 4096)) or b"P" * 4096
envelope = b"RBL1" + len(worker).to_bytes(2, "big") + worker + body
Path("artifact.bin").write_bytes(envelope)
'''

BODY_FROM_WORKER = b'''
from pathlib import Path
body = Path("worker.txt").read_bytes() * 4096
worker = Path("worker.txt").read_bytes()
Path("artifact.bin").write_bytes(b"RBL1" + len(worker).to_bytes(2, "big") + worker + body)
'''

FAIL_AFTER_WRITE = (b'from pathlib import Path\n'
                    b'Path("artifact.bin").write_bytes(b"RBL1" + b"\\x00\\x00" + b"Z" * 4096)\n'
                    b'raise SystemExit(3)\n')

# Succeeds for the first worker, fails for the second one.
SECOND_FAILURE = (b'from pathlib import Path\n'
                  b'worker = Path("worker.txt").read_text()\n'
                  b'Path("artifact.bin").write_bytes(b"RBL1" + b"\\x00\\x00" + b"Z" * 4096)\n'
                  b'if worker == "beta-2":\n'
                  b'    raise SystemExit(4)\n')

PLAIN_OUTPUT = b'from pathlib import Path\nPath("artifact.bin").write_bytes(b"not an envelope")\n'


def digest(data):
    return hashlib.sha256(data).hexdigest()


def expected_body(source):
    body = source + b'P' * ((BLOCK_SIZE - len(source) % BLOCK_SIZE) % BLOCK_SIZE)
    return body or b'P' * BLOCK_SIZE


class PortablePublishTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.releases = Releases(self.tmp / 'releases.db')
        self.deps = b'locked-deps-one'
        self.workers = (('alpha-1', self.deps), ('beta-2', self.deps))

    def tearDown(self):
        self._tmp.cleanup()

    def test_same_body_different_worker_records_publishes(self):
        result = self.releases.publish_portable(
            ENVELOPE_BUILDER, LOCK_ONE.encode(), lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(result.status, 'published')
        self.assertEqual(result.revision, 1)
        self.assertEqual(len(result.digests), 2)
        self.assertNotEqual(*result.digests)  # raw envelopes differ via the record

        active = self.releases.active()
        body = expected_body(LOCK_ONE.encode())
        self.assertEqual(active, (1, digest(ENVELOPE_BUILDER), digest(LOCK_ONE.encode()),
                                  digest(body), body))

        manifest = self.releases.manifest()
        block_digests = tuple(digest(body[o:o + BLOCK_SIZE])
                              for o in range(0, len(body), BLOCK_SIZE))
        self.assertEqual(manifest, Manifest(1, LOCK_ONE, digest(body), block_digests))
        self.assertEqual(self.releases.block(1, block_digests[0]),
                         body[:BLOCK_SIZE])
        with self.assertRaises(KeyError):
            self.releases.block(2, block_digests[0])
        with self.assertRaises(KeyError):
            self.releases.block(1, digest(b'nobody-home'))

    def test_manifest_is_frozen_dataclass(self):
        self.releases.publish_portable(
            ENVELOPE_BUILDER, LOCK_ONE.encode(), lock_digest=LOCK_ONE, workers=self.workers)
        manifest = self.releases.manifest()
        with self.assertRaises(Exception):
            manifest.revision = 9

    def test_dependency_mismatch_rejected_and_old_release_untouched(self):
        first = self.releases.publish_portable(
            ENVELOPE_BUILDER, LOCK_ONE.encode(), lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(first.status, 'published')
        bad_workers = (('alpha-1', self.deps), ('beta-2', b'locked-deps-two'))
        result = self.releases.publish_portable(
            ENVELOPE_BUILDER, LOCK_ONE.encode(), lock_digest=LOCK_ONE, workers=bad_workers)
        self.assertEqual((result.status, result.digests), ('dependency mismatch', ()))
        self.assertEqual(self.releases.active()[0], 1)
        self.assertEqual(self.releases.manifest().revision, 1)

        # No prior release at all: nothing becomes active.
        fresh = Releases(self.tmp / 'fresh.db')
        self.assertEqual(fresh.publish_portable(
            ENVELOPE_BUILDER, LOCK_ONE.encode(), lock_digest=LOCK_ONE,
            workers=(('a', self.deps), ('b', b'other'))).status, 'dependency mismatch')
        self.assertIsNone(fresh.active())
        self.assertIsNone(fresh.manifest())

    def test_worker_subprocess_failure_leaves_active_untouched(self):
        self.releases.publish_portable(
            ENVELOPE_BUILDER, LOCK_ONE.encode(), lock_digest=LOCK_ONE, workers=self.workers)
        result = self.releases.publish_portable(
            FAIL_AFTER_WRITE, LOCK_ONE.encode(), lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(result.status, 'builder exit 3')
        self.assertEqual(result.digests, ())
        self.assertEqual(self.releases.active()[0], 1)
        self.assertEqual(self.releases.manifest().revision, 1)

    def test_second_worker_failure_keeps_first_envelope_digest(self):
        result = self.releases.publish_portable(
            SECOND_FAILURE, LOCK_ONE.encode(), lock_digest=LOCK_ONE,
            workers=(('alpha-1', self.deps), ('beta-2', self.deps)))
        self.assertEqual(result.status, 'builder exit 4')
        self.assertEqual(len(result.digests), 1)
        self.assertIsNone(self.releases.active())

    def test_different_bodies_rejected(self):
        result = self.releases.publish_portable(
            BODY_FROM_WORKER, b'src', lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(result.status, 'different artifacts')
        self.assertEqual(len(result.digests), 2)
        self.assertNotEqual(*result.digests)
        self.assertIsNone(self.releases.active())

    def test_invalid_envelope_variants(self):
        # Both workers produce a readable artifact.bin, so both raw digests are kept.
        result = self.releases.publish_portable(
            PLAIN_OUTPUT, b'src', lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(result.status, 'invalid envelope')
        self.assertEqual(len(result.digests), 2)
        self.assertEqual(result.digests[0], result.digests[1])

        long_record = (b'from pathlib import Path\n'
                       b'record = b"R" * 1025\n'
                       b'Path("artifact.bin").write_bytes(b"RBL1" + len(record).to_bytes(2, "big") '
                       b'+ record + b"B" * 4096)\n')
        result = self.releases.publish_portable(
            long_record, b'src', lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(result.status, 'invalid envelope')
        self.assertEqual(len(result.digests), 2)

        partial_block = (b'from pathlib import Path\n'
                         b'Path("artifact.bin").write_bytes(b"RBL1\\x00\\x00" + b"B" * 10)\n')
        result = self.releases.publish_portable(
            partial_block, b'src', lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(result.status, 'invalid envelope')
        self.assertEqual(len(result.digests), 2)

        empty_body = (b'from pathlib import Path\n'
                      b'Path("artifact.bin").write_bytes(b"RBL1\\x00\\x00")\n')
        result = self.releases.publish_portable(
            empty_body, b'src', lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(result.status, 'invalid envelope')
        self.assertEqual(len(result.digests), 2)

    def test_empty_record_and_max_size_record_are_accepted(self):
        empty_record = (b'from pathlib import Path\n'
                        b'Path("artifact.bin").write_bytes(b"RBL1\\x00\\x00" + b"B" * 4096)\n')
        result = self.releases.publish_portable(
            empty_record, b'src', lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(result.status, 'published')

        max_record = (b'from pathlib import Path\n'
                      b'record = b"R" * %d\n'
                      b'Path("artifact.bin").write_bytes(b"RBL1" + len(record).to_bytes(2, "big") '
                      b'+ record + b"B" * 4096)\n') % MAX_RECORD_BYTES
        result = self.releases.publish_portable(
            max_record, b'src', lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(result.status, 'published')

    def test_parameter_validation(self):
        kwargs = dict(lock_digest=LOCK_ONE, workers=self.workers)
        with self.assertRaises(ValueError):
            self.releases.publish_portable(b'x', b'src', lock_digest='ABC', workers=self.workers)
        with self.assertRaises(ValueError):
            self.releases.publish_portable(b'x', b'src', lock_digest=LOCK_ONE, workers=(self.workers[0],))
        with self.assertRaises(ValueError):
            self.releases.publish_portable(
                b'x', b'src', lock_digest=LOCK_ONE,
                workers=(('alpha-1', self.deps), ('alpha-1', self.deps)))
        for bad_name in ('', 'a' * 33, 'bad name', 'slash/x', 'under_score'):
            with self.assertRaises(ValueError):
                self.releases.publish_portable(
                    b'x', b'src', lock_digest=LOCK_ONE,
                    workers=(('alpha-1', self.deps), (bad_name, self.deps)))
        with self.assertRaises(ValueError):
            self.releases.publish_portable(
                b'x', b'src', lock_digest=LOCK_ONE,
                workers=(('alpha-1', 'not bytes'), ('beta-2', self.deps)))
        with self.assertRaises(ValueError):
            self.releases.publish_portable(
                b'x', b'src', lock_digest=LOCK_ONE,
                workers=(('alpha-1', b'x' * (1024 * 1024 + 1)), ('beta-2', self.deps)))
        with self.assertRaises(ValueError):
            self.releases.publish_portable(
                b'x' * (1024 * 1024 + 1), b'src', **kwargs)

    def test_strict_publish_withdraws_manifest_and_keeps_revision_sequence(self):
        first = self.releases.publish_portable(
            ENVELOPE_BUILDER, LOCK_ONE.encode(), lock_digest=LOCK_ONE, workers=self.workers)
        self.assertEqual(first.revision, 1)
        self.assertIsNotNone(self.releases.manifest())
        strict = self.releases.publish(b'from pathlib import Path\n'
                                       b'Path("artifact.bin").write_bytes(b"strict")\n', b'')
        self.assertEqual(strict.revision, 2)
        self.assertIsNone(self.releases.manifest())
        with self.assertRaises(KeyError):
            self.releases.block(1, digest(b'x'))
        again = self.releases.publish_portable(
            ENVELOPE_BUILDER, LOCK_TWO.encode(), lock_digest=LOCK_TWO,
            workers=(('alpha-1', b'locked-deps-two'), ('beta-2', b'locked-deps-two')))
        self.assertEqual(again.revision, 3)
        self.assertEqual(self.releases.manifest().revision, 3)
        self.assertEqual(self.releases.manifest().lock_digest, LOCK_TWO)

    def test_database_commit_failure_keeps_old_release(self):
        self.releases.publish_portable(
            ENVELOPE_BUILDER, LOCK_ONE.encode(), lock_digest=LOCK_ONE, workers=self.workers)
        blocker = sqlite3.connect(self.tmp / 'releases.db', timeout=0.1)
        blocker.execute('BEGIN IMMEDIATE')
        try:
            with self.assertRaises(sqlite3.OperationalError):
                self.releases.publish_portable(
                    ENVELOPE_BUILDER, LOCK_TWO.encode(), lock_digest=LOCK_TWO,
                    workers=(('alpha-1', b'locked-deps-two'), ('beta-2', b'locked-deps-two')))
        finally:
            blocker.rollback()
            blocker.close()
        self.assertEqual(self.releases.active()[0], 1)
        self.assertEqual(self.releases.manifest().lock_digest, LOCK_ONE)

    def test_database_reopens_with_manifest_and_blocks(self):
        self.releases.publish_portable(
            ENVELOPE_BUILDER, LOCK_ONE.encode(), lock_digest=LOCK_ONE, workers=self.workers)
        reopened = Releases(self.tmp / 'releases.db')
        self.assertEqual(reopened.manifest().lock_digest, LOCK_ONE)
        block_digest = reopened.manifest().blocks[0]
        self.assertEqual(reopened.block(1, block_digest),
                         expected_body(LOCK_ONE.encode())[:BLOCK_SIZE])


if __name__ == '__main__':
    unittest.main()
