import hashlib
import json
import sqlite3
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from installer import Installer, InstallError
from rebuild import BLOCK_SIZE, Manifest


def digest(data):
    return hashlib.sha256(data).hexdigest()


def block(byte):
    return bytes([byte]) * BLOCK_SIZE


A, B, C, D, E, F, G = (block(i) for i in range(7))
X, Y = block(7), block(8)
BLOCKS = {'A': A, 'B': B, 'C': C, 'D': D, 'E': E, 'F': F, 'G': G, 'X': X, 'Y': Y}
DIG = {name: digest(payload) for name, payload in BLOCKS.items()}
LOCK = hashlib.sha256(b'device-lock').hexdigest()
OTHER_LOCK = hashlib.sha256(b'other-lock').hexdigest()


def manifest_of(revision, names, lock=LOCK):
    digests = tuple(DIG[name] for name in names)
    body = b''.join(BLOCKS[name] for name in names)
    return Manifest(revision, lock, digest(body), digests), body


V1, V1_BODY = manifest_of(1, ['A', 'B', 'C', 'D', 'E', 'F', 'G'])
V2, V2_BODY = manifest_of(2, ['A', 'C', 'X', 'B', 'Y', 'X', 'G'])


def make_fetch(recorder=None, fail=None, serve=True):
    def fetch(revision, block_digest):
        if recorder is not None:
            recorder.append(block_digest)
        if fail is not None and block_digest == fail:
            raise OSError('link down')
        if not serve or block_digest not in DIG.values():
            raise KeyError(block_digest)
        return BLOCKS[[name for name, d in DIG.items() if d == block_digest][0]]
    return fetch


def digest_payloads(installer):
    with sqlite3.connect(installer.path) as db:
        return {row[0] for row in db.execute('SELECT digest FROM block')}


class FreshInstallTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_fresh_install_downloads_each_unique_block_once(self):
        installer = Installer(self.tmp / 'device.db')
        calls = []
        revision = installer.apply(V1, required_lock_digest=LOCK,
                                   max_download_bytes=7 * BLOCK_SIZE, fetch=make_fetch(calls))
        self.assertEqual(revision, 1)
        self.assertEqual(len(calls), 7)
        self.assertEqual(len(set(calls)), 7)
        current = installer.current()
        self.assertEqual(current, (1, LOCK, V1.digest, V1_BODY))
        self.assertEqual(installer.stored_payload_bytes(), 7 * BLOCK_SIZE)

        # Reopening the database in another connection keeps the version.
        again = Installer(self.tmp / 'device.db')
        self.assertEqual(again.current()[3], V1_BODY)
        # Same manifest again: zero downloads even with a failing link.
        self.assertEqual(again.apply(V1, required_lock_digest=LOCK, max_download_bytes=0,
                                     fetch=make_fetch(fail=DIG['A'])), 1)

    def test_budget_rejects_before_any_fetch(self):
        installer = Installer(self.tmp / 'device.db')
        calls = []
        with self.assertRaises(InstallError) as caught:
            installer.apply(V1, required_lock_digest=LOCK, max_download_bytes=6 * BLOCK_SIZE,
                            fetch=make_fetch(calls))
        self.assertEqual(caught.exception.code, 'budget')
        self.assertEqual(calls, [])
        self.assertIsNone(installer.current())
        self.assertEqual(installer.stored_payload_bytes(), 0)

    def test_discard_after_partial_fresh_download_frees_everything(self):
        installer = Installer(self.tmp / 'device.db')
        with self.assertRaises(InstallError) as caught:
            installer.apply(V1, required_lock_digest=LOCK,
                            max_download_bytes=7 * BLOCK_SIZE,
                            fetch=make_fetch(fail=DIG['C']))
        self.assertEqual(caught.exception.code, 'unavailable')
        # A and B were verified and committed before C failed.
        self.assertEqual(installer.stored_payload_bytes(), 2 * BLOCK_SIZE)
        installer.discard()
        self.assertEqual(installer.stored_payload_bytes(), 0)
        self.assertIsNone(Installer(self.tmp / 'device.db').current())


class UpgradeTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.db_path = self.tmp / 'device.db'
        self.installer = Installer(self.db_path)
        self.installer.apply(V1, required_lock_digest=LOCK,
                             max_download_bytes=7 * BLOCK_SIZE, fetch=make_fetch())

    def tearDown(self):
        self._tmp.cleanup()

    def test_upgrade_fetches_only_missing_unique_blocks(self):
        calls = []
        revision = self.installer.apply(
            V2, required_lock_digest=LOCK, max_download_bytes=2 * BLOCK_SIZE,
            fetch=make_fetch(calls))
        self.assertEqual(revision, 2)
        self.assertEqual(sorted(calls), sorted((DIG['X'], DIG['Y'])))
        self.assertEqual(self.installer.current(), (2, LOCK, V2.digest, V2_BODY))
        # X appears twice in the target but was fetched once; five unique blocks remain.
        self.assertEqual(self.installer.stored_payload_bytes(), 6 * BLOCK_SIZE)
        self.assertLessEqual(self.installer.stored_payload_bytes(), 7 * BLOCK_SIZE)

        # Same manifest again: zero downloads, even with no budget and a failing link.
        again = Installer(self.db_path)
        revision = again.apply(V2, required_lock_digest=LOCK, max_download_bytes=0,
                               fetch=make_fetch(fail=DIG['X']))
        self.assertEqual(revision, 2)

    def test_budget_of_one_block_blocks_upgrade_before_fetching(self):
        calls = []
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(V2, required_lock_digest=LOCK, max_download_bytes=BLOCK_SIZE,
                                 fetch=make_fetch(calls))
        self.assertEqual(caught.exception.code, 'budget')
        self.assertEqual(calls, [])
        self.assertEqual(self.installer.current()[0], 1)
        self.assertEqual(self.installer.stored_payload_bytes(), 7 * BLOCK_SIZE)

    def test_resume_after_hard_process_exit(self):
        # A separate process fetches X, then exits hard during the Y fetch.
        driver = self.tmp / 'crash_driver.py'
        driver.write_text(textwrap.dedent('''
            import json
            import os
            import sys
            sys.path.insert(0, %r)
            from installer import Installer
            from rebuild import BLOCK_SIZE, Manifest

            project = %r
            data = json.loads(open(os.path.join(project, 'fixture.json')).read())
            fetch_calls = []

            def fetch(revision, block_digest):
                fetch_calls.append(block_digest)
                if len(fetch_calls) == 2:
                    # An independent reader must still see the complete old version.
                    reader = Installer(data['db'])
                    current = reader.current()
                    with open(data['reader_out'], 'w') as stream:
                        json.dump([current[0], current[1], current[2], len(current[3])], stream)
                    os._exit(7)
                return bytes(data['payloads'][block_digest])

            installer = Installer(data['db'])
            manifest = Manifest(data['revision'], data['lock'], data['digest'],
                                tuple(data['blocks']))
            installer.apply(manifest, required_lock_digest=data['lock'],
                            max_download_bytes=2 * BLOCK_SIZE, fetch=fetch)
        ''' % (str(Path(__file__).resolve().parent), str(self.tmp))))
        payloads = {d: list(payload) for d, payload in
                    ((DIG[name], BLOCKS[name]) for name in ('A', 'B', 'C', 'D', 'E', 'F', 'G', 'X', 'Y'))}
        fixture = {'db': str(self.db_path), 'revision': V2.revision, 'lock': LOCK,
                   'digest': V2.digest, 'blocks': list(V2.blocks), 'payloads': payloads,
                   'reader_out': str(self.tmp / 'reader.json')}
        (self.tmp / 'fixture.json').write_text(json.dumps(fixture))
        child = subprocess.run([sys.executable, '-I', '-B', str(driver)],
                               stdin=subprocess.DEVNULL, capture_output=True)
        self.assertEqual(child.returncode, 7, child.stderr)

        reader_seen = json.loads((self.tmp / 'reader.json').read_text())
        self.assertEqual(reader_seen, [1, LOCK, V1.digest, len(V1_BODY)])

        resumed = Installer(self.db_path)
        self.assertEqual(resumed.current(), (1, LOCK, V1.digest, V1_BODY))
        # Old 7 blocks plus the single committed X block: 8 blocks, at most 12.
        self.assertLessEqual(resumed.stored_payload_bytes(), 12 * BLOCK_SIZE)
        self.assertEqual(resumed.stored_payload_bytes(), 8 * BLOCK_SIZE)

        # A one-block budget now succeeds: only Y remains; X is reused from disk.
        calls = []
        revision = resumed.apply(V2, required_lock_digest=LOCK, max_download_bytes=BLOCK_SIZE,
                                 fetch=make_fetch(calls))
        self.assertEqual(revision, 2)
        self.assertEqual(calls, [DIG['Y']])
        self.assertEqual(resumed.current(), (2, LOCK, V2.digest, V2_BODY))
        self.assertLessEqual(resumed.stored_payload_bytes(), 7 * BLOCK_SIZE)

    def test_ineligible_lock_causes_zero_fetches_and_keeps_old_version(self):
        calls = []
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(V2, required_lock_digest=OTHER_LOCK,
                                 max_download_bytes=2 * BLOCK_SIZE, fetch=make_fetch(calls))
        self.assertEqual(caught.exception.code, 'ineligible')
        self.assertEqual(calls, [])
        self.assertEqual(self.installer.current()[0], 1)

    def test_conflicts(self):
        downgrade, _ = manifest_of(1, ['A'])
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(downgrade, required_lock_digest=LOCK,
                                 max_download_bytes=10 * BLOCK_SIZE, fetch=make_fetch())
        self.assertEqual(caught.exception.code, 'conflict')

        # Same revision number as the installed one, but a different manifest identity.
        same_rev_other, _ = manifest_of(1, ['A', 'B'])
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(same_rev_other, required_lock_digest=LOCK,
                                 max_download_bytes=10 * BLOCK_SIZE, fetch=make_fetch())
        self.assertEqual(caught.exception.code, 'conflict')

        # A different target while an unfinished one is pending is a conflict.
        pending_target, _ = manifest_of(3, ['X', 'Y'])
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(pending_target, required_lock_digest=LOCK,
                                 max_download_bytes=2 * BLOCK_SIZE,
                                 fetch=make_fetch(fail=DIG['Y']))
        self.assertEqual(caught.exception.code, 'unavailable')
        other_pending, _ = manifest_of(3, ['X', 'G'])
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(other_pending, required_lock_digest=LOCK,
                                 max_download_bytes=10 * BLOCK_SIZE, fetch=make_fetch())
        self.assertEqual(caught.exception.code, 'conflict')
        self.assertEqual(self.installer.current()[0], 1)

    def test_unavailable_and_integrity_failures_are_recoverable(self):
        calls = []
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(V2, required_lock_digest=LOCK, max_download_bytes=2 * BLOCK_SIZE,
                                 fetch=make_fetch(calls, fail=DIG['X']))
        self.assertEqual(caught.exception.code, 'unavailable')
        self.assertEqual(calls, [DIG['X']])

        # KeyError from the caller's fetch maps to the same code.
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(V2, required_lock_digest=LOCK, max_download_bytes=2 * BLOCK_SIZE,
                                 fetch=make_fetch(serve=False))
        self.assertEqual(caught.exception.code, 'unavailable')

        # Bad bytes are rejected as integrity and never enter the reusable store.
        def bad_fetch(revision, block_digest):
            if block_digest == DIG['X']:
                return b'wrong-size'
            return make_fetch()(revision, block_digest)
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(V2, required_lock_digest=LOCK, max_download_bytes=2 * BLOCK_SIZE,
                                 fetch=bad_fetch)
        self.assertEqual(caught.exception.code, 'integrity')
        self.assertNotIn(DIG['X'], digest_payloads(self.installer))

        # Discard the unfinished target: no extra payload remains, old version still reads.
        self.installer.discard()
        self.installer.discard()  # repeatable
        self.assertEqual(self.installer.current(), (1, LOCK, V1.digest, V1_BODY))
        self.assertEqual(self.installer.stored_payload_bytes(), 7 * BLOCK_SIZE)

        # A fresh upgrade then succeeds normally.
        calls = []
        revision = self.installer.apply(V2, required_lock_digest=LOCK,
                                        max_download_bytes=2 * BLOCK_SIZE,
                                        fetch=make_fetch(calls))
        self.assertEqual(revision, 2)
        self.assertEqual(sorted(calls), sorted((DIG['X'], DIG['Y'])))

    def test_wrong_digest_bytes_are_integrity(self):
        def corrupt_fetch(revision, block_digest):
            payload = make_fetch()(revision, block_digest)
            if block_digest == DIG['Y']:
                return bytes([payload[0] ^ 0xFF]) + payload[1:]
            return payload
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(V2, required_lock_digest=LOCK, max_download_bytes=2 * BLOCK_SIZE,
                                 fetch=corrupt_fetch)
        self.assertEqual(caught.exception.code, 'integrity')
        self.assertEqual(self.installer.current()[0], 1)
        self.installer.discard()
        self.assertEqual(self.installer.stored_payload_bytes(), 7 * BLOCK_SIZE)

    def test_final_body_digest_mismatch_keeps_old_version(self):
        # Every individual block verifies, but the manifest claims a different body.
        lying = Manifest(V2.revision, V2.lock_digest, digest(b'not the real body'), V2.blocks)
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(lying, required_lock_digest=LOCK,
                                 max_download_bytes=2 * BLOCK_SIZE, fetch=make_fetch())
        self.assertEqual(caught.exception.code, 'integrity')
        self.assertEqual(self.installer.current(), (1, LOCK, V1.digest, V1_BODY))
        # Both target blocks were verified individually before the body check failed.
        self.assertEqual(self.installer.stored_payload_bytes(), 9 * BLOCK_SIZE)
        self.installer.discard()
        self.assertEqual(self.installer.stored_payload_bytes(), 7 * BLOCK_SIZE)
        self.assertEqual(self.installer.current(), (1, LOCK, V1.digest, V1_BODY))

    def test_partial_download_then_discard_restores_exact_old_footprint(self):
        with self.assertRaises(InstallError) as caught:
            self.installer.apply(V2, required_lock_digest=LOCK,
                                 max_download_bytes=2 * BLOCK_SIZE,
                                 fetch=make_fetch(fail=DIG['Y']))
        self.assertEqual(caught.exception.code, 'unavailable')
        # X was committed before the Y failure: 7 old blocks + 1 new block.
        self.assertEqual(self.installer.stored_payload_bytes(), 8 * BLOCK_SIZE)
        self.installer.discard()
        self.assertEqual(self.installer.stored_payload_bytes(), 7 * BLOCK_SIZE)
        self.assertEqual(self.installer.current(), (1, LOCK, V1.digest, V1_BODY))
        with sqlite3.connect(self.db_path) as db:
            self.assertIsNone(db.execute('SELECT revision FROM pending').fetchone())

    def test_duplicate_target_blocks_count_once_for_budget_and_bytes(self):
        dup, dup_body = manifest_of(2, ['X', 'X', 'Y'])
        calls = []
        installer = Installer(self.tmp / 'dup.db')
        with self.assertRaises(InstallError) as caught:
            installer.apply(dup, required_lock_digest=LOCK, max_download_bytes=BLOCK_SIZE,
                            fetch=make_fetch(calls))
        self.assertEqual(caught.exception.code, 'budget')
        self.assertEqual(calls, [])
        revision = installer.apply(dup, required_lock_digest=LOCK,
                                   max_download_bytes=2 * BLOCK_SIZE, fetch=make_fetch(calls))
        self.assertEqual(revision, 2)
        self.assertEqual(sorted(calls), sorted((DIG['X'], DIG['Y'])))
        self.assertEqual(installer.current()[3], dup_body)
        self.assertEqual(installer.stored_payload_bytes(), 2 * BLOCK_SIZE)


class ParameterValidationTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.installer = Installer(self.tmp / 'device.db')

    def tearDown(self):
        self._tmp.cleanup()

    def test_bad_manifests_and_arguments(self):
        good = Manifest(1, LOCK, digest(A), (DIG['A'],))
        with self.assertRaises(ValueError):
            self.installer.apply(('not', 'a manifest'), required_lock_digest=LOCK,
                                 max_download_bytes=BLOCK_SIZE, fetch=make_fetch())
        with self.assertRaises(ValueError):
            self.installer.apply(Manifest(0, LOCK, digest(A), (DIG['A'],)),
                                 required_lock_digest=LOCK,
                                 max_download_bytes=BLOCK_SIZE, fetch=make_fetch())
        with self.assertRaises(ValueError):
            self.installer.apply(Manifest(1, 'TOO-SHORT', digest(A), (DIG['A'],)),
                                 required_lock_digest=LOCK,
                                 max_download_bytes=BLOCK_SIZE, fetch=make_fetch())
        with self.assertRaises(ValueError):
            self.installer.apply(Manifest(1, LOCK, digest(A), ()),
                                 required_lock_digest=LOCK,
                                 max_download_bytes=BLOCK_SIZE, fetch=make_fetch())
        with self.assertRaises(ValueError):
            self.installer.apply(Manifest(1, LOCK, digest(A), tuple([DIG['A']] * 256)),
                                 required_lock_digest=LOCK,
                                 max_download_bytes=999 * BLOCK_SIZE, fetch=make_fetch())
        with self.assertRaises(ValueError):
            self.installer.apply(good, required_lock_digest='nope',
                                 max_download_bytes=BLOCK_SIZE, fetch=make_fetch())
        with self.assertRaises(ValueError):
            self.installer.apply(good, required_lock_digest=LOCK,
                                 max_download_bytes=-1, fetch=make_fetch())
        with self.assertRaises(ValueError):
            self.installer.apply(good, required_lock_digest=LOCK,
                                 max_download_bytes=BLOCK_SIZE, fetch='not callable')

    def test_discard_without_target_is_harmless_and_persistent(self):
        self.installer.discard()
        Installer(self.tmp / 'device.db').discard()
        self.assertIsNone(Installer(self.tmp / 'device.db').current())


if __name__ == '__main__':
    unittest.main()
