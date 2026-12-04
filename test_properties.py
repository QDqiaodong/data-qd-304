"""Randomized property checks for storage limits and crash-safe recovery."""
import hashlib
import random
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from installer import Installer, InstallError
from rebuild import BLOCK_SIZE, Manifest


def digest(data):
    return hashlib.sha256(data).hexdigest()


class Crash(OSError):
    """Raised by the fake fetch to simulate a process dying mid-download."""


class StorageAndRecoveryProperties(unittest.TestCase):
    def test_storage_never_exceeds_spec_limit_across_interruptions(self):
        rng = random.Random(20261204)
        with TemporaryDirectory() as tmp:
            db_path = Path(tmp) / 'device.db'
            pool = {name: bytes([value]) * BLOCK_SIZE
                    for value, name in enumerate('ABCDEFGHIJKL')}
            digests = {name: digest(payload) for name, payload in pool.items()}

            def server_fetch(revision, block_digest):
                for name, value in digests.items():
                    if value == block_digest:
                        return pool[name]
                raise KeyError(block_digest)

            def make_manifest(revision, names):
                body = b''.join(pool[name] for name in names)
                return Manifest(revision, 'a' * 64, digest(body),
                                tuple(digests[name] for name in names)), body

            installer = Installer(db_path)
            installed_blocks = None  # block digest list of the last complete version
            installed_body = None    # payload bytes of the last complete version

            def position_limit(old_blocks, target_names):
                # Spec: old body length plus 4096 per position that is new or
                # differs from the old version at the same position.
                if old_blocks is None:
                    return len(target_names) * BLOCK_SIZE
                limit = len(old_blocks) * BLOCK_SIZE
                target_digests = [digests[name] for name in target_names]
                for index, value in enumerate(target_digests):
                    if index >= len(old_blocks) or old_blocks[index] != value:
                        limit += BLOCK_SIZE
                return limit

            revision = 1
            for round_index in range(12):
                target_names = [rng.choice('ABCDEFGHIJKL')
                                for _ in range(rng.randint(3, 9))]
                manifest, expected_body = make_manifest(revision, target_names)
                limit = position_limit(installed_blocks, target_names)

                fail_at = rng.randint(1, max(1, len(set(target_names))))
                attempts = 0
                while True:
                    seen = []

                    def flaky_fetch(rev, block_digest, fail_at=fail_at):
                        seen.append(block_digest)
                        if len(seen) == fail_at:
                            raise Crash()
                        return server_fetch(rev, block_digest)

                    try:
                        installer.apply(manifest, required_lock_digest='a' * 64,
                                        max_download_bytes=255 * BLOCK_SIZE,
                                        fetch=flaky_fetch)
                        break
                    except InstallError as error:
                        self.assertEqual(error.code, 'unavailable')
                    attempts += 1
                    self.assertLess(attempts, 50)

                    # Reopen like a fresh process and check every recovery invariant.
                    installer = Installer(db_path)
                    stored = installer.stored_payload_bytes()
                    self.assertLessEqual(stored, limit,
                                         f'round {round_index} stored {stored} > limit {limit}')
                    if installed_blocks is not None:
                        current = installer.current()
                        self.assertIsNotNone(current)
                        self.assertEqual(current[3], installed_body)
                    # Each retry needs fewer fetches: verified blocks persist.
                    fail_at += 1

                current = installer.current()
                self.assertEqual(current[0], revision)
                self.assertEqual(current[3], expected_body)
                installed_blocks = list(manifest.blocks)
                installed_body = expected_body

                # After activation no more than the complete new body is retained.
                self.assertLessEqual(installer.stored_payload_bytes(),
                                     len(expected_body))
                # And it is exactly the unique blocks referenced by the target.
                self.assertEqual(installer.stored_payload_bytes(),
                                 len(set(manifest.blocks)) * BLOCK_SIZE)
                revision += 1

    def test_bad_block_is_never_reused_and_refetched_on_retry(self):
        rng = random.Random(7)
        with TemporaryDirectory() as tmp:
            installer = Installer(Path(tmp) / 'device.db')
            good = bytes([1]) * BLOCK_SIZE
            target = Manifest(1, 'a' * 64, digest(good), (digest(good),))
            calls = []

            def first_bad_then_good(revision, block_digest):
                calls.append(block_digest)
                if len(calls) == 1:
                    return b'x' * BLOCK_SIZE  # digest mismatch -> integrity
                return good

            with self.assertRaises(InstallError) as caught:
                installer.apply(target, required_lock_digest='a' * 64,
                                max_download_bytes=BLOCK_SIZE,
                                fetch=first_bad_then_good)
            self.assertEqual(caught.exception.code, 'integrity')
            self.assertEqual(installer.stored_payload_bytes(), 0)

            # Retry refetches because the corrupt bytes were never stored.
            installer = Installer(Path(tmp) / 'device.db')  # fresh process
            self.assertEqual(installer.apply(target, required_lock_digest='a' * 64,
                                             max_download_bytes=BLOCK_SIZE,
                                             fetch=first_bad_then_good), 1)
            self.assertEqual(len(calls), 2)
            self.assertEqual(installer.current()[3], good)

    def test_discard_returns_storage_to_installed_footprint(self):
        with TemporaryDirectory() as tmp:
            installer = Installer(Path(tmp) / 'device.db')
            first = bytes([1]) * BLOCK_SIZE
            second = bytes([2]) * BLOCK_SIZE
            base = Manifest(1, 'a' * 64, digest(first), (digest(first),))
            installer.apply(base, required_lock_digest='a' * 64,
                            max_download_bytes=BLOCK_SIZE,
                            fetch=lambda r, d: first)
            upgrade = Manifest(2, 'a' * 64, digest(second), (digest(second),))
            with self.assertRaises(InstallError):
                installer.apply(upgrade, required_lock_digest='a' * 64,
                                max_download_bytes=BLOCK_SIZE,
                                fetch=lambda r, d: (_ for _ in ()).throw(OSError('offline')))
            # The pending row exists but no new payload was downloaded.
            self.assertEqual(installer.stored_payload_bytes(), BLOCK_SIZE)
            self.assertEqual(installer.current()[0], 1)
            installer.discard()
            self.assertEqual(installer.stored_payload_bytes(), BLOCK_SIZE)
            self.assertEqual(installer.current()[3], first)


if __name__ == '__main__':
    unittest.main()
