"""End-to-end checks chaining portable publication into device installation."""
import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from installer import Installer, InstallError
from rebuild import BLOCK_SIZE, Manifest, Releases


# Deterministic envelope builder: the body is derived from input.bin so both
# workers agree, while worker.txt only changes the 1024-byte worker record.
BUILDER = b'''
from pathlib import Path
worker = Path("worker.txt").read_bytes()
body = Path("input.bin").read_bytes()
pad = (-len(body)) % 4096
body = body + b"P" * pad if pad else body
body = body or b"P" * 4096
Path("artifact.bin").write_bytes(b"RBL1" + len(worker).to_bytes(2, "big") + worker + body)
'''

STRICT_BUILDER = (b'from pathlib import Path\n'
                  b'Path("artifact.bin").write_bytes(b"strict legacy bytes")\n')


def digest(data):
    return hashlib.sha256(data).hexdigest()


def body_of(source):
    pad = (-len(source)) % BLOCK_SIZE
    return source + b'P' * pad if pad else source


class PublishThenInstallTests(unittest.TestCase):
    def setUp(self):
        self._tmp = TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.releases = Releases(self.tmp / 'releases.db')
        self.device = Installer(self.tmp / 'device.db')

    def tearDown(self):
        self._tmp.cleanup()

    def test_full_chain_lock_change_blocks_device_until_operator_allows_it(self):
        deps_a = b'lock-alpha-deps'
        deps_b = b'lock-bravo-deps'
        first = self.releases.publish_portable(
            BUILDER, b'revision-one-source', lock_digest=digest(deps_a),
            workers=(('station-one', deps_a), ('station-two', deps_a)))
        self.assertEqual(first.revision, 1)
        manifest_one = self.releases.manifest()
        self.assertEqual(manifest_one.lock_digest, digest(deps_a))

        # The release server itself answers block fetches for the device.
        def server_fetch(revision, block_digest):
            return self.releases.block(revision, block_digest)

        revision = self.device.apply(
            manifest_one, required_lock_digest=digest(deps_a),
            max_download_bytes=255 * BLOCK_SIZE, fetch=server_fetch)
        self.assertEqual(revision, 1)
        self.assertEqual(self.device.current()[3], body_of(b'revision-one-source'))

        # A second release built from different locked dependency bytes.
        second = self.releases.publish_portable(
            BUILDER, b'revision-two-source', lock_digest=digest(deps_b),
            workers=(('station-one', deps_b), ('station-two', deps_b)))
        self.assertEqual(second.revision, 2)
        manifest_two = self.releases.manifest()

        calls = []

        def counting_fetch(revision, block_digest):
            calls.append((revision, block_digest))
            return server_fetch(revision, block_digest)

        # Device policy still pins the old lock: rejected before any fetch,
        # and the previously installed version remains fully readable.
        with self.assertRaises(InstallError) as caught:
            self.device.apply(manifest_two, required_lock_digest=digest(deps_a),
                              max_download_bytes=255 * BLOCK_SIZE, fetch=counting_fetch)
        self.assertEqual(caught.exception.code, 'ineligible')
        self.assertEqual(calls, [])
        self.assertEqual(self.device.current()[0], 1)
        self.assertEqual(self.device.current()[3], body_of(b'revision-one-source'))

        # Once the operator independently pins the new lock, installation proceeds.
        revision = self.device.apply(
            manifest_two, required_lock_digest=digest(deps_b),
            max_download_bytes=255 * BLOCK_SIZE, fetch=counting_fetch)
        self.assertEqual(revision, 2)
        self.assertEqual(self.device.current(),
                         (2, digest(deps_b), manifest_two.digest, body_of(b'revision-two-source')))
        self.assertTrue(calls)  # at least the genuinely new block was fetched

    def test_server_block_lookup_failures_surface_as_unavailable(self):
        deps = b'lock-alpha-deps'
        self.releases.publish_portable(
            BUILDER, b'revision-one-source', lock_digest=digest(deps),
            workers=(('station-one', deps), ('station-two', deps)))
        manifest = self.releases.manifest()

        def missing_fetch(revision, block_digest):
            raise KeyError(block_digest)

        with self.assertRaises(InstallError) as caught:
            self.device.apply(manifest, required_lock_digest=digest(deps),
                              max_download_bytes=255 * BLOCK_SIZE, fetch=missing_fetch)
        self.assertEqual(caught.exception.code, 'unavailable')
        self.assertIsNone(self.device.current())

    def test_strict_release_withdraws_manifest_seen_by_devices(self):
        deps = b'lock-alpha-deps'
        portable = self.releases.publish_portable(
            BUILDER, b'revision-one-source', lock_digest=digest(deps),
            workers=(('station-one', deps), ('station-two', deps)))
        self.assertEqual(portable.revision, 1)
        self.assertIsNotNone(self.releases.manifest())

        strict = self.releases.publish(STRICT_BUILDER, b'')
        self.assertEqual(strict.revision, 2)
        self.assertIsNone(Releases(self.tmp / 'releases.db').manifest())
        active = self.releases.active()
        self.assertEqual(active[-1], b'strict legacy bytes')
        with self.assertRaises(KeyError):
            self.releases.block(2, digest(b'anything'))

    def test_repeated_blocks_are_served_once_over_the_real_link(self):
        source = b'shared'
        deps = b'lock-alpha-deps'
        self.releases.publish_portable(
            BUILDER, source, lock_digest=digest(deps),
            workers=(('station-one', deps), ('station-two', deps)))
        server_manifest = self.releases.manifest()
        # Build a target that repeats the single available block three times.
        only_block = server_manifest.blocks[0]
        repeated_body = b''.join(self.releases.block(1, only_block) for _ in range(3))
        repeated = Manifest(1, server_manifest.lock_digest, digest(repeated_body),
                            (only_block, only_block, only_block))

        calls = []

        def counting_fetch(revision, block_digest):
            calls.append(block_digest)
            return self.releases.block(revision, block_digest)

        revision = self.device.apply(
            repeated, required_lock_digest=digest(deps),
            max_download_bytes=BLOCK_SIZE, fetch=counting_fetch)
        self.assertEqual(revision, 1)
        self.assertEqual(calls, [only_block])  # billed once despite three positions
        self.assertEqual(self.device.current()[3], repeated_body)
        self.assertEqual(self.device.stored_payload_bytes(), BLOCK_SIZE)


if __name__ == '__main__':
    unittest.main()
