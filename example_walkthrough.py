"""Minimal walk-through: dual-station portable publish -> budgeted, resumable install.

Run with:  python3 -B example_walkthrough.py
Only the Python standard library is used; all inputs are synthesized locally.
"""
import hashlib
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from installer import Installer, InstallError
from rebuild import BLOCK_SIZE, Releases


# A trusted builder: it reads the locked deps and writes an RBL1 envelope.
# The deployment body depends only on input.bin, so both stations agree; the
# station name only enters the worker record and may differ between envelopes.
BUILDER = b'''
from pathlib import Path
deps = Path("deps.bin").read_bytes()
worker = Path("worker.txt").read_bytes()
body = Path("input.bin").read_bytes()
body += b"P" * ((-len(body)) % 4096) or b""
if not body:
    body = b"P" * 4096
Path("artifact.bin").write_bytes(b"RBL1" + len(worker).to_bytes(2, "big") + worker + body)
'''


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def main():
    with TemporaryDirectory() as folder:
        root = Path(folder)
        releases = Releases(root / 'releases.db')
        installer = Installer(root / 'device.db')

        # --- 1. Operator pins the exact locked dependency bytes. ----------
        locked_deps = b'locked-dependency-bundle-v1'
        lock_digest = sha256(locked_deps)

        # --- 2. Two stations rebuild from the same lock in separate dirs. -
        result = releases.publish_portable(
            BUILDER, b'hello device',
            lock_digest=lock_digest,
            workers=(('station-a', locked_deps), ('station-b', locked_deps)))
        assert result.status == 'published', result.status
        print(f'published revision {result.revision}; raw envelope digests '
              f'{"differ (records only)" if result.digests[0] != result.digests[1] else "match"}')

        manifest = releases.manifest()
        print(f'manifest: revision={manifest.revision} blocks={len(manifest.blocks)} '
              f'lock={lock_digest[:12]}...')

        # --- 3. The device-side fetch callback: each call bills one block. -
        billed = []

        def fetch(revision, block_digest):
            billed.append(block_digest)
            return releases.block(revision, block_digest)

        # --- 4. A wrong lock policy is rejected before any block is billed.
        try:
            installer.apply(manifest, required_lock_digest=sha256(b'some-other-lock'),
                            max_download_bytes=255 * BLOCK_SIZE, fetch=fetch)
        except InstallError as error:
            print(f'dependency policy refusal: {error.code} '
                  f'(fetch calls so far: {len(billed)})')

        # --- 5. A too-small budget is also rejected with zero fetches. ----
        try:
            installer.apply(manifest, required_lock_digest=lock_digest,
                            max_download_bytes=BLOCK_SIZE - 1, fetch=fetch)
        except InstallError as error:
            print(f'budget refusal: {error.code} (fetch calls so far: {len(billed)})')

        # --- 6. Flaky link: the first attempt dies, progress still counts.
        attempts = {'n': 0}

        def flaky_fetch(revision, block_digest):
            attempts['n'] += 1
            if attempts['n'] == 1:
                raise OSError('link dropped')          # caller network failure
            return fetch(revision, block_digest)

        try:
            installer.apply(manifest, required_lock_digest=lock_digest,
                            max_download_bytes=255 * BLOCK_SIZE, fetch=flaky_fetch)
        except InstallError as error:
            print(f'fetch failure surfaced as: {error.code}; retrying...')

        # Reopening the installer simulates a fresh process after a crash.
        installer = Installer(root / 'device.db')
        revision = installer.apply(manifest, required_lock_digest=lock_digest,
                                   max_download_bytes=255 * BLOCK_SIZE, fetch=fetch)
        current = installer.current()
        print(f'installed revision {revision}; payload={current[3]!r}; '
              f'billed blocks={len(billed)}; stored={installer.stored_payload_bytes()} bytes')

        # --- 7. Re-applying the identical manifest costs zero blocks. -----
        before = len(billed)
        installer.apply(manifest, required_lock_digest=lock_digest,
                        max_download_bytes=0, fetch=fetch)
        print(f'identical-manifest retry billed {len(billed) - before} additional blocks')

        # --- 8. discard() only ever removes unfinished targets. -----------
        installer.discard()  # nothing pending: the installed version survives
        assert installer.current()[0] == revision
        print('discard() with no pending target left the installed version readable')


if __name__ == '__main__':
    main()
