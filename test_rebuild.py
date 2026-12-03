import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import STABLE, exercise
from rebuild import Releases


class RebuildTests(unittest.TestCase):
    def test_nondeterministic_rebuild_cannot_replace_active_artifact(self):
        with TemporaryDirectory() as temp:
            good, rejected, active = exercise(Path(temp) / 'releases.db')
            digest = hashlib.sha256(b'RELEASE ONE').hexdigest()
            self.assertEqual((good.status, good.digests), ('published', (digest, digest)))
            self.assertEqual(rejected.status, 'different artifacts')
            self.assertNotEqual(*rejected.digests)
            self.assertEqual(active, (1, hashlib.sha256(STABLE).hexdigest(),
                                      hashlib.sha256(b'release one').hexdigest(), digest, b'RELEASE ONE'))

    def test_worker_failure_leaves_no_release_and_next_build_can_activate(self):
        with TemporaryDirectory() as temp:
            releases = Releases(Path(temp) / 'releases.db')
            command = b'from pathlib import Path\nPath("artifact.bin").write_bytes(b"partial")\nraise SystemExit(3)\n'
            self.assertEqual(releases.publish(command, b'').status, 'builder exit 3')
            self.assertIsNone(releases.active())
            self.assertEqual(releases.publish(STABLE, b'new').revision, 1)
