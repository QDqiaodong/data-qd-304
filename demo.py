from pathlib import Path
from tempfile import TemporaryDirectory

from rebuild import Releases


STABLE = b'from pathlib import Path\nPath("artifact.bin").write_bytes(Path("input.bin").read_bytes().upper())\n'
LOCATION_DEPENDENT = b'from pathlib import Path\nPath("artifact.bin").write_text(Path.cwd().name)\n'


def exercise(path):
    publisher = Releases(path)
    good = publisher.publish(STABLE, b'release one')
    rejected = publisher.publish(LOCATION_DEPENDENT, b'release two')
    return good, rejected, Releases(path).active()


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        good, rejected, active = exercise(Path(temp) / 'releases.db')
        assert good.status == 'published' and good.digests[0] == good.digests[1]
        assert rejected.status == 'different artifacts' and rejected.digests[0] != rejected.digests[1]
        assert active[0] == 1 and active[-1] == b'RELEASE ONE'
        print('identical_rebuilds=published path_dependent=blocked active_revision=1 payload=RELEASE_ONE')
