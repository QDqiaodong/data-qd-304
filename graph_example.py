"""Minimal runnable example for the target-pruned build graph.

Run with:  python3 -B graph_example.py
Only the Python 3.9+ standard library and the local build_graph module are
used; every builder is a small trusted snippet that writes a whole number of
4096-byte blocks.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from build_graph import Stage, build  # noqa: E402

PREPARE_BUILDER = (
    b'from pathlib import Path\n'
    b"seed = Path('input.bin').read_bytes()\n"
    b"payload = b'prepare:' + seed\n"
    b"Path('artifact.bin').write_bytes(payload + b'p' * (2 * 4096 - len(payload)))\n"
)

PACK_BUILDER = (
    b'import json\n'
    b'from pathlib import Path\n'
    b"deps = json.loads(Path('deps.json').read_text(encoding='utf-8'))\n"
    b"upstream = Path('deps', deps[0] + '.bin').read_bytes()\n"
    b"payload = b'pack:' + upstream[:24]\n"
    b"Path('artifact.bin').write_bytes(payload + b'k' * (4096 - len(payload)))\n"
)

# Writes the right size but exits non-zero: the caller sees 'builder exit 2'.
FAILING_PACK_BUILDER = (
    b'from pathlib import Path\n'
    b"Path('artifact.bin').write_bytes(b'x' * 4096)\n"
    b'raise SystemExit(2)\n'
)


def main():
    stages = {
        'prepare': Stage(PREPARE_BUILDER, b'hello', (), blocks=2, replayable=False),
        'pack': Stage(PACK_BUILDER, b'pack-source', ('prepare',),
                      blocks=1, replayable=False),
    }

    # Generous quota: prepare (2 blocks) and pack (1) coexist at the pack
    # start, peak is 3 blocks; both stages start exactly once.
    result = build(stages, ('pack',), scratch_blocks=4, max_starts=4)
    if result.status != 'built':
        raise SystemExit('expected built, got %s' % result.status)
    pack_bytes = result.outputs[0][1]
    assert result.outputs[0][0] == 'pack'
    assert pack_bytes.startswith(b'pack:prepare:hello')
    print('built package bytes=%d peak_blocks=%d events=%s'
          % (len(pack_bytes), result.peak_blocks, result.events))

    # Quota too tight for any schedule: build() returns 'budget' with empty
    # events and zero starts instead of executing anything. The caller can
    # raise scratch_blocks / max_starts, drop unrelated retained artifacts via
    # a replan, or supply a matching BuildQueue candidate.
    tight = build(stages, ('pack',), scratch_blocks=2, max_starts=4)
    assert tight.status == 'budget'
    assert tight.outputs == () and tight.events == () and tight.peak_blocks == 0
    print('tight quota -> status=%s (no script started)' % tight.status)

    # A runtime script failure is reported as the status string; outputs are
    # empty and events/peak show the actions (and quota reservations) that
    # actually happened before the abort.
    broken = dict(stages)
    broken['pack'] = Stage(FAILING_PACK_BUILDER, b'pack-source', ('prepare',),
                           blocks=1, replayable=False)
    failed = build(broken, ('pack',), scratch_blocks=4, max_starts=4)
    assert failed.status == 'builder exit 2', failed.status
    assert failed.outputs == ()
    print('failing pack -> status=%s events=%s peak_blocks=%d'
          % (failed.status, failed.events, failed.peak_blocks))

    print('graph_example ok')


if __name__ == '__main__':
    main()
