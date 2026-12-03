# Artifact activation after matching rebuilds

`Releases.publish(builder, source)` runs the same trusted Python builder twice in separate temporary working directories with identical `input.bin` bytes. The builder must write `artifact.bin`. Publication compares the actual bytes and atomically installs a new active revision in SQLite only if both processes succeed and the outputs match. `active()` returns the revision, builder digest, source digest, artifact digest and artifact bytes. A failed build or different bytes leaves the previous release active.

Builders run on one host with the same inherited process environment. Separate directories exercise location-dependent output but offer no filesystem or network sandbox. Use trusted, self-contained builders. The direct subprocess limit is five seconds per build, and accepted inputs and outputs are each capped at 1 MiB. Revision order follows successful commit order. Only the active release is retained.

## Run locally

Python 3.9+ and the standard library. The demo uses synthetic build inputs and two included builder snippets.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
identical_rebuilds=published path_dependent=blocked active_revision=1 payload=RELEASE_ONE
```
