# capsid-isolate

The guest program that runs a project's scripts: JavaScript modules with `export default { fetch, scheduled }` handlers, each version in a V8 isolate of its own.
It runs in the replicas of the script host that the leader keeps for each project with scripts, from the image `capsid-isolate.oci.tar` in the guest assets.
It loads the project's scripts through the guest API and serves them on the control port, where edges, `capsid script fetch`, and workers send requests that name their script in `x-capsid-script`.
A class that the main module exports backs a durable class: each key is an object in the isolate of its script's version, with a SQLite database under `--data-dir` (by default `/var/lib/capsid-isolate`) whose commits go to the worker through the guest API before the object's responses leave.
