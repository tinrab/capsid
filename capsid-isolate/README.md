# capsid-isolate

The guest program that runs a project's scripts: JavaScript modules with `export default { fetch, scheduled }` handlers, each version in a V8 isolate of its own.
It runs inside an instance started with `capsid run --script-host`, loads the project's scripts through the guest API, and serves them on a published port and on the control port that `capsid script fetch` reaches.
A class that the main module exports backs a durable class: each key is an object in the isolate of its script's version, with a SQLite database under `--data-dir` (by default `/var/lib/capsid-isolate`) whose commits go to the worker through the guest API before the object's responses leave.
