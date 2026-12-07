# capsid-isolate

The guest program that runs a project's scripts: JavaScript modules with `export default { fetch, scheduled }` handlers, each version in a V8 isolate of its own.
It runs inside an instance started with `capsid run --script-host`, loads the project's scripts through the guest API, and serves them on a published port and on the control port that `capsid script fetch` reaches.
