# Remove a local installation

Use the socket and service recorded in `installation.json` under your installation
prefix. The default user installation has its prefix at `~/.local/lib/cell`, state
at `~/.cell`, and a user unit named `cell.service`.

## Stop workloads and remove program files

Select local execution before issuing workload commands:

```sh
cell context use local
cell workload ls
cell ps
```

Remove each declared service or job you no longer need with
`cell workload rm NAME`. Stop each remaining ordinary instance with `cell stop
NAME`. Use `cell rm NAME` to remove its private files. Named volumes remain until
an explicit `cell volume rm NAME`.

Stop application work before removing executables. Stopping only the controller
service deliberately leaves supervised VMs alive. A later controller can recover
them. It does not establish that the installation's resources are unused.

After the workloads have stopped, disable the service. For the default permanent
user installation:

```sh
systemctl --user disable --now cell.service
systemctl --user daemon-reload
rm -rf "$HOME/.local/lib/cell"
```

For an installation created with `--runtime`, add `--runtime` to the disable
command. For a custom prefix or unit, substitute the recorded values. Remove any
shell PATH entry you added for that prefix.

## Keep or remove workload data

Removing the installation prefix leaves `~/.cell` intact. It contains workload
state, retained private files, named volumes, and cached images. Keep that directory
when reinstalling or restoring the node. Read [backup and restoration](backup.md)
for consistent backups and external key handling.

To discard the default node's data permanently, stop its workloads and controller,
then remove its state separately:

```sh
rm -rf "$HOME/.cell"
```

SSH contexts live in the CLI's configuration directory and survive either step.
Remove an unused inactive context with `cell context rm NAME`. External encryption
keys are separate files and are never removed with the installation prefix or
node state.
