# Check the alpha as an independent operator

Use this checklist to test the candidate without relying on its implementation
history. The [candidate and checksum](../verification/alpha-native.md) identify the
exact archive. The first alpha still needs an operator other than its author to
install it and diagnose one failed launch.

## Install and run

Use a Linux x86-64 machine with KVM access and a running systemd user manager.
Follow [installation](installation.md) with the identified archive. The candidate
uses explicit diagnostic execution for trusted applications. Record its archive
hash, `cell version --json`, kernel version, and installation command.

Use the documented defaults or choose a private prefix, state directory, socket,
and service unit. Record any step missing from the instructions. For a shared
machine, choose a separate unit and private state instead of replacing another
installation.

Run a command and an HTTP application:

```sh
cell up
cell run --rm --egress none --memory-mib 128 --writable-mib 32 alpine:latest -- echo hello
cell run -d --name operator-web --egress none -p 8080:80 nginx:stable
cell ps
cell logs operator-web
cell exec -it operator-web -- sh
```

Exit the guest shell. Open `http://127.0.0.1:8080` on the execution host, then
stop, start, and remove the application:

```sh
cell stop operator-web
cell start operator-web
cell stop operator-web
cell rm operator-web
```

The automated acceptance pins image digests in
[the service example](../examples/alpha/web.toml) and
[the finite-job example](../examples/alpha/job.toml). Use those same digests when
reproducibility matters, and record the selected image reference in your report.

## Diagnose a failed launch

Use a known image with an intentionally missing application entrypoint:

```sh
cell run --name operator-failure --egress none \
	--memory-mib 128 --writable-mib 32 \
	--entrypoint /cell-intentionally-missing alpine:latest
cell inspect operator-failure
cell logs operator-failure
cell rm operator-failure
```

Record the exit status and diagnostic. Explain in your own words what failed,
which command showed the cause, and whether the next action was clear. A failed
image acquisition is a different case from an application that could not start.
If the registry is unavailable, record that result instead of counting it as the
intended failed-launch check.

## Report and clean up

Use [the removal guide](uninstall.md) to stop workloads and remove program files.
Keep or delete the private test state separately. Record cleanup and any resources
you could not remove.

Save a short report containing:

- Operator identity or handle and date.
- Archive hash, executable version, kernel, KVM access, and service manager.
- Installation command and any instruction corrections.
- Command and HTTP results, including the image references used.
- Failed-launch output, diagnosis, and suggested next action.
- Cleanup result and any remaining issues.

Do not count automated acceptance, another AI agent, or a reread of the docs as this
operator check. Persistent-volume qualification remains a separate deferred task.
