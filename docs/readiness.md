# Application readiness

Configure an HTTP check when creating an instance:

```sh
cell run -d --name web -p 8080:80 --readiness-http 80:/health IMAGE
cell inspect web
cell ps
```

The check sends an HTTP GET to IPv4 loopback inside the guest. It does not need
public egress or a published health port. New published connections remain
blocked until the check succeeds. An HTTP response with status 200 through 299
succeeds. Redirects, connection failures, malformed or oversized response
headers, and timeouts fail. The monitor never follows redirects or retains
response bodies and headers.

`run -d` returns after process creation. It does not wait for application
readiness. Inspection distinguishes `observed.kind = "running"` from
`observed.application_ready = true`. With a configured check, `observed.readiness`
also reports `ready`, consecutive `successes` and `failures`, and `last_result`.
The last result can fail while readiness remains true until the failure
threshold is reached. `cell ps` displays `ready` after a successful check.

Without a configured check, publication follows process creation and
`application_ready` remains false. Successful launch does not invent a health
result. OCI image health-check commands are not imported automatically.

## Declarative services

Use the same check in a service definition:

```toml
name = "web"
kind = "service"
image = "example/web:1"
publish = ["8080:80"]

[readiness]
kind = "http"
port = 80
path = "/health"
interval_ms = 1000
timeout_ms = 500
success_threshold = 1
failure_threshold = 3
```

The CLI uses these timing and threshold defaults. TOML permits explicit values.
The interval is 100 through 60,000 milliseconds. The timeout is 50 through 5,000
milliseconds and cannot exceed the interval. Each threshold is 1 through 10.
Paths must be ASCII origin-form paths of at most 2,048 bytes, beginning with
one slash. Queries are allowed. Hosts, schemes, fragments, spaces, and control
characters are rejected before acquisition.

`cell deploy FILE` waits for configured readiness while the instance is running,
up to its five-minute operation deadline. `--detach` returns after declaration
acceptance. A terminal application outcome remains visible instead of causing
an implicit rerun. Equivalent reapply keeps the same revision, attempt, and
check configuration. Readiness settings are immutable launch input.

## Failure and recovery

Initially, readiness is false. One success enables new published connections
with the defaults. Three consecutive failures withdraw them. A later success
enables them again in the same VM. Counters are capped at their thresholds;
individual check results do not accumulate a history table or log stream.

The monitor runs in a separate guest thread with at most one check in flight.
One absolute deadline covers connect, request transmission, and receipt of
complete response headers. The limits are 8 KiB and 64 header fields. Slow responses cannot
extend the deadline by trickling bytes. Stale results and a lost monitor report
unavailable readiness.

Response parsing uses `httparse`, including its support for LF-terminated
headers from CGI applications. HTTP permits recipients to recognize LF line
terminators. See [HTTP message parsing](https://www.rfc-editor.org/rfc/rfc9112.html#section-2.2)
and [the parser API](https://docs.rs/httparse/1.10.1/httparse/struct.Response.html).

Readiness gates new forwarding handshakes. The node can still reserve and accept
the host TCP socket before readiness; an unready guest rejects forwarding, so
clients can receive a closed connection rather than an HTTP error response.
Existing streams continue after readiness is withdrawn. Stopping an ordinary
instance closes its listeners and existing streams. New declared services
retain their [service-owned listeners](service-publications.md) until
declaration removal; stopping the VM ends its connections.

Exec, copy, and logs remain available while an application is unready. Failed
checks do not stop the application or trigger automatic restart. The selected
[restart policy](restart.md) still responds to actual application outcomes.
The monitor and publication gate continue during controller outages. Retained
start keeps the check configuration and creates a fresh monitor in the new VM.

## File checks

For applications that publish a marker file:

```sh
cell run -d --name worker --readiness-file /tmp/ready IMAGE
```

The corresponding TOML section is:

```toml
[readiness]
kind = "file"
path = "/tmp/ready"
```

A regular file inside the application's filesystem establishes readiness.
Removing it withdraws readiness. Directories, missing files, and paths that
cannot be resolved within the guest application root do not succeed. File
checks have immediate transitions and no configurable thresholds. The marker
can survive retained start on the writable disk; the application must reset it
when it needs to signal a fresh initialization interval.

## Runtime compatibility

HTTP checks and publication controlled by a file check require a guest with
readiness capability 1. The daemon checks prepared-image metadata before VM
allocation and negotiates the actual guest capability before application
launch. Declaring a capability in a development manifest cannot make an older
guest implement it. Legacy file checks without publications remain supported.

Rebuild guest bundles and prepare images with the new runtime before configuring
these checks. An existing instance pins its runtime, so upgrading the daemon
alone does not add readiness gating to an already running old VM. Create a new
instance from an updated image to adopt the capability.

The CLI checks daemon capability before reading or transferring image input.
The controller schema prevents an older daemon from ignoring readiness intent.
Current versions are generated in [the protocol table](versions.md).
TLS, custom HTTP headers, arbitrary command checks, and health-driven restart
are separate work.
