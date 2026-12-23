"""A job and a service under pinned egress policies, through retries, updates, and a
rollback, which every other case of enrolled or faulty nodes builds on."""

import json
import secrets
import uuid

from acceptance_arguments import LAYOUT
from manifest import write_manifest
from registry_fixture import RegistryFixture
from restricted_lab import Lab, broker_route, page_policy, reference

SERVICE = "restricted-service"

FETCH = (
    "set -e; mkdir -p /state; "
    "/bin/busybox wget -Y on -O /state/page http://page.fixture.test/; "
    '/bin/busybox wget -Y off -O /state/stream --post-data=fixture "$CAPSID_BROKER_URL/api/v1/stream"; '
    "cat /state/page /state/stream > /state/result; "
    'echo "$CAPSID_FIXTURE_VERSION" >> /state/result; '
)

# The first attempt fails once it is told to, and the second one passes.
JOB = (
    "set -e; mkdir -p /state; n=0; if [ -e /state/count ]; then n=$(cat /state/count); fi; "
    'n=$((n+1)); echo "$n" > /state/count; '
    + FETCH
    + 'if [ "$n" = 1 ]; then echo FIRST-READY; '
    "while [ ! -e /state/release ]; do sleep 1; done; exit 7; fi; "
    'echo "attempt-$n" >> /state/result; echo RETRIED'
)

# While the service runs it opens a stream that hangs whenever `/state/stall-request`
# appears, and writes how it ended to `/state/stall-status`. With `/state/partition-probe`
# it then tries the page each second, until `/state/partition-stop`.
SERVICE_PROGRAM = FETCH + (
    "touch /state/ready; while :; do "
    "if [ -e /state/stall-request ]; then rm /state/stall-request; "
    'if /bin/busybox wget -Y off -O /state/stalled --post-data=fixture "$CAPSID_BROKER_URL/live/v1/stall"; '
    "then echo 0 > /state/stall-status; else echo $? > /state/stall-status; fi; "
    "if [ -e /state/partition-probe ]; then n=0; "
    "while [ ! -e /state/partition-stop ] && [ $n -lt 120 ]; do "
    "if /bin/busybox wget -T 2 -Y on -O /state/outage-page http://page.fixture.test/; "
    "then rc=0; else rc=$?; fi; "
    'echo "$(/bin/busybox date +%s) $rc" >> /state/outage-probes; '
    "n=$((n+1)); sleep 1; done; rm -f /state/partition-probe; fi; "
    "fi; sleep 1; done"
)


class Workloads(Lab):
    """A lab whose sandboxes are workloads, from an image in a registry.

    `service` is the running instance of the service, `policy` the reference that it
    was deployed with, and `grants` the egress grants of every attempt so far.
    """

    def __init__(self, report, upstream, daemon_args=(), **options):
        self.registry = RegistryFixture(LAYOUT)
        report.defer(self.registry.close)
        daemon_args = (
            *("--registry-http-loopback", self.registry.authority),
            *daemon_args,
        )
        super().__init__(report, upstream, daemon_args=daemon_args, **options)
        self.grants = []
        self.service = self.policy = None

    def definition(
        self,
        name,
        kind,
        program,
        version="v1",
        timeout_ms=60000,
        cpu=1,
        egress="none",
        publish=(),
    ):
        spec = {
            "name": name,
            "kind": kind,
            "image": f"{self.registry.authority}/test/app:latest",
            "entrypoint": "/bin/sh",
            "argv": ["-c", program],
            "user": "0:0",
            "egress": egress,
            "published_ports": publish,
            "resources": {"vcpus": cpu, "memory_mib": 512, "writable_mib": 128},
            "environment": {"CAPSID_FIXTURE_VERSION": version},
        }
        if kind == "job":
            spec["job"] = {
                "retry": "on_failure",
                "max_attempts": 2,
                "backoff_ms": 100,
                "timeout_ms": timeout_ms,
            }
        else:
            spec["readiness"] = {"kind": "file", "path": "/state/ready"}
            spec["update"] = {
                "strategy": "rolling",
                "ready_timeout_ms": 60000,
                "drain_timeout_ms": 100,
            }
        return write_manifest(self.root, spec)

    def deploy(self, path, policy=None, request=None):
        """Deploy a definition under an egress policy, by default the service's, or
        under none with `policy=()`."""
        policy = self.policy if policy is None else policy
        return self.session.json(
            *("deploy", path, *(("--egress-policy", policy) if policy else ())),
            *("--request-id", request or str(uuid.uuid4()), "--detach"),
        )

    def inspect(self, name):
        return self.session.json("workload", "inspect", name)

    def remove(self, name):
        """Remove a workload if it exists."""
        for workload in self.session.json("workload", "ls"):
            if workload["name"] == name:
                self.session.command("workload", "rm", workload["id"])

    def ready_instance(self, name):
        """The instance of a service, once it is ready."""

        def ready():
            instance = self.inspect(name).get("instance")
            settled = instance and instance["observed"].get("application_ready")
            return instance if settled else None

        return self.session.wait(ready, timeout=120)

    def details(self, instance):
        """The egress grant of an instance's own attempt, with its open operations."""
        value = self.session.json("egress", "status", instance["id"])
        assert value["grant"]["scope"]["attempt"] == instance["attempt"], value
        return value

    def shell(self, instance, program):
        return self.session.command(
            "exec", instance["id"], "--", "/bin/sh", "-c", program
        )

    def attempt_shell(self, instance, program, timeout=15):
        """The finished command of a program that may fail in an instance."""
        return self.session.execute(
            *("exec", instance["id"], "--", "/bin/sh", "-c", program),
            expected=None,
            timeout=timeout,
        )

    def result(self, instance, name):
        """What an instance's program fetched, copied out of it."""
        destination = self.directory / f"{name}-result"
        self.session.command("cp", f"{instance['id']}:/state/result", destination)
        content = destination.read_text()
        for part in ("allowed-page\n", "data: first\n\n", "data: second\n\n"):
            assert part in content, content
        return content

    def ready_service(self, prior=None):
        """The service's instance, once it is another than `prior` and settled."""
        value = self.inspect(SERVICE)
        instance = value.get("instance")
        settled = all(
            replica.get("rollout") is None
            or replica["rollout"]["phase"]["kind"] == "succeeded"
            for replica in value["workload"]["replicas"]
        )
        if (
            settled
            and instance
            and instance["observed"].get("application_ready")
            and (prior is None or instance["attempt"] != prior["attempt"])
        ):
            return value
        return None

    def wait_service(self, prior):
        """Wait for an instance that replaces `prior`, and keep it as the service."""
        value = self.session.wait(lambda: self.ready_service(prior), timeout=120)
        self.service = value["instance"]
        self.grants.append(self.details(self.service)["grant"]["id"])
        return value

    def redeploy_service(self, version, policy=None):
        """Replace the service's instance, and return the service."""
        prior = self.service
        self.deploy(
            self.definition(SERVICE, "service", SERVICE_PROGRAM, version), policy
        )
        return self.wait_service(prior)

    def start_service(self):
        """Start the service's stopped instance again."""
        self.session.command("start", self.service["id"], timeout=60)
        return self.wait_service(self.service)

    def processes(self, instance):
        """The processes of an instance's attempt: its helpers, then its VMM."""
        network, status = (
            self.attempt(instance, "network"),
            self.attempt(instance, "status"),
        )
        keys = ("supervisor", "proxy", "dns", "gateway")
        helpers = [network[key] for key in keys if network.get(key)]
        return [*helpers, status["runtime"]["process"]]

    def ended_grant(self, grant):
        """Wait until a grant is revoked without an open operation, and return it."""

        def ended():
            value = self.session.json("egress", "grant", grant, "--details")
            revoked = value["grant"]["state"]["kind"] == "revoked"
            return value["grant"] if revoked and not value["open_operations"] else None

        return self.session.wait(ended, timeout=20)

    def open_stall(self):
        """Have the service open a stream that hangs, and return its grant and the
        open operation."""
        self.upstream.expect_stall()
        count = self.upstream.requests()
        self.shell(self.service, "echo request > /state/stall-request")
        self.session.wait(self.upstream.stalled, timeout=8)
        status = self.details(self.service)
        [operation] = status["open_operations"]
        assert operation["state"]["kind"] == "dispatched", operation
        assert operation["target"]["route"] == "live", operation
        assert self.upstream.requests() == count + 1
        return status, operation

    def uncertain(self, grant, operation):
        """The record of `operation` after its outcome stayed unknown."""
        page = self.session.json("egress", "operations", grant, "--state", "uncertain")
        return next(
            (each for each in page["operations"] if each["id"] == operation["id"]), None
        )

    def post(self, instance):
        """Send one request through the broker route."""
        self.shell(
            instance,
            "/bin/busybox wget -T 3 -Y off -O /state/post --post-data=fixture "
            '"$CAPSID_BROKER_URL/api/v1/stream"',
        )

    def reaches_page(self, instance):
        program = (
            "/bin/busybox wget -T 3 -Y on -O /state/again http://page.fixture.test/"
        )
        return self.attempt_shell(instance, program).returncode == 0


def run(lab, *parts, before=None):
    """Run the workloads, with `before` ahead of them and `parts` in turn while the
    service runs."""
    session, upstream, check = lab.session, lab.upstream, lab.report.check
    token, rotated = upstream.token, secrets.token_hex(24)
    if before:
        before(lab)
    upstream.continue_streams()

    secret = session.json("secret", "put", "mock-api", input=token)["reference"]
    route = broker_route(secret, "/v1/stream")
    first_route = lab.publish("workload-api", route)
    live = lab.publish("workload-live", broker_route(secret, "/v1/stall"))
    first_policy = lab.publish(
        "workload-policy", page_policy({"api": first_route, "live": live})
    )
    lab.policy = reference(first_policy)

    def pinned(instance, policy, route, secret):
        """Check what an instance's grant is pinned to, and return the grant."""
        value = lab.details(instance)
        assert value["grant"]["policy"] == policy, value
        assert value["brokers"]["api"]["reference"] == route, value
        assert value["brokers"]["api"]["route"]["secret"] == secret, value
        assert not any(each in json.dumps(value) for each in (token, rotated)), value
        return value["grant"]

    lab.deploy(lab.definition("restricted-job", "job", JOB))

    def first_attempt():
        instance = lab.inspect("restricted-job").get("instance")
        if instance and instance["observed"]["kind"] == "running":
            logs = session.execute("logs", instance["id"], expected=None, timeout=10)
            return instance if "FIRST-READY" in logs.stdout else None
        return None

    first = session.wait(first_attempt, timeout=120)
    session.wait(lambda: not lab.details(first)["open_operations"])
    first_grant = pinned(first, first_policy, first_route, secret)
    assert first_grant["usage"]["requests"] == 2, first_grant

    rotated_secret = session.json(
        *("secret", "put", "mock-api", "--expect", reference(secret)), input=rotated
    )["reference"]
    route["spec"]["secret"] = rotated_secret
    second_route = lab.publish("workload-api", route, first_route)
    policy = page_policy({"api": second_route, "live": live})
    second_policy = lab.publish("workload-policy", policy, first_policy)
    session.command("egress", "rm", reference(second_policy))
    reused = lab.publish("workload-policy", policy)
    assert reused["id"] != first_policy["id"]
    pinned(first, first_policy, first_route, secret)
    # The job exits once released, so the reply may race the VM's end. The run's
    # result below is what counts.
    lab.attempt_shell(first, "touch /state/release")
    completed = session.json("workload", "wait", "restricted-job")
    assert completed["attempts"] == 2, completed
    assert completed["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
    second = lab.inspect("restricted-job")["instance"]
    assert second["id"] == first["id"] and second["attempt"] != first["attempt"]
    second_grant = pinned(second, first_policy, first_route, secret)
    check("a retried job keeps its policy, route, and secret after they were replaced")
    assert second_grant["id"] != first_grant["id"]
    assert second_grant["usage"]["requests"] == 2, second_grant
    old = session.json("egress", "grant", first_grant["id"], "--details")
    assert old["grant"]["state"]["kind"] == "revoked", old
    assert old["open_operations"] == [], old
    check(
        "each attempt has a grant of its own, and the old one keeps its usage",
        old["grant"]["usage"] == first_grant["usage"],
    )
    check(
        "a job's files stay through the retry and can be copied after it ends",
        "attempt-2\n" in lab.result(second, "job"),
    )
    lab.grants += [first_grant["id"], second_grant["id"]]
    session.command("workload", "rm", "restricted-job")

    original = lab.redeploy_service("v1")
    old_service = lab.service
    pinned(old_service, first_policy, first_route, secret)
    assert lab.result(old_service, "service-v1").endswith("v1\n")
    upstream.set_token(rotated)
    lab.redeploy_service("v2", reference(reused))
    updated = lab.service
    pinned(updated, reused, second_route, rotated_secret)
    assert lab.result(updated, "service-v2").endswith("v2\n")
    check(
        "an updated service gets the new policy, route, and secret, and the old grant ends",
        session.json("egress", "grant", lab.grants[2])["state"]["kind"] == "revoked",
    )
    upstream.set_token(token)
    session.command(
        *("workload", "rollback", SERVICE, original["revision"]["id"], "--detach")
    )
    lab.wait_service(updated)
    assert lab.service["id"] not in (old_service["id"], updated["id"])
    pinned(lab.service, first_policy, first_route, secret)
    assert lab.result(lab.service, "service-rollback").endswith("v1\n")
    assert session.json("egress", "grant", lab.grants[3])["state"]["kind"] == "revoked"
    check(
        "a rollback runs a new sandbox under the removed policy, and repeats no request",
        upstream.requests() == 5,
    )

    for part in parts:
        part(lab)

    granted = session.json("egress", "status", lab.service["id"])["grant"]
    session.command("egress", "revoke", granted["id"])
    assert not lab.reaches_page(lab.service)
    check(
        "a service whose grant is revoked runs on, without egress",
        "allowed-page" in lab.shell(lab.service, "cat /state/result"),
    )
    lab.remove(SERVICE)
    session.wait(lambda: session.json("ps") == [], timeout=60)
    final = [session.json("egress", "grant", each, "--details") for each in lab.grants]
    lab.save("grants", final)
    check(
        "every grant ends revoked, with no operation open",
        all(
            each["grant"]["state"]["kind"] == "revoked"
            and each["open_operations"] == []
            for each in final
        ),
    )
    lab.finish(token, rotated)
