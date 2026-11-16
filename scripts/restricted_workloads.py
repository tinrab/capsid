"""Exercise pinned restricted authority through real job and service lifecycles."""

import json
import secrets
import subprocess
import uuid
from types import SimpleNamespace

import restricted_accounting
import restricted_bypass
import restricted_cancellation
import restricted_capacity
import restricted_cleanup
import restricted_ownership
import restricted_preparation
import restricted_pressure
import restricted_protection
import restricted_recovery
from node_observer import NodeObserver
from test_template_jobs import write_definition


def reference(value):
    return f"{value['id']}:{value['revision']}"


def run(
    session,
    root,
    report,
    registry,
    worker,
    execution_state,
    recovery=False,
    restart_worker=None,
    preparation_loss=False,
    admission_busy=False,
    preparation_rejected=None,
    preparation_cancel=None,
    capacity_wait=False,
    peer_path=None,
    accounting_loss=False,
    owner_failure=None,
    cleanup_outage=None,
    pressure=False,
):
    observers = [NodeObserver(session)]
    worker_role = (
        SimpleNamespace(root=execution_state, daemon=worker)
        if worker is not None
        else None
    )
    if worker_role is not None:
        observers.append(NodeObserver(worker_role))
    identities = []
    grants = []
    additional_grants = []
    checks = []
    original_token = (root / "broker.token").read_bytes()
    rotated_token = secrets.token_hex(24).encode()
    names = {
        "restricted-job",
        "restricted-service",
        "preparation-job",
        "capacity-blocker",
        "capacity-cancelled",
        "protected-public",
    }
    (root / "broker-continue").touch()

    def command(*args):
        return json.loads(session.command(*args))

    def publish(name, definition, prior=None):
        path = root / f"{name}.json"
        path.write_text(json.dumps(definition))
        return command(
            "egress",
            "put",
            name,
            "--file",
            path,
            *(["--expect", reference(prior)] if prior else []),
        )["reference"]

    def inspect(name):
        return command("workload", "inspect", name)

    def details(instance):
        value = command("egress", "status", instance["id"])
        assert value["grant"]["scope"]["attempt"] == instance["attempt"]
        return value

    def pinned(value, policy, route, secret):
        assert value["grant"]["policy"] == policy
        assert value["brokers"]["api"]["reference"] == route
        assert value["brokers"]["api"]["route"]["secret"] == secret
        assert original_token not in json.dumps(value).encode()
        assert rotated_token not in json.dumps(value).encode()

    def definition(
        name,
        kind,
        program,
        version="v1",
        timeout_ms=60000,
        cpu=1,
        egress="none",
        publish=(),
    ):
        value = {
            "name": name,
            "kind": kind,
            "image": f"{registry.authority}/test/app:latest",
            "entrypoint": "/bin/sh",
            "argv": ["-c", program],
            "user": "0:0",
            "egress": egress,
            "published_ports": list(publish),
            "resources": {"vcpus": cpu, "memory_mib": 512, "writable_mib": 128},
            "environment": {"CELL_FIXTURE_VERSION": version},
        }
        if worker is not None:
            value["placement"] = {"mode": "cluster"}
        if kind == "job":
            value["job"] = {
                "retry": "on_failure",
                "max_attempts": 2,
                "backoff_ms": 100,
                "timeout_ms": timeout_ms,
            }
        else:
            value["readiness"] = {"kind": "file", "path": "/state/ready"}
            value["update"] = {
                "strategy": "rolling",
                "ready_timeout_ms": 60000,
                "drain_timeout_ms": 100,
            }
        return write_definition(root, value)

    def deploy(path, policy):
        return command(
            "deploy",
            path,
            "--egress-policy",
            reference(policy),
            "--request-id",
            str(uuid.uuid4()),
            "--detach",
            "--json",
        )

    def running(name):
        value = inspect(name)
        instance = value.get("instance")
        if instance and instance["observed"]["kind"] == "running":
            return instance
        if value["source"]["state"]["kind"] == "failed":
            raise AssertionError(value["source"])
        return None

    def result(instance, name):
        destination = report / f"{name}-result"
        session.command("cp", f"{instance['id']}:/state/result", destination)
        content = destination.read_bytes()
        assert b"allowed-page\n" in content
        assert b"data: first\n\n" in content and b"data: second\n\n" in content
        assert original_token not in content and rotated_token not in content
        return content

    def service_ready(prior=None):
        value = inspect("restricted-service")
        instance = value.get("instance")
        replicas = value["workload"]["replicas"]
        if (
            instance
            and instance["observed"].get("application_ready")
            and (prior is None or instance["attempt"] != prior["attempt"])
            and all(
                replica.get("rollout") is None
                or replica["rollout"]["phase"]["kind"] == "succeeded"
                for replica in replicas
            )
        ):
            return value
        return None

    fetch = (
        "set -e; mkdir -p /state; "
        "/bin/busybox wget -Y on -O /state/page http://page.fixture.test/; "
        '/bin/busybox wget -Y off -O /state/stream --post-data=fixture "$CELL_BROKER_URL/api/v1/stream"; '
        "cat /state/page /state/stream > /state/result; "
        'echo "$CELL_FIXTURE_VERSION" >> /state/result; '
    )
    try:
        original_route = command("egress", "inspect", "mock-api")["definition"]
        original_route["spec"]["paths"] = ["/v1/stream"]
        original_route["spec"]["limits"]["requests"] = (
            (5 if peer_path else 4) if recovery else 2
        ) + (8 if accounting_loss else 0)
        route_v1 = publish("workload-api", original_route)
        secret_v1 = original_route["spec"]["secret"]
        policy = command("egress", "inspect", "native")["definition"]
        policy["spec"]["brokers"] = {"api": route_v1}
        if recovery or owner_failure or cleanup_outage:
            live = json.loads(json.dumps(original_route))
            live["spec"]["paths"] = ["/v1/stall"]
            live["spec"]["limits"]["idle_seconds"] = 20
            live["spec"]["limits"]["requests"] = (
                (3 if peer_path else 2) + bool(owner_failure) + bool(cleanup_outage)
            )
            policy["spec"]["brokers"]["live"] = publish("workload-live", live)
        policy_v1 = publish("workload-policy", policy)
        job_program = (
            "set -e; mkdir -p /state; n=0; if [ -e /state/count ]; then n=$(cat /state/count); fi; "
            'n=$((n+1)); echo "$n" > /state/count; '
            + fetch
            + 'if [ "$n" = 1 ]; then echo FIRST-READY; '
            "while [ ! -e /state/release ]; do sleep 1; done; exit 7; fi; "
            'echo "attempt-$n" >> /state/result; echo RETRIED'
        )
        deploy(definition("restricted-job", "job", job_program), policy_v1)
        first = session.wait(lambda: running("restricted-job"), timeout=120)

        def first_ready():
            result = subprocess.run(
                [session.cell, "--socket", session.socket_path, "logs", first["id"]],
                capture_output=True,
                text=True,
                timeout=10,
                env=session.environment,
            )
            return result.returncode == 0 and "FIRST-READY" in result.stdout

        session.wait(first_ready, timeout=20)
        first_details = session.wait(
            lambda: value if not (value := details(first))["open_operations"] else None
        )
        pinned(first_details, policy_v1, route_v1, secret_v1)
        grants.append(first_details["grant"]["id"])
        assert first_details["grant"]["usage"]["requests"] == 2

        rotated = subprocess.run(
            [
                session.cell,
                "--socket",
                session.socket_path,
                "secret",
                "put",
                "mock-api",
                "--expect",
                reference(secret_v1),
                "--json",
            ],
            input=rotated_token,
            capture_output=True,
            check=True,
            timeout=10,
            env=session.environment,
        )
        secret_v2 = json.loads(rotated.stdout)["reference"]
        original_route["spec"]["secret"] = secret_v2
        route_v2 = publish("workload-api", original_route, route_v1)
        policy["spec"]["brokers"]["api"] = route_v2
        policy_v2 = publish("workload-policy", policy, policy_v1)
        session.command("egress", "rm", reference(policy_v2))
        reused = publish("workload-policy", policy)
        assert reused["id"] != policy_v1["id"]
        pinned(details(first), policy_v1, route_v1, secret_v1)
        # The job exits once released, so the exec reply may race VM shutdown.
        # The retained run result below is the authoritative outcome.
        session.execute(
            "exec",
            first["id"],
            "--",
            "/bin/busybox",
            "touch",
            "/state/release",
            expected=None,
        )
        completed = command("workload", "wait", "restricted-job", "--json")
        assert completed["attempts"] == 2
        assert completed["state"]["result"]["outcome"] == {"kind": "code", "value": 0}
        second = inspect("restricted-job")["instance"]
        assert second["id"] == first["id"] and second["attempt"] != first["attempt"]
        second_details = details(second)
        pinned(second_details, policy_v1, route_v1, secret_v1)
        grants.append(second_details["grant"]["id"])
        assert grants[0] != grants[1]
        assert second_details["grant"]["usage"]["requests"] == 2
        old = command("egress", "grant", grants[0], "--details")
        assert old["grant"]["state"]["kind"] == "revoked"
        assert (
            old["grant"]["usage"]["bytes"] == first_details["grant"]["usage"]["bytes"]
        )
        assert old["grant"]["usage"]["requests"] == 2 and old["open_operations"] == []
        assert b"attempt-2\n" in result(second, "job")
        session.command("workload", "rm", "restricted-job")
        checks += [
            "job_retry_retains_policy_route_and_secret_after_rotation_and_name_reuse",
            "new_attempt_gets_distinct_allowance_and_old_charges_remain_spent",
            "job_retains_private_files_and_exposes_results_through_copy",
        ]

        probes = (
            "if [ -e /state/partition-probe ]; then n=0; "
            "while [ ! -e /state/partition-stop ] && [ $n -lt 120 ]; do "
            "if /bin/busybox wget -T 2 -Y on -O /state/outage-page http://page.fixture.test/; "
            "then rc=0; else rc=$?; fi; "
            'echo "$(/bin/busybox date +%s) $rc" >> /state/outage-probes; '
            "n=$((n+1)); sleep 1; done; rm -f /state/partition-probe; fi; "
            if peer_path is not None
            else ""
        )
        service_program = fetch + (
            "touch /state/ready; while :; do "
            "if [ -e /state/stall-request ]; then rm /state/stall-request; "
            'if /bin/busybox wget -Y off -O /state/stalled --post-data=fixture "$CELL_BROKER_URL/live/v1/stall"; '
            "then echo 0 > /state/stall-status; else echo $? > /state/stall-status; fi; "
            + probes
            + "fi; sleep 1; done"
            if recovery or owner_failure or cleanup_outage
            else "touch /state/ready; while :; do sleep 1; done"
        )
        deploy(definition("restricted-service", "service", service_program), policy_v1)
        original = session.wait(service_ready, timeout=120)
        first_service = original["instance"]
        pinned(details(first_service), policy_v1, route_v1, secret_v1)
        grants.append(details(first_service)["grant"]["id"])
        assert result(first_service, "service-v1").endswith(b"v1\n")

        (root / "broker.token").write_bytes(rotated_token)
        deploy(
            definition("restricted-service", "service", service_program, "v2"), reused
        )
        updated = session.wait(lambda: service_ready(first_service), timeout=120)
        second_service = updated["instance"]
        pinned(details(second_service), reused, route_v2, secret_v2)
        grants.append(details(second_service)["grant"]["id"])
        assert result(second_service, "service-v2").endswith(b"v2\n")
        assert command("egress", "grant", grants[2])["state"]["kind"] == "revoked"

        (root / "broker.token").write_bytes(original_token)
        session.command(
            "workload",
            "rollback",
            "restricted-service",
            original["revision"]["id"],
            "--detach",
            "--json",
        )
        rolled_back = session.wait(lambda: service_ready(second_service), timeout=120)
        restored = rolled_back["instance"]
        assert restored["id"] not in (first_service["id"], second_service["id"])
        pinned(details(restored), policy_v1, route_v1, secret_v1)
        grants.append(details(restored)["grant"]["id"])
        assert result(restored, "service-rollback").endswith(b"v1\n")
        assert command("egress", "grant", grants[3])["state"]["kind"] == "revoked"
        assert json.loads((root / "broker-observed.json").read_text())["requests"] == 5
        checks += [
            "service_update_selects_new_policy_route_and_secret",
            "service_rollback_restores_removed_historical_pins_with_fresh_execution",
            "replaced_service_grants_are_revoked_without_replaying_broker_calls",
        ]

        if capacity_wait:
            additional_grants.extend(
                restricted_capacity.run(
                    session,
                    report,
                    definition,
                    reference(policy_v1),
                )
            )
            checks.append(
                "cpu_capacity_queues_without_an_instance_survives_restart_and_allows_cancellation"
            )

        if (
            preparation_loss
            or admission_busy
            or preparation_rejected
            or preparation_cancel
        ):
            path = definition(
                "preparation-job",
                "job",
                "set -e; /bin/busybox wget -Y on -O /tmp/page http://page.fixture.test/; echo PREPARED",
                timeout_ms=5000,
            )
            if preparation_cancel:
                additional_grant = restricted_cancellation.run(
                    session,
                    execution_state,
                    report,
                    path,
                    reference(policy_v1),
                    preparation_cancel,
                    worker,
                )
            else:
                additional_grant = restricted_preparation.run(
                    session,
                    execution_state,
                    report,
                    path,
                    reference(policy_v1),
                    admission_busy,
                    preparation_rejected,
                    restart_controller=recovery,
                )
            additional_grants.append(additional_grant)
            checks.append(
                "cancelled_preparation_survives_delayed_replies_and_authority_restart_without_launch"
                if preparation_cancel
                else "explicit_authority_rejection_preserves_category_and_collects_committed_grant"
                if preparation_rejected
                else "temporary_admission_preserves_attempt_and_execution_budget"
                if admission_busy
                else "lost_committed_grant_replies_preserve_preparation_attempt_budget_and_grant_identity"
            )

        if recovery:
            checks += restricted_recovery.run(
                session,
                root,
                report,
                restored,
                execution_state,
                worker_role,
                restart_worker,
                peer_path,
            )

        if accounting_loss:
            checks += restricted_accounting.run(
                session, root, report, restored, execution_state
            )

        if owner_failure:

            def replace_owner():
                deploy(
                    definition(
                        "restricted-service",
                        "service",
                        service_program,
                        f"after-{owner_failure}",
                    ),
                    policy_v1,
                )
                return session.wait(lambda: service_ready(restored), timeout=120)[
                    "instance"
                ]

            restored = restricted_ownership.run(
                session,
                root,
                report,
                restored,
                execution_state,
                owner_failure,
                replace_owner,
            )
            grants.append(details(restored)["grant"]["id"])
            checks.append(
                f"{owner_failure}_death_retains_cleanup_and_fences_old_owner_before_replacement"
            )

        if cleanup_outage:

            def replace_after_cleanup():
                # A manual stop keeps the instance; only an explicit start may relaunch it.
                if cleanup_outage == "stop":
                    session.command("start", restored["id"], timeout=60)
                else:
                    deploy(
                        definition(
                            "restricted-service",
                            "service",
                            service_program,
                            f"after-{cleanup_outage}",
                        ),
                        policy_v1,
                    )
                return session.wait(lambda: service_ready(restored), timeout=120)[
                    "instance"
                ]

            restored = restricted_cleanup.run(
                session,
                root,
                report,
                restored,
                execution_state,
                peer_path,
                cleanup_outage,
                replace_after_cleanup,
            )
            grants.append(details(restored)["grant"]["id"])
            checks.append(
                f"{cleanup_outage}_survives_peer_outage_and_controller_restart_without_losing_ownership"
            )

        if pressure:

            def restart_after_pressure():
                session.command("start", restored["id"], timeout=60)
                return session.wait(lambda: service_ready(restored), timeout=120)[
                    "instance"
                ]

            restored = restricted_pressure.run(
                session,
                root,
                report,
                restored,
                execution_state,
                restart_after_pressure,
            )
            grants.append(details(restored)["grant"]["id"])
            checks.append(
                "stalled_data_streams_cannot_block_stop_and_release_their_permits"
            )

        if worker is None:
            checks.append(
                restricted_bypass.run(session, root, report, restored, definition)
            )
            checks.append(
                restricted_protection.run(session, root, report, restored, definition)
            )

        session.command("egress", "revoke", grants[-1])
        denied = session.execute(
            "exec",
            restored["id"],
            "--",
            "/bin/busybox",
            "wget",
            "-T",
            "3",
            "-Y",
            "on",
            "-O",
            "/dev/null",
            "http://page.fixture.test/",
            expected=1,
        )
        assert denied.returncode != 0
        assert "allowed-page" in session.command(
            "exec", restored["id"], "--", "/bin/cat", "/state/result"
        )
        checks.append(
            "emergency_revocation_denies_network_and_preserves_service_management"
        )
    finally:
        try:
            for workload in command("workload", "ls", "--json"):
                if workload["name"] in names:
                    session.command("workload", "rm", workload["id"])
        finally:
            for observer in observers:
                identities.extend(observer.stop())
            (report / "workload-processes.json").write_text(
                json.dumps(identities, indent=2) + "\n"
            )
    for grant in grants + additional_grants:
        value = command("egress", "grant", grant, "--details")
        assert (
            value["grant"]["state"]["kind"] == "revoked"
            and value["open_operations"] == []
        )
    assert command("ps", "--json") == []
    (report / "workload-grants.json").write_text(
        json.dumps(
            [
                command("egress", "grant", grant, "--details")
                for grant in grants + additional_grants
            ],
            indent=2,
        )
        + "\n"
    )
    return checks, identities, (original_token, rotated_token)
