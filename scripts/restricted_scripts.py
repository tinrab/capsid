"""Run a script host under restricted egress with a broker route.

Runs inside test_restricted_network's namespace before the workload scenarios,
against its `native` policy: the fixture page through the egress proxy, the
`api` broker route through `env.CAPSID_BROKER_URL`, and no other host.
"""

import json
import shutil
import subprocess

SOURCE = """
const read = async (attempt) => {
  try {
    const response = await attempt();
    return { status: response.status, body: await response.text() };
  } catch (error) {
    return { error: String(error) };
  }
};

export default {
  async fetch(request, env) {
    return Response.json({
      page: await read(() => fetch("http://page.fixture.test/")),
      broker: await read(() =>
        fetch(`${env.CAPSID_BROKER_URL}/api/v1/stream`, { method: "POST", body: "fixture" })),
      other: await read(() => fetch("http://other.fixture.test/")),
    });
  },
};
"""


def run(session, root, report, registry, binary):
    """Returns the names of the checks that passed."""
    directory = root / "isolate"
    directory.mkdir()
    shutil.copy2(binary, directory / "capsid-isolate")
    subprocess.run(["strip", str(directory / "capsid-isolate")], check=True)
    bundle = session.json("bundle", "push", directory, timeout=300)["id"]
    session.command(
        "run",
        "-d",
        "--name",
        "script-host",
        "--script-host",
        "--memory-mib",
        512,
        "--writable-mib",
        128,
        "--egress-policy",
        "native",
        "--bundle",
        f"{bundle}:/app/isolate",
        # The fixture image's entrypoint is its own program.
        "--entrypoint",
        "/app/isolate/capsid-isolate",
        f"{registry.authority}/test/app:latest",
        "--",
        "serve",
        "--port",
        8080,
        timeout=300,
    )
    script = root / "egress-script"
    script.mkdir()
    (script / "script.toml").write_text('name = "egress"\n')
    (script / "index.js").write_text(SOURCE)
    deployed = session.json(
        "script", "deploy", script, "--timeout-seconds", 180, timeout=240
    )
    assert deployed["state"] == "ready", deployed

    # The fixture holds a broker stream after its first event until this
    # exists, as the workload scenarios that follow also need.
    (root / "broker-continue").touch()

    def answer():
        result = session.execute(
            "script", "fetch", "egress", "/", expected=None, timeout=60
        )
        return json.loads(result.stdout) if result.returncode == 0 else None

    replies = session.wait(answer, timeout=30)
    (report / "script-egress.json").write_text(json.dumps(replies, indent=2) + "\n")
    checks = []
    page, broker, other = replies["page"], replies["broker"], replies["other"]
    assert page.get("status") == 200 and "allowed-page" in page["body"], replies
    checks.append("a_script_reaches_an_allowed_host_through_the_egress_proxy")
    assert broker.get("status") == 200 and "data: first" in broker["body"], replies
    observations = root / "broker-observed.json"
    observed = json.loads(observations.read_text())
    assert observed["requests"] == 1, observed
    assert observed["credential_matches"] and observed["caller_overrides_removed"]
    # The workload scenarios count the fixture's broker requests from zero.
    observations.unlink()
    checks.append("a_script_reaches_a_broker_route_through_its_env")
    assert other.get("status") != 200, replies
    checks.append("a_script_cannot_reach_a_host_outside_the_policy")
    token = (root / "broker.token").read_bytes()
    records = session.command("script", "logs", "egress", timeout=60)
    assert token.decode() not in records
    assert token.decode() not in json.dumps(session.json("script", "inspect", "egress"))
    checks.append("broker_credentials_stay_out_of_script_records")
    session.json("script", "rm", "egress")
    session.command("stop", "script-host", timeout=120)
    session.command("rm", "script-host", timeout=60)
    return checks
