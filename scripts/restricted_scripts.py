"""A script under a restricted egress policy: the page through the proxy, a broker route
through `env.CAPSID_BROKER_URL`, and no other host."""

import json

from restricted_lab import broker_route, page_policy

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


def run(lab):
    session, upstream, check = lab.session, lab.upstream, lab.report.check
    token = upstream.token
    secret = session.json("secret", "put", "script-api", input=token)["reference"]
    route = lab.publish("script-api", broker_route(secret, "/v1/stream"))
    lab.publish("scripts", page_policy({"api": route}))
    session.command("script", "host", "--egress-policy", "scripts")
    script = lab.root / "egress-script"
    script.mkdir()
    (script / "script.toml").write_text('name = "egress"\n')
    (script / "index.js").write_text(SOURCE)
    deployed = session.json(
        "script", "deploy", script, "--timeout", "300s", timeout=360
    )
    assert deployed["state"] == "ready", deployed
    upstream.continue_streams()

    def answer():
        result = session.execute(
            "script", "fetch", "egress", "/", expected=None, timeout=60
        )
        return json.loads(result.stdout) if result.returncode == 0 else None

    replies = session.wait(answer, timeout=30)
    lab.save("script-egress", replies)
    page, broker, other = replies["page"], replies["broker"], replies["other"]
    assert page.get("status") == 200, replies
    check(
        "a script reaches an allowed host through the egress proxy",
        "allowed-page" in page["body"],
    )
    assert broker.get("status") == 200 and "data: first" in broker["body"], replies
    observed = upstream.observed()
    assert observed["credential_matches"] and observed["caller_overrides_removed"]
    check("a script reaches a broker route through its env", observed["requests"] == 1)
    check("a script can't reach a host outside the policy", other.get("status") != 200)
    records = session.command("script", "logs", "egress", timeout=60)
    check(
        "a script's logs and record don't have the credential",
        token not in records + session.command("--json", "script", "inspect", "egress"),
    )
    session.command("script", "rm", "egress")
    # The host goes with the project's last script.
    session.wait(
        lambda: not session.json("script", "host").keys() & {"workload", "instances"},
        timeout=180,
    )
    upstream.forget_requests()
