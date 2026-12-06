#!/usr/bin/env bash
# Publish a broker route to Anthropic's Messages API and the `agents` policy
# that agents.py uses. The API key is read from stdin into a managed secret;
# it never reaches a sandbox. The daemon needs --secret-key-file.
#
#   just build-ledger-image ledger-examples.tar
#   capsid image import --name ledger-examples ledger-examples.tar
#   ./anthropic.sh < api-key.txt
#   capsid ledger create tasks; capsid ledger create answers
#   capsid deploy agents.toml --egress-policy brokered:agents
set -euo pipefail

capsid=${CAPSID:-capsid}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

secret=$("$capsid" secret put anthropic-key --json | python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin)["reference"]))')
limits='{"concurrent": 8, "requests": 1000, "bytes": 268435456, "lifetime_seconds": 3600, "idle_seconds": 120}'

cat >"$work/route.json" <<JSON
{
  "kind": "broker",
  "spec": {
    "upstream": {"host": "api.anthropic.com", "port": 443},
    "methods": ["POST"],
    "paths": ["/v1/messages"],
    "secret": $secret,
    "credential_header": "x-api-key",
    "credential_prefix": "",
    "request_headers": ["anthropic-version", "anthropic-beta"],
    "response_headers": ["request-id", "x-should-retry", "anthropic-ratelimit-requests-remaining", "anthropic-ratelimit-tokens-remaining"],
    "limits": $limits
  }
}
JSON
route=$("$capsid" --json egress put anthropic --file "$work/route.json" | python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin)["reference"]))')

cat >"$work/policy.json" <<JSON
{
  "kind": "policy",
  "spec": {"brokers": {"model": $route}, "permissions": [], "limits": $limits}
}
JSON
"$capsid" egress put agents --file "$work/policy.json" >/dev/null
echo "published policy 'agents'; deploy with: capsid deploy agents.toml --egress-policy brokered:agents"
