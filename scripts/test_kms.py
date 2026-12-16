#!/usr/bin/env python3
"""KMS keys and certificate authorities of a project, from the CLI, gVisor sandboxes, and a script.

The suite starts one daemon with a sealed keyring. It creates an AES-256-GCM
key and an Ed25519 key, encrypts from standard input, and checks that a
ciphertext opens only with its context. A sandbox bound with `:encrypt`
encrypts and is refused a decrypt; a fully bound sandbox decrypts what the CLI
encrypted, and the CLI decrypts what the sandbox encrypted. A script signs
through its `env` binding, which holds only the keys it binds, and both the
CLI and `openssl` verify the signature with the key's PEM public key. A
rotation keeps the old ciphertext opening, a rewrap moves it to the new
version, and raising the minimum asks for `--yes` and then refuses the old
ciphertext.

A TLS authority for `internal.acme.example` then delivers certificate files to
a sandbox, which pass `openssl verify` with the bundle; the same sandbox,
bound only to trust the authority, reads the bundle and is refused other
names. A name outside the domain is refused, a CSR made with `openssl` comes
back signed for its own key, and after `ca rotate` the bundle holds both roots
and the old leaf still verifies.

An SSH authority signs a user certificate that `ssh-keygen -L` reads with its
principal, extensions, and the authority's key, and refuses a principal it
doesn't allow; a sandbox gets a host certificate for its key and a name under
the domain, and is refused one outside it.

Last, a rotation of the project key rewraps the KMS key's versions and the
authorities' root keys; every ciphertext still opens, and an authority still
issues.

Requires `runsc` for the sandboxes, and `openssl` and `ssh-keygen`.
"""

import base64
import json
import shutil
import subprocess

from acceptance_arguments import PYTHON_LAYOUT, suite_parser
from acceptance_suite import REPO, suite
from cli_session import CliSession
from host_prerequisites import runsc

ENCRYPTER = """
import json, capsid
orders = capsid.KmsKey("orders")
sealed = orders.encrypt(b"from a sandbox", context=b"order 7")
try:
    orders.decrypt(sealed, context=b"order 7")
    refused = None
except capsid.CapsidError as error:
    refused = error.category
print(json.dumps({"ciphertext": sealed, "refused": refused}))
"""

DECRYPTER = """
import json, sys, capsid
orders = capsid.KmsKey("orders")
plain = orders.decrypt(sys.argv[1], context=b"order 7").decode()
key = orders.data_key()
print(json.dumps({"plaintext": plain, "data_key": len(key.plaintext),
                  "wrapped": orders.decrypt(key.ciphertext) == key.plaintext}))
"""

SIGNER = """export default {
  async fetch(request, env) {
    const message = "signed by a script";
    const signature = await env.SIGNER.sign(message);
    const valid = await env.SIGNER.verify(message, signature);
    return Response.json({ message, signature, valid, orders: env.ORDERS === undefined });
  },
};
"""

DELIVERED = """
import json, capsid
directory = "/run/capsid/certificates/web/"
files = {name: open(directory + name + ".pem").read()
         for name in ("certificate", "key", "bundle")}
internal = capsid.CertificateAuthority("internal")
try:
    internal.issue(["other.internal.acme.example"])
    refused = None
except capsid.CapsidError as error:
    refused = error.category
print(json.dumps({**files, "trusted": internal.bundle(), "refused": refused}))
"""

SIGN_HOST = """
import json, sys, capsid
ops = capsid.CertificateAuthority("ops")
certificate = ops.sign_host(sys.argv[1], ["db.internal.acme.example"])
try:
    ops.sign_host(sys.argv[1], ["db.other.example"])
    refused = None
except capsid.CapsidError as error:
    refused = error.category
print(json.dumps({"certificate": certificate, "refused": refused}))
"""

CONTEXT = ("--encryption-context", "order 7")


def encrypt(session, text, *options):
    return session.command("kms", "encrypt", "orders", *options, input=text).strip()


def decrypt(session, ciphertext, *options, expected=0):
    return session.execute(
        "kms", "decrypt", "orders", *options, input=ciphertext, expected=expected
    )


def version(ciphertext):
    return int(ciphertext.split(":")[1].removeprefix("v"))


def cli(report, session):
    """Keys, encryption, and contexts from the CLI."""
    created = session.json("kms", "create", "orders", "--type", "aes256-gcm")
    session.command("kms", "create", "signer", "--type", "ed25519")
    report.check(
        "keys are created at version 1 and listed",
        created["version"] == 1
        and sorted(key["name"] for key in session.json("kms", "ls"))
        == ["orders", "signer"],
    )

    ciphertext = encrypt(session, "card on file", *CONTEXT)
    plain = decrypt(session, ciphertext, *CONTEXT).stdout
    other = decrypt(
        session, ciphertext, "--encryption-context", "order 8", expected=None
    )
    bare = decrypt(session, ciphertext, expected=None)
    report.check(
        "a ciphertext carries its version and opens only with its context",
        ciphertext.startswith("capsid:v1:")
        and plain == "card on file"
        and other.returncode != 0
        and bare.returncode != 0,
    )

    refused = session.execute("kms", "sign", "orders", input="x", expected=None)
    report.check(
        "an operation the key type lacks is refused",
        refused.returncode != 0 and "sign" in refused.stderr,
    )
    return ciphertext


def sandboxes(report, session, root, args, ciphertext):
    """Sandboxes bound with each access."""
    session.command(
        "image", "import", "--runtime", "gvisor", args.python_layout.resolve(),
        "--name", "python", timeout=600,
    )  # fmt: skip
    packages = root / "packages"
    packages.mkdir()
    shutil.copytree(REPO / "sdk/python/capsid", packages / "capsid")
    session.command("dataset", "create", "packages")
    session.command("dataset", "put", "packages", packages, timeout=300)

    def python(script, *launch, argv=()):
        result = session.execute(
            "run", "--rm", "--runtime", "gvisor", "--memory-mib", "512",
            "--dataset", "packages=/packages", "--env", "PYTHONPATH=/packages",
            *launch, "python", "--", "python3", "-c", script, *argv,
            timeout=300,
        )  # fmt: skip
        return json.loads(result.stdout)

    encrypted = python(ENCRYPTER, "--kms", "orders:encrypt")
    report.check(
        "a sandbox bound to encrypt encrypts and is refused a decrypt",
        encrypted["ciphertext"].startswith("capsid:v1:")
        and encrypted["refused"] == "permission_denied",
    )

    decrypted = python(DECRYPTER, "--kms", "orders", argv=(ciphertext,))
    from_sandbox = decrypt(session, encrypted["ciphertext"], *CONTEXT).stdout
    report.check(
        "a fully bound sandbox decrypts what the CLI encrypted, and the reverse",
        decrypted == {"plaintext": "card on file", "data_key": 32, "wrapped": True}
        and from_sandbox == "from a sandbox",
    )
    return python


def script(report, session, root):
    """A script signs through `env`, and the CLI and openssl verify."""
    directory = root / "signer"
    directory.mkdir()
    (directory / "script.toml").write_text(
        'name = "signer"\n\n[kms]\nSIGNER = "signer"\n'
    )
    (directory / "index.js").write_text(SIGNER)
    session.command("script", "deploy", directory, "--timeout", "300s", timeout=360)

    last = []

    def signed():
        reply = session.execute("script", "fetch", "signer", "/", expected=None)
        if reply.returncode == 0:
            return json.loads(reply.stdout)
        last[:] = [reply.stdout + reply.stderr]
        return None

    try:
        answer = session.wait(signed, timeout=300)
    except TimeoutError:
        logs = session.execute("script", "logs", "signer", expected=None)
        (report.directory / "signer.log").write_text(
            "\n".join([*last, logs.stdout, logs.stderr])
        )
        raise
    message = root / "message"
    message.write_text(answer["message"])
    verified = session.execute(
        "kms", "verify", "signer", "--input", message,
        "--signature", answer["signature"], expected=None,
    )  # fmt: skip
    forged = session.execute(
        "kms", "verify", "signer", "--signature", answer["signature"],
        input="another message", expected=None,
    )  # fmt: skip

    public = root / "signer.pem"
    public.write_text(session.command("kms", "public-key", "signer"))
    signature = root / "signature"
    signature.write_bytes(base64.b64decode(answer["signature"].split(":", 2)[2]))
    openssl = subprocess.run(
        [
            "openssl", "pkeyutl", "-verify", "-pubin", "-inkey", public,
            "-rawin", "-in", message, "-sigfile", signature,
        ],
        capture_output=True, text=True, timeout=30, check=False,
    )  # fmt: skip
    report.check(
        "a script signs, and the CLI and openssl verify with the public key",
        answer["valid"] is True
        and answer["orders"] is True
        and verified.returncode == 0
        and forged.returncode == 1
        and openssl.returncode == 0,
    )
    session.command("script", "rm", "signer")


def openssl(*argv, check=False):
    return subprocess.run(
        ["openssl", *map(str, argv)],
        capture_output=True,
        text=True,
        timeout=30,
        check=check,
    )


def authorities(report, session, root, python):
    """A TLS authority: files in a sandbox, names, a CSR, and a rotation."""
    created = session.json(
        "ca", "create", "internal", "--domain", "internal.acme.example"
    )
    report.check(
        "an authority is created with a root",
        [root["number"] for root in created["roots"]] == [1],
    )

    delivered = python(
        DELIVERED,
        "--certificate", "web=internal:api.internal.acme.example",
        "--ca", "internal:trust",
    )  # fmt: skip
    web = root / "web"
    web.mkdir()
    for name in ("certificate", "key", "bundle"):
        (web / f"{name}.pem").write_text(delivered[name])
    verified = openssl(
        "verify", "-CAfile", web / "bundle.pem",
        "-verify_hostname", "api.internal.acme.example", web / "certificate.pem",
    )  # fmt: skip
    report.check(
        "a sandbox's certificate files verify with the bundle, and a trust binding only reads",
        verified.returncode == 0
        and delivered["key"].startswith("-----BEGIN PRIVATE KEY-----")
        and delivered["bundle"] == delivered["trusted"]
        and delivered["refused"] == "permission_denied",
    )

    outside = session.execute(
        "ca", "issue", "internal", "--name", "bank.example", expected=None
    )
    report.check(
        "a name outside the authority's domains is refused",
        outside.returncode != 0 and "outside the domains" in outside.stderr,
    )

    request = root / "request.pem"
    openssl(
        "req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
        "-nodes", "-keyout", root / "request.key", "-subj", "/CN=db",
        "-addext", "subjectAltName=DNS:db.internal.acme.example", "-out", request,
        check=True,
    )  # fmt: skip
    signed = root / "signed"
    session.command("ca", "issue", "internal", "--csr", request, "--output-dir", signed)
    report.check(
        "a CSR from the CLI comes back signed for its key, with no key of Capsid's",
        openssl(
            "verify", "-CAfile", signed / "bundle.pem", signed / "certificate.pem"
        ).returncode
        == 0
        and not (signed / "key.pem").exists()
        and openssl(
            "x509", "-noout", "-pubkey", "-in", signed / "certificate.pem"
        ).stdout
        == openssl("pkey", "-pubout", "-in", root / "request.key").stdout,
    )

    session.command("ca", "rotate", "internal")
    bundle = root / "rotated.pem"
    bundle.write_text(session.command("ca", "bundle", "internal"))
    report.check(
        "after a rotation the bundle holds both roots, and the old leaf still verifies",
        bundle.read_text().count("BEGIN CERTIFICATE") == 2
        and openssl("verify", "-CAfile", bundle, web / "certificate.pem").returncode
        == 0,
    )


def keygen(*argv):
    return subprocess.run(
        ["ssh-keygen", *map(str, argv)],
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )


def ssh(report, session, root, python):
    """An SSH authority: a user certificate, its principals, and a host's."""
    session.command(
        "ca", "create", "ops", "--kind", "ssh", "--principal", "alice",
        "--principal", "deploy", "--domain", "internal.acme.example",
    )  # fmt: skip
    authority = root / "ops.pub"
    authority.write_text(session.command("ca", "bundle", "ops"))
    fingerprint = keygen("-lf", authority).stdout.split()[1]

    user = root / "user"
    keygen("-q", "-t", "ed25519", "-N", "", "-C", "alice@laptop", "-f", user)
    certificate = root / "user-cert.pub"
    certificate.write_text(
        session.command(
            "ca", "sign", "ops", "--public-key", f"{user}.pub", "--principal", "alice"
        )
    )
    listed = keygen("-L", "-f", certificate).stdout
    refused = session.execute(
        "ca", "sign", "ops", "--public-key", f"{user}.pub", "--principal", "root",
        expected=None,
    )  # fmt: skip
    report.check(
        "ssh-keygen reads a user certificate with its principal and the authority's key",
        "user certificate" in listed
        and "alice" in listed
        and f"Signing CA: ED25519 {fingerprint}" in listed
        and "permit-pty" in listed
        and refused.returncode != 0
        and "root" in refused.stderr,
    )

    host = root / "host"
    keygen("-q", "-t", "ed25519", "-N", "", "-f", host)
    signed = python(SIGN_HOST, "--ca", "ops", argv=((root / "host.pub").read_text(),))
    host_certificate = root / "host-cert.pub"
    host_certificate.write_text(signed["certificate"])
    listed = keygen("-L", "-f", host_certificate).stdout
    report.check(
        "a sandbox gets a host certificate for its key and names under the domain",
        "host certificate" in listed
        and "db.internal.acme.example" in listed
        and signed["refused"] == "permission_denied",
    )


def versions(report, session, ciphertext):
    """Rotation, rewrap, the minimum, and the project key's rotation."""
    rotated = session.json("kms", "rotate", "orders")
    newer = encrypt(session, "after rotation", *CONTEXT)
    report.check(
        "a rotation adds a version that new ciphertexts use, and the old one opens",
        rotated["version"] == 2
        and version(newer) == 2
        and decrypt(session, ciphertext, *CONTEXT).stdout == "card on file",
    )

    rewrapped = session.command(
        "kms", "rewrap", "orders", *CONTEXT, input=ciphertext
    ).strip()
    unconfirmed = session.execute(
        "kms", "set", "orders", "--min-decrypt-version", "2", expected=None
    )
    raised = session.json("kms", "set", "orders", "--min-decrypt-version", "2", "--yes")
    old = decrypt(session, ciphertext, *CONTEXT, expected=None)
    report.check(
        "a rewrap moves a ciphertext forward, and the raised minimum refuses the old one",
        version(rewrapped) == 2
        and unconfirmed.returncode != 0
        and raised["min_decrypt_version"] == 2
        and old.returncode != 0
        and decrypt(session, rewrapped, *CONTEXT).stdout == "card on file",
    )

    session.command("project", "rotate-key", "default")

    def rewrapped_all():
        status = session.json("keyring", "inspect")
        return (
            status["kms_versions_to_rewrap"] == 0
            and status["authority_keys_to_rewrap"] == 0
        )

    session.wait(rewrapped_all, 30)
    issued = session.command(
        "ca", "issue", "internal", "--name", "after.internal.acme.example"
    )
    report.check(
        "a project key rotation rewraps the versions and root keys, and both still work",
        decrypt(session, rewrapped, *CONTEXT).stdout == "card on file"
        and decrypt(session, newer, *CONTEXT).stdout == "after rotation"
        and "BEGIN CERTIFICATE" in issued,
    )

    session.command("kms", "rm", "orders")
    report.check(
        "a removed key is gone",
        [key["name"] for key in session.json("kms", "ls")] == ["signer"],
    )


def main():
    parser = suite_parser(
        __doc__, "capsid", "assets", "diagnostic-unjailed", python_layout=PYTHON_LAYOUT
    )
    args = parser.parse_args()

    def missing(unjailed):
        for tool in ("openssl", "ssh-keygen"):
            if shutil.which(tool) is None:
                return f"{tool} is not on PATH; it comes with the dev shell"
        return runsc(unjailed)

    with suite(args, "capsid-kms-", requires=missing) as report:
        root = report.root
        (root / "state").mkdir(mode=0o700)
        seal = root / "seal.key"
        subprocess.run(
            [args.capsid, "keyring", "keygen", "--output", seal],
            capture_output=True,
            check=True,
            timeout=10,
        )
        session = CliSession(
            args.capsid.resolve(),
            root / "state",
            report.directory,
            args.diagnostic_unjailed,
            args.assets.resolve(),
            daemon_args=("--seal-file", seal),
        )
        report.defer(session.stop_daemon)
        session.start()
        ciphertext = cli(report, session)
        script(report, session, root)
        python = sandboxes(report, session, root, args, ciphertext)
        authorities(report, session, root, python)
        ssh(report, session, root, python)
        versions(report, session, ciphertext)
        report.succeed(diagnostic=args.diagnostic_unjailed)


if __name__ == "__main__":
    main()
