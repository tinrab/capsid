"""Certificate authorities of a project, from inside a sandbox.

A sandbox issues certificates from the authorities its launch binds, with
`--ca internal`, or only reads their roots with `--ca internal:trust`. A
certificate names DNS names under the authority's domains; its key is made on
the leader unless the request carries a CSR, whose key stays here.

    internal = capsidpy.CertificateAuthority("internal")
    issued = internal.issue(["api.internal.acme.example"])
    open("cert.pem", "w").write(issued.certificate)
"""

from dataclasses import dataclass

from capsidpy.guest import Client, _client, _milliseconds, _segment


@dataclass(frozen=True)
class Issued:
    certificate: str
    key: str | None
    bundle: str
    expires_at: int


class CertificateAuthority:
    """A certificate authority that the sandbox's launch binds."""

    def __init__(self, name: str, client: Client | None = None) -> None:
        self.name = name
        self.client = _client(client)

    def _path(self, route: str) -> str:
        return f"/ca/{_segment(self.name)}/{route}"

    def issue(
        self,
        names: list[str] | None = None,
        csr: str | None = None,
        lifetime: float | None = None,
    ) -> Issued:
        """A certificate for `names` with a new key, or for the key of `csr`.

        `lifetime` is in seconds; the authority's default applies when it is None.
        """
        body: dict = {}
        if names:
            body["names"] = list(names)
        if csr is not None:
            body["csr"] = csr
        if lifetime is not None:
            body["lifetime_ms"] = _milliseconds(lifetime)
        reply = self.client.call("POST", self._path("issue"), body=body)
        return Issued(
            certificate=reply["certificate"],
            key=reply.get("key"),
            bundle=reply["bundle"],
            expires_at=reply["expires_at"],
        )

    def sign_host(
        self, public_key: str, names: list[str], lifetime: float | None = None
    ) -> str:
        """An SSH host certificate for `public_key`, an `authorized_keys` line,
        valid for `names`, as a line for `<key>-cert.pub`."""
        body: dict = {"public_key": public_key, "principals": list(names)}
        if lifetime is not None:
            body["lifetime_ms"] = _milliseconds(lifetime)
        return self.client.call("POST", self._path("sign-host"), body=body)[
            "certificate"
        ]

    def bundle(self) -> str:
        """What verifies the authority's certificates: PEM roots for TLS, and
        `authorized_keys` lines for SSH."""
        return self.client.call("GET", self._path("bundle"))["bundle"]
