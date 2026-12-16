"""KMS keys from inside a sandbox: encryption and signing on the leader.

A sandbox uses the keys its launch binds, with `--kms orders` for every
operation or `--kms orders:encrypt` for only what reveals nothing: encrypt,
rewrap, data keys, verify, and the public key. The key never leaves the
leader; each call is one operation there, on at most 64 KiB.

    orders = capsid.KmsKey("orders")
    sealed = orders.encrypt(b"card on file", context=b"order 7")
    assert orders.decrypt(sealed, context=b"order 7") == b"card on file"
"""

import base64
import urllib.parse
from dataclasses import dataclass
from typing import Any

from capsid.guest import Client

Data = bytes | str


@dataclass(frozen=True)
class DataKey:
    plaintext: bytes
    ciphertext: str


def _bytes(value: Data) -> bytes:
    return value.encode() if isinstance(value, str) else bytes(value)


def _base64(value: Data) -> str:
    return base64.b64encode(_bytes(value)).decode()


class KmsKey:
    """A KMS key that the sandbox's launch binds."""

    def __init__(
        self,
        name: str,
        client: Client | None = None,
        socket_path: str | None = None,
        timeout: float = 45,
    ) -> None:
        self.name = name
        self.client = client or Client(socket_path, timeout)

    def _use(self, op: str, **fields: Any) -> dict[str, Any]:
        body = {
            "op": op,
            **{name: value for name, value in fields.items() if value is not None},
        }
        return self.client.call(
            "POST", f"/kms/{urllib.parse.quote(self.name)}", body=body
        )

    def _context(self, context: Data | None) -> str | None:
        return None if context is None else _base64(context)

    def encrypt(self, plaintext: Data, context: Data | None = None) -> str:
        """A ciphertext, `capsid:v<N>:<base64>`; decrypting it needs the same `context`."""
        return self._use(
            "encrypt", plaintext=_base64(plaintext), context=self._context(context)
        )["ciphertext"]

    def decrypt(self, ciphertext: str, context: Data | None = None) -> bytes:
        reply = self._use(
            "decrypt", ciphertext=ciphertext, context=self._context(context)
        )
        return base64.b64decode(reply["plaintext"])

    def rewrap(self, ciphertext: str, context: Data | None = None) -> str:
        """The ciphertext encrypted again under the newest version, without revealing it."""
        return self._use(
            "rewrap", ciphertext=ciphertext, context=self._context(context)
        )["ciphertext"]

    def data_key(self, context: Data | None = None) -> DataKey:
        """A new 256-bit key, and its ciphertext to store beside what it encrypts."""
        reply = self._use("data_key", context=self._context(context))
        return DataKey(base64.b64decode(reply["plaintext"]), reply["ciphertext"])

    def sign(self, message: Data) -> str:
        return self._use("sign", message=_base64(message))["signature"]

    def verify(self, message: Data, signature: str) -> bool:
        return self._use("verify", message=_base64(message), signature=signature)[
            "valid"
        ]

    def public_key(self) -> str:
        """The PEM public key of the newest version of an ecdsa-p256 or ed25519 key."""
        return self._use("public_key")["public_key"]
