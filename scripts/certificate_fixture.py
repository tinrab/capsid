"""Certificates and SSH keys for acceptance suites, made with OpenSSL and OpenSSH."""

import subprocess

EC = ("-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes")

DAYS = ("-days", "2")


def openssl(*argv, input=None, check=True):
    """The finished `openssl` command; its output is bytes."""
    return subprocess.run(
        ["openssl", *map(str, argv)],
        input=input,
        capture_output=True,
        check=check,
        timeout=60,
    )


def self_signed(directory, name, *names):
    """Write a certificate `NAME.crt` that signed itself, with its key `NAME.key`,
    for `names`, such as `DNS:localhost`. Returns the certificate's path."""
    certificate = directory / f"{name}.crt"
    openssl(
        *("req", "-x509", *EC, *DAYS, "-subj", f"/CN={name}"),
        *("-addext", f"subjectAltName={','.join(names)}"),
        *("-addext", "keyUsage=critical,digitalSignature,keyCertSign"),
        *("-keyout", certificate.with_suffix(".key"), "-out", certificate),
    )
    return certificate


def signed(directory, name, *names, authority=None):
    """Write a certificate `NAME.crt` for `names`, with its key `NAME.key`, that a
    new authority signed, since rustls takes no authority's certificate as a
    server's. Returns the path of the authority's certificate, `ca.crt` in the
    directory `authority` or beside the other."""
    authority = authority or directory
    ca, ca_key = authority / "ca.crt", authority / "ca.key"
    openssl(
        *("req", "-x509", *EC, *DAYS, "-subj", "/CN=Test CA"),
        *("-addext", "basicConstraints=critical,CA:TRUE"),
        *("-addext", "keyUsage=critical,keyCertSign,cRLSign"),
        *("-keyout", ca_key, "-out", ca),
    )
    request, extensions = authority / f"{name}.csr", authority / f"{name}.ext"
    openssl(
        *("req", "-new", *EC, "-subj", f"/CN={name}"),
        *("-keyout", directory / f"{name}.key", "-out", request),
    )
    extensions.write_text(
        f"subjectAltName={','.join(names)}\nbasicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n"
    )
    openssl(
        *("x509", "-req", "-in", request, "-CA", ca, "-CAkey", ca_key),
        *("-CAcreateserial", *DAYS, "-extfile", extensions),
        *("-out", directory / f"{name}.crt"),
    )
    return ca


def ssh_keygen(*argv):
    """What an `ssh-keygen` command prints."""
    return subprocess.run(
        ["ssh-keygen", *map(str, argv)],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    ).stdout


def ssh_key(path, comment=""):
    """Write a new Ed25519 key to `path`, with its public key at `PATH.pub`, whose
    path is returned."""
    ssh_keygen("-q", "-t", "ed25519", "-N", "", "-C", comment, "-f", path)
    return path.with_name(f"{path.name}.pub")
