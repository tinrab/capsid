"""Runs only inside the application VM, using the image's Python and CA store."""
import hashlib
import http.client
import json
import socket
import ssl

host = "example.com"
result = {"resolved_ipv4": sorted({v[4][0] for v in socket.getaddrinfo(host, 80, socket.AF_INET, socket.SOCK_STREAM)})}
plain = http.client.HTTPConnection(host, 80, timeout=10)
plain.request("GET", "/")
response = plain.getresponse()
body = response.read(65537)
assert response.status in (200, 301, 302, 307, 308) and len(body) <= 65536
result["http"] = {"status": response.status, "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest()}
plain.close()
context = ssl.create_default_context()
assert context.check_hostname and context.verify_mode == ssl.CERT_REQUIRED
https = http.client.HTTPSConnection(host, 443, context=context, timeout=10)
https.request("GET", "/")
certificate = https.sock.getpeercert(binary_form=True)
result["tls"] = {"version": https.sock.version(), "cipher": https.sock.cipher()[0], "certificate_sha256": hashlib.sha256(certificate).hexdigest()}
response = https.getresponse()
body = response.read(65537)
assert response.status == 200 and b"Example Domain" in body and len(body) <= 65536
result["https"] = {"status": response.status, "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(), "certificate_verified": True}
https.close()
untrusted = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
try:
    with socket.create_connection((host, 443), timeout=10) as tcp:
        with untrusted.wrap_socket(tcp, server_hostname=host):
            raise AssertionError("a TLS context without trusted CAs accepted the server")
except ssl.SSLCertVerificationError:
    result["untrusted_certificate_rejected"] = True
print(json.dumps(result))
