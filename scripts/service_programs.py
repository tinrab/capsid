"""Shell programs for the BusyBox HTTP service the service suites run in their guests."""

PROGRAM = """mkdir -p /tmp/www/cgi-bin
echo served > /tmp/www/data
printf '#!/bin/sh\nsleep 3\necho Content-Type: text/plain\necho\necho slow\n' > /tmp/www/cgi-bin/slow
printf '#!/bin/sh\necho Content-Type: text/plain\necho\nwhile :; do echo tick; sleep 1; done\n' > /tmp/www/cgi-bin/stream
/bin/busybox chmod +x /tmp/www/cgi-bin/slow /tmp/www/cgi-bin/stream
exec /bin/busybox httpd -f -p 8080 -h /tmp/www
"""
# Records each start and serves the `VALUE` environment variable as its data.
SERVER = 'echo "release=$VALUE"; echo once >> /tmp/starts; ' + PROGRAM.replace(
    "echo served > /tmp/www/data", 'printf "%s\\n" "$VALUE" > /tmp/www/data'
)
