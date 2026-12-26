"""Programs that the suites run in their guests, most of them for BusyBox."""

import shlex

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

# Answers one upgrade on each connection, and then says what it hears.
ECHO = r"""#!/bin/sh
while read -r line && [ "$line" != "$(printf '\r')" ]; do :; done
printf 'HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n'
exec /bin/busybox cat
"""
# `SERVER`, with `ECHO` at port 8081.
UPGRADING = (
    f"printf %s {shlex.quote(ECHO)} > /tmp/upgrade; "
    "/bin/busybox chmod +x /tmp/upgrade; "
    "/bin/busybox nc -lk -p 8081 -e /tmp/upgrade & " + SERVER
)

# Counts the starts of one writable disk, for a job that retries.
COUNTER = 'n=0; if [ -e /tmp/count ]; then n=$(cat /tmp/count); fi; n=$((n+1)); echo "$n" > /tmp/count; echo "attempt-$n"; '
LOOP = "while :; do sleep 1; done"

# A Python program that writes the lifecycle events of its sandbox to a file.
WATCH = """
import json, time, urllib.request
after = 0
while True:
    url = f"http://127.0.0.1:7377/v1/self/events?after={after}&wait_ms=30000"
    try:
        with urllib.request.urlopen(url, timeout=40) as response:
            page = json.load(response)
    except OSError:
        time.sleep(0.2)
        continue
    with open("/root/events", "a") as out:
        for event in page["events"]:
            out.write(json.dumps(event) + "\\n")
    after = page["next"]
"""

# A Python program that keeps changing 64 MiB of memory, and writes a line to
# `/root/torn` when a page isn't what it last put there.
CHURN = """
import os, random, time, zlib
PAGE, PAGES = 4096, 16384
memory, sums = bytearray(PAGE * PAGES), [0] * PAGES
for number in range(PAGES):
    page = os.urandom(PAGE)
    memory[number * PAGE:(number + 1) * PAGE] = page
    sums[number] = zlib.crc32(page)
open("/root/churning", "w").close()
while True:
    for number in random.sample(range(PAGES), 500):
        start = number * PAGE
        if zlib.crc32(memory[start:start + PAGE]) != sums[number]:
            open("/root/torn", "a").write(f"page {number}\\n")
        page = os.urandom(PAGE)
        memory[start:start + PAGE] = page
        sums[number] = zlib.crc32(page)
    time.sleep(0.05)
"""
