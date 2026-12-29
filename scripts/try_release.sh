#!/usr/bin/env bash
# Installs the release in DIRECTORY with its own install.sh, uses it, and
# removes it again: scripts/try_release.sh DIRECTORY
#
# It changes the machine it runs on, so it is for one that is thrown away, such
# as a runner of GitHub's.

set -euxo pipefail

export CAPSID_DOWNLOAD_URL=http://127.0.0.1:8000
python3 -m http.server 8000 --bind 127.0.0.1 --directory "$1" &
server=$!
trap 'kill "$server"' EXIT

fetch_script() {
    curl --fail --silent --show-error --retry 10 --retry-connrefused \
        "$CAPSID_DOWNLOAD_URL/install.sh"
}

capsid() {
    sudo /usr/local/bin/capsid "$@"
}

# The command alone, as a user.
fetch_script | sh
"$HOME/.local/bin/capsid" version

# A server, with a sandbox that keeps its memory while it sleeps.
fetch_script | sudo --preserve-env=CAPSID_DOWNLOAD_URL sh
capsid run --rm docker.io/library/alpine:3.22 -- echo hello
capsid run -d --name box docker.io/library/alpine:3.22 -- sleep infinity
capsid exec box -- sh -c 'echo kept > /dev/shm/note'
capsid sleep box
capsid exec box -- grep -x kept /dev/shm/note
capsid rm --force box
capsid uninstall --purge --yes
test ! -e /opt/capsid
