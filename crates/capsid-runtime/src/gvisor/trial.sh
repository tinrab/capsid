# Saves a sandbox and restores it, in namespaces that end with this script and
# take all it started with them.
set -e
runsc=$1
directory=$2

run() {
    "$runsc" --root="$directory/state" --network=none --ignore-cgroups --overlay2=none "$@" </dev/null
}

run run --detach --bundle="$directory/bundle" trial
run exec trial /agent stopped
run checkpoint --compression=none --image-path="$directory/saved" trial
run delete --force trial
run restore --detach --image-path="$directory/saved" --bundle="$directory/bundle" trial
run exec trial /agent stopped
