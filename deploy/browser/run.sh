#!/bin/sh
# The three entry points use the same read-only browser installation.
set -eu
umask 077
runtime=$(dirname "$(dirname "$(readlink -f "$0")")")
case "${0##*/}" in
  playwright-cli) program=/opt/browser/node_modules/.bin/playwright-cli ;;
  playwright-python) program=/opt/venv/bin/python ;;
  playwright) program=/opt/venv/bin/playwright ;;
  *) exit 2 ;;
esac

# Share CLI sockets across exec calls only for the same working directory.
work=$(pwd -P)
key=$(printf '%s' "$work" | sha256sum | cut -d' ' -f1)
state="$HOME/.cache/purin-browser/$key"
mkdir -p "$state"
set -- env -i PATH=/opt/venv/bin:/usr/bin:/bin LANG=C.UTF-8 HOME=/home/browser \
  XDG_CACHE_HOME=/tmp/cache XDG_CONFIG_HOME=/tmp/config PLAYWRIGHT_BROWSERS_PATH=/opt/chromium \
  /usr/bin/bwrap --unshare-user --unshare-pid --unshare-ipc --unshare-uts --new-session \
  --ro-bind "$runtime/rootfs" / --proc /proc --dev /dev --tmpfs /dev/shm \
  --ro-bind /etc/resolv.conf /etc/resolv.conf --bind "$state" /tmp \
  --bind "$work" /work --chdir /work -- "$program" "$@"

# Bubblewrap's PID namespace supervisor outlives the CLI while a named session is open.
# Keep its output descriptors separate from the short-lived caller's capture pipe.
if [ "${0##*/}" = playwright-cli ] && [ ! -t 1 ]; then
  output=$(mktemp)
  trap 'rm -f -- "$output"' EXIT
  code=0
  "$@" >"$output" 2>&1 || code=$?
  cat "$output"
  exit "$code"
fi
exec "$@"
