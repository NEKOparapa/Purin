#!/usr/bin/env bash
# Provision a new, inactive browser runtime. No changes to Purin's own venv or service.
set -euo pipefail
umask 022
dir=$(cd "$(dirname "$0")" && pwd -P)
requirements=${1:?Pass the requirements exported from the browser dependency group}
version=${2:?Pass a new runtime directory name}
[[ $EUID == 0 && $version =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ && -s $requirements ]]
command -v bwrap >/dev/null
command -v debootstrap >/dev/null
mirror=${UBUNTU_MIRROR:-https://archive.ubuntu.com/ubuntu}
runtime=/opt/purin/browser/$version
root=$runtime/rootfs
install -d /opt/purin/browser
mkdir "$runtime"

# The generic Ubuntu bootstrap script also works on hosts predating Noble.
debootstrap --no-merged-usr --variant=minbase --components=main,universe \
    --include=ca-certificates,python3,python3-venv,libatomic1 \
    --keyring=/usr/share/keyrings/ubuntu-archive-keyring.gpg \
    noble "$root" "$mirror" /usr/share/debootstrap/scripts/gutsy
for suite in noble noble-updates noble-security; do
    echo "deb $mirror $suite main universe"
done > "$root/etc/apt/sources.list"

inside() {
    chroot "$root" /usr/bin/env -i HOME=/root DEBIAN_FRONTEND=noninteractive \
        PATH=/opt/venv/bin:/usr/sbin:/usr/bin:/sbin:/bin PLAYWRIGHT_BROWSERS_PATH=/opt/chromium \
        "$@"
}
inside apt-get update
inside apt-get -y --no-install-recommends upgrade
inside python3 -m venv /opt/venv
install -d "$root/opt/browser" "$root/home/browser/.playwright" "$root/work"
install -m 644 "$requirements" "$root/opt/browser/browser-req.txt"
install -m 644 "$dir"/package{,-lock}.json "$root/opt/browser/"
inside pip install --no-cache-dir --disable-pip-version-check --only-binary=:all: \
    --index-url "${PIP_INDEX_URL:-https://pypi.org/simple}" --require-hashes \
    -r /opt/browser/browser-req.txt
inside npm ci --prefix /opt/browser --ignore-scripts --no-fund --no-audit
inside playwright install-deps chromium
inside apt-get clean
inside env PLAYWRIGHT_DOWNLOAD_HOST="${PLAYWRIGHT_DOWNLOAD_HOST:-}" \
    playwright install --only-shell chromium

# The CLI bundles its own Playwright release. Point both clients at the same browser.
shell=$(find "$root/opt/chromium" -type f -name chrome-headless-shell -print -quit)
test -x "$shell"
ln -s "${shell#"$root"}" "$root/opt/chromium-shell"
install -m 644 "$dir/cli.config.json" "$root/home/browser/.playwright/cli.config.json"
install -D -m 755 "$dir/run.sh" "$runtime/bin/run.sh"
for name in playwright-cli playwright-python playwright; do
    ln -s run.sh "$runtime/bin/$name"
done
echo "Browser runtime ready in $runtime/bin"
