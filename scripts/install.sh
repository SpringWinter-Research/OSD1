#!/bin/sh
# Install the 2026-11-30 simple-mode binary.
#   curl -fsSL https://raw.githubusercontent.com/SpringWinter-Research/OSD1/main/scripts/install.sh | sh
# Debian and Ubuntu:
#   curl -fsSL .../install.sh | sh -s -- apt
# That path packs the binary and runs apt-get install on the package.
set -eu

version="2026-11-30"
deb_version="2026.11.30-1"
base="https://github.com/SpringWinter-Research/OSD1/releases/download/${version}"

mode="${1:-bin}"
if [ "$#" -gt 1 ]; then
  echo "usage: install.sh [apt]" >&2
  exit 1
fi
case "$mode" in
  bin|apt) ;;
  *)
    echo "usage: install.sh [apt]" >&2
    exit 1
    ;;
esac

os=$(uname -s)
if [ "$os" != "Linux" ]; then
  echo "The ${version} release files are linux/arm64 and linux/amd64." >&2
  echo "On macOS:" >&2
  echo "  brew tap springwinter-research/osd1 https://github.com/SpringWinter-Research/OSD1" >&2
  echo "  brew trust springwinter-research/osd1" >&2
  echo "  brew install osd1" >&2
  exit 1
fi

arch=$(uname -m)
case "$arch" in
  x86_64|amd64)
    asset="osd1-linux-amd64"
    sha="e0a72525c6c8afe2f4b876775e52fd27b1cc0b8941f627be84edacfac9585bd2"
    deb_arch="amd64"
    ;;
  aarch64|arm64)
    asset="osd1-linux-arm64"
    sha="16e37b14abc6d62f146d8a6b8976c430f9b7daa5b5c9fd3209daf02f1dfaf0a8"
    deb_arch="arm64"
    ;;
  *)
    echo "unsupported architecture: $arch" >&2
    exit 1
    ;;
esac

if ! command -v curl >/dev/null 2>&1; then
  echo "curl is required" >&2
  exit 1
fi

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL -o "$tmp/osd1" "${base}/${asset}"
chmod 755 "$tmp/osd1"

if command -v sha256sum >/dev/null 2>&1; then
  got=$(sha256sum "$tmp/osd1" | awk '{print $1}')
else
  got=$(shasum -a 256 "$tmp/osd1" | awk '{print $1}')
fi
if [ "$got" != "$sha" ]; then
  echo "checksum mismatch for ${asset}" >&2
  exit 1
fi

run_root() {
  if [ "$(id -u)" -eq 0 ]; then
    "$@"
  elif command -v sudo >/dev/null 2>&1; then
    sudo "$@"
  else
    echo "root is required to write the install path" >&2
    exit 1
  fi
}

if [ "$mode" = "apt" ]; then
  if ! command -v apt-get >/dev/null 2>&1 || ! command -v dpkg-deb >/dev/null 2>&1; then
    echo "apt mode needs apt-get and dpkg-deb" >&2
    exit 1
  fi
  stage="$tmp/pkg"
  mkdir -p "$stage/DEBIAN" "$stage/usr/bin"
  cp "$tmp/osd1" "$stage/usr/bin/osd1"
  chmod 755 "$stage/usr/bin/osd1"
  cat >"$stage/DEBIAN/control" <<EOF
Package: osd1
Version: ${deb_version}
Section: database
Priority: optional
Architecture: ${deb_arch}
Maintainer: OSD1 contributors <osd1@users.noreply.github.com>
Homepage: https://github.com/SpringWinter-Research/OSD1
Description: One SQLite database file behind an HTTP API
 Serves native SQL over the Cloudflare D1 HTTP shape.
EOF
  deb="$tmp/osd1_${deb_version}_${deb_arch}.deb"
  dpkg-deb --root-owner-group --build "$stage" "$deb" >/dev/null
  run_root env DEBIAN_FRONTEND=noninteractive apt-get install -y "$deb"
  echo "installed package osd1 ${deb_version}"
  exit 0
fi

if [ -n "${OSD1_INSTALL_DIR:-}" ]; then
  dest=$OSD1_INSTALL_DIR
elif [ "$(id -u)" -eq 0 ] || [ -w /usr/local/bin ]; then
  dest=/usr/local/bin
else
  dest=${HOME}/.local/bin
fi

mkdir -p "$dest" 2>/dev/null || true
if [ -w "$dest" ]; then
  install -m 755 "$tmp/osd1" "$dest/osd1"
else
  run_root install -m 755 "$tmp/osd1" "$dest/osd1"
fi
echo "installed $dest/osd1"
case ":$PATH:" in
  *":$dest:"*) ;;
  *) echo "add $dest to PATH" ;;
esac
