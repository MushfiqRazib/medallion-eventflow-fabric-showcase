#!/usr/bin/env bash
# Render docs/diagrams/*.mmd to blog/images/*.png (2x, white background) for Medium and LinkedIn.
#
#   scripts/export_diagrams.sh
#
# Needs Node and a Chromium-based browser. Set CHROME to its executable if it is not at the macOS default, and MMDC to a
# local mermaid-cli binary to skip the npx download (useful behind a TLS-intercepting proxy).
set -euo pipefail

cd "$(dirname "$0")/.."
CHROME="${CHROME:-/Applications/Google Chrome.app/Contents/MacOS/Google Chrome}"
MMDC="${MMDC:-npx -y @mermaid-js/mermaid-cli}"
CONFIG="$(mktemp)"
trap 'rm -f "$CONFIG"' EXIT
printf '{"executablePath":"%s","args":["--no-sandbox"]}' "$CHROME" > "$CONFIG"

mkdir -p blog/images
for src in docs/diagrams/*.mmd; do
  name="$(basename "${src%.mmd}")"
  $MMDC -p "$CONFIG" -i "$src" -o "blog/images/${name}.png" -s 3 -b white >/dev/null
  echo "blog/images/${name}.png"
done
