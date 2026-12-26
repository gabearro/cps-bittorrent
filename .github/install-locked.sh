#!/usr/bin/env bash
# Keep dependency and checksum failures separate from index download failures.
set -euo pipefail

if ! nimble refresh --packageListOnly -y; then
  # The registry and raw file endpoint can both fail on hosted runners.
  # Fetch the same official package list over Git, as we do for the packages.
  echo "Fetching the official Nimble package list via Git"
  checkout=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/nim-packages.XXXXXXXX")
  git clone --quiet --depth 1 --no-checkout https://github.com/nim-lang/packages.git "$checkout"
  git -C "$checkout" show HEAD:packages.json > "$checkout/packages.json"
  python3 -m json.tool "$checkout/packages.json" >/dev/null
  packages=${NIMBLE_DIR:-"$HOME/.nimble"}
  mkdir -p "$packages"
  install -m 0644 "$checkout/packages.json" "$packages/packages_official.json"
fi

nimble install -d -y
nimble setup -y
