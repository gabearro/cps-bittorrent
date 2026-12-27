#!/usr/bin/env bash
# Keep dependency and checksum failures separate from index download failures.
set -euo pipefail

# Revalidate the cached files and let Nimble resolve the lock offline.
if [[ ${CPS_NIMBLE_CACHE_HIT:-} == true ]]; then
  if (cd "$NIMBLE_DIR" && shasum -a 256 -c contents.sha256 > /dev/null) &&
     nimble install -d --offline -y && nimble setup --offline -y; then
    echo "Restored locked packages offline."
    exit 0
  fi
  echo "::notice::Incomplete package cache. Reinstalling locked dependencies."
  [[ "$NIMBLE_DIR" == "$RUNNER_TEMP/cps-nimble" ]]
  if [[ -d $NIMBLE_DIR ]]; then mv "$NIMBLE_DIR" "$NIMBLE_DIR.invalid"; fi
fi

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

if [[ -n ${CPS_NIMBLE_CACHE_HIT+x} ]]; then
  (cd "$NIMBLE_DIR" && find pkgs2 packages_official.json -type f -exec shasum -a 256 {} + > contents.sha256)
fi
