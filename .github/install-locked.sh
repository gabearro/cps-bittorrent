#!/usr/bin/env bash
# Install the lockfile on a fresh CI runner. Fetch the index before checkout
# of any dependencies so a failed install or checksum is never retried.
set -euo pipefail

if ! nimble refresh --packageListOnly -y; then
  # The short GitHub URL sometimes returns 404. Use the same official
  # repository with the fully qualified branch name and Nimble's validator.
  echo "Retrying the Nimble package list from nim-lang/packages"
  nimble refresh --packageListOnly -y \
    https://raw.githubusercontent.com/nim-lang/packages/refs/heads/master/packages.json
  # Nimble names an explicit URL 'commandline'. Install looks for 'official'.
  packages=${NIMBLE_DIR:-"$HOME/.nimble"}
  mv "$packages/packages_commandline.json" "$packages/packages_official.json"
fi

nimble install -d -y
nimble setup -y
