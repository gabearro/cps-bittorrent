#!/bin/bash
# Add the bottle to PATH only if it matches the same stable channel as setup-nim.
set -euo pipefail
version=$(curl --proto '=https' --proto-redir '=https' -fsSL --max-time 15 --retry 2 https://nim-lang.org/channels/stable)
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
export HOMEBREW_NO_AUTO_UPDATE=1 HOMEBREW_NO_INSTALL_CLEANUP=1
brew install --force-bottle nim
bin="$(brew --prefix nim)/bin"
installed=$("$bin/nim" --version | awk '/^Nim Compiler Version / { print $4 }')
if [[ $installed != "$version" ]]; then
  echo "Homebrew has Nim $installed. The stable channel requires $version."
  exit 1
fi
"$bin/nimble" --version
echo "$bin" >> "$GITHUB_PATH"
