#!/usr/bin/env bash
##
## Set the release version in the VERSION file.
##
## Usage: ./scripts/set_version.sh X.Y.Z
##
set -euo pipefail

VERSION_FILE="$(cd "$(dirname "$0")/.." && pwd)/VERSION"
VERSION="${1:-}"

if [[ ! "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "[ERROR] Usage: $0 X.Y.Z (got: '${VERSION}')" >&2
    exit 1
fi

echo "$VERSION" > "$VERSION_FILE"
echo "VERSION=$VERSION"
