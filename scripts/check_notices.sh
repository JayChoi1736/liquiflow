#!/usr/bin/env bash
# Fails when LICENSE is missing, or the Liquibook notice no longer matches the
# submodule's license.txt or the pinned submodule commit, so a submodule update
# cannot drop the notice.
#   scripts/check_notices.sh                  check the repository
#   scripts/check_notices.sh dist/*.tar.gz    also check release tarballs contain it
set -euo pipefail
cd "$(dirname "$0")/.."

src=third_party/liquibook/license.txt
copy=licenses/liquibook.txt
notices=THIRD_PARTY_NOTICES.md
license=LICENSE
fail=0

if [ ! -f "$license" ]; then
  echo "notices: $license missing" >&2
  fail=1
fi

if [ ! -f "$src" ]; then
  echo "notices: $src missing (git submodule update --init --recursive)" >&2
  exit 1
fi
if ! cmp -s "$src" "$copy"; then
  echo "notices: $copy differs from $src; copy it again (cp $src $copy)" >&2
  fail=1
fi
# The text block in THIRD_PARTY_NOTICES.md must be the same license, byte for byte.
if ! awk '/^```text$/{on=1; next} /^```$/{on=0} on' "$notices" | cmp -s - "$src"; then
  echo "notices: the license block in $notices differs from $src" >&2
  fail=1
fi
pinned=$(git rev-parse HEAD:third_party/liquibook 2>/dev/null || git -C third_party/liquibook rev-parse HEAD)
if ! grep -q "Pinned commit: $pinned" "$notices"; then
  echo "notices: $notices does not name the pinned liquibook commit $pinned" >&2
  fail=1
fi

for tarball in "$@"; do
  list=$(tar -tzf "$tarball")
  for f in "$license" "$notices" "$copy"; do
    # Literal match on <package dir>/<path>; a regex would let "." match any character.
    entry=$(awk -v f="$f" '{ p = $0; sub(/^[^\/]+\//, "", p); if (p == f) { print; exit } }' <<<"$list")
    if [ -z "$entry" ] || ! tar -xzOf "$tarball" "$entry" | cmp -s - "$f"; then
      echo "notices: $tarball does not contain the current $f" >&2
      fail=1
    fi
  done
done

[ "$fail" = 0 ] && echo "notices: ok"
exit "$fail"
