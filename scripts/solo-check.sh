#!/usr/bin/env bash
# Convenience wrapper for scripts/solo_check.py.
#
#   scripts/solo-check.sh                 # default: mktemp -d /tmp/solo-check.XXXXXXXX
#   scripts/solo-check.sh --out-dir DIR   # explicit output directory
#   scripts/solo-check.sh --compose        # test the docker compose stack
#
# All arguments are forwarded to scripts/solo_check.py.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 "$HERE/solo_check.py" "$@"
