#!/usr/bin/env bash
# Root convenience entrypoint: run the full GSB acceptance self-check.
# Everything is executed from the workspace source tree; no Docker required for
# the default standalone mode. Use `check.sh --compose` after `docker compose up`.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "$ROOT/scripts/solo-check.sh" "$@"
