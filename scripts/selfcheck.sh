#!/usr/bin/env bash
# Reproducible self-check entry point for the solo capture-relay deliverable.
#
# Usage:
#   bash scripts/selfcheck.sh [--output-dir DIR] [--mode auto|direct|compose|external]
#                             [--strict-perf] [other selfcheck.py args]
#
# Without --output-dir a private directory /tmp/solo-check.XXXXXXXX is created
# and removed after the run (the stable report is always copied to
# <repo>/verification/).  The script exits with the self-check exit code.
set -u

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

OUT_DIR=""
ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    -o|--output-dir)
      OUT_DIR="$2"; shift 2 ;;
    --output-dir=*)
      OUT_DIR="${1#--output-dir=}"; shift ;;
    *)
      ARGS+=("$1"); shift ;;
  esac
done

if [ -z "$OUT_DIR" ]; then
  OUT_DIR="$(mktemp -d /tmp/solo-check.XXXXXXXX)"
  CREATED_TMP=1
else
  mkdir -p "$OUT_DIR"
  CREATED_TMP=0
fi

echo "[selfcheck] repo=$REPO_ROOT"
echo "[selfcheck] output=$OUT_DIR"

cd "$REPO_ROOT"
python3 -I "$SCRIPT_DIR/selfcheck.py" --output-dir "$OUT_DIR" "${ARGS[@]}"
RC=$?

if [ "$CREATED_TMP" -eq 1 ]; then
  rm -rf "$OUT_DIR"
fi

exit "$RC"
