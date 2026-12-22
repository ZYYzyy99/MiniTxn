#!/usr/bin/env bash
# Foreground supervisor. Run CLI in a second terminal. Ctrl-C stops the cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="$PWD/src${PYTHONPATH:+:$PYTHONPATH}"
exec python -m minitxn.cluster "$@"
