#!/usr/bin/env bash
# Overnight bulk-mode experiments. Run after the latency experiment finishes.
#
# Usage:
#   nohup bash scripts/overnight_bulk.sh > /dev/null 2>&1 &
# or:
#   tmux new -d -s bulk 'bash scripts/overnight_bulk.sh'

set -uo pipefail

cd "$(dirname "$0")/.." || exit 1

LOG="data/overnight-bulk-$(date +%Y%m%d-%H%M).log"
exec > >(tee -a "$LOG") 2>&1

P_CORES="${P_CORES:-0-7}"

echo "Log: $LOG"
echo "P-cores: $P_CORES"

echo
echo "=== Tuning bulk modes ==="
.venv/bin/python -m run_all.tune \
  --pages 100 \
  --repeats 2 \
  --passes 3 \
  --modes "seq_bulk@cpython-3.15" "parallel_bulk@cpython-3.15" "parallel_bulk@cpython-3.15t"
echo "tuning exit=$?"

echo
echo "=== Main results: bulk modes ==="
.venv/bin/python - <<'PY'
import sys

import run_all.main as m

keep = {
    "cpygrametl1_db@cpython-3.15",
    "seq_bulk@cpython-3.15",
    "parallel_bulk@cpython-3.15",
    "parallel_bulk@cpython-3.15t",
}
m.MODES[:] = [mode for mode in m.MODES if mode.key in keep]

sys.argv = [
    "run_all.main",
    "--page-sizes", "25", "50", "75", "100",
    "--repeats", "30",
    "--oracle-once",
    "--db", "data/results-bulk.db",
]
raise SystemExit(m.main())
PY
echo "main exit=$?"

echo
echo "=== Export bulk main results ==="
.venv/bin/python -m run_all.results \
  --db data/results-bulk.db \
  -o data/results-bulk.csv
echo "export exit=$?"

echo
echo "=== Scaling: bulk modes ==="
.venv/bin/python -m run_all.scale \
  --pages 100 \
  --cores 1 2 4 8 \
  --repeats 10 \
  --p-cores "$P_CORES" \
  --db data/scaling-bulk.db \
  --output data/scaling-bulk.csv \
  --modes "seq_bulk@cpython-3.15" "parallel_bulk@cpython-3.15" "parallel_bulk@cpython-3.15t"
echo "scaling exit=$?"

echo
echo "Done."
