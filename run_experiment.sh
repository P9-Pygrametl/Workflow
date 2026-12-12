#!/usr/bin/env bash
#
# Tune every workflow at 100 pages, then run the full benchmark at
# 25, 50, 75, and 100 pages with 100 repeats.
#
# Both stages run on the P-cores and expect PostgreSQL on the E-cores
# (start the databases with docker-compose.scaling.yml). PYTHON,
# TUNE_PAGES, TUNE_REPEATS, TUNE_PASSES, BENCH_REPEATS, and LOG_DIR can be
# overridden from the environment.

set -euo pipefail

cd "$(dirname "$0")"

PYTHON="${PYTHON:-.venv/bin/python}"
TUNE_PAGES="${TUNE_PAGES:-100}"
TUNE_REPEATS="${TUNE_REPEATS:-3}"
TUNE_PASSES="${TUNE_PASSES:-3}"
BENCH_PAGES=(25 50 75 100)
BENCH_REPEATS="${BENCH_REPEATS:-100}"
LOG_DIR="${LOG_DIR:-data/logs}"

mkdir -p "$LOG_DIR"
STAMP="$(date +%Y%m%d-%H%M%S)"
TUNE_LOG="$LOG_DIR/tune-${TUNE_PAGES}-pages-$STAMP.log"
BENCH_LOG="$LOG_DIR/benchmark-$STAMP.log"

echo "=== Tuning every mode at $TUNE_PAGES pages ==="
date
echo "+ $PYTHON -m run_all.tune --pages $TUNE_PAGES --repeats $TUNE_REPEATS --passes $TUNE_PASSES"
"$PYTHON" -m run_all.tune \
    --pages "$TUNE_PAGES" \
    --repeats "$TUNE_REPEATS" \
    --passes "$TUNE_PASSES" \
    2>&1 | tee "$TUNE_LOG"

echo
echo "=== Benchmarking pages ${BENCH_PAGES[*]} with $BENCH_REPEATS repeats ==="
date
echo "+ $PYTHON -m run_all.main --page-sizes ${BENCH_PAGES[*]} --repeats $BENCH_REPEATS"
"$PYTHON" -m run_all.main \
    --page-sizes "${BENCH_PAGES[@]}" \
    --repeats "$BENCH_REPEATS" \
    2>&1 | tee "$BENCH_LOG"

echo
echo "=== Done ==="
date
echo "Tuning log:    $TUNE_LOG"
echo "Benchmark log: $BENCH_LOG"
echo "Results:       data/results.db (data/runs.csv)"
