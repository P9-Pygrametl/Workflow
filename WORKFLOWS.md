# Workflows

`Workflow` benchmarks several pygrametl ETL implementations that load the same
star schema from a generated PostgreSQL source. The unified runner compares
CPython 3.15 (GIL), free-threaded CPython 3.15t, and Jython 2.7. The benchmarked
list is in [`run_all/config.py`](run_all/config.py#L82) (`MODES`).

All implementations share the same data flow: read `downloadlog` and
`testresults`, merge-join and transform them, update the page/date/test
dimensions, and bulk-load the facts.

| File | Name used in the paper |
|------|------------------------|
| [`shared/cpygrametl1_db.py`](shared/cpygrametl1_db.py) | sequential; sequential free-threading |
| [`shared/cpygrametl1_async_db.py`](shared/cpygrametl1_async_db.py) | sequential async; sequential free-threading async |
| [`shared/cpygrametl2_db.py`](shared/cpygrametl2_db.py) | multiprocessing; free-threading |
| [`shared/cpygrametl2_async_db.py`](shared/cpygrametl2_async_db.py) | multiprocessing async; free-threading async |
| [`pipelined/pipelined_sequential.py`](pipelined/pipelined_sequential.py) | pipeline sequential |
| [`pipelined/pipelined_parallel.py`](pipelined/pipelined_parallel.py) | pipeline multiprocessing; pipeline free-threading |
| [`jython/pygrametl1.py`](jython/pygrametl1.py) | jython sequential |
| [`jython/pygrametl2.py`](jython/pygrametl2.py) | jython multiprocessing |

Where a file has two names, the first is the CPython 3.15 (GIL) run and the
second is the CPython 3.15t (free-threading) run.

## Shared implementations

### cpygrametl1_db

[`shared/cpygrametl1_db.py`](shared/cpygrametl1_db.py#L28) is used as a workflow
to benchmark the plain sequential path: a regular `ConnectionWrapper`,
`SQLSource`/`MergeJoiningSource`, and `BulkFactTable` over `COPY`. It doubles as
the correctness oracle in `run_all`.

### cpygrametl2_db

[`shared/cpygrametl2_db.py`](shared/cpygrametl2_db.py#L43) is used as a workflow
to test pygrametl's parallel tables (decoupled dimensions and fact table,
`DimensionPartitioner`, shared connection and ID factory) with both
multiprocessing on CPython 3.15 and free-threading on CPython 3.15t.

## Async

### cpygrametl1_async_db

[`shared/cpygrametl1_async_db.py`](shared/cpygrametl1_async_db.py#L44) is used as
a workflow to test async extraction (`AsyncSQLSource` + `AsyncMergeJoiningSource`
with `PREFETCH`) while keeping warehouse writes sequential.

### cpygrametl2_async_db

[`shared/cpygrametl2_async_db.py`](shared/cpygrametl2_async_db.py#L49) is used as
a workflow to test async extraction combined with the parallel warehouse layout
from `cpygrametl2_db`.

## Pipelined

### pipelined_sequential

[`pipelined/pipelined_sequential.py`](pipelined/pipelined_sequential.py#L29) is
used as a workflow to test `PipelinedConnectionWrapper` in a single process.

### pipelined_parallel

[`pipelined/pipelined_parallel.py`](pipelined/pipelined_parallel.py#L60) is used
as a workflow to test `PipelinedConnectionWrapper` with both multiprocessing
(CPython 3.15) and free-threading (CPython 3.15t), where `pygrametl.parallel`
switches between processes and threads based on the GIL. The same file is run as
both modes in [`run_all/config.py`](run_all/config.py#L132).

## Jython

### pygrametl1

[`jython/pygrametl1.py`](jython/pygrametl1.py#L116) is used as a workflow to
compare the legacy sequential Jython/JDBC path
(`BackgroundJDBCConnectionWrapper`) against the CPython runs.

### pygrametl2

[`jython/pygrametl2.py`](jython/pygrametl2.py#L183) is used as a workflow to
compare the legacy parallel Jython path (`JDBCConnectionWrapper` and the same
parallel table layout) against the CPython runs.

### jython_dw

[`jython/jython_dw.py`](jython/jython_dw.py#L54) supports both Jython workflows by
opening JDBC connections, loading `.env`, and holding the shared source queries.
Setup and commands are in [Adding Jython support](README.md#adding-jython-support).

## Unified benchmark runner

`python -m run_all.main` runs every workflow with the same lifecycle and metrics.

- [`run_all/main.py`](run_all/main.py) runs each mode as a subprocess, resets and
  validates the warehouse, and stores the result.
- [`run_all/config.py`](run_all/config.py) defines the `MODES` list, paths,
  database settings, and interpreters.
- [`run_all/affinity.py`](run_all/affinity.py) pins the runner process tree to
  the P-cores and verifies that PostgreSQL runs on the E-cores.
- [`run_all/measure.py`](run_all/measure.py) measures wall time, CPU time, peak
  PSS/RSS, return code, and versions.
- [`run_all/validation.py`](run_all/validation.py) checks row counts, orphaned
  facts, and the optional warehouse fingerprint.
- [`run_all/results.py`](run_all/results.py) stores results in `data/results.db`
  and exports them to `data/runs.csv`.
- [`run_all/tuning.py`](run_all/tuning.py) defines the tunable knobs, levels, and
  `ETL_*` environment mapping.
- [`run_all/tune.py`](run_all/tune.py#L577) performs the coordinate-descent search
  and writes `data/tuned.json`.
- [`run_all/scale.py`](run_all/scale.py#L306) measures scaling across 1, 2, 4,
  and 8 P-cores with `taskset`.

## Data generation

- [`datagenerator/datagenerator_db.py`](datagenerator/datagenerator_db.py#L219)
  generates the PostgreSQL source tables; `generate(pages)` is reused by the
  runner, tuner, and scaling script.
- [`datagenerator/datagenerator.py`](datagenerator/datagenerator.py#L54) is the
  original file-based generator configured by a `params` module.
- `params-5.py`, `params-25.py`, `params-50.py`, and `params-100.py` are presets
  for the original generator.
