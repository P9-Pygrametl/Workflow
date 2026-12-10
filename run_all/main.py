"""Run every ETL implementation with the same lifecycle and metrics.

Each run is a subprocess so CPython 3.14, free-threaded CPython 3.14t,
and Jython can be compared in one invocation. The warehouse is reset
before every run, and wall time, CPU time, peak memory (PSS on Linux,
RSS on macOS), and warehouse row counts are recorded in one SQLite table. 
Each run is checked for orphaned facts and, by default, its warehouse fingerprint
is compared with the sequential cpygrametl1_db run.

Example:
    .venv/bin/python -m run_all.main --page-sizes 1 --repeats 1
    .venv/bin/python -m run_all.main --latencies 0,0 50,25
"""

import argparse
import json
import os
import random
import sys
import time
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from datagenerator.datagenerator_db import generate
from run_all.config import (
    DW_CONFIG,
    MODES,
    RESULTS_DB,
    SCHEMA_FILE,
    TUNED_FILE,
    Mode,
)
from run_all.latency import (
    ensure_latency_proxies,
    prepare_latency,
    reset_latency_toxics,
)
from run_all.measure import get_versions, run_child
from run_all.results import ResultsStore, RunResult
from run_all.tuning import apply_params, build_environment
from run_all.validation import validate, warehouse_state


def parse_latency_pair(value: str) -> tuple[int, int]:
    """Parse one SOURCE_RTT_MS,WAREHOUSE_RTT_MS argument."""
    parts = value.split(",")

    if len(parts) != 2:
        raise argparse.ArgumentTypeError(
            f"expected SOURCE_RTT_MS,WAREHOUSE_RTT_MS, got {value!r}"
        )

    try:
        source_rtt_ms, warehouse_rtt_ms = (int(part) for part in parts)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"latency values must be integers, got {value!r}"
        ) from None

    if source_rtt_ms < 0 or warehouse_rtt_ms < 0:
        raise argparse.ArgumentTypeError(
            f"latency values must be non-negative, got {value!r}"
        )

    return source_rtt_ms, warehouse_rtt_ms


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run every ETL implementation with unified metrics. "
            "Source data is generated once per page size, and the "
            "warehouse is reset before every run."
        )
    )
    parser.add_argument(
        "--page-sizes",
        nargs="+",
        type=int,
        default=[1],
        help="Generator page counts. Example: --page-sizes 1 10 100",
    )
    parser.add_argument(
        "--repeats",
        type=int,
        default=1,
        help="Runs per implementation and page size.",
    )
    parser.add_argument(
        "--latencies",
        nargs="+",
        type=parse_latency_pair,
        metavar="SOURCE_RTT_MS,WAREHOUSE_RTT_MS",
        default=None,
        help=(
            "Round-trip latency pairs in milliseconds, injected through "
            "Toxiproxy. Example: --latencies 0,0 50,0 50,25. When omitted, "
            "the implementations connect directly to both databases."
        ),
    )
    parser.add_argument(
        "--no-deep-validate",
        action="store_true",
        help=(
            "Skip warehouse content fingerprints. Structural checks "
            "(exit code, row counts, orphaned facts) still run."
        ),
    )
    parser.add_argument(
        "--tuned",
        type=Path,
        default=TUNED_FILE,
        help=f"Tuned parameter profile (default: {TUNED_FILE}).",
    )
    parser.add_argument(
        "--defaults",
        action="store_true",
        help="Ignore the tuned profile and use implementation defaults.",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=RESULTS_DB,
        help=f"Results database (default: {RESULTS_DB}).",
    )
    parser.add_argument(
        "--oracle-once",
        action="store_true",
        help=(
            "Run the oracle once per page size for validation and skip it "
            "in the measured repeats."
        ),
    )
    args = parser.parse_args()

    invalid = [size for size in args.page_sizes if size < 1]
    if invalid:
        parser.error(f"page sizes must be positive integers, got {invalid!r}")
    if args.repeats < 1:
        parser.error("--repeats must be at least 1")
    if args.oracle_once and args.no_deep_validate:
        parser.error("--oracle-once requires deep validation")

    args.latency_requested = args.latencies is not None
    if args.latencies is None:
        args.latencies = [(0, 0)]

    return args


def load_profile(path: Path) -> dict:
    """Read a tuned profile, returning an empty mapping when absent."""
    if not path.exists():
        return {}
    return json.loads(path.read_text())


def apply_profile(mode: Mode, profile: dict, source: str) -> Mode:
    """Return the mode with its tuned parameters applied, if present."""
    entry = profile.get(mode.key)
    if not entry:
        return mode

    params = entry.get("params")
    if not params:
        return mode

    return apply_params(mode, params, profile=f"tuned:{source}")


def run_mode(
    store: ResultsStore,
    mode: Mode,
    versions: tuple[str, str],
    pages: int,
    run_number: int,
    deep_validate: bool,
    source_rtt_ms: int | None = None,
    warehouse_rtt_ms: int | None = None,
    latency_env: dict[str, str] | None = None,
    save: bool = True,
) -> RunResult:
    """Reset the warehouse, run one implementation, validate, and save."""
    with psycopg.connect(**DW_CONFIG) as connection:
        connection.execute(SCHEMA_FILE.read_text())

    environment = build_environment(os.environ, mode.env)
    if latency_env:
        environment.update(latency_env)

    measurement = run_child(mode.command, environment)
    state = warehouse_state(deep_validate=deep_validate, config=DW_CONFIG)
    errors = validate(measurement, state, deep_validate)

    runtime_version, pygrametl_version = versions
    result = RunResult(
        timestamp=time.asctime(),
        implementation=mode.implementation,
        runtime=mode.runtime,
        pages=pages,
        run=run_number,
        source_rtt_ms=source_rtt_ms,
        warehouse_rtt_ms=warehouse_rtt_ms,
        wall_seconds=measurement.wall_seconds,
        cpu_seconds=measurement.cpu_seconds,
        cpu_percent=measurement.cpu_percent,
        peak_pss_mb=measurement.peak_pss_mb,
        peak_rss_mb=measurement.peak_rss_mb,
        page_rows=state["page"],
        test_rows=state["test"],
        date_rows=state["date"],
        fact_rows=state["testresults"],
        valid=0 if errors else 1,
        validation_error="; ".join(errors) or None,
        warehouse_signature=state["signature"],
        pygrametl_version=pygrametl_version,
        runtime_version=runtime_version,
        returncode=measurement.returncode,
        error=measurement.error,
        params=json.dumps(dict(mode.params), sort_keys=True) if mode.params else None,
        profile=mode.profile,
    )
    if save:
        store.save(result)

    print_outcome(result, errors)
    return result


def print_outcome(result: RunResult, errors: list[str]) -> None:
    if result.succeeded:
        pss = (
            f"{result.peak_pss_mb:.1f}MiB"
            if result.peak_pss_mb is not None
            else "N/A"
        )

        rss = (
            f"{result.peak_rss_mb:.1f}MiB"
            if result.peak_rss_mb is not None
            else "N/A"
        )

        print(
            f"  wall={result.wall_seconds:.2f}s "
            f"cpu={result.cpu_seconds:.2f}s "
            f"pss={pss} "
            f"rss={rss} "
            f"facts={result.fact_rows}"
        )
    else:
        print(f"  FAILED (return code {result.returncode})")
        if result.error:
            print(f"  {result.error.splitlines()[-1]}")

    for error in errors:
        print(f"  INVALID: {error}")


# --- Cross-implementation check ---------------------------------------


def apply_oracle_check(
    store: ResultsStore,
    results: list[RunResult],
    oracle: RunResult | None,
) -> None:
    """Require every completed run to match the designated oracle run."""
    completed = [r for r in results if r.succeeded]
    oracle_is_valid = (
        oracle is not None and oracle.valid and oracle.warehouse_signature is not None
    )
    if not oracle_is_valid:
        for result in completed:
            store.mark_invalid(
                result,
                "deep validation failed: oracle unavailable",
            )
        print("INVALID: oracle unavailable")
    else:
        for result in completed:
            if result is oracle:
                continue
            if result.warehouse_signature != oracle.warehouse_signature:
                store.mark_invalid(
                    result,
                    "warehouse fingerprint differs from oracle",
                )
                print(
                    f"  INVALID: {result.implementation} "
                    f"({result.runtime}): warehouse fingerprint "
                    f"differs from oracle"
                )

    store.commit()


# --- One workload size ------------------------------------------------


def run_page_size(
    store: ResultsStore,
    pages: int,
    repeats: int,
    deep_validate: bool,
    profile: dict,
    profile_source: str,
    latencies: list[tuple[int, int]],
    latency_requested: bool,
    oracle_once: bool = False,
) -> list[RunResult]:
    """Generate data for one page size and run every mode against it."""
    print(f"\n=== Workload size: {pages} pages ===")
    generate(pages)

    oracle_reference = None
    if oracle_once:
        oracle_mode = next((mode for mode in MODES if mode.oracle), None)
        if oracle_mode is None:
            raise RuntimeError("--oracle-once requires a mode marked as oracle")
        oracle_mode = apply_profile(oracle_mode, profile, profile_source)
        print(f"\n--- oracle reference {oracle_mode.label} for {pages} pages ---")
        oracle_reference = run_mode(
            store,
            oracle_mode,
            get_versions(oracle_mode.interpreter),
            pages,
            0,
            deep_validate,
            save=False,
        )
        if (
            not oracle_reference.valid
            or oracle_reference.warehouse_signature is None
        ):
            print("Oracle reference validation failed.")
            return [oracle_reference]

    results = []

    for source_rtt_ms, warehouse_rtt_ms in latencies:
        if latency_requested:
            print(
                f"\n=== Latency: source={source_rtt_ms} ms RTT, "
                f"warehouse={warehouse_rtt_ms} ms RTT ==="
            )
            latency_env = prepare_latency(source_rtt_ms, warehouse_rtt_ms)
        else:
            latency_env = None

        pair_results = []
        oracle = oracle_reference if oracle_once else None
        for run_number in range(1, repeats + 1):
            random.shuffle(MODES)
            for mode in MODES:
                if oracle_once and mode.oracle:
                    continue
                mode = apply_profile(mode, profile, profile_source)
                print(f"\n--- {mode.label} run {run_number}/{repeats} ---")
                if mode.profile != "default":
                    print(f"  profile={mode.profile} params={dict(mode.params)}")
                result = run_mode(
                    store,
                    mode,
                    get_versions(mode.interpreter),
                    pages,
                    run_number,
                    deep_validate,
                    source_rtt_ms=source_rtt_ms if latency_requested else None,
                    warehouse_rtt_ms=(
                        warehouse_rtt_ms if latency_requested else None
                    ),
                    latency_env=latency_env,
                )
                results.append(result)
                pair_results.append(result)
                if mode.oracle and oracle is None:
                    oracle = result

        if deep_validate:
            apply_oracle_check(store, pair_results, oracle)

    return results


def main() -> int:
    args = parse_args()
    deep_validate = not args.no_deep_validate

    if args.defaults:
        profile = {}
        print("Tuned profile: ignored (--defaults)")
    else:
        profile = load_profile(args.tuned)
        if profile:
            print(f"Tuned profile: {args.tuned.resolve()}")
        else:
            print(f"Tuned profile: none at {args.tuned.resolve()}")

    if args.latency_requested:
        pairs = ", ".join(
            f"source={source},warehouse={warehouse}"
            for source, warehouse in args.latencies
        )
        print(f"Latency pairs (ms RTT): {pairs}")

        try:
            reset_latency_toxics(strict=True)
            ensure_latency_proxies()
        except (RuntimeError, ValueError) as error:
            print(f"Latency setup failed: {error}", file=sys.stderr)
            reset_latency_toxics(strict=False)
            return 1
    else:
        print("Latency: direct connections")

    all_results = []
    try:
        with ResultsStore(args.db) as store:
            for pages in args.page_sizes:
                all_results += run_page_size(
                    store,
                    pages,
                    args.repeats,
                    deep_validate,
                    profile,
                    args.tuned.name,
                    args.latencies,
                    args.latency_requested,
                    args.oracle_once,
                )
    finally:
        if args.latency_requested:
            reset_latency_toxics(strict=False)

    failed = any(not r.succeeded or not r.valid for r in all_results)

    print(f"\nResults written to: {args.db.resolve()}")
    print(f"Status: {'FAILED' if failed else 'OK'}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
