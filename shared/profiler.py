"""Low-overhead sampling profiler for the sequential and multiprocessing ETLs.

The profiler compares a clean benchmark run with a sampled run on the same
machine, configuration, and workload.  Sampling uses Python 3.15's built-in
statistical profiler so the measured wall-clock time and CPU utilization stay
close to normal execution.

Usage:
    .venv/bin/python -m shared.profiler --pages 10 25 --repeats 1
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import resource
import subprocess
import tempfile
import threading
import time
from collections import Counter
from collections.abc import Iterable
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import asdict, dataclass, field
from pathlib import Path

import psutil
import psycopg
from profiling.sampling.collector import extract_lineno
from profiling.sampling.constants import (
    PROFILING_MODE_WALL,
    THREAD_STATUS_HAS_GIL,
    THREAD_STATUS_ON_CPU,
)
from profiling.sampling.sample import sample
from profiling.sampling.stack_collector import CollapsedStackCollector

from datagenerator.datagenerator_db import generate
from run_all.affinity import (
    DEFAULT_E_CORES,
    DEFAULT_P_CORES,
    E_CORE_ENV,
    P_CORE_ENV,
    format_cpu_list,
    parse_cpu_list,
)
from run_all.affinity import (
    configure as configure_affinity,
)
from run_all.config import DW_CONFIG, MODES, SCHEMA_FILE, TUNED_FILE, Mode
from run_all.main import apply_profile, load_profile
from run_all.measure import Measurement, run_child, tree_memory_bytes
from run_all.tuning import build_environment

ROOT = Path(__file__).resolve().parent.parent
TARGETS = {
    "sequential": ("cpygrametl1_db", "cpython-3.15"),
    "multiprocessing": ("cpygrametl2_db", "cpython-3.15"),
}
PHASES = {
    "E": "Extract",
    "T": "Transform",
    "L": "Load",
    "O": "Other/unclassified",
}


@dataclass
class SampleRun:
    wall_seconds: float
    cpu_seconds: float
    peak_pss_mb: float | None
    returncode: int
    error: str | None
    samples: Counter = field(default_factory=Counter)
    cpu_samples: Counter = field(default_factory=Counter)
    process_samples: dict[int, int] = field(default_factory=dict)
    sampler_errors: list[str] = field(default_factory=list)


@dataclass
class Classification:
    phase: str
    operation: str


class ETLCollector(CollapsedStackCollector):
    """Aggregate stacks in memory and split wall/CPU samples by thread state."""

    def __init__(self, sample_interval_usec):
        super().__init__(sample_interval_usec)
        self.cpu_counter: Counter = Counter()

    def collect(self, stack_frames, timestamps_us=None):
        weight = len(timestamps_us) if timestamps_us else 1
        for interpreter_info in stack_frames:
            for thread_info in interpreter_info.threads:
                frames = self._filter_internal_frames(thread_info.frame_info)
                if not frames:
                    continue
                call_tree = tuple(
                    (frame[0], extract_lineno(frame[1]), frame[2])
                    for frame in reversed(frames)
                )
                key = (call_tree, thread_info.thread_id)
                self.stack_counter[key] += weight
                if thread_info.status & (
                    THREAD_STATUS_HAS_GIL | THREAD_STATUS_ON_CPU
                ):
                    self.cpu_counter[key] += weight


def find_mode(implementation: str, runtime: str) -> Mode:
    for mode in MODES:
        if mode.implementation == implementation and mode.runtime == runtime:
            return mode
    raise RuntimeError(
        f"No benchmark mode for {implementation}@{runtime}"
    )


def reset_warehouse() -> None:
    with psycopg.connect(**DW_CONFIG) as connection:
        connection.execute(SCHEMA_FILE.read_text())


def rusage_cpu_seconds() -> float:
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def descendants(pid: int) -> list[psutil.Process]:
    try:
        process = psutil.Process(pid)
    except psutil.Error:
        return []

    try:
        return [process, *process.children(recursive=True)]
    except psutil.Error:
        return [process]


def _sampler_worker(
    pid: int,
    interval_us: int,
    blocking: bool,
    collectors: list[tuple[int, ETLCollector]],
    errors: list[str],
) -> None:
    collector = ETLCollector(interval_us)
    for attempt in range(3):
        try:
            sample(
                pid,
                collector,
                duration_sec=None,
                all_threads=False,
                mode=PROFILING_MODE_WALL,
                blocking=blocking,
            )
            collectors.append((pid, collector))
            return
        except SystemExit as exception:
            # The target may still be starting its interpreter.
            if "No interpreter state" in str(exception) and attempt < 2:
                time.sleep(0.05)
                continue
            errors.append(f"pid {pid}: {exception!r}")
            return
        except BaseException as exception:  # noqa: BLE001
            errors.append(f"pid {pid}: {exception!r}")
            return


def sample_tree(
    command: list[str],
    environment: dict[str, str],
    *,
    interval_us: int = 2000,
    blocking: bool = True,
) -> SampleRun:
    """Run a target process tree under the sampling profiler in memory."""

    cpu_start = rusage_cpu_seconds()
    wall_start = time.perf_counter()
    peak_pss = None
    collectors: list[tuple[int, ETLCollector]] = []
    collector_errors: list[str] = []
    process_samples: dict[int, int] = {}
    threads: list[threading.Thread] = []
    seen: set[int] = set()

    with tempfile.TemporaryFile("w+") as stdout_file, tempfile.TemporaryFile(
        "w+"
    ) as stderr_file:
        process = subprocess.Popen(
            command,
            cwd=ROOT,
            env=environment,
            stdout=stdout_file,
            stderr=stderr_file,
            text=True,
        )
        last_memory_poll = 0.0

        # The sampling profiler prints per-process statistics.  Keep them out
        # of the clean summary; only the aggregated report is shown.
        with contextlib.ExitStack() as stack:
            sink = io.StringIO()
            stack.enter_context(redirect_stdout(sink))
            stack.enter_context(redirect_stderr(sink))

            # Give the target time to initialize its interpreter so the
            # sampler can attach to the main process.
            time.sleep(0.05)

            while process.poll() is None:
                now = time.perf_counter()
                for child in descendants(process.pid):
                    if child.pid not in seen:
                        seen.add(child.pid)
                        thread = threading.Thread(
                            target=_sampler_worker,
                            args=(
                                child.pid,
                                interval_us,
                                blocking,
                                collectors,
                                collector_errors,
                            ),
                            daemon=True,
                        )
                        thread.start()
                        threads.append(thread)

                if now - last_memory_poll >= 0.05:
                    pss, _ = tree_memory_bytes(process.pid)
                    if pss is not None:
                        peak_pss = max(peak_pss or 0, pss)
                    last_memory_poll = now

                time.sleep(0.01)

            process.wait()
            wall_seconds = time.perf_counter() - wall_start
            for thread in threads:
                thread.join(timeout=5)

        stdout_file.seek(0)
        stderr_file.seek(0)
        output = stderr_file.read().strip() or stdout_file.read().strip()

    cpu_seconds = rusage_cpu_seconds() - cpu_start
    merged: Counter = Counter()
    merged_cpu: Counter = Counter()
    for pid, collector in collectors:
        per_process = 0
        for (call_tree, _thread_id), count in collector.stack_counter.items():
            merged[call_tree] += count
            per_process += count
        for (call_tree, _thread_id), count in collector.cpu_counter.items():
            merged_cpu[call_tree] += count
        if per_process:
            process_samples[pid] = per_process

    failed = process.returncode != 0
    return SampleRun(
        wall_seconds=wall_seconds,
        cpu_seconds=cpu_seconds,
        peak_pss_mb=peak_pss / (1024 * 1024) if peak_pss else None,
        returncode=process.returncode,
        error=output[-2000:] if failed and output else None,
        samples=merged,
        cpu_samples=merged_cpu,
        process_samples=process_samples,
        sampler_errors=collector_errors,
    )


def _frame_names(call_tree) -> list[tuple[str, int, str]]:
    return [
        (os.path.basename(filename), lineno, funcname)
        for filename, lineno, funcname in call_tree
    ]



def classify(call_tree) -> Classification:
    """Map one sampled call stack to an ETL phase and operation."""

    frames = _frame_names(call_tree)
    all_funcs = [funcname for _, _, funcname in frames]
    joined_funcs = ";".join(all_funcs)

    # Internal helper processes (sequence generator, terminator) are not ETL
    # phases and would otherwise add their idle wall time to the breakdown.
    if any(
        "valuegenerator" in funcname or "terminatorfunction" in funcname
        for funcname in all_funcs
    ):
        return Classification("H", "Helper process")

    in_run_etl = any(
        filename in ("cpygrametl1_db.py", "cpygrametl2_db.py")
        and funcname == "run_etl"
        for filename, _, funcname in frames
    )
    worker_markers = (
        "__worker",
        "__decoupledworker",
        "SharedConnectionWrapperServer.worker",
        "_splitprocess",
    )
    in_worker = any(
        marker in funcname
        for funcname in all_funcs
        for marker in worker_markers
    )
    if not (in_run_etl or in_worker):
        return Classification("O", "Non-ETL / setup")

    has_psycopg = any(
        any(
            marker in filename.lower()
            for marker in ("psycopg", "connectionwrapper", "cursor")
        )
        for filename, _, _ in frames
    )
    has_shared_client = any(
        "SharedConnectionWrapperClient" in funcname
        for funcname in all_funcs
    )
    has_shared_server = any(
        "SharedConnectionWrapperServer" in funcname
        for funcname in all_funcs
    )

    def is_queue_wait() -> bool:
        return any(
            marker in joined_funcs
            for marker in (
                "JoinableQueue",
                "Queue.put",
                "Queue.get",
                "Condition.wait",
            )
        )

    # Loading paths: SCD and other dimensions/facts.
    has_scd = any(
        "scdensure" in funcname
        or "SlowlyChangingDimension" in funcname
        for funcname in all_funcs
    )
    if has_scd:
        if has_psycopg or has_shared_client:
            return Classification("L", "SCD SQL/shared execution")
        return Classification("L", "SCD processing")

    # Waiting in decoupled/queue coordination is loading coordination.
    has_decoupled = any("Decoupled" in funcname for funcname in all_funcs)
    has_process_source = any(
        "ProcessSource" in funcname for funcname in all_funcs
    )
    if has_decoupled and (
        "__decoupledworker" in joined_funcs
        or is_queue_wait()
        or any("shutdown" in funcname.lower() for funcname in all_funcs)
    ):
        return Classification("L", "Load worker coordination")

    load_methods = ("ensure", "lookup", "insert", "endload", "_bulkload")
    has_table_load = any(
        filename == "tables.py"
        and any(method in funcname for method in load_methods)
        for filename, _, funcname in frames
    )
    if has_table_load or any(
        "pgcopybulkloader" in funcname for funcname in all_funcs
    ):
        if any(
            marker in joined_funcs
            for marker in ("Fact", "Bulk", "pgcopybulkloader", "copy")
        ):
            return Classification("L", "Fact/bulk loading")
        return Classification("L", "Dimension loading")

    # Extraction from the source database.
    has_source = any(
        filename == "datasources.py"
        and any(
            fragment in funcname
            for fragment in ("SQLSource", "DictReader")
        )
        for filename, _, funcname in frames
    )
    if has_source:
        return Classification("E", "Source retrieval")

    # Transformation and source merging.
    has_transform = any(
        (
            filename == "datasources.py"
            and any(
                fragment in funcname
                for fragment in (
                    "MergeJoiningSource",
                    "TransformingSource",
                    "MappingSource",
                )
            )
        )
        or (
            filename == "helpers.py"
            and any(
                fragment in funcname
                for fragment in (
                    "extractdomaininfo",
                    "extractserverinfo",
                    "convertsize",
                    "datehandling",
                )
            )
        )
        for filename, _, funcname in frames
    ) or any(
        fragment in funcname for fragment in ("getint", "get_int")
        for _, _, funcname in frames
    )
    if has_transform:
        return Classification("T", "Row transformation")

    # Shared connection server/client and worker coordination.
    if has_shared_server or has_shared_client:
        if is_queue_wait() and not has_psycopg:
            return Classification("L", "Load worker coordination")
        return Classification("L", "Shared SQL execution")

    if has_process_source or (
        any(filename == "datasources.py" for filename, _, _ in frames)
        and is_queue_wait()
    ):
        return Classification("T", "Source worker coordination")

    if has_decoupled:
        return Classification("L", "Load worker coordination")

    # Run-loop overhead: the frame is in run_etl, but no library operation
    # is active.  Use the caller line to distinguish source/transform work
    # from loading work.
    if in_run_etl:
        filename, line = next(
            (filename, lineno)
            for filename, lineno, funcname in frames
            if filename in ("cpygrametl1_db.py", "cpygrametl2_db.py")
            and funcname == "run_etl"
        )
        if filename == "cpygrametl1_db.py":
            if line <= 225:
                return Classification("T", "ETL row processing")
            return Classification("L", "ETL row processing")
        if filename == "cpygrametl2_db.py":
            if line <= 234:
                return Classification("T", "ETL row processing")
            return Classification("L", "ETL row processing")

    if has_psycopg:
        return Classification("L", "SQL/connection processing")

    return Classification("O", "Other ETL")

def summarize(
    samples: Counter,
) -> tuple[Counter, Counter]:
    totals: Counter = Counter()
    operations: Counter = Counter()
    for call_tree, count in samples.items():
        result = classify(call_tree)
        if result.phase == "H":
            continue
        totals[result.phase] += count
        operations[(result.phase, result.operation)] += count
    return totals, operations


def print_summary(
    pages: int,
    mode_name: str,
    clean_runs: list[Measurement],
    sampled_runs: list[SampleRun],
    *,
    interval_us: int,
    top: int = 0,
) -> None:
    def mean(values: Iterable[float]) -> float:
        values = list(values)
        return sum(values) / len(values) if values else 0.0

    clean_wall = mean(r.wall_seconds for r in clean_runs)
    clean_cpu = mean(r.cpu_seconds for r in clean_runs)
    clean_pss = mean(
        r.peak_pss_mb for r in clean_runs if r.peak_pss_mb is not None
    )

    sampled_wall = mean(r.wall_seconds for r in sampled_runs)
    sampled_cpu = mean(r.cpu_seconds for r in sampled_runs)
    sampled_pss = mean(
        r.peak_pss_mb for r in sampled_runs if r.peak_pss_mb is not None
    )

    clean_util = clean_cpu / clean_wall * 100 if clean_wall else 0.0
    sampled_util = sampled_cpu / sampled_wall * 100 if sampled_wall else 0.0
    wall_overhead = (
        (sampled_wall / clean_wall - 1) * 100 if clean_wall else 0.0
    )
    cpu_overhead = (sampled_cpu / clean_cpu - 1) * 100 if clean_cpu else 0.0

    print(f"\n{'=' * 78}")
    repeat_note = (
        f" (mean of {len(clean_runs)} repeats)"
        if len(clean_runs) > 1
        else ""
    )
    print(f"{pages} pages — {mode_name}{repeat_note}")
    print("=" * 78)
    print(
        f"{'Run':<12}{'Wall (s)':>11}{'CPU (s)':>11}"
        f"{'CPU util':>11}{'Peak PSS':>13}"
    )
    print("-" * 78)
    print(
        f"{'clean':<12}{clean_wall:>11.2f}{clean_cpu:>11.2f}"
        f"{clean_util:>10.1f}%{clean_pss:>10.1f} MB"
    )
    print(
        f"{'sampled':<12}{sampled_wall:>11.2f}{sampled_cpu:>11.2f}"
        f"{sampled_util:>10.1f}%{sampled_pss:>10.1f} MB"
    )
    print(
        f"{'overhead':<12}{wall_overhead:>+10.1f}%{cpu_overhead:>+10.1f}%"
        f"{sampled_util - clean_util:>+9.1f} pp"
    )

    wall_counts: Counter = Counter()
    cpu_counts: Counter = Counter()
    for run in sampled_runs:
        wall_counts.update(run.samples)
        cpu_counts.update(run.cpu_samples)

    wall_phases, wall_ops = summarize(wall_counts)
    cpu_phases, cpu_ops = summarize(cpu_counts)
    wall_total = sum(wall_phases.values())
    cpu_total = sum(cpu_phases.values())

    multiprocessing = mode_name.startswith("cpygrametl2_db")
    if multiprocessing:
        accumulated_wall = (
            (wall_total / len(sampled_runs)) * interval_us / 1_000_000
            if sampled_runs
            else 0.0
        )
    else:
        accumulated_wall = sampled_wall
    total_cpu_wall = (
        sampled_cpu / accumulated_wall * 100
        if accumulated_wall
        else 0.0
    )
    total_cpu_wall = max(0.0, min(100.0, total_cpu_wall))
    actual_total_wait = 100.0 - total_cpu_wall

    raw_waits = {}
    for phase in ("E", "T", "L", "O"):
        wall_share = wall_phases[phase] / wall_total * 100 if wall_total else 0.0
        raw_cpu_wall = (
            cpu_phases[phase] / wall_total * 100 if wall_total else 0.0
        )
        raw_waits[phase] = max(0.0, wall_share - raw_cpu_wall)
    raw_wait_total = sum(raw_waits.values())

    def scaled_wait(raw_wait: float) -> float:
        if raw_wait_total <= 0:
            return 0.0
        return raw_wait * actual_total_wait / raw_wait_total

    print(f"\nPhase breakdown ({interval_us} µs sample interval)")
    print(
        f"{'Phase':<22}{'Wall%':>8}{'CPU time%':>11}"
        f"{'Wait%':>8}{'CPU share':>11}"
    )
    print("-" * 60)
    for phase in ("E", "T", "L", "O"):
        wall_share = wall_phases[phase] / wall_total * 100 if wall_total else 0.0
        wait_share = scaled_wait(raw_waits[phase])
        cpu_wall = wall_share - wait_share
        cpu_share = (
            cpu_wall / total_cpu_wall * 100 if total_cpu_wall else 0.0
        )
        print(
            f"{PHASES[phase]:<22}{wall_share:>7.2f}%{cpu_wall:>10.2f}%"
            f"{wait_share:>7.2f}%{cpu_share:>10.2f}%"
        )
    print("-" * 60)
    print(
        f"{'Total':<22}{100.0:>7.2f}%{total_cpu_wall:>10.2f}%"
        f"{actual_total_wait:>7.2f}%{100.0:>10.2f}%"
    )
    print(
        "Wait is estimated from sampled thread state and calibrated to "
        "the measured process-tree CPU total."
    )
    print(
        f"Wall samples: {wall_total:,} (ETL only), CPU samples: {cpu_total:,}; "
        f"sampled CPU/wall: {total_cpu_wall:.1f}% of accumulated wall"
    )
    if sampled_runs:
        max_processes = max(len(run.process_samples) for run in sampled_runs)
        sampler_errors = [
            error
            for run in sampled_runs
            for error in run.sampler_errors
        ]
        helper_note = (
            " (includes helper processes, excluded above)"
            if multiprocessing
            else ""
        )
        print(
            f"Sampled processes per run: {max_processes}"
            f"{helper_note}"
        )
        if sampler_errors:
            print("Sampler errors: " + "; ".join(sampler_errors[:3]))
    if multiprocessing:
        print(
            "Note: multiprocessing shares use accumulated sampled process "
            "time; the summary CPU util is process-tree CPU over elapsed wall."
        )

    if top:
        print("\nTop operations (by accumulated wall time)")
        print(
            f"{'Phase':<7}{'Operation':<32}{'Wall%':>8}"
            f"{'CPU time%':>11}{'Wait%':>8}{'CPU share':>11}"
        )
        print("-" * 78)
        for (phase, operation), count in wall_ops.most_common(top):
            wall_share = count / wall_total * 100 if wall_total else 0.0
            raw_cpu_wall = (
                cpu_ops[(phase, operation)] / wall_total * 100
                if wall_total
                else 0.0
            )
            wait_share = scaled_wait(max(0.0, wall_share - raw_cpu_wall))
            cpu_wall = wall_share - wait_share
            cpu_share = (
                cpu_wall / total_cpu_wall * 100 if total_cpu_wall else 0.0
            )
            print(
                f"{phase:<7}{operation:<32}{wall_share:>7.2f}%"
                f"{cpu_wall:>10.2f}%{wait_share:>7.2f}%"
                f"{cpu_share:>10.2f}%"
            )

def run_benchmark(
    mode: Mode,
    pages: int,
    *,
    repeats: int,
    interval_us: int,
    top: int,
    tuned: Path,
) -> dict:
    profile = load_profile(tuned)
    base = apply_profile(mode, profile, str(tuned))
    environment = build_environment(os.environ, base.env)

    params = dict(base.params)
    if params:
        print(
            f"  [{mode.label}] tuned profile: {tuned} params={params}",
            flush=True,
        )
    else:
        print(
            f"  [{mode.label}] tuned profile: none at {tuned} "
            "(using defaults)",
            flush=True,
        )

    clean_runs: list[Measurement] = []
    sampled_runs: list[SampleRun] = []

    for repeat in range(repeats):
        print(
            f"  [{mode.label}] repeat {repeat + 1}/{repeats}: clean...",
            flush=True,
        )
        reset_warehouse()
        clean = run_child(base.command, environment)
        if clean.returncode != 0:
            raise RuntimeError(
                f"Clean run failed ({clean.returncode}): {clean.error}"
            )
        clean_runs.append(clean)

        print(
            f"  [{mode.label}] repeat {repeat + 1}/{repeats}: sampled...",
            flush=True,
        )
        reset_warehouse()
        run = sample_tree(
            base.command,
            environment,
            interval_us=interval_us,
            blocking=True,
        )
        if run.returncode != 0:
            raise RuntimeError(
                f"Sampled run failed ({run.returncode}): {run.error}"
            )
        sampled_runs.append(run)

    print_summary(
        pages,
        mode.label,
        clean_runs,
        sampled_runs,
        interval_us=interval_us,
        top=top,
    )

    return {
        "pages": pages,
        "mode": mode.label,
        "implementation": mode.implementation,
        "runtime": mode.runtime,
        "tuned": str(tuned),
        "profile": base.profile,
        "params": params,
        "clean": [asdict(r) for r in clean_runs],
        "sampled": [
            {
                key: value
                for key, value in asdict(run).items()
                if key not in ("samples", "cpu_samples")
            }
            for run in sampled_runs
        ],
    }

def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--pages",
        type=int,
        nargs="+",
        default=[10, 25],
        help="Workload page counts (default: 10 25).",
    )
    parser.add_argument(
        "--mode",
        choices=("all", "sequential", "multiprocessing"),
        default="all",
        help="ETL implementation to profile (default: all).",
    )
    parser.add_argument(
        "--repeats",
        type=int,
        default=1,
        help="Repetitions per workload (default: 1).",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=2000,
        help="Sampling interval in microseconds (default: 2000).",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=12,
        help="Number of operations to show in the operation table (default: 12).",
    )
    parser.add_argument(
        "--json",
        type=Path,
        default=None,
        help="Optional path for one machine-readable JSON report.",
    )
    parser.add_argument(
        "--tuned",
        type=Path,
        default=TUNED_FILE,
        help=f"Tuned parameter profile (default: {TUNED_FILE}).",
    )
    parser.add_argument(
        "--p-cores",
        default=os.getenv(P_CORE_ENV, DEFAULT_P_CORES),
        help=(
            "CPU IDs of the physical P-cores that run the profiler and all "
            f"of its subprocesses (default: {DEFAULT_P_CORES})."
        ),
    )
    parser.add_argument(
        "--e-cores",
        default=os.getenv(E_CORE_ENV, DEFAULT_E_CORES),
        help=(
            "CPU IDs of the E-cores that should run PostgreSQL. The "
            "containers are pinned by docker-compose.scaling.yml, so this "
            f"is only verified (default: {DEFAULT_E_CORES})."
        ),
    )
    parser.add_argument(
        "--no-pin",
        action="store_true",
        help="Run without pinning the workflow to the P-cores.",
    )
    args = parser.parse_args()

    if any(pages < 1 for pages in args.pages):
        parser.error("pages must be positive integers")
    if args.repeats < 1:
        parser.error("repeats must be at least one")
    if args.interval < 1:
        parser.error("interval must be a positive number of microseconds")

    try:
        args.p_core_list = parse_cpu_list(args.p_cores)
        args.e_core_list = parse_cpu_list(args.e_cores)
    except ValueError as error:
        parser.error(str(error))

    if not args.no_pin:
        overlap = sorted(set(args.p_core_list) & set(args.e_core_list))
        if overlap:
            parser.error(
                f"P-cores and E-cores overlap: {format_cpu_list(overlap)}"
            )

        available = os.cpu_count() or 0
        missing = [
            cpu
            for cpu in args.p_core_list + args.e_core_list
            if cpu >= available
        ]
        if missing:
            parser.error(
                f"CPUs {format_cpu_list(missing)} do not exist; this "
                f"machine reports {available} CPUs"
            )

    if args.no_pin:
        print("Pinning: disabled (--no-pin)")
    elif not configure_affinity(args.p_core_list, args.e_core_list):
        raise SystemExit(1)

    modes = (
        list(TARGETS)
        if args.mode == "all"
        else [args.mode]
    )
    reports = []
    for pages in args.pages:
        print(f"Generating source data for {pages} pages...", flush=True)
        with redirect_stdout(io.StringIO()):
            generate(pages)
        for mode_name in modes:
            implementation, runtime = TARGETS[mode_name]
            mode = find_mode(implementation, runtime)
            reports.append(
                run_benchmark(
                    mode,
                    pages,
                    repeats=args.repeats,
                    interval_us=args.interval,
                    top=args.top,
                    tuned=args.tuned,
                )
            )

    if args.json is not None:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(
            json.dumps(reports, indent=2, sort_keys=True) + "\n"
        )
        print(f"\nWrote JSON report: {args.json.resolve()}")


if __name__ == "__main__":
    main()
