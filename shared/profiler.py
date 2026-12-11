import argparse
import json
import multiprocessing
import os

from collections import defaultdict
from contextlib import ExitStack
from functools import wraps
from heapq import merge
from multiprocessing.process import BaseProcess
from pathlib import Path
from struct import Struct
from tempfile import TemporaryDirectory
from time import perf_counter_ns, thread_time_ns
from unittest.mock import patch
from typing import BinaryIO

import psycopg
import pygrametl

from pygrametl.datasources import (
    SQLSource,
    MergeJoiningSource,
    ProcessSource,
)

from pygrametl.parallel import SharedConnectionWrapperClient
from pygrametl.tables import (
    SlowlyChangingDimension,
    BulkFactTable,
)

from helpers.helpers import extractdomaininfo, extractserverinfo
from datagenerator.datagenerator_db import generate
from run_all.config import DW_CONFIG, SCHEMA_FILE
from . import cpygrametl1_db, cpygrametl2_db


PHASES = {
    "E": "Extraction",
    "T": "Transformation",
    "L": "Loading",
}

WIDTH = 75
SEPARATOR = "=" * WIDTH
DIVIDER = "-" * WIDTH


RECORD = Struct("<qqqI")


class ETLProfiler:
    def __init__(self):
        self.stack = []
        self.keys = []
        self.indices = {}
        self.trace: BinaryIO | None = None
        self.rows_processed = 0
        self.start_ns = 0
        self.wall_time_ns = 0

    def begin(self, directory, worker=False):
        self.stack.clear()
        self.keys.clear()
        self.indices.clear()
        self.rows_processed = 0
        self.directory = directory
        self.worker = worker
        self.trace = (directory / f"{os.getpid()}.bin").open("wb", buffering=1048576)
        self.last_wall = perf_counter_ns()
        self.last_cpu = thread_time_ns()

    def index(self, key):
        if key not in self.indices:
            self.indices[key] = len(self.keys)
            self.keys.append(key)
        return self.indices[key]

    def transition(self):
        if self.trace is None:
            return
        wall = perf_counter_ns()
        cpu = thread_time_ns()
        if self.stack or self.worker:
            index = self.stack[-1] if self.stack else self.index(("?", ()))
            if wall > self.last_wall:
                self.trace.write(RECORD.pack(
                    self.last_wall, wall, cpu - self.last_cpu, index
                ))
        self.last_wall = perf_counter_ns()
        self.last_cpu = thread_time_ns()

    def enter(self, phase, operation):
        if self.trace is None:
            return
        self.transition()
        path = (operation,)
        if self.stack:
            parent_phase, parent_path = self.keys[self.stack[-1]]
            if parent_phase == phase:
                path = (*parent_path, operation)
        self.stack.append(self.index((phase, path)))
        self.last_wall = perf_counter_ns()
        self.last_cpu = thread_time_ns()

    def leave(self):
        if self.trace is None:
            return
        self.transition()
        self.stack.pop()
        self.last_wall = perf_counter_ns()
        self.last_cpu = thread_time_ns()

    def finish(self):
        if self.trace is None:
            return

        self.transition()
        self.trace.close()
        self.trace = None
        # Preserve the original worker coordination categories.
        phases = {phase for phase, _ in self.keys}
        if phases.intersection({"E", "T"}):
            residual = ("T", ("Source worker coordination",))
        elif "L" in phases:
            residual = ("L", ("Load worker coordination",))
        else:
            residual = None
        keys = [residual if phase == "?" else (phase, path)
                for phase, path in self.keys]
        (self.directory / f"{os.getpid()}.json").write_text(json.dumps(keys))

    def results(self, directory):
        cpu = defaultdict(float)
        wall = defaultdict(int)
        accumulated_wall_ns = 0
        phase_wall_ns = defaultdict(int)
        active = defaultdict(int)
        opened = {}
        operations = set()
        start = self.start_ns
        end = start + self.wall_time_ns

        def events(file):
            nonlocal accumulated_wall_ns
            keys = json.loads(file.with_suffix(".json").read_text())
            with file.open("rb", buffering=1048576) as stream:
                while data := stream.read(RECORD.size):
                    a, b, c, index = RECORD.unpack(data)
                    lo, hi = max(a, start), min(b, end)
                    if lo >= hi or keys[index] is None:
                        continue
                    phase, path = keys[index]
                    path = tuple(path)
                    operations.add((phase, path))
                    groups = [("all",), ("phase", phase), ("own", phase, path)]
                    groups.extend(("op", phase, path[:i])
                                for i in range(1, len(path) + 1))

                    accumulated_wall_ns += hi - lo
                    phase_wall_ns[phase] += hi - lo

                    c = c * (hi - lo) / (b - a)
                    for group in groups:
                        cpu[group] += c
                    yield lo, 1, groups
                    yield hi, -1, groups

        streams = [events(file) for file in directory.glob("*.bin")]
        for timestamp, change, groups in merge(*streams, key=lambda x: x[0]):
            for group in groups:
                previous = active[group]
                active[group] += change
                if previous == 0 and change == 1:
                    opened[group] = timestamp
                elif active[group] == 0:
                    wall[group] += timestamp - opened.pop(group)

        def timing(group):
            return cpu[group] / 1e9, wall[group] / 1e9

        phases = {phase: timing(("phase", phase)) for phase in PHASES}
        prefixes = {(phase, path[:i]) for phase, path in operations
                    for i in range(1, len(path) + 1)}
        inclusive = {key: timing(("op", *key)) for key in prefixes}
        exclusive = {key: timing(("own", *key)) for key in operations}

        phase_wall = {
            phase: phase_wall_ns[phase] / 1e9
            for phase in PHASES
        }

        return (
            phases,
            inclusive,
            exclusive,
            timing(("all",)),
            accumulated_wall_ns / 1e9,
            phase_wall,
        )


def profile_function(function, profiler, phase, operation):
    @wraps(function)
    def wrapper(*args, **kwargs):
        profiler.enter(phase, operation)
        try:
            return function(*args, **kwargs)
        finally:
            profiler.leave()
    return wrapper


def profile_iterator(
    function, profiler, phase, operation, count_rows=False
):
    """Measure iterator execution without measuring suspended time."""

    create = profile_function(
        lambda *args, **kwargs: iter(function(*args, **kwargs)),
        profiler,
        phase,
        operation,
    )

    @wraps(function)
    def wrapper(*args, **kwargs):
        iterator = create(*args, **kwargs)

        advance = profile_function(
            iterator.__next__, profiler, phase, operation
        )

        while True:
            try:
                row = advance()
            except StopIteration:
                return

            yield row

            if count_rows:
                profiler.rows_processed += 1

    return wrapper


def patch_method(stack, profiler, obj, method, phase, operation):
    original = getattr(obj, method, None)

    if callable(original):
        wrapped = profile_function(
            original, profiler, phase, operation
        )

        stack.enter_context(patch.object(obj, method, wrapped))


def patch_source(
    stack, profiler, source, phase, operation, count_rows=False
):
    wrapped = profile_iterator(
        source.__iter__, profiler, phase, operation, count_rows
    )

    stack.enter_context(
        patch.object(source, "__iter__", wrapped)
    )


def reset_warehouse():
    with psycopg.connect(**DW_CONFIG) as connection:
        connection.execute(SCHEMA_FILE.read_text())


def database_operations(connection, prefix="", request=False):
    execution = "SQL request" if request else "SQL execution"
    batch = "Batch SQL request" if request else "Batch SQL execution"

    return [
        (connection, "execute", f"{prefix}{execution}"),
        (connection, "executemany", f"{prefix}{batch}"),
        (connection, "fetchone", f"{prefix}Row retrieval"),
        (connection, "fetchonetuple", f"{prefix}Tuple retrieval"),
    ]


def profile_sequential(create_etl, run_etl, directory):
    profiler = ETLProfiler()
    etl = create_etl()

    connection, _, _, _, pagedim, datedim, testdim, facttbl = etl

    operations = [
        (pagedim, "scdensure", "Page dimension"),
        (datedim, "ensure", "Date dimension"),
        (testdim, "lookup", "Test dimension"),
        (facttbl, "insert", "Fact insertion"),
        (facttbl, "endload", "Bulk loading"),
        (connection, "commit", "Transaction commit"),
        *database_operations(connection),
    ]

    transformations = {
        "extract_domain": (extractdomaininfo, "Domain parsing"),
        "extract_server": (extractserverinfo, "Server parsing"),
        "get_int": (pygrametl.getint, "Size conversion"),
    }

    with ExitStack() as stack:
        patch_source(
            stack,
            profiler,
            SQLSource,
            "E",
            "Source data retrieval",
        )

        patch_source(
            stack,
            profiler,
            MergeJoiningSource,
            "T",
            "Source merging",
            True,
        )

        for obj, method, name in operations:
            patch_method(
                stack, profiler, obj, method, "L", name
            )

        wrapped_transformations = {
            key: profile_function(func, profiler, "T", name)
            for key, (func, name) in transformations.items()
        }

        print("Executing sequential ETL...", flush=True)

        profiler.begin(directory)
        profiler.start_ns = perf_counter_ns()
        try:
            run_etl(*etl, **wrapped_transformations)
        finally:
            profiler.wall_time_ns = perf_counter_ns() - profiler.start_ns
            profiler.finish()

    return profiler


def collect_workers(stack, profiler, directory):
    """Collect local profiling measurements from forked processes."""

    workers = []
    original_start = BaseProcess.start
    original_run = BaseProcess.run

    def start_worker(process):
        method = (
            getattr(process, "_start_method", None)
            or multiprocessing.get_start_method()
        )

        if method != "fork":
            raise RuntimeError(
                "Multiprocessing profiling requires fork."
            )

        target = getattr(process, "_target", None)
        target_name = getattr(target, "__qualname__", "")

        original_start(process)

        # The sequence factory remains alive after ETL execution.
        if target_name == "getsharedsequencefactory.<locals>.valuegenerator":
            return

        workers.append(process)

    def run_worker(process):
        target = getattr(process, "_target", None)
        if getattr(target, "__qualname__", "") == "getsharedsequencefactory.<locals>.valuegenerator":
            return original_run(process)
        profiler.begin(directory, worker=True)
        try:
            return original_run(process)
        finally:
            profiler.finish()

    stack.enter_context(
        patch.object(BaseProcess, "start", start_worker)
    )

    stack.enter_context(
        patch.object(BaseProcess, "run", run_worker)
    )

    return workers


def profile_multiprocessing(create_etl, run_etl, directory):
    profiler = ETLProfiler()

    with ExitStack() as stack:
        workers = collect_workers(stack, profiler, directory)

        patch_source(
            stack,
            profiler,
            SQLSource,
            "E",
            "Source data retrieval",
        )

        patch_source(
            stack,
            profiler,
            MergeJoiningSource,
            "T",
            "Source merging",
        )

        patch_source(
            stack,
            profiler,
            ProcessSource,
            "T",
            "Transformed row retrieval",
            True,
        )

        transformations = [
            ("extractdomaininfo", "Domain parsing"),
            ("extractserverinfo", "Server parsing"),
            ("convertsize", "Size conversion"),
        ]

        for method, name in transformations:
            patch_method(
                stack,
                profiler,
                cpygrametl2_db,
                method,
                "T",
                name,
            )

        worker_operations = [
            # Actual dimension and fact operations.
            (SlowlyChangingDimension, "scdensure", "Page dimension"),
            (BulkFactTable, "insert", "Fact insertion"),
            (BulkFactTable, "endload", "Bulk loading"),

            # Client-side database requests.
            *database_operations(
                SharedConnectionWrapperClient,
                request=True,
            ),

            # Actual database execution in the shared server.
            *database_operations(
                pygrametl.ConnectionWrapper,
                prefix="Shared ",
            ),

            (
                pygrametl.ConnectionWrapper,
                "commit",
                "Transaction commit",
            ),
        ]

        for obj, method, name in worker_operations:
            patch_method(
                stack, profiler, obj, method, "L", name
            )

        # Profile actual PostgreSQL COPY execution in the server.
        original_share = cpygrametl2_db.shareconnectionwrapper

        def share_connection(connection, maxclients=10, userfuncs=()):
            functions = tuple(
                profile_function(
                    func, profiler, "L", "Shared bulk loading"
                )
                for func in userfuncs
            )

            return original_share(connection, maxclients, functions)

        stack.enter_context(
            patch.object(
                cpygrametl2_db,
                "shareconnectionwrapper",
                share_connection,
            )
        )

        # Workers inherit the instrumentation when create_etl forks.
        etl = create_etl()

        connection, _, _, _, pagedim, datedim, testdim, facttbl = etl

        # Submission and execution share the same logical operation.
        main_operations = [
            (pagedim, "scdensure", "Page dimension"),
            (datedim, "ensure", "Date dimension"),
            (testdim, "lookup", "Test dimension"),
            (facttbl, "insert", "Fact insertion"),
            (connection, "commit", "Transaction commit"),
        ]

        for obj, method, name in main_operations:
            patch_method(
                stack, profiler, obj, method, "L", name
            )

        get_int = profile_function(
            pygrametl.getint, profiler, "T", "Size conversion"
        )

        print("Executing multiprocessing ETL...", flush=True)

        profiler.begin(directory)
        profiler.start_ns = perf_counter_ns()
        try:
            run_etl(*etl, get_int=get_int)
        finally:
            profiler.wall_time_ns = perf_counter_ns() - profiler.start_ns
            profiler.finish()

        # Collect worker measurements after the wall-clock timer stops.
        for worker in workers:
            worker.join(timeout=10)

            if worker.is_alive():
                raise RuntimeError(
                    f"Worker did not terminate: {worker.name}"
                )

            if worker.exitcode != 0:
                raise RuntimeError(
                    f"Worker failed: {worker.name}"
                )

            path = directory / f"{worker.pid}.json"

            if not path.exists():
                raise RuntimeError(
                    f"Missing measurements: {worker.name}"
                )

            if not path.with_suffix(".bin").exists():
                raise RuntimeError(f"Missing trace: {worker.name}")

    return profiler


def print_timing(name, cpu, wall, total_cpu, total_wall):
    cpu_share = cpu / total_cpu * 100 if total_cpu else 0

    print(
        f"{name:<36}"
        f" {wall:>12.2f}"
        f" {cpu:>12.2f}"
        f" {cpu_share:>11.2f}%"
    )


def print_operation(
    inclusive, operations, phase, path, total_cpu, total_wall, depth=1
):
    """Print an inclusive operation and its exclusive breakdown."""

    cpu, wall = inclusive[(phase, path)]
    indent = "  " * depth

    print_timing(
        f"{indent}{path[-1]}",
        cpu,
        wall,
        total_cpu,
        total_wall,
    )

    children = {
        op_path[:len(path) + 1]
        for op_phase, op_path in inclusive
        if op_phase == phase
        and len(op_path) > len(path)
        and op_path[:len(path)] == path
    }

    if not children:
        return

    # Display the parent's own exclusive execution time.
    own_cpu, own_wall = operations.get(
        (phase, path), (0.0, 0.0)
    )

    own_names = {
        "Page dimension": "Dimension processing",
        "Date dimension": "Dimension processing",
        "Test dimension": "Dimension processing",
        "Fact insertion": "Fact processing",
        "Transaction commit": "Commit processing",
    }

    own_name = own_names.get(path[-1], "Other processing")

    print_timing(
        f"{indent}  {own_name}",
        own_cpu,
        own_wall,
        total_cpu,
        total_wall,
    )

    for child in sorted(
        children,
        key=lambda child: inclusive[(phase, child)][1],
        reverse=True,
    ):
        print_operation(
            inclusive,
            operations,
            phase,
            child,
            total_cpu,
            total_wall,
            depth + 1,
        )


def print_results(profiler, implementation, pages, directory):
    (
        phases,
        inclusive,
        operations,
        (total_cpu, covered_wall),
        accumulated_wall,
        phase_wall,
    ) = profiler.results(directory)

    total_wall = actual_wall = profiler.wall_time_ns / 1e9
    total_wait = accumulated_wall - total_cpu

    print(f"\n{SEPARATOR}")
    print("ETL PERFORMANCE PROFILE".center(WIDTH))
    print(SEPARATOR)

    print(f"\nImplementation : {implementation}")
    print(f"Workload       : {pages:,} pages")
    print(f"Processed rows : {profiler.rows_processed:,}")
    print(f"Wall-clock time: {actual_wall:.2f} s")
    print(f"Profiled CPU   : {total_cpu:.2f} s")
    print(f"Accumulated wall: {accumulated_wall:.2f} s")
    print(f"Total wait      : {total_wait:.2f} s")

    header = (
        f" {'Wall (s)':>12}"
        f" {'CPU (s)':>12}"
        f" {'CPU %':>12}"
    )

    phase_header = header + f" {'Wait (s)':>12}"
    phase_divider = "-" * (36 + 4 * 13)

    print(f"\n{'Phase':<36}{phase_header}")
    print(phase_divider)

    for phase, name in PHASES.items():
        cpu, wall = phases[phase]
        wait = phase_wall[phase] - cpu
        cpu_share = cpu / total_cpu * 100 if total_cpu else 0

        print(
            f"{f'{phase} - {name}':<36}"
            f" {wall:>12.2f}"
            f" {cpu:>12.2f}"
            f" {cpu_share:>11.2f}%"
            f" {wait:>12.2f}"
        )

    print(phase_divider)

    print(
        f"{'Total':<36}"
        f" {total_wall:>12.2f}"
        f" {total_cpu:>12.2f}"
        f" {100.0 if total_cpu else 0.0:>11.2f}%"
        f" {total_wait:>12.2f}"
    )

    print("\nOperation breakdown")
    print(SEPARATOR)
    print(f"{'Operation':<36}{header}")
    print(DIVIDER)

    for phase, name in PHASES.items():
        print(f"\n{phase} - {name.upper()}")

        roots = {
            path[:1]
            for op_phase, path in inclusive
            if op_phase == phase
        }

        for path in sorted(
            roots,
            key=lambda path: inclusive[(phase, path)][1],
            reverse=True,
        ):
            print_operation(
                inclusive,
                operations,
                phase,
                path,
                total_cpu,
                total_wall,
            )

        print(DIVIDER)

    print("\nParent operations include their indented suboperations.")
    print("Wall durations overlap across processes and are not additive.")
    print("CPU % is relative to total profiled CPU time.")
    print("Wait is accumulated non-CPU time, including idle worker coordination.")

    print()


def main():
    parser = argparse.ArgumentParser(description="Profile ETL execution.")

    parser.add_argument("--pages", type=int, default=1)

    parser.add_argument(
        "--mode",
        choices=("sequential", "multiprocessing"),
        default="sequential",
    )

    args = parser.parse_args()

    if args.pages < 1:
        parser.error("--pages must be positive")

    print(
        f"Generating source data ({args.pages:,} pages)...",
        flush=True,
    )

    generate(args.pages)

    print("Resetting warehouse...", flush=True)
    reset_warehouse()

    with TemporaryDirectory() as temporary:
        directory = Path(temporary)
        if args.mode == "sequential":
            profiler = profile_sequential(
                cpygrametl1_db.create_etl,
                cpygrametl1_db.run_etl,
                directory,
            )

            implementation = "cpygrametl1_db (Sequential)"

        else:
            profiler = profile_multiprocessing(
                cpygrametl2_db.create_etl,
                cpygrametl2_db.run_etl,
                directory,
            )

            implementation = "cpygrametl2_db (Multiprocessing)"

        print_results(profiler, implementation, args.pages, directory)


if __name__ == "__main__":
    main()