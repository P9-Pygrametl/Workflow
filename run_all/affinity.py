"""Pin the workflow to P-cores and check that PostgreSQL uses E-cores.

The benchmark server has 8 P-cores and 12 E-cores. The whole runner
process tree is pinned with ``os.sched_setaffinity`` before any work
starts, so data generation, warehouse resets, validation, and every ETL
child inherit the same P-core mask. PostgreSQL is pinned separately by
the docker-compose overlay in ``docker-compose.scaling.yml``;
:func:`configure` only verifies that the running containers use the
expected E-cores.
"""

import os
import shutil
import subprocess
import sys

DEFAULT_P_CORES = "0-7"
DEFAULT_E_CORES = "8-19"
P_CORE_ENV = "P_CORES"
E_CORE_ENV = "E_CORES"
DATABASE_SERVICES = ("source-db", "dw-db")
COMPOSE_COMMAND = (
    "docker compose -f docker-compose.yml -f docker-compose.scaling.yml up -d"
)
DOCKER_TIMEOUT = 15


def parse_cpu_list(spec):
    """Parse a taskset-style CPU list such as '0-3,8,10-11'."""
    cpus = []

    try:
        for token in spec.split(","):
            token = token.strip()
            if not token:
                raise ValueError

            if "-" in token:
                start_text, end_text = token.split("-", 1)
                start, end = int(start_text), int(end_text)
                if start < 0 or start > end:
                    raise ValueError
                cpus.extend(range(start, end + 1))
            else:
                cpu = int(token)
                if cpu < 0:
                    raise ValueError
                cpus.append(cpu)
    except ValueError:
        raise ValueError(f"invalid CPU list {spec!r}") from None

    unique = []
    for cpu in cpus:
        if cpu not in unique:
            unique.append(cpu)

    return unique


def format_cpu_list(cpus):
    """Render CPU IDs as a compact taskset-style list such as '0-3,8'."""
    ordered = sorted(set(cpus))
    parts = []
    start = previous = None

    for cpu in ordered:
        if start is None:
            start = previous = cpu
        elif cpu == previous + 1:
            previous = cpu
        else:
            parts.append(_format_run(start, previous))
            start = previous = cpu

    if start is not None:
        parts.append(_format_run(start, previous))

    return ",".join(parts)


def _format_run(start, end):
    return str(start) if start == end else f"{start}-{end}"


def pin_process_tree(cpus):
    """Pin the current process, and its future children, to ``cpus``."""
    if not hasattr(os, "sched_setaffinity"):
        raise RuntimeError(
            "CPU pinning requires Linux, but this platform is "
            f"{sys.platform}; rerun with --no-pin to disable it"
        )

    wanted = set(cpus)

    try:
        os.sched_setaffinity(0, wanted)
        actual = set(os.sched_getaffinity(0))
    except OSError as error:
        raise RuntimeError(
            f"could not pin the workflow to CPUs {format_cpu_list(wanted)}: "
            f"{error}"
        ) from error

    if actual != wanted:
        raise RuntimeError(
            f"workflow is pinned to {format_cpu_list(actual)}, not "
            f"{format_cpu_list(wanted)}; check the cgroup CPU limits"
        )


def database_pinning():
    """Return the CPU list of every running compose database container.

    Returns ``None`` when Docker cannot be queried, an empty mapping when
    no database container is running, and ``None`` as a value when the
    container is running without a CPU pin.
    """
    if shutil.which("docker") is None:
        return None

    containers = {}
    for service in DATABASE_SERVICES:
        listing = _docker(
            "ps",
            "--format",
            "{{.Names}}",
            "--filter",
            f"label=com.docker.compose.service={service}",
        )
        if listing is None:
            return None

        names = [line.strip() for line in listing.splitlines() if line.strip()]
        if names:
            containers[service] = names[0]

    if not containers:
        return {}

    inspected = _docker(
        "inspect",
        "--format",
        "{{.HostConfig.CpusetCpus}}",
        *containers.values(),
    )
    if inspected is None:
        return None

    lines = [line.strip() for line in inspected.splitlines()]
    if len(lines) != len(containers):
        return None

    pinning = {}
    for (service, _), spec in zip(containers.items(), lines):
        try:
            pinning[service] = parse_cpu_list(spec) if spec else None
        except ValueError:
            pinning[service] = None

    return pinning


def _docker(*arguments):
    """Run a docker CLI command, returning stdout or None when it fails."""
    try:
        completed = subprocess.run(
            ["docker", *arguments],
            capture_output=True,
            text=True,
            timeout=DOCKER_TIMEOUT,
        )
    except (OSError, subprocess.SubprocessError):
        return None

    if completed.returncode != 0:
        return None

    return completed.stdout


def configure(p_cores, e_cores):
    """Pin the workflow to the P-cores and report the Postgres E-cores.

    The workflow is pinned for real; PostgreSQL is pinned by the compose
    overlay, so its affinity is only verified. Returns False when the
    workflow cannot be pinned.
    """
    try:
        pin_process_tree(p_cores)
    except RuntimeError as error:
        print(f"CPU pinning failed: {error}", file=sys.stderr)
        return False

    print(f"Workflow pinned to P-cores: {format_cpu_list(p_cores)}")

    expected = set(e_cores)
    pinning = database_pinning()
    if pinning is None:
        print(
            f"Postgres expected on E-cores: {format_cpu_list(e_cores)} "
            "(Docker unavailable or not permitted, not verified)"
        )
        return True

    mismatches = []
    for service in DATABASE_SERVICES:
        if service not in pinning:
            mismatches.append(f"{service} is not running")
        elif pinning[service] is None:
            mismatches.append(f"{service} is not pinned")
        elif set(pinning[service]) != expected:
            mismatches.append(
                f"{service} runs on CPUs {format_cpu_list(pinning[service])}"
            )

    if not mismatches:
        print(f"Postgres pinned to E-cores: {format_cpu_list(e_cores)}")
    else:
        print(
            f"WARNING: Postgres is not on E-cores "
            f"{format_cpu_list(e_cores)}: {'; '.join(mismatches)}"
        )
        print(f"  Apply the E-core pinning with: {COMPOSE_COMMAND}")

    return True
