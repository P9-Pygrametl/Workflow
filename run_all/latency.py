"""Inject configurable source and warehouse latency with Toxiproxy.

The benchmark runner itself keeps direct connections to both databases.
Only the ETL child process is routed through a Toxiproxy proxy for each
side, so data generation, warehouse resets, and validation stay outside
the latency experiment.

The latency values are round-trip times in milliseconds. Each value is
split evenly between the upstream and downstream directions.
"""

import json
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from urllib.parse import urlparse

from run_all.config import (
    TOXIPROXY_API,
    TOXIPROXY_SOURCE_LISTEN,
    TOXIPROXY_SOURCE_PROXY,
    TOXIPROXY_SOURCE_UPSTREAM,
    TOXIPROXY_WAREHOUSE_LISTEN,
    TOXIPROXY_WAREHOUSE_PROXY,
    TOXIPROXY_WAREHOUSE_UPSTREAM,
)

LATENCY_UP_TOXIC = "latency-up"
LATENCY_DOWN_TOXIC = "latency-down"


@dataclass(frozen=True)
class Proxy:
    """One Toxiproxy listener and the database it forwards to."""

    name: str
    listen: str
    upstream: str


SOURCE_PROXY = Proxy(
    TOXIPROXY_SOURCE_PROXY,
    TOXIPROXY_SOURCE_LISTEN,
    TOXIPROXY_SOURCE_UPSTREAM,
)
WAREHOUSE_PROXY = Proxy(
    TOXIPROXY_WAREHOUSE_PROXY,
    TOXIPROXY_WAREHOUSE_LISTEN,
    TOXIPROXY_WAREHOUSE_UPSTREAM,
)


def _api_url(path):
    return f"{TOXIPROXY_API.rstrip('/')}{path}"


def _request(method, path, payload=None, ignore_not_found=False):
    """Send a request to the Toxiproxy API and return the response body."""
    if not TOXIPROXY_API:
        raise RuntimeError(
            "Toxiproxy is not configured: set TOXIPROXY_API in .env "
            "when using --latencies."
        )

    data = None
    headers = {}

    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    request = urllib.request.Request(
        _api_url(path),
        data=data,
        headers=headers,
        method=method,
    )

    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.read()
    except urllib.error.HTTPError as error:
        if ignore_not_found and error.code == 404:
            return None

        body = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"Toxiproxy request failed: {method} {_api_url(path)}\n"
            f"HTTP {error.code}: {body}"
        ) from error
    except urllib.error.URLError as error:
        raise RuntimeError(
            f"Could not connect to Toxiproxy at {TOXIPROXY_API}: "
            f"{error.reason}. Is the toxiproxy container running?"
        ) from error


def _normalized_listen(listen):
    return listen.replace("[::]", "0.0.0.0")


def ensure_proxy(proxy):
    """Create a proxy if needed and verify its listen/upstream settings."""
    existing = _request(
        "GET",
        f"/proxies/{proxy.name}",
        ignore_not_found=True,
    )

    if existing is not None:
        try:
            details = json.loads(existing)
        except (json.JSONDecodeError, TypeError) as error:
            raise RuntimeError(
                f"Unexpected response for proxy {proxy.name!r}: {error}"
            ) from error

        upstream = details.get("upstream")
        listen = details.get("listen")

        if upstream != proxy.upstream:
            raise RuntimeError(
                f"Proxy {proxy.name!r} already exists with upstream "
                f"{upstream!r}, expected {proxy.upstream!r}."
            )

        if _normalized_listen(listen) != proxy.listen:
            raise RuntimeError(
                f"Proxy {proxy.name!r} already exists with listen "
                f"{listen!r}, expected {proxy.listen!r}."
            )

        return details

    created = _request(
        "POST",
        "/proxies",
        {
            "name": proxy.name,
            "listen": proxy.listen,
            "upstream": proxy.upstream,
        },
    )

    try:
        return json.loads(created)
    except (json.JSONDecodeError, TypeError) as error:
        raise RuntimeError(
            f"Unexpected response while creating proxy "
            f"{proxy.name!r}: {error}"
        ) from error


def ensure_latency_proxies():
    """Create or verify both proxies without changing their toxics."""
    ensure_proxy(SOURCE_PROXY)
    ensure_proxy(WAREHOUSE_PROXY)


def _delete_toxic(proxy, toxic, strict):
    try:
        _request(
            "DELETE",
            f"/proxies/{proxy.name}/toxics/{toxic}",
            ignore_not_found=True,
        )
    except (RuntimeError, OSError) as error:
        if strict:
            raise

        print(
            f"Warning: could not reset {proxy.name!r} toxics: {error}",
            file=sys.stderr,
        )


def reset_latency_toxics(strict=True):
    """Remove the benchmark latency toxics from both proxies."""
    if not TOXIPROXY_API:
        return False

    for proxy in (SOURCE_PROXY, WAREHOUSE_PROXY):
        for toxic in (LATENCY_UP_TOXIC, LATENCY_DOWN_TOXIC):
            _delete_toxic(proxy, toxic, strict)

    return True


def configure_proxy(proxy, rtt_ms):
    """Apply a round-trip latency to one proxy."""
    for toxic in (LATENCY_UP_TOXIC, LATENCY_DOWN_TOXIC):
        _request(
            "DELETE",
            f"/proxies/{proxy.name}/toxics/{toxic}",
            ignore_not_found=True,
        )

    if rtt_ms == 0:
        return

    upstream_latency = rtt_ms // 2
    downstream_latency = rtt_ms - upstream_latency

    _request(
        "POST",
        f"/proxies/{proxy.name}/toxics",
        {
            "name": LATENCY_UP_TOXIC,
            "type": "latency",
            "stream": "upstream",
            "toxicity": 1.0,
            "attributes": {
                "latency": upstream_latency,
                "jitter": 0,
            },
        },
    )

    _request(
        "POST",
        f"/proxies/{proxy.name}/toxics",
        {
            "name": LATENCY_DOWN_TOXIC,
            "type": "latency",
            "stream": "downstream",
            "toxicity": 1.0,
            "attributes": {
                "latency": downstream_latency,
                "jitter": 0,
            },
        },
    )


def _proxy_endpoint(details):
    """Return the host-side host and port for a configured proxy."""
    listen = details["listen"]
    port = listen.rsplit(":", 1)[-1]

    if not port.isdigit():
        raise RuntimeError(f"Invalid Toxiproxy listen address: {listen!r}")

    host = urlparse(TOXIPROXY_API).hostname or "127.0.0.1"
    return host, int(port)


def prepare_latency(source_rtt_ms, warehouse_rtt_ms):
    """Configure both proxies and return the child environment overrides."""
    if source_rtt_ms < 0 or warehouse_rtt_ms < 0:
        raise ValueError("latency values must be non-negative")

    source_details = ensure_proxy(SOURCE_PROXY)
    warehouse_details = ensure_proxy(WAREHOUSE_PROXY)

    configure_proxy(SOURCE_PROXY, source_rtt_ms)
    configure_proxy(WAREHOUSE_PROXY, warehouse_rtt_ms)

    source_host, source_port = _proxy_endpoint(source_details)
    warehouse_host, warehouse_port = _proxy_endpoint(warehouse_details)

    return {
        "SOURCE_HOST": source_host,
        "SOURCE_PORT": str(source_port),
        "DW_HOST": warehouse_host,
        "DW_PORT": str(warehouse_port),
    }
