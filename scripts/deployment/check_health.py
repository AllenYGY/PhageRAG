#!/usr/bin/env python3
"""Docker healthcheck for liveness and opt-in HTTP readiness."""

from __future__ import annotations

import sys
import urllib.error
import urllib.request

from lightrag_graph_platform.config import Settings


def _check(url: str, timeout: float) -> None:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            response.read(1024)
            if not 200 <= response.status < 300:
                raise RuntimeError(f"{url} returned HTTP {response.status}")
    except urllib.error.HTTPError as error:
        raise RuntimeError(f"{url} returned HTTP {error.code}") from error
    except urllib.error.URLError as error:
        raise RuntimeError(f"{url} is unavailable: {error.reason}") from error


def main() -> int:
    settings = Settings()
    base_url = settings.healthcheck_base_url.rstrip("/")
    timeout = settings.healthcheck_timeout_seconds
    liveness_url = f"{base_url}/{settings.healthcheck_liveness_path.lstrip('/')}"
    _check(liveness_url, timeout)
    if settings.healthcheck_readiness_enabled:
        readiness_url = (
            f"{base_url}/{settings.healthcheck_readiness_path.lstrip('/')}"
        )
        _check(readiness_url, timeout)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except RuntimeError as error:
        print(error, file=sys.stderr)
        raise SystemExit(1) from error
