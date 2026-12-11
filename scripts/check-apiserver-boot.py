#!/usr/bin/env python3
"""Boot Airflow's API server and fail if it crashes.

`airflow apiserver` can crash at startup before serving any request. This guard
builds the app and generates the OpenAPI spec, surfacing such a regression in CI
rather than at deployment.
"""

from __future__ import annotations

import sys


def main() -> int:
    from airflow.api_fastapi.app import create_app

    app = create_app()
    spec = app.openapi()
    paths = int(len(spec.get("paths", {})))
    print(f"API server booted OK, openapi paths: {paths}")
    if paths == 0:
        print("error: empty OpenAPI spec")
        return 1
    print("ok: Airflow API server boots on the pinned dependency set")
    return 0


if __name__ == "__main__":
    sys.exit(main())
