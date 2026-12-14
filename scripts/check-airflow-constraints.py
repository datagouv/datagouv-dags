#!/usr/bin/env python3
"""Verify uv.lock follows Airflow's official constraints for its Airflow version.

Each Airflow release pins a tested dependency set
(`constraints-<X.Y.Z>/constraints-<python>.txt`, what production builds). This
guard fails if any package that `apache-airflow*` pulls in drifted from that
set, comparing against the official file downloaded for the Airflow version in
uv.lock (so a version bump can never silently compare against wrong
constraints). Packages deliberately pinned in `[project] dependencies` (with a
comment stating the reason) are exempt; a pinned transitive that cannot satisfy
the constraints at all must be declared the same way, since it is the only pin
that wins a constraint conflict.
"""

import argparse
import re
import sys
import tomllib
import urllib.request
from pathlib import Path

_LOCK_NAME = "uv.lock"
_OFFICIAL_URL = (
    "https://raw.githubusercontent.com/apache/airflow/"
    "constraints-{version}/constraints-{python}.txt"
)
_AIRFLOW_PYTHON = "3.12"

_NAME_RE = re.compile(r'^name = "([^"]+)"')
_VERSION_RE = re.compile(r'^version = "([^"]+)"')
_CONSTRAINT_RE = re.compile(r"^([A-Za-z0-9_.\-]+)(\[[^\]]*\])?==(\S+)$")


def _normalize(name: str) -> str:
    return name.lower().replace("-", "").replace("_", "")


def parse_lock(path: Path) -> tuple[dict[str, str], dict[str, list[str]]]:
    """Return ({normalized_name: version}, {normalized_name: [dep names]})."""
    versions: dict[str, str] = {}
    graph: dict[str, list[str]] = {}
    current: str | None = None
    in_deps = False
    for line in path.read_text(encoding="utf-8").splitlines():
        m = _NAME_RE.match(line)
        if m:
            current = m.group(1)
            versions.setdefault(_normalize(current), current)
            graph.setdefault(_normalize(current), [])
            in_deps = False
            continue
        if not current:
            continue
        if line.strip() == "dependencies = [":
            in_deps = True
            continue
        if line.strip() == "]":
            in_deps = False
            continue
        m = _VERSION_RE.match(line)
        if m and in_deps is False:
            versions[_normalize(current)] = f"{current}=={m.group(1)}"
            continue
        if in_deps:
            dm = re.search(r'name = "([^"]+)"', line)
            if dm:
                graph[_normalize(current)].append(_normalize(dm.group(1)))
    return versions, graph


def parse_constraints(content: str) -> dict[str, str]:
    """Return {normalized_name: version} for every pinned package."""
    constraints: dict[str, str] = {}
    for raw in content.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        m = _CONSTRAINT_RE.match(line)
        if not m:
            print(f"warning: unparsable constraints line: {line}")
            continue
        constraints[_normalize(m.group(1))] = m.group(3)
    return constraints


def fetch_official(version: str) -> str:
    """Download Airflow's official constraints for `version`."""
    url = _OFFICIAL_URL.format(version=version, python=_AIRFLOW_PYTHON)
    try:
        return urllib.request.urlopen(url, timeout=30).read().decode("utf-8")
    except Exception as exc:  # pragma: no cover - network
        print(f"error: could not download official constraints ({url}): {exc}")
        raise


def airflow_universe(lock: dict[str, list[str]]) -> set[str]:
    """All packages reachable from any `apache-airflow*` package (transitive)."""
    roots = {
        node
        for node in lock
        if node.startswith("apacheairflow") or node.startswith("apache-airflow")
    }
    seen: set[str] = set()
    frontier = list(roots)
    while frontier:
        node = frontier.pop()
        if node in seen:
            continue
        seen.add(node)
        frontier.extend(lock.get(node, []))
    return seen


def direct_dependency_names(pyproject: Path) -> set[str]:
    """Normalized names of every direct pin across all dependency tables."""
    with pyproject.open("rb") as fh:
        data = tomllib.load(fh)
    names: set[str] = set()
    project = data.get("project", {})
    deps: list[object] = list(project.get("dependencies", []))
    for extra in project.get("optional-dependencies", {}).values():
        deps.extend(extra)
    for group in data.get("dependency-groups", {}).values():
        deps.extend(group)
    for dep in deps:
        if not isinstance(dep, str):
            continue
        m = re.match(r"^([A-Za-z0-9_.\-]+)", dep)
        if m:
            names.add(_normalize(m.group(1)))
    return names


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repo", type=Path, default=Path.cwd(), help="repository root")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    repo: Path = args.repo
    lock_path = repo / _LOCK_NAME
    if not lock_path.is_file():
        print(f"error: no {_LOCK_NAME} in {repo}")
        return 2

    versions, graph = parse_lock(lock_path)
    airflow = next(
        (n for n in versions if n in ("apacheairflow", "apacheairflowcore")), None
    )
    if airflow is None:
        print("error: no apache-airflow package in lock")
        return 2
    air_version = versions[airflow].split("==", 1)[1]

    try:
        official = fetch_official(air_version)
    except SystemExit:
        return 2
    constraints = parse_constraints(official)
    direct = direct_dependency_names(repo / "pyproject.toml")

    universe = airflow_universe(graph)
    violations: list[tuple[str, str, str]] = []
    for node in sorted(universe):
        if node in direct:
            # deliberately pinned in pyproject, with the reason as a comment
            continue
        lock_spec = versions.get(node)
        if lock_spec is None:  # platform-specific / not installed
            continue
        if node not in constraints:
            continue
        lock_version = lock_spec.split("==", 1)[1]
        expected = constraints[node]
        if lock_version == expected:
            continue
        violations.append((node, lock_version, expected))

    if violations:
        print(
            f"error: {len(violations)} Airflow-vendored package(s) drifted from "
            f"constraints-{air_version}:"
        )
        for node, lockv, expected in violations:
            print(f"  - {node}: lock {lockv}, constraints {expected}")
        print(
            "align uv.lock with the official constraints (`scripts/generate-airflow-constraints.py`), "
            "or pin the package in `[project] dependencies` with a comment explaining why"
        )
        return 1

    deviations = [
        (
            versions[node].split("==", 1)[0],
            versions[node].split("==", 1)[1],
            constraints[node],
        )
        for node in sorted(direct)
        if versions.get(node)
        and node in constraints
        and versions[node].split("==", 1)[1] != constraints[node]
    ]
    if deviations:
        print(
            f"warning: {len(deviations)} deliberately pinned package(s) deviate "
            f"from constraints-{air_version}:"
        )
        for node, lockv, expected in deviations:
            print(f"  - {node}: pin {lockv}, constraints {expected}")

    print(
        f"OK: {sum(1 for n in universe if n in constraints)} Airflow-vendored "
        f"packages follow airflow constraints-{air_version}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
