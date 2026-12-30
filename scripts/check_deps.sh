#!/usr/bin/env bash
#
# Dependency gate required by docs/architecture.md §8. It fails on any of:
#   1. an edge between workspace crates that the allowed-edge matrix does not
#      list, whatever the dependency kind (normal, build or dev);
#   2. `rocksdb` in the dependency closure of any crate but `open-metastore`, `open-datanode` and `open-volume`,
#      or in the build of any single role of `open-store`;
#   3. an SQL driver (`mysql`, `postgres`, `sqlite`, `sqlx`, `rusqlite`,
#      `diesel`) anywhere in the workspace.
#
# Usage: scripts/check_deps.sh
# Needs cargo (the lockfile must be up to date), python3 and network access to
# crates.io the first time.

set -euo pipefail

cd "$(dirname "$0")/.."

python3 - <<'PY'
import json
import re
import subprocess
import sys

# docs/architecture.md §8: crate -> workspace crates it may depend on.
ALLOWED = {
    "open-common": (),
    "open-cas": (),
    "open-volume": (),
    "open-datanode": ("open-common", "open-proto", "open-volume"),
    "open-proto": ("open-common",),
    "open-consensus": ("open-common",),
    "open-ufs": ("open-common",),
    "open-fetch": ("open-common", "open-proto", "open-ufs"),
    "open-job": ("open-common", "open-proto"),
    "open-master": ("open-common", "open-proto", "open-consensus", "open-job"),
    "open-metastore": ("open-common", "open-proto", "open-consensus", "open-ufs"),
    "open-worker": ("open-common", "open-proto", "open-ufs", "open-fetch"),
    "open-client": ("open-common", "open-proto", "open-ufs"),
    "open-fuse": ("open-common", "open-client"),
    "open-s3-gateway": ("open-common", "open-client"),
    "open-store": (
        "open-common",
        "open-master",
        "open-metastore",
        "open-worker",
        "open-client",
        "open-fuse",
        "open-s3-gateway",
    ),
}
ALLOWED_DEV = {
    "open-store": ("open-proto", "open-ufs"),
    "open-metastore": ("open-volume", "open-datanode"),  # integration tests and examples
}
BIN = "open-store"
ROLE_FEATURES = ("role-master", "role-worker", "role-client", "role-fuse", "role-s3-gateway")
ROCKSDB_OWNERS = ("open-metastore", "open-volume", "open-datanode")
ROCKSDB = re.compile(r"rocksdb")
SQL_DRIVER = re.compile(r"mysql|postgres|sqlite|sqlx|rusqlite|diesel")


def cargo(*args):
    try:
        return subprocess.run(
            ["cargo", *args], check=True, capture_output=True, text=True
        ).stdout
    except FileNotFoundError:
        sys.exit("check_deps: cargo not found")
    except subprocess.CalledProcessError as failure:
        sys.exit("check_deps: `cargo %s` failed:\n%s" % (" ".join(args), failure.stderr))


def closure(package, features=(), kinds="normal,build,dev"):
    """Names of every crate in the dependency closure of `package`."""
    args = ["tree", "-p", package, "--locked", "-e", kinds, "--prefix", "none", "--format", "{p}"]
    if features:
        args += ["--no-default-features", "--features", ",".join(features)]
    return {line.split()[0] for line in cargo(*args).splitlines()}


def fail(violations):
    for violation in violations:
        print("check_deps: " + violation)
    sys.exit(1)


metadata = json.loads(cargo("metadata", "--format-version=1", "--all-features", "--locked"))
members = set(metadata["workspace_members"])
crates = {p["name"]: p for p in metadata["packages"] if p["id"] in members}

# 1. Allowed edges between workspace crates.
violations = ["%s is in the matrix of scripts/check_deps.sh but not in the workspace" % name
              for name in sorted(set(ALLOWED) - set(crates))]
for name, package in sorted(crates.items()):
    if name not in ALLOWED:
        violations.append("%s has no entry in the matrix of scripts/check_deps.sh" % name)
        continue
    for dependency in package["dependencies"]:
        target = dependency.get("package") or dependency["name"]
        if dependency["kind"] == "dev" and target in ALLOWED_DEV.get(name, ()):
            continue
        if target in crates and target not in ALLOWED[name]:
            violations.append(
                "%s -> %s (%s dependency) is not an allowed edge"
                % (name, target, dependency["kind"] or "normal")
            )
if violations:
    fail(violations)

# 2. rocksdb, 3. SQL drivers.
violations = []
for name in sorted(crates):
    if name not in (*ROCKSDB_OWNERS, BIN):
        hits = sorted(dep for dep in closure(name) if ROCKSDB.search(dep))
        if hits:
            violations.append("%s pulls in rocksdb: %s" % (name, ", ".join(hits)))
for feature in ROLE_FEATURES:
    names = closure(BIN, [feature], kinds="normal,build")
    hits = sorted(dep for dep in names if ROCKSDB.search(dep) or SQL_DRIVER.search(dep))
    if hits:
        violations.append("%s with feature %s pulls in %s" % (BIN, feature, ", ".join(hits)))
hits = sorted(p["name"] for p in metadata["packages"] if SQL_DRIVER.search(p["name"]))
if hits:
    violations.append("SQL drivers in the workspace: %s" % ", ".join(hits))
if violations:
    fail(violations)

print(
    "check_deps: OK (%d crates, no rocksdb outside %s and in the %d role builds, no SQL drivers)"
    % (len(crates), " or ".join(ROCKSDB_OWNERS), len(ROLE_FEATURES))
)
PY
