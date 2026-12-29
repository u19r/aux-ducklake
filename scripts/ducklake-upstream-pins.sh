#!/usr/bin/env bash
# Versions: software-versions.json; details in software-version-consumers.md.
set -euo pipefail

# DuckLake integration pin selected by the paired DuckDB release configuration.
export DUCKLAKE_COMMIT="a9241878e5bc99f24593750bf7a13370fdc62871"
export DUCKDB_COMMIT="8d78114e90a53823803660bf821f6073ac87da8c"
export DUCKDB_VERSION="v2.0.1"
