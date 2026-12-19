"""stdout sink suite: TP-12 envelope, TP-21 functions, TP-22 types.

The stdout sink shares the whole source-side setup (seeded tables, a free
server-id, the checkpoint layout) with the MySQL sink, so TP-12 still
delegates to ``sinks.mysql.harness.run_it.run_stdout_case``. TP-21 and TP-22
are the transform-function cases owned by this suite.

    CDC_SINK=stdout python3 -m sinks.stdout.harness.stdout_it

Report: docs/test/reports/mysql-mysql-func.md (same file the functional suite
writes, because TP-12 is the same test point).
"""
from __future__ import annotations

from pathlib import Path

from ...mysql.harness import run_it
from . import transform_it, transform_types_it


def main() -> int:
    """Run TP-12, TP-21, and TP-22."""
    run_it.WORKDIR.mkdir(parents=True, exist_ok=True)
    run_it.REPORT_DIR.mkdir(parents=True, exist_ok=True)
    if not Path(run_it.BINARY).exists():
        raise SystemExit(f"go-cdc not found: {run_it.BINARY} (run scripts/run.sh stdout to build)")
    run_it.run_stdout_case()
    transform_it.run_transform_case()
    transform_types_it.run_transform_types_case()
    return run_it._finish()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    finally:
        run_it.stop_job()
