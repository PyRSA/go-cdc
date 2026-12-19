"""Stdout e2e for Transform types (TP-22).

TP-21 covers function groups and CDC. TP-22 snapshots a table that carries
every MySQL source type used by the existing types suite, then asserts CAST
targets and transform result types on the stdout JSON envelope.
"""
from __future__ import annotations

import base64
import json
import signal
import subprocess
from pathlib import Path

from common import config as cfg
from common.logutil import log

from ...mysql.harness import run_it
from .transform_it import find_event, same_image

TABLE = "tp22_types"
YAML_NAME = "pipeline.stdout.types.yaml.tpl"

SNAPSHOT_SQL = f"""
INSERT INTO {TABLE} (
  id,
  c_tinyint, c_tinyint_u, c_smallint, c_int, c_bigint, c_bigint_u,
  c_decimal, c_numeric, c_float, c_double,
  c_char, c_varchar, c_text,
  c_date, c_time, c_datetime, c_timestamp,
  c_json, c_enum, c_set, c_bit, c_bool, c_blob, c_binary, c_null_int
) VALUES (
  1,
  -12, 200, -30000, 123456789, -9007199254740991, 18446744073709551615,
  1234.5678, 9876543210.123456, 1.5, 2.5,
  'abcdefgh', 'hello-world', 'text-line-1',
  '2024-03-15', '13:45:30.123000', '2024-03-15 13:45:30.123456', '2024-03-15 13:45:30.123456',
  JSON_OBJECT('k', 'v', 'n', 1),
  'green',
  'x,z',
  b'10101010',
  1,
  X'DEADBEEF',
  X'01020304',
  NULL
)
"""


def expected_snapshot() -> dict:
    """Stable projected values for the snapshot row."""
    return {
        "id": 1,
        "v_tinyint": -12,
        "v_smallint": -30000,
        "v_integer": 123456789,
        "v_int": 123456789,
        "v_bigint": -9007199254740991,
        "v_tinyint_u": 200,
        "v_bigint_u": "18446744073709551615",
        "v_decimal_abs": "1234.5678",
        "v_numeric_abs": "9876543210.123456",
        "v_decimal": "1234.5678",
        "v_numeric": "9876543210.123456",
        "v_float": 1.5,
        "v_double": 2.5,
        "v_char": "abcdefgh",
        "v_varchar": "hello-world",
        "v_text": "text-line-1",
        "v_string": "hello-world",
        "v_char_len": 8,
        "v_varchar_len": 11,
        "v_text_len": 11,
        "v_bool": 1,
        "v_date": "2024-03-15",
        "v_date_cast": "2024-03-15",
        "v_time": "13:45:30.123000",
        "v_datetime": "2024-03-15 13:45:30.123456",
        "v_timestamp": "2024-03-15 13:45:30.123456",
        "v_date_year": 2024,
        "v_datetime_year": 2024,
        "v_timestamp_year": 2024,
        "v_binary_hex": "01020304",
        "v_blob_hex": "DEADBEEF",
        "v_binary_raw": base64.b64encode(bytes.fromhex("01020304")).decode("ascii"),
        "v_json_has_k": 1,
        "v_enum": "green",
        "v_set": "x,z",
        "v_bit_hex": "AA",
        "c_null_int": None,
        "cast_bool": 1,
        "cast_tinyint": 12,
        "cast_smallint": 12,
        "cast_integer": 12,
        "cast_int": 12,
        "cast_bigint": 12,
        "cast_float": 1.5,
        "cast_double": 1.5,
        "cast_decimal": "10.5",
        "cast_numeric": 10,
        "cast_numeric_ps": "10.5",
        "cast_string": "12",
        "cast_varchar": "12",
        "cast_char": "12",
        "cast_text": "12",
        "cast_date": "2024-03-15",
        "cast_time": "13:45:30.000000",
        "cast_timestamp": "2024-03-15 13:45:30.000000",
        "cast_datetime": "2024-03-15 13:45:30.000000",
        "v_str_max": "hello-world",
        "v_num_max": 123456789,
    }


def _exec_tz(sql: str) -> None:
    """Each harness connection is fresh, so TIMESTAMP writes need the session zone."""
    with run_it.conn(run_it.SRC) as c:
        with c.cursor() as cur:
            cur.execute("SET time_zone = '+08:00'")
            cur.execute(sql)


def _parse_events(text: str) -> list[dict]:
    events: list[dict] = []
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(obj, dict):
            continue
        source = obj.get("source") or {}
        if source.get("table") not in (None, TABLE):
            continue
        events.append(obj)
    return events


def _prepare_table() -> None:
    _exec_tz(f"DROP TABLE IF EXISTS {TABLE}")
    _exec_tz(
        f"""
        CREATE TABLE {TABLE} (
          id BIGINT PRIMARY KEY,
          c_tinyint TINYINT NOT NULL,
          c_tinyint_u TINYINT UNSIGNED NOT NULL,
          c_smallint SMALLINT NOT NULL,
          c_int INT NOT NULL,
          c_bigint BIGINT NOT NULL,
          c_bigint_u BIGINT UNSIGNED NOT NULL,
          c_decimal DECIMAL(10,4) NOT NULL,
          c_numeric NUMERIC(18,6) NOT NULL,
          c_float FLOAT NOT NULL,
          c_double DOUBLE NOT NULL,
          c_char CHAR(8) NOT NULL,
          c_varchar VARCHAR(64) NOT NULL,
          c_text TEXT NOT NULL,
          c_date DATE NOT NULL,
          c_time TIME(6) NOT NULL,
          c_datetime DATETIME(6) NOT NULL,
          c_timestamp TIMESTAMP(6) NULL,
          c_json JSON NULL,
          c_enum ENUM('red','green','blue') NOT NULL,
          c_set SET('x','y','z') NOT NULL,
          c_bit BIT(8) NOT NULL,
          c_bool TINYINT(1) NOT NULL,
          c_blob BLOB NULL,
          c_binary BINARY(4) NOT NULL,
          c_null_int INT NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """,
    )
    _exec_tz(SNAPSHOT_SQL)


def _read_text(path: Path) -> str:
    if not path.exists():
        return ""
    return path.read_text(encoding="utf-8", errors="replace")


def run_transform_types_case() -> None:
    """TP-22: snapshot every source type through CAST and typed functions."""
    checks: list[tuple[str, bool, str]] = []
    proc: subprocess.Popen | None = None
    out_log = run_it.WORKDIR / "stdout.transform.types.out"
    err_log = run_it.WORKDIR / "stdout.transform.types.err"
    yaml_path = run_it.WORKDIR / "pipeline.stdout.types.yaml"
    extra = ""

    def events() -> list[dict]:
        return _parse_events(_read_text(out_log))

    try:
        run_it.WORKDIR.mkdir(parents=True, exist_ok=True)
        _prepare_table()
        cfg.render_template(YAML_NAME, yaml_path)
        ck = cfg.checkpoint_file(cfg.CHECKPOINT_STDOUT_DIR, "tp_func_transform_types")
        if ck.exists():
            ck.unlink()
        out_log.write_text("", encoding="utf-8")
        err_log.write_text("", encoding="utf-8")
        proc = subprocess.Popen(
            [run_it.BINARY, str(yaml_path)],
            stdout=out_log.open("w", encoding="utf-8"),
            stderr=err_log.open("w", encoding="utf-8"),
            text=True,
        )
        found: dict | None = None

        def ready() -> bool:
            nonlocal found
            if proc is not None and proc.poll() is not None:
                raise RuntimeError(
                    f"go-cdc exited {proc.returncode} while waiting for types snapshot\n"
                    + _read_text(err_log)[-2000:]
                )
            found = find_event(events(), "r", 1, "after")
            return found is not None

        run_it.wait_until(ready, timeout=90, desc="types snapshot row id=1")
        assert found is not None
        after = found.get("after") or {}
        expected = expected_snapshot()
        snap_ok = same_image(after, expected)
        checks.append(("snapshot typed projection", snap_ok, json.dumps(after, ensure_ascii=False)))
        type_keys = {
            "v_tinyint",
            "v_double",
            "v_date",
            "v_time",
            "v_timestamp",
            "v_binary_raw",
            "v_json_has_k",
            "v_enum",
            "v_bit_hex",
            "cast_bool",
            "cast_float",
            "cast_date",
            "cast_time",
        }
        missing = sorted(type_keys - set(after))
        checks.append(("all required type keys present", not missing, f"missing={missing}"))
    except Exception as exc:  # noqa: BLE001
        checks.append(("case completed", False, str(exc)))
        extra = str(exc)
        log("[TP-22] ERROR", exc, flush=True)
    finally:
        if proc is not None and proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        extra_tail = (
            extra
            + "\n--- stdout ---\n"
            + "\n".join(_read_text(out_log).splitlines()[-20:])
            + "\n--- stderr ---\n"
            + "\n".join(_read_text(err_log).splitlines()[-20:])
        )

    ok = bool(checks) and all(item[1] for item in checks)
    rows = [
        "| Check | Expected | Actual | Verdict |",
        "| --- | --- | --- | --- |",
    ]
    for name, passed, actual in checks:
        rows.append(f"| {name} | pass | {cfg.md_cell(actual)} | {'✅' if passed else '❌'} |")
    rows.append(f"| Summary | | | **{'✅ PASS' if ok else '❌ FAIL'}** |")
    run_it.record(
        run_it.TPResult(
            id="TP-22",
            title="stdout transform source/CAST/result types",
            action="snapshot tp22_types through CAST targets and typed functions",
            expected_desc="Every MySQL source type, CAST target, and transform result type is projected",
            expected_rows=[{"ok": "yes"}],
            actual_rows=[{"ok": "yes" if ok else "no"}],
            columns=["ok"],
            extra_md="```\n" + extra_tail[-4000:] + "\n```\n",
        ),
        override=ok,
        compare_md="\n".join(rows),
    )
