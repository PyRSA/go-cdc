"""Stdout e2e for Transform scalar functions (TP-21).

The existing stdout CI job already runs ``sinks.stdout.harness.stdout_it``.
This module adds one case on that same MySQL source: a dedicated table, a
projection that covers every function group, a function filter, and the
snapshot / insert / update / delete / fall-out path. Assertions read the
shared CDC JSON envelope.
"""
from __future__ import annotations

import base64
import hashlib
import json
import re
import signal
import subprocess
import time
import zlib
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

from common import config as cfg
from common.logutil import log

from ...mysql.harness import run_it

TABLE = "tp21_fn"
YAML_NAME = "pipeline.stdout.transform.yaml.tpl"

SNAPSHOT_ROWS = (
    {
        "id": 1,
        "name": "中国",
        "city": "hz",
        "str_lo": "2",
        "str_hi": "10",
        "n_lo": 2,
        "n_hi": 10,
        "amount": "10.50",
        "phone": "138-001",
        "created_at": "2024-02-29 13:14:15",
        "note": None,
    },
    {
        "id": 2,
        "name": "a",
        "city": "hz",
        "str_lo": "2",
        "str_hi": "10",
        "n_lo": 2,
        "n_hi": 10,
        "amount": "1.00",
        "phone": "000",
        "created_at": "2024-01-01 00:00:00",
        "note": "skip",
    },
    {
        "id": 3,
        "name": "alice",
        "city": "sh",
        "str_lo": "2",
        "str_hi": "10",
        "n_lo": 2,
        "n_hi": 10,
        "amount": "1.00",
        "phone": "000",
        "created_at": "2024-01-01 00:00:00",
        "note": "skip",
    },
)

INSERT_ROW = {
    "id": 4,
    "name": "杭州",
    "city": "hz",
    "str_lo": "2",
    "str_hi": "10",
    "n_lo": 2,
    "n_hi": 10,
    "amount": "10.50",
    "phone": "138-001",
    "created_at": "2024-02-29 13:14:15",
    "note": None,
}

DELETE_ROW = {
    "id": 5,
    "name": "西湖",
    "city": "hz",
    "str_lo": "2",
    "str_hi": "10",
    "n_lo": 2,
    "n_hi": 10,
    "amount": "10.50",
    "phone": "138-001",
    "created_at": "2024-02-29 13:14:15",
    "note": "keep",
}


def decimal_text(value: Decimal) -> int | str:
    """Match functions.ratString / numericResult for terminating decimals."""
    if value == value.to_integral_value():
        return int(value)
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    if text == "-0":
        return "0"
    return text


def round_half_away(value: Decimal, scale: int) -> Decimal:
    quantum = Decimal("1").scaleb(-scale)
    return value.quantize(quantum, rounding=ROUND_HALF_UP)


def expected_after(row: dict) -> dict:
    """Projected after-image for one source row, matching stdout JSON types."""
    name = str(row["name"])
    city = str(row["city"])
    amount = Decimal(str(row["amount"]))
    created = datetime.strptime(str(row["created_at"]), "%Y-%m-%d %H:%M:%S")
    phone = str(row["phone"])
    note = row.get("note")
    return {
        "id": int(row["id"]),
        "name": name,
        "city": city,
        "name_upper": name.upper(),
        "name_chars": len(name),
        "name_bytes": len(name.encode("utf-8")),
        "name_mid": name[1:2],
        "name_city": f"{name}-{city}",
        "name_starts": 1 if name.startswith("中") else 0,
        "str_max": max(str(row["str_lo"]), str(row["str_hi"])),
        "str_min": min(str(row["str_lo"]), str(row["str_hi"])),
        "num_max": max(int(row["n_lo"]), int(row["n_hi"])),
        "num_min": min(int(row["n_lo"]), int(row["n_hi"])),
        "amount_abs": decimal_text(abs(amount)),
        "amount_ceil": int(amount.to_integral_value(rounding="ROUND_CEILING")),
        "amount_floor": int(amount.to_integral_value(rounding="ROUND_FLOOR")),
        "amount_round": decimal_text(round_half_away(amount, 1)),
        "amount_cast": decimal_text(amount),
        "created_year": created.year,
        "created_fmt": created.strftime("%Y-%m-%d %H:%M:%S"),
        "created_next": (created + timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S.000000"),
        "note_or": "none" if note is None else str(note),
        "amount_if": "no" if amount == 0 else "yes",
        "bad_int": None,
        "phone_like": 1,
        "phone_digits": "".join(ch for ch in phone if ch.isdigit()),
        "phone_parts": re.findall(r"[0-9]+", phone),
        "name_md5": hashlib.md5(name.encode("utf-8")).hexdigest(),
        "name_sha256": hashlib.sha256(name.encode("utf-8")).hexdigest(),
        "hex_ff": "FF",
        "hi_bin": base64.b64encode(bytes.fromhex("4869")).decode("ascii"),
        "crc": zlib.crc32(b"123456789") & 0xFFFFFFFF,
    }


def same_image(actual: dict | None, expected: dict | None) -> bool:
    if actual is None or expected is None:
        return actual is expected
    if set(actual) != set(expected):
        return False
    for key, want in expected.items():
        got = actual.get(key)
        if want is None:
            if got is not None:
                return False
            continue
        if isinstance(want, list):
            if got != want:
                return False
            continue
        if got != want and not _same_text(got, want):
            return False
    return True


def _same_text(got, want) -> bool:
    """VARCHAR/TEXT binlog values can arrive as []byte and JSON-encode as base64."""
    if not isinstance(want, str) or not isinstance(got, str) or got == want:
        return got == want
    try:
        decoded = base64.b64decode(got, validate=True).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        return False
    return decoded == want


def parse_events(text: str) -> list[dict]:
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


def find_event(events: list[dict], op: str, row_id: int, image: str) -> dict | None:
    for obj in events:
        if obj.get("op") != op:
            continue
        payload = obj.get(image) or {}
        if payload.get("id") == row_id:
            return obj
    return None


def _sql_literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    text = str(value).replace("\\", "\\\\").replace("'", "''")
    return f"'{text}'"


def _insert_sql(row: dict) -> str:
    cols = (
        "id",
        "name",
        "city",
        "str_lo",
        "str_hi",
        "n_lo",
        "n_hi",
        "amount",
        "phone",
        "created_at",
        "note",
    )
    values = ", ".join(_sql_literal(row[c]) for c in cols)
    return f"INSERT INTO {TABLE}({', '.join(cols)}) VALUES ({values})"


def _prepare_table() -> None:
    run_it.exec_sql(run_it.SRC, f"DROP TABLE IF EXISTS {TABLE}")
    run_it.exec_sql(
        run_it.SRC,
        f"""
        CREATE TABLE {TABLE} (
          id BIGINT PRIMARY KEY,
          name VARCHAR(64) NOT NULL,
          city VARCHAR(32) NOT NULL,
          str_lo VARCHAR(16) NOT NULL,
          str_hi VARCHAR(16) NOT NULL,
          n_lo INT NOT NULL,
          n_hi INT NOT NULL,
          amount DECIMAL(10,2) NULL,
          phone VARCHAR(32) NOT NULL,
          created_at DATETIME NOT NULL,
          note VARCHAR(32) NULL
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """,
    )
    for row in SNAPSHOT_ROWS:
        run_it.exec_sql(run_it.SRC, _insert_sql(row))


def _read_text(path: Path) -> str:
    if not path.exists():
        return ""
    return path.read_text(encoding="utf-8", errors="replace")


def run_transform_case() -> None:
    """TP-21: transform functions survive snapshot and CDC on the stdout sink."""
    checks: list[tuple[str, bool, str]] = []
    proc: subprocess.Popen | None = None
    out_log = run_it.WORKDIR / "stdout.transform.out"
    err_log = run_it.WORKDIR / "stdout.transform.err"
    yaml_path = run_it.WORKDIR / "pipeline.stdout.transform.yaml"
    extra = ""

    def events() -> list[dict]:
        return parse_events(_read_text(out_log))

    def wait_event(op: str, row_id: int, image: str, desc: str) -> dict:
        found: dict | None = None

        def ready() -> bool:
            nonlocal found
            if proc is not None and proc.poll() is not None:
                raise RuntimeError(
                    f"go-cdc exited {proc.returncode} while waiting for {desc}\n"
                    + _read_text(err_log)[-2000:]
                )
            found = find_event(events(), op, row_id, image)
            return found is not None

        run_it.wait_until(ready, timeout=90, desc=desc)
        assert found is not None
        return found

    try:
        run_it.WORKDIR.mkdir(parents=True, exist_ok=True)
        _prepare_table()
        cfg.render_template(YAML_NAME, yaml_path)
        ck = cfg.checkpoint_file(cfg.CHECKPOINT_STDOUT_DIR, "tp_func_transform")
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
        if proc.poll() is not None:
            raise RuntimeError(
                f"go-cdc exited {proc.returncode} at startup\n" + _read_text(err_log)[-2000:]
            )

        snap = wait_event("r", 1, "after", "snapshot row id=1")
        snap_ok = same_image(snap.get("after"), expected_after(SNAPSHOT_ROWS[0]))
        checks.append(("snapshot id=1 projected", snap_ok, json.dumps(snap.get("after"), ensure_ascii=False)))
        time.sleep(2)

        seen_ids = {
            (obj.get("after") or {}).get("id")
            for obj in events()
            if obj.get("op") == "r"
        }
        filtered_ok = 2 not in seen_ids and 3 not in seen_ids
        checks.append(("filter drops id=2 and id=3", filtered_ok, f"snapshot ids={sorted(i for i in seen_ids if i is not None)}"))

        run_it.exec_sql(run_it.SRC, _insert_sql(INSERT_ROW))
        inserted = wait_event("c", 4, "after", "insert id=4")
        insert_ok = same_image(inserted.get("after"), expected_after(INSERT_ROW))
        checks.append(("insert id=4 projected", insert_ok, json.dumps(inserted.get("after"), ensure_ascii=False)))

        updated = dict(SNAPSHOT_ROWS[0])
        updated["name"] = "中国人"
        run_it.exec_sql(run_it.SRC, f"UPDATE {TABLE} SET name=%s WHERE id=1", ("中国人",))
        changed = wait_event("u", 1, "after", "update id=1 name")
        before_ok = same_image(changed.get("before"), expected_after(SNAPSHOT_ROWS[0]))
        after_ok = same_image(changed.get("after"), expected_after(updated))
        checks.append(("update before image", before_ok, json.dumps(changed.get("before"), ensure_ascii=False)))
        checks.append(("update after image", after_ok, json.dumps(changed.get("after"), ensure_ascii=False)))

        run_it.exec_sql(run_it.SRC, f"UPDATE {TABLE} SET city=%s WHERE id=1", ("sh",))
        fallen = wait_event("d", 1, "before", "fall-out id=1")
        fall_ok = same_image(fallen.get("before"), expected_after(updated))
        checks.append(("filter fall-out emits delete", fall_ok, json.dumps(fallen.get("before"), ensure_ascii=False)))

        run_it.exec_sql(run_it.SRC, _insert_sql(DELETE_ROW))
        wait_event("c", 5, "after", "insert id=5")
        run_it.exec_sql(run_it.SRC, f"DELETE FROM {TABLE} WHERE id=5")
        deleted = wait_event("d", 5, "before", "delete id=5")
        delete_ok = same_image(deleted.get("before"), expected_after(DELETE_ROW))
        checks.append(("delete before image", delete_ok, json.dumps(deleted.get("before"), ensure_ascii=False)))
    except Exception as exc:  # noqa: BLE001
        checks.append(("case completed", False, str(exc)))
        extra = str(exc)
        log("[TP-21] ERROR", exc, flush=True)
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
        rows.append(
            f"| {name} | pass | {cfg.md_cell(actual)} | {'✅' if passed else '❌'} |"
        )
    rows.append(f"| Summary | | | **{'✅ PASS' if ok else '❌ FAIL'}** |")
    run_it.record(
        run_it.TPResult(
            id="TP-21",
            title="stdout transform scalar functions",
            action="snapshot + INSERT/UPDATE/DELETE + function filter on tp21_fn",
            expected_desc="Projected function results, GREATEST string/numeric order, CDC before/after, fall-out delete",
            expected_rows=[{"ok": "yes"}],
            actual_rows=[{"ok": "yes" if ok else "no"}],
            columns=["ok"],
            extra_md="```\n" + extra_tail[-4000:] + "\n```\n",
        ),
        override=ok,
        compare_md="\n".join(rows),
    )
