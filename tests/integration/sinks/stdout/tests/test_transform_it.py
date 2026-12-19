"""Offline checks for the stdout transform-function e2e helpers."""
from __future__ import annotations

from pathlib import Path

from common import config as cfg
from sinks.stdout.harness.transform_it import (
    SNAPSHOT_ROWS,
    YAML_NAME,
    expected_after,
    parse_events,
    same_image,
)
from sinks.stdout.harness.transform_types_it import YAML_NAME as TYPES_YAML_NAME
from sinks.stdout.harness.transform_types_it import expected_snapshot


def test_snapshot_projection_covers_string_and_numeric_greatest():
    got = expected_after(SNAPSHOT_ROWS[0])
    assert got["name_chars"] == 2
    assert got["name_bytes"] == 6
    assert got["name_mid"] == "国"
    assert got["str_max"] == "2"
    assert got["str_min"] == "10"
    assert got["num_max"] == 10
    assert got["num_min"] == 2
    assert got["name_md5"] == "c13dceabcb143acd6c9298265d618a9f"
    assert got["hex_ff"] == "FF"
    assert got["hi_bin"] == "SGk="
    assert got["crc"] == 3421780262
    assert got["amount_abs"] == "10.5"
    assert got["amount_round"] == "10.5"
    assert got["amount_cast"] == "10.5"
    assert got["created_next"] == "2024-03-01 13:14:15.000000"
    assert got["note_or"] == "none"
    assert got["name_starts"] == 1
    assert got["phone_parts"] == ["138", "001"]
    assert got["bad_int"] is None


def test_same_image_requires_exact_projected_keys():
    expected = expected_after(SNAPSHOT_ROWS[0])
    assert same_image(dict(expected), expected) is True
    missing = dict(expected)
    missing.pop("str_max")
    assert same_image(missing, expected) is False
    wrong = dict(expected)
    wrong["str_max"] = "10"
    assert same_image(wrong, expected) is False
    encoded = dict(expected)
    encoded["name"] = "5Lit5Zu9"  # base64("中国")
    assert same_image(encoded, expected) is True


def test_parse_events_keeps_json_rows_for_tp21():
    text = "\n".join(
        [
            "not-json",
            '{"op":"r","after":{"id":1},"source":{"table":"tp21_fn"}}',
            '{"op":"r","after":{"id":9},"source":{"table":"tp01_rows"}}',
            "{broken",
        ]
    )
    events = parse_events(text)
    assert len(events) == 1
    assert events[0]["after"]["id"] == 1


def test_transform_fixture_renders_without_leftover_placeholders(tmp_path: Path):
    out = tmp_path / "pipeline.stdout.transform.yaml"
    cfg.render_template(YAML_NAME, out)
    text = out.read_text(encoding="utf-8")
    assert "${" not in text
    assert "GREATEST(str_lo, str_hi)" in text
    assert "CHAR_LENGTH(name) > 1" in text
    assert "tp21_fn" in text
    assert "server-id: 5631" in text
    assert "tp_func_transform" in text


def test_types_snapshot_covers_cast_targets_and_source_types():
    got = expected_snapshot()
    assert got["v_tinyint"] == -12
    assert got["v_bigint_u"] == "18446744073709551615"
    assert got["v_double"] == 2.5
    assert got["v_date"] == "2024-03-15"
    assert got["v_time"] == "13:45:30.123000"
    assert got["v_bool"] == 1
    assert got["v_binary_hex"] == "01020304"
    assert got["v_enum"] == "green"
    assert got["v_bit_hex"] == "AA"
    assert got["cast_bool"] == 1
    assert got["cast_float"] == 1.5
    assert got["cast_date"] == "2024-03-15"
    assert got["cast_time"] == "13:45:30.000000"
    assert got["c_null_int"] is None
    for key in (
        "cast_string",
        "cast_varchar",
        "cast_char",
        "cast_text",
        "cast_tinyint",
        "cast_smallint",
        "cast_integer",
        "cast_int",
        "cast_bigint",
        "cast_double",
        "cast_decimal",
        "cast_numeric",
        "cast_numeric_ps",
        "cast_timestamp",
        "cast_datetime",
    ):
        assert key in got


def test_types_fixture_renders_without_leftover_placeholders(tmp_path: Path):
    out = tmp_path / "pipeline.stdout.types.yaml"
    cfg.render_template(TYPES_YAML_NAME, out)
    text = out.read_text(encoding="utf-8")
    assert "${" not in text
    assert "tp22_types" in text
    assert "CAST('1.5' AS DOUBLE)" in text
    assert "CAST(c_time AS TIME)" in text
    assert "server-id: 5632" in text
