# Transform Scalar Functions

Projection and filter share one expression engine. Use these functions in `transform[].projection` and `transform[].filter`. Pipeline placement, YAML keys, and CDC Before/After rules stay in [pipeline.md](pipeline.md).

Computed projection items require an `AS` alias:

```yaml
transform:
  - source-table: demo_db\.orders
    projection: >
      id,
      UPPER(name) AS name_upper,
      CHAR_LENGTH(name) AS name_chars,
      MD5(name) AS name_md5,
      YEAR(create_time) AS create_year
    filter: CHAR_LENGTH(name) > 1 AND city = 'hz'
```

Function names are case-insensitive. Unknown names and wrong arity fail at compile time.

## Shared rules

- `NULL` arguments generally return `NULL`. `CONCAT` returns `NULL` if any argument is `NULL`. `CONCAT_WS` skips `NULL` values. A `NULL` filter predicate does not match.
- Integer literals that overflow `int64` fail. Decimal literals keep exact precision.
- DECIMAL results must fit `decimal(38,18)`: at most 20 integer digits and 18 fractional digits. Non-terminating expansions and out-of-range precision/scale fail; they are not truncated.
- Date functions use `source.server-time-zone` (default `UTC`).
- Character functions reject invalid UTF-8. Byte-length functions still count bytes.
- String positions are SQL 1-based and count Unicode code points, not grapheme clusters.
- Regular expressions use Go RE2. Lookaround and backreferences are rejected.
- `CAST` fails the job on conversion error. `TRY_CAST` returns `NULL`.

## Expression forms

| Form | Meaning |
| --- | --- |
| `+ - * / %` | Arithmetic. `%` requires integers; the remainder sign follows the dividend. |
| `IF(cond, a, b)` | Returns `a` when `cond` is true, otherwise `b`. The unused branch is not evaluated. |
| `CASE WHEN c THEN v ... ELSE v END` | Searched CASE. |
| `CASE x WHEN v THEN r ... ELSE r END` | Simple CASE. |
| `COALESCE(a, b, ...)` | First non-NULL argument. |
| `IFNULL(a, b)` | `a` when it is not NULL, otherwise `b`. |
| `NULLIF(a, b)` | `NULL` when `a` equals `b`, otherwise `a`. |
| `CAST(expr AS type)` | Convert `expr`; failure stops the job. |
| `TRY_CAST(expr AS type)` | Convert `expr`; failure returns `NULL`. |
| `EXTRACT(unit FROM expr)` | Date part. Units: `YEAR`, `QUARTER`, `MONTH`, `WEEK`, `DAY` / `DAYOFMONTH`, `DAYOFYEAR`, `DAYOFWEEK`, `HOUR`, `MINUTE`, `SECOND`. |

`IF` / `CASE` / `COALESCE` / `IFNULL` require compatible branch types. Mixed incompatible types fail at compile time or schema validation.

CAST / TRY_CAST targets: `STRING`, `VARCHAR`, `CHAR`, `TEXT`, `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER` / `INT`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL` / `DECIMAL(p,s)`, `NUMERIC`, `DATE`, `TIME`, `TIMESTAMP`, `DATETIME`.

## String

| Function | Result | Notes |
| --- | --- | --- |
| `UPPER(s)` / `LOWER(s)` | string | Unicode case mapping. |
| `TRIM(s)` / `TRIM(s, chars)` | string | One argument trims Unicode space. Two arguments trim any rune in `chars`. |
| `LTRIM` / `RTRIM` / `BTRIM` | string | Same optional `chars` argument as `TRIM`. `BTRIM` is `TRIM`. |
| `CONCAT(s1, s2, ...)` | string | `NULL` if any argument is `NULL`. |
| `CONCAT_WS(sep, s1, s2, ...)` | string | Skips `NULL` values. `NULL` separator returns `NULL`. |
| `REPLACE(s, from, to)` | string | Replaces every occurrence. |
| `REPEAT(s, n)` | string | `n <= 0` returns `''`. Count or result longer than 1 Mi code points fails. |
| `STARTSWITH(s, prefix)` / `ENDSWITH(s, suffix)` | boolean | Encoded as `1` / `0` after projection. |
| `SUBSTR(s, start)` / `SUBSTRING(s, start[, length])` | string | 1-based. Negative `start` counts from the end. `start = 0` is treated as `1`. |
| `LEFT(s, n)` / `RIGHT(s, n)` | string | `n <= 0` returns `''`. |
| `POSITION(needle, haystack)` | int | `0` when not found. |
| `LOCATE(needle, haystack[, start])` | int | Optional 1-based start. |
| `INSTR(haystack, needle)` | int | Same search as `POSITION` with reversed arguments. |
| `LPAD(s, n[, fill])` / `RPAD(s, n[, fill])` | string | Default fill is space. `n < 0` returns `''`. `n` above 1 Mi fails. If `s` is already longer than `n`, the result is truncated to `n` characters. |
| `OVERLAY(s, repl, start[, length])` | string | Replaces `length` characters at `start`. Default `length` is the length of `repl`. |
| `TO_BASE64(s)` | string | Standard Base64. |
| `FROM_BASE64(s)` | string | Fails when the decoded bytes are not valid UTF-8. |
| `FROM_BASE64_BINARY(s)` | binary | Schema type `longblob`. Doris v1 still rejects binary column types. |

```sql
SUBSTRING('中国人', 2, 1)   -- '国'
CONCAT_WS('-', 'a', NULL, 'b')  -- 'a-b'
LPAD('a', 3, 'x')          -- 'xxa'
```

## Length

| Function | Result | Notes |
| --- | --- | --- |
| `LENGTH(s)` / `BYTE_LENGTH(s)` / `OCTET_LENGTH(s)` | bigint | UTF-8 bytes. `LENGTH('中国') = 6`. |
| `CHAR_LENGTH(s)` / `CHARACTER_LENGTH(s)` / `LEN(s)` | bigint | Unicode code points. `CHAR_LENGTH('中国') = 2`. Combining marks count separately: `CHAR_LENGTH('é')` is 2 when the accent is a separate code point. |

## Numeric

| Function | Result | Notes |
| --- | --- | --- |
| `ABS(n)` | decimal / integer | Absolute value. |
| `CEIL(n)` / `CEILING(n)` | bigint | Toward +∞. |
| `FLOOR(n)` | bigint | Toward −∞. |
| `ROUND(n)` / `ROUND(n, scale)` | decimal / integer | Half away from zero. `scale` must be between −30 and 30. |
| `GREATEST(a, b, ...)` / `LEAST(a, b, ...)` | same as the unified argument type | See below. |

`GREATEST` / `LEAST` comparison follows the statically unified argument type, not whether a value looks numeric:

- All arguments strings: lexicographic order. `GREATEST('2', '10') = '2'`, `LEAST('2', '10') = '10'`.
- All arguments numeric (`int`, `bigint`, `decimal`, `double`): exact numeric order. `GREATEST(2, 10) = 10`.
- Mixed incompatible types fail at compile time or `ValidateSchema`. A numeric-looking string does not make `GREATEST('2', 10)` valid.
- Any `NULL` argument returns `NULL`.
- The selected original argument is returned; string values are not converted to numbers.

## Date and time

| Function | Result | Notes |
| --- | --- | --- |
| `YEAR` / `QUARTER` / `MONTH` / `WEEK` / `DAYOFYEAR` / `DAYOFMONTH` / `DAYOFWEEK` / `HOUR` / `MINUTE` / `SECOND` | int | `DAYOFWEEK` is 1=Sunday .. 7=Saturday. `WEEK` is the ISO-8601 week number. |
| `DATE_FORMAT(ts, pattern)` | string | Java `SimpleDateFormat` tokens: `yyyy`, `yy`, `MM`, `M`, `dd`, `d`, `HH`, `H`, `mm`, `m`, `ss`, `s`, `SSS`. Quoted literals such as `'T'` are kept. Unsupported letter tokens fail. |
| `DATE_FORMAT_TZ(ts, pattern, zone)` | string | Formats in `zone` (`UTC`, `Z`, `±HH:MM`, or an IANA name). |
| `TO_DATE(s[, pattern])` | date | `yyyy-MM-dd`. |
| `TO_TIMESTAMP(s[, pattern])` | datetime | Keeps the parsed wall-clock datetime. |
| `TO_TIMESTAMP_LTZ(s[, pattern])` | datetime | Converts an offset-aware instant into `source.server-time-zone`. There is no separate `TIMESTAMP_LTZ` type. |
| `TIMESTAMPADD(unit, n, ts)` | datetime | `unit` may be unquoted (`DAY`) or quoted (`'DAY'`). Units: `YEAR`, `QUARTER`, `MONTH`, `WEEK`, `DAY`, `HOUR`, `MINUTE`, `SECOND`. Month-end dates clamp, so `TIMESTAMPADD(MONTH, 1, '2024-01-31')` is February 29 in a leap year. |
| `TIMESTAMPDIFF(unit, start, end)` | bigint | Complete units. Month/quarter/year boundaries follow MySQL. |
| `DATE_ADD(ts, days)` | datetime | Adds calendar days. Always returns `DATETIME`, including date-only inputs. |

```sql
DATE_FORMAT(create_time, 'yyyy-MM-dd HH:mm:ss')
TIMESTAMPDIFF(MONTH, '2024-01-31', '2024-02-29')  -- 0
DATE_ADD('2024-12-31', 1)  -- '2025-01-01 00:00:00.000000'
```

Accepted timestamp layouts without a pattern include `yyyy-MM-dd HH:mm:ss`, optional fractional seconds, `yyyy-MM-ddTHH:mm:ssZ`, `yyyy-MM-dd`, and `HH:mm:ss`.

## Regex

| Function | Result | Notes |
| --- | --- | --- |
| `REGEXP_LIKE(s, pattern)` | boolean | Encoded as `1` / `0` after projection. |
| `REGEXP_REPLACE(s, pattern, repl)` | string | Go replacement syntax (`$1`). |
| `REGEXP_EXTRACT(s, pattern[, idx])` | string | `idx` 0 is the whole match; `1` is the first group. No match returns `NULL`. |
| `REGEXP_EXTRACT_ALL(s, pattern[, idx])` | string list | Stdout/Kafka encode a JSON array. There is no native `ARRAY` schema type; relational sinks are not fully supported for that result. |
| `REGEXP_COUNT(s, pattern)` | int | Non-overlapping matches. |
| `REGEXP_INSTR(s, pattern)` | int | 1-based code-point index of the first match, or `0`. |
| `REGEXP_SUBSTR(s, pattern)` | string | First match, or `NULL`. |

## Hash, MAC, and encoding

These functions are fingerprints or encodings. They are not password hashes. AES encryption is not implemented.

| Function | Result | Notes |
| --- | --- | --- |
| `MD5(s)` / `SHA1(s)` / `SHA224(s)` / `SHA256(s)` / `SHA384(s)` / `SHA512(s)` | string | Lowercase hex digest of the argument bytes. |
| `SHA2(s, bits)` | string | `bits` is `224`, `256`, `384`, or `512`. `0` means `256`. |
| `HMAC_MD5(message, key)` and `HMAC_SHA1` / `HMAC_SHA224` / `HMAC_SHA256` / `HMAC_SHA384` / `HMAC_SHA512` | string | Keyed MAC. Argument order is message, then key. Lowercase hex. |
| `HEX(v)` | string | Uppercase hex. Integer arguments encode the number (`HEX(255) = 'FF'`). Strings and binary encode their bytes (`HEX('255') = '323535'`). |
| `UNHEX(s)` | binary | Schema type `longblob`. Odd length or invalid hex fails. |
| `CRC32(s)` | bigint | IEEE checksum, not a cryptographic hash. |

```sql
MD5('abc')  -- '900150983cd24fb0d6963f7d28e17f72'
HEX(255)    -- 'FF'
HMAC_SHA256(payload, secret)
```

## Related docs

- [Pipeline](pipeline.md)
- [QuickStart](QuickStart.md)
