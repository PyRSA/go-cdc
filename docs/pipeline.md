# Data Pipeline

A pipeline is defined in YAML. Data flows from **Source**, optionally through **Transform** (including **Projection**, filter, and business keys), then **Route**, **Schema Evolution**, and finally **Sink**. **Checkpoint** records progress.

```mermaid
flowchart LR
  S[Source] --> T[Transform / Projection]
  T --> R[Route]
  R --> E[Schema Evolution]
  E --> K[Sink]
  E --> C[Checkpoint]
```

Allowed top-level keys: `source`, `sink`, `route`, `transform`, `pipeline`, `checkpoint`, `logging`. Unknown keys fail startup.

Logging (`level` / `format` / `console` / `file`): [logging.md](logging.md).

---

## Source

Captures snapshot and incremental changes. Only MySQL is supported.

| `source.type` | Doc |
| --- | --- |
| `mysql` | [connectors/mysql-source.md](connectors/mysql-source.md) |

---

## Sink

Writes results. Supported types:

| `sink.type` | Doc |
| --- | --- |
| `stdout` | [connectors/stdout-sink.md](connectors/stdout-sink.md) |
| `mysql` | [connectors/mysql-sink.md](connectors/mysql-sink.md) |
| `kafka` | [connectors/kafka-sink.md](connectors/kafka-sink.md) |
| `doris` | [connectors/doris-sink.md](connectors/doris-sink.md) |
| `elasticsearch` | [connectors/elasticsearch-sink.md](connectors/elasticsearch-sink.md) |
| `postgresql` | [connectors/postgresql-sink.md](connectors/postgresql-sink.md) |

Doris v1 targets **2.1.x** with `UNIQUE KEY` tables and Stream Load JSON Lines;
DELETE, partial-column updates, and DROP/TRUNCATE are rejected.

---

## Transform

Optional. Top-level list `transform:`. Each rule matches source tables and may set projection, filter, and business keys.

| Option | Required | Description |
| --- | --- | --- |
| `source-table` | yes | Regex matching full `database.table` |
| `projection` | no | Column projection and computed columns; see [Projection](#projection) |
| `filter` | no | Row filter expression, e.g. `city = 'hz'` or `CHAR_LENGTH(name) > 1`; non-matching rows are not written (updates may retract) |
| `primary-keys` | no | Business key columns (comma-separated) |
| `description` | no | Comment only |

```yaml
transform:
  - source-table: demo_db\.orders
    projection: id, city, amt
    filter: city = 'hz'
    primary-keys: id
    description: only hz orders
```

Rules are applied in order; the first matching `source-table` wins for that event.

---

## Projection

Projection is the `projection` field under **Transform**. There is no top-level `projection:` block.

| Syntax | Meaning |
| --- | --- |
| Omit `projection` | Keep all columns (after filter) |
| `id, name, city` | Keep only listed columns |
| `*` | Keep all columns (cannot mix with other names) |
| `MD5(name) AS name_md5` | Computed column; `AS` alias is required |

Projection and filter share one expression engine: functions, arithmetic (`+ - * / %`), `CAST` / `TRY_CAST`, `CASE`, `IF`, `COALESCE`, `IFNULL`, and `NULLIF`. Per-function signatures, examples, and limits: [transform-functions.md](transform-functions.md).

```yaml
transform:
  - source-table: demo_db\.orders
    projection: >
      id,
      name,
      MD5(name) AS name_md5,
      SHA256(name) AS name_sha256,
      LENGTH(name) AS name_bytes,
      CHAR_LENGTH(name) AS name_chars,
      LEN(name) AS name_len,
      YEAR(create_time) AS create_year,
      REGEXP_REPLACE(phone, '[^0-9]', '') AS phone_digits
    filter: >
      CHAR_LENGTH(name) > 1
      AND YEAR(create_time) >= 2025
      AND REGEXP_LIKE(phone, '^[0-9+()-]+$')
```

Notes:

- Plain column names must exist on the source table. Computed expressions may reference those columns.
- If `primary-keys` is set, keys dropped by projection are not carried onto the sink table schema.
- `LENGTH` / `BYTE_LENGTH` / `OCTET_LENGTH` count UTF-8 bytes. `CHAR_LENGTH` / `CHARACTER_LENGTH` / `LEN` count Unicode code points, not grapheme clusters. `LENGTH('中国') = 6`, `CHAR_LENGTH('中国') = 2`.
- String positions are SQL 1-based and count Unicode code points. Invalid UTF-8 is rejected by character functions; byte-length functions still count bytes.
- Date functions use `source.server-time-zone` (default `UTC`). `DATE_FORMAT` accepts Java `SimpleDateFormat` tokens such as `yyyy-MM-dd HH:mm:ss`; quoted literals such as `'T'` are kept, and unsupported letter tokens fail. `DAYOFWEEK` returns 1=Sunday .. 7=Saturday. `WEEK` is the ISO-8601 week number.
- `TIMESTAMPADD` / `TIMESTAMPDIFF` accept an unquoted unit (`DAY`, `MONTH`, ...) or a quoted unit (`'DAY'`). `TIMESTAMPDIFF` counts complete units, so month/quarter/year boundaries follow MySQL. `DATE_ADD` always returns `DATETIME`, including date-only inputs, so one expression keeps one logical type.
- `TO_TIMESTAMP` keeps the parsed wall-clock datetime. `TO_TIMESTAMP_LTZ` converts an offset-aware instant into `source.server-time-zone`. The pipeline stores both results as `datetime` strings; there is no separate `TIMESTAMP_LTZ` type.
- DECIMAL results must fit `decimal(38,18)`: at most 20 integer digits and 18 fractional digits. Non-terminating expansions and out-of-range precision/scale fail instead of being truncated.
- `NULL` arguments generally return `NULL`. `CONCAT` returns `NULL` if any argument is `NULL`; `CONCAT_WS` skips `NULL` values. Filter treats a `NULL` predicate as not matching.
- `CAST` fails the job on conversion error; `TRY_CAST` returns `NULL`.
- Regular expressions use Go RE2. Lookaround and backreferences are rejected.
- `MD5` / `SHA1` / `SHA2*` write lowercase hex digests. They are fingerprints, not password hashes. `HMAC_*` is a keyed MAC, argument order `HMAC_*(message, key)`. `HEX` writes uppercase hex: integer arguments are encoded as the number (`HEX(255) = FF`), string/binary arguments as their bytes. `CRC32` is the IEEE checksum, not a cryptographic hash.
- `UNHEX` and `FROM_BASE64_BINARY` return binary (`[]byte`) with schema type `longblob`. Doris v1 still rejects binary column types.
- `REGEXP_EXTRACT_ALL` returns a string list. Stdout/Kafka encode it as a JSON array. There is no native `ARRAY` schema type; relational sinks are not fully supported for that result.
- AES encryption is not implemented.

Supported functions are listed with signatures and examples in [transform-functions.md](transform-functions.md).

---

## Route

Optional. Maps source table names to sink `database.table`. If omitted, events keep the source `database` / `table`.

| Option | Required | Description |
| --- | --- | --- |
| `source-table` | yes | Regex matching full `database.table` |
| `sink-table` | yes | Target `database.table` (must contain `.`) |
| `replace-symbol` | no | Placeholder in `sink-table` replaced by the matched **source table** name |
| `description` | no | Comment only |

```yaml
route:
  - source-table: demo_db\.orders
    sink-table: demo_sink.orders
  - source-table: demo_db\.(.*)
    sink-table: demo_sink.<>
    replace-symbol: "<>"
```

Route mode under `pipeline`:

| Option | Default | Description |
| --- | --- | --- |
| `pipeline.route-mode` | `ALL_MATCH` | `ALL_MATCH` or `FIRST_MATCH` |

The `pipeline:` block itself is **required** and must contain at least one key
(an empty `pipeline: {}` is rejected). Other `pipeline` options:

| Option | Required | Default | Description |
| --- | --- | --- | --- |
| `name` | no | `cdc` | Job name (used in checkpoint path). Omitting it uses `cdc`; an explicit empty string is rejected |
| `parallelism` | no | `1` | Snapshot parallelism (≥ 1) |

---

## Schema Evolution

DDL comes from the source when `source.schema-change.enabled` is `true` (default). The job decides what reaches the sink based on DDL kind and projection.

### Related options

| Location | Option | Default | Description |
| --- | --- | --- | --- |
| `source` | `schema-change.enabled` | `true` | Capture DDL when `true` |
| `sink` | `schema.change.drop-truncate.enabled` | `false` | Allow DROP TABLE / TRUNCATE on MySQL and PostgreSQL when `true`; rejected for Doris |
| `sink` | `schema.change.enabled` | `false` | **Doris and PostgreSQL** (rejected for mysql / kafka / stdout / elasticsearch). When `true`, the sink applies the changes its include list allows |
| `sink` | `schema.change.include` | Doris: `["add.column"]`; PostgreSQL: unset (every kind the other switches allow) | **Doris and PostgreSQL** (rejected for mysql / kafka / stdout / elasticsearch). Doris accepts only `add.column`. PostgreSQL accepts `add.column`, `drop.column`, `rename.column`, `modify.column`, `drop.table`, `truncate` |

### Behavior summary

Before any `Schema` announcement or `OpDDL` event is applied, the runner flushes every sink's pending rows. That ordering is the same for stdout, MySQL, Kafka, Doris, Elasticsearch, and PostgreSQL: an `ALTER` that adds a `NOT NULL` column must not overtake the rows that still lack it, and sinks that apply DDL in their own transaction must not write an unflushed batch against the shape the statement is changing.

**MySQL sink** honors `schemaevol.Decide` (`Execute`) and `schema.change.drop-truncate.enabled`:

| DDL kind | MySQL sink |
| --- | --- |
| Add / drop / modify / rename column | Applied when the column is in the projection (or projection is `*`) |
| DROP TABLE / TRUNCATE | Only if `schema.change.drop-truncate.enabled: true` |
| CREATE TABLE (raw statement) | Not applied as raw SQL; builds `CREATE TABLE` from inferred schema / `auto-create-table` |
| Other (e.g. index-only) | Usually not executed |

**Stdout / Kafka** do **not** gate on `Execute` or drop-truncate:

| Sink | DDL envelopes |
| --- | --- |
| Stdout | Always prints `"op":"ddl"` when source emits DDL |
| Kafka | Emits `"op":"ddl"` only when `schema.change.emit.enabled: true`; topic follows the same route rules as DML (see [Kafka Sink](connectors/kafka-sink.md)) |
| Elasticsearch | **No schema evolution**: any reached DDL fails the job instead of changing the index mapping (see [Elasticsearch Sink](connectors/elasticsearch-sink.md)) |

**Doris** only applies whitelisted column additions, and only when enabled:

| DDL kind | Doris sink |
| --- | --- |
| `ADD COLUMN` (one column) | `ALTER TABLE ... ADD COLUMN` when `schema.change.enabled: true` and `schema.change.include` contains `add.column`; otherwise the job fails when the column is projected |
| Drop / modify / rename column | Rejected (job fails) when the column is projected |
| DROP TABLE / TRUNCATE | Not supported; enabling `schema.change.drop-truncate.enabled` for Doris is a config error |
| CREATE TABLE | Applied through `auto-create-table` / the inferred schema, then validated |
| Other / unprojected columns | Ignored when no Doris action is required |

**PostgreSQL** applies column changes from the source definition, in its own dialect, and only when the switches say so. Like every other sink, rows still held by the runner are flushed before any DDL runs; every applied change is then re-read from `pg_catalog` before the checkpoint moves past it:

| DDL kind | PostgreSQL sink |
| --- | --- |
| Add / drop / rename / change / modify column | Applied when `schema.change.enabled: true` and `schema.change.include` names the kind (an empty list names all of them); otherwise the job fails with an error naming the switch |
| DROP TABLE / TRUNCATE | Applied only when the kind is included **and** `schema.change.drop-truncate.enabled: true`; refused either way without the switch |
| CREATE TABLE | Not applied as raw SQL; built from the source definition and validated, and only when `auto-create-table: true` |
| Index | A plain non-unique secondary index is skipped with a warning — PostgreSQL plans its own access path; a statement that touches a primary key, a unique key, or a constraint, and anything that cannot be classified, fails the job |
| RENAME TABLE / other | Fails the job; apply it by hand |
| Columns outside the projection | Ignored, exactly as in the other sinks: no target action is required |

Details: [PostgreSQL Sink](connectors/postgresql-sink.md#schema-evolution).

Details: [MySQL Source](connectors/mysql-source.md), [MySQL Sink](connectors/mysql-sink.md), [Stdout Sink](connectors/stdout-sink.md), [Kafka Sink](connectors/kafka-sink.md), [Doris Sink](connectors/doris-sink.md), [Elasticsearch Sink](connectors/elasticsearch-sink.md), [PostgreSQL Sink](connectors/postgresql-sink.md).

---

## Checkpoint

Optional. Used for resume after restart.

| Option | Required | Default | Description |
| --- | --- | --- | --- |
| `storage` | no | `file` | Only `file` is supported |
| `interval` | no | `10s` | Save interval |
| `file-path` | no | `./checkpoints` | Directory; final file is `<file-path>/<pipeline.name>/<md5>.ckpt` |

```yaml
checkpoint:
  storage: file
  interval: 10s
  file-path: ./checkpoints
```

---

## Skeleton Example

```yaml
source:
  type: mysql
  # … see mysql-source.md
sink:
  type: mysql   # or stdout / kafka / doris / elasticsearch / postgresql — see sink docs
  # …
transform:
  - source-table: demo_db\.orders
    projection: id, city, amt
    filter: city = 'hz'
    primary-keys: id
route:
  - source-table: demo_db\.orders
    sink-table: demo_sink.orders
pipeline:
  name: demo
  parallelism: 1
  route-mode: ALL_MATCH
checkpoint:
  storage: file
  interval: 10s
  file-path: ./checkpoints
```

## Related Docs

- [QuickStart](QuickStart.md)
- [Transform scalar functions](transform-functions.md)
- Source connectors
  - [MySQL Source](connectors/mysql-source.md)
- Sink connectors
  - [MySQL Sink](connectors/mysql-sink.md)
  - [Stdout Sink](connectors/stdout-sink.md)
  - [Kafka Sink](connectors/kafka-sink.md)
  - [Doris Sink](connectors/doris-sink.md)
  - [Elasticsearch Sink](connectors/elasticsearch-sink.md)
  - [PostgreSQL Sink](connectors/postgresql-sink.md)
