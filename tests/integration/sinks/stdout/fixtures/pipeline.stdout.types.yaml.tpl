source:
  type: mysql
  hostname: ${MYSQL_HOST}
  port: ${MYSQL_PORT}
  username: ${SRC_USER}
  password: "${SRC_PASSWORD}"
  tables: '${FUNC_SRC_DB}\.tp22_types'
  server-id: 5632
  server-time-zone: Asia/Shanghai
  scan.startup.mode: initial
  schema-change.enabled: false
  connect.timeout: 30s

sink:
  type: stdout

route:
  - source-table: '${FUNC_SRC_DB}\.tp22_types'
    sink-table: ${FUNC_SRC_DB}.tp22_types

transform:
  - source-table: '${FUNC_SRC_DB}\.tp22_types'
    projection: >
      id,
      CAST(c_tinyint AS TINYINT) AS v_tinyint,
      CAST(c_smallint AS SMALLINT) AS v_smallint,
      CAST(c_int AS INTEGER) AS v_integer,
      CAST(c_int AS INT) AS v_int,
      CAST(c_bigint AS BIGINT) AS v_bigint,
      CAST(c_tinyint_u AS BIGINT) AS v_tinyint_u,
      CAST(c_bigint_u AS STRING) AS v_bigint_u,
      ABS(c_decimal) AS v_decimal_abs,
      ABS(c_numeric) AS v_numeric_abs,
      CAST(c_decimal AS DECIMAL(10,4)) AS v_decimal,
      CAST(c_numeric AS NUMERIC(18,6)) AS v_numeric,
      CAST(c_float AS FLOAT) AS v_float,
      CAST(c_double AS DOUBLE) AS v_double,
      CAST(c_char AS CHAR) AS v_char,
      CAST(c_varchar AS VARCHAR) AS v_varchar,
      CAST(c_text AS TEXT) AS v_text,
      CAST(c_varchar AS STRING) AS v_string,
      CHAR_LENGTH(c_char) AS v_char_len,
      CHAR_LENGTH(c_varchar) AS v_varchar_len,
      CHAR_LENGTH(c_text) AS v_text_len,
      CAST(c_bool AS BOOLEAN) AS v_bool,
      TO_DATE(c_date) AS v_date,
      CAST(c_date AS DATE) AS v_date_cast,
      CAST(c_time AS TIME) AS v_time,
      CAST(c_datetime AS DATETIME) AS v_datetime,
      CAST(c_timestamp AS TIMESTAMP) AS v_timestamp,
      YEAR(c_date) AS v_date_year,
      YEAR(c_datetime) AS v_datetime_year,
      YEAR(c_timestamp) AS v_timestamp_year,
      HEX(c_binary) AS v_binary_hex,
      HEX(c_blob) AS v_blob_hex,
      UNHEX(HEX(c_binary)) AS v_binary_raw,
      REGEXP_LIKE(CAST(c_json AS STRING), 'k') AS v_json_has_k,
      CAST(c_enum AS STRING) AS v_enum,
      CAST(c_set AS STRING) AS v_set,
      HEX(c_bit) AS v_bit_hex,
      c_null_int,
      CAST('1' AS BOOLEAN) AS cast_bool,
      CAST('12' AS TINYINT) AS cast_tinyint,
      CAST('12' AS SMALLINT) AS cast_smallint,
      CAST('12' AS INTEGER) AS cast_integer,
      CAST('12' AS INT) AS cast_int,
      CAST('12' AS BIGINT) AS cast_bigint,
      CAST('1.5' AS FLOAT) AS cast_float,
      CAST('1.5' AS DOUBLE) AS cast_double,
      CAST('10.50' AS DECIMAL(10,2)) AS cast_decimal,
      CAST('10' AS NUMERIC) AS cast_numeric,
      CAST('10.50' AS NUMERIC(18,6)) AS cast_numeric_ps,
      CAST(12 AS STRING) AS cast_string,
      CAST(12 AS VARCHAR) AS cast_varchar,
      CAST(12 AS CHAR) AS cast_char,
      CAST(12 AS TEXT) AS cast_text,
      CAST('2024-03-15' AS DATE) AS cast_date,
      CAST('13:45:30' AS TIME) AS cast_time,
      CAST('2024-03-15 13:45:30' AS TIMESTAMP) AS cast_timestamp,
      CAST('2024-03-15 13:45:30' AS DATETIME) AS cast_datetime,
      GREATEST(c_varchar, 'aaa') AS v_str_max,
      GREATEST(c_int, 1) AS v_num_max
    primary-keys: id

pipeline:
  name: tp_func_transform_types
  parallelism: 1

checkpoint:
  storage: file
  interval: 2s
  file-path: ${CHECKPOINT_STDOUT_DIR}
