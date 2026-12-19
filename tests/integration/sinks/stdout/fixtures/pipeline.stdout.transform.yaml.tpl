source:
  type: mysql
  hostname: ${MYSQL_HOST}
  port: ${MYSQL_PORT}
  username: ${SRC_USER}
  password: "${SRC_PASSWORD}"
  tables: '${FUNC_SRC_DB}\.tp21_fn'
  server-id: 5631
  server-time-zone: Asia/Shanghai
  scan.startup.mode: initial
  schema-change.enabled: false
  connect.timeout: 30s

sink:
  type: stdout

route:
  - source-table: '${FUNC_SRC_DB}\.tp21_fn'
    sink-table: ${FUNC_SRC_DB}.tp21_fn

transform:
  - source-table: '${FUNC_SRC_DB}\.tp21_fn'
    projection: >
      id,
      name,
      city,
      UPPER(name) AS name_upper,
      CHAR_LENGTH(name) AS name_chars,
      LENGTH(name) AS name_bytes,
      SUBSTRING(name, 2, 1) AS name_mid,
      CONCAT_WS('-', name, city) AS name_city,
      STARTSWITH(name, '中') AS name_starts,
      GREATEST(str_lo, str_hi) AS str_max,
      LEAST(str_lo, str_hi) AS str_min,
      GREATEST(n_lo, n_hi) AS num_max,
      LEAST(n_lo, n_hi) AS num_min,
      ABS(amount) AS amount_abs,
      CEIL(amount) AS amount_ceil,
      FLOOR(amount) AS amount_floor,
      ROUND(amount, 1) AS amount_round,
      CAST(amount AS DECIMAL(10,2)) AS amount_cast,
      YEAR(created_at) AS created_year,
      DATE_FORMAT(created_at, 'yyyy-MM-dd HH:mm:ss') AS created_fmt,
      DATE_ADD(created_at, 1) AS created_next,
      COALESCE(note, 'none') AS note_or,
      IF(amount, 'yes', 'no') AS amount_if,
      TRY_CAST('x' AS INTEGER) AS bad_int,
      REGEXP_LIKE(phone, '[0-9]+') AS phone_like,
      REGEXP_REPLACE(phone, '[^0-9]', '') AS phone_digits,
      REGEXP_EXTRACT_ALL(phone, '[0-9]+') AS phone_parts,
      MD5(name) AS name_md5,
      SHA256(name) AS name_sha256,
      HEX(255) AS hex_ff,
      UNHEX('4869') AS hi_bin,
      CRC32('123456789') AS crc
    filter: CHAR_LENGTH(name) > 1 AND city = 'hz'
    primary-keys: id

pipeline:
  name: tp_func_transform
  parallelism: 1

checkpoint:
  storage: file
  interval: 2s
  file-path: ${CHECKPOINT_STDOUT_DIR}
