"""Binlog rows stored by table in ClickHouse (``binlog_rows_v1``).

One parse per binlog file at ingest; queries read only the requested table's
granules (partition bucket + primary key) and use a text index for keywords.
Coverage is proven from the ingest manifest against the collector catalog, so
a query always reports which parts of the requested window were not searched
(source binlog missing vs. not yet ingested) instead of returning a silent
zero.
"""
from __future__ import annotations

import base64
import bisect
import http.client
import json
import logging
import os
import re
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Iterable
from urllib.parse import urlencode

from .binlog_lite import RawBinlogError
from . import binlog_last_change as last_change
from . import binlog_core_history as core_history

LOGGER = logging.getLogger(__name__)

DATABASE = "insight"
ROWS_TABLE = f"{DATABASE}.binlog_rows_v1"
STATEMENTS_TABLE = f"{DATABASE}.binlog_statements_v1"
STAGE_TABLE = f"{DATABASE}.binlog_rows_stage_v1"
FILES_TABLE = f"{DATABASE}.binlog_rows_files_v1"
BUFFER_TABLE = f"{DATABASE}.binlog_rows_buf_v1"
# v3 worker buffers are partitioned by table bucket, so each per-bucket move reads only its own parts. v2 sorted by the
# bucket instead, which never pruned: a buffer is a pile of 16384-row parts of two granules each, every granule holds
# rows of all eight buckets, and each of the eight moves read the whole buffer (10-21: 330k rows read to write 50k,
# 13 CPU-s per file).
# v4 also sorts by source file: a buffer holds a batch of files and the per-file count check and aggregates read one file.
WORKER_BUFFER_TABLE = f"{DATABASE}.binlog_rows_buf_worker_v4"
WORKER_LANES_MAX = 8
STORAGE_POLICY = "binlog_rows"
BUCKETS = 8
BUCKET_EXPR = f"cityHash64(lower(database_name), lower(table_name)) % {BUCKETS}"
RETENTION_DAYS = 62
STATEMENT_MAX_BYTES = 65536
TIER = "clickhouse-binlog-rows"
# Lower-cased searchable text; exact-sequence checks run on it.
RAW_EXPR = "lower(concat(before_json, ' ', after_json, ' ', transaction_id, ' ', source_file_name))"
# Index text: non-ASCII runs become spaces so a token is exactly a maximal [a-z0-9] run (splitByNonAlpha alone
# glues digits to adjacent CJK characters: '订单157683' would not contain the token '157683').
# Must stay byte-identical to the ``search`` index expression, otherwise the text index is silently not used.
SEARCH_EXPR = "replaceRegexpAll(" + RAW_EXPR + ", '[^\\\\x00-\\\\x7f]+', ' ')"
NON_BINLOG_HOSTS = ("slow-log", "tabularis", "general-log")
# RDS keeps uploaded binlogs this long (LogBackupRetentionPeriod): an unlisted span older than that is gone for good.
SOURCE_RETENTION_SECONDS = max(int(os.environ.get("RDS_BINLOG_SOURCE_RETENTION_DAYS", "7") or 7), 1) * 86400 + 86400
QUERY_DEADLINE_SECONDS = 100
PAGE_DEPTH_LIMIT = 2000
DAY_US = 86_400_000_000
# Newest-first reads merge every part that overlaps the slice at once (~26 MB per part on wide row images).
# While backfill and live lanes write the same day, merged parts mix hours, so a heavy table's day can need
# ~1 GB; a slice that hits the cap is split in halves (newest first) down to QUERY_SPLIT_MIN_US instead of
# failing, and the lower cap keeps a query from pushing ingestion over the server memory limit.
QUERY_MEMORY_BYTES = 800_000_000
QUERY_SPLIT_MIN_US = 10 * 60 * 1_000_000
DATE_TEXT = re.compile(r"\d{4}-\d{2}-\d{2}")
# Analytics aggregates (binlog_rows_analytics): 5-minute buckets per table, operation and statement fingerprint,
# written per committed file from the worker buffer. Keyed without the file so merges collapse them; the insert
# deduplication token (one per file) makes a retried file a no-op instead of a double count.
AGG_TABLE = f"{DATABASE}.binlog_agg_5m_v1"
# Distinct transactions per 5-minute bucket, per table and for all tables (database/table = ALL_TABLES), counted
# exactly per file at insert and summed at query time: a transaction never spans binlog files, so only one that
# crosses a bucket boundary is counted twice (the page says so). v1 kept uniq states; merging a week of them took
# ~40 s per query.
AGG_TXN_TABLE = f"{DATABASE}.binlog_agg_txn_5m_v2"
ALL_TABLES = "*"
AGG_BUCKET_US = 300_000_000
# Fingerprint and displayed template use the same prefix: some statements are megabytes long.
FINGERPRINT_CHARS = 4096
AGG_DEDUP_WINDOW = 20000
AGG_INSERT_SETTINGS = {"max_threads": 1, "max_insert_threads": 1, "max_memory_usage": 1_200_000_000,
                       "max_execution_time": 1800, "max_insert_block_size": 1_048_576}


def day_slices(start: int, end: int) -> list[tuple[int, int]]:
    """UTC day slices (partitions are per event_date), newest first, covering [start, end] exactly."""
    slices: list[tuple[int, int]] = []
    hi = int(end)
    while hi >= start:
        lo = max(int(start), (hi // DAY_US) * DAY_US)
        slices.append((lo, hi))
        hi = lo - 1
    return slices
# Rows kept in the table store: anything bound to a table, plus DDL (no table name, kept for audit).
ROW_STORE_FILTER = "(table_name != '' OR operation = 'DDL')"
TOKEN = re.compile(r"[a-z0-9]+")

STAGE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("event_id", "String"), ("event_epoch_us", "Int64"), ("event_time_utc", "DateTime64(6, 'UTC')"),
    ("event_date", "Date"), ("instance_id", "String"), ("host_instance_id", "String"),
    ("source_file_name", "String"), ("raw_event_type", "String"), ("operation", "String"),
    ("database_name", "String"), ("table_name", "String"), ("server_id", "Int64"), ("thread_id", "Int64"),
    ("transaction_id", "String"), ("gtid", "String"), ("start_position", "Int64"), ("end_position", "Int64"),
    ("row_index", "Int32"), ("execution_time_ms", "Int64"), ("error_code", "Int32"), ("sql_kind", "String"),
    ("before_json", "String"), ("after_json", "String"), ("row_query", "LowCardinality(String)"),
    ("connection_id", "String"), ("connection_name", "String"), ("database_account", "String"),
    ("execution_status", "String"), ("error_message", "String"), ("affected_rows", "Int64"),
    ("started_epoch_us", "Int64"), ("finished_epoch_us", "Int64"), ("batch_id", "String"),
    ("statement_index", "Int32"), ("transaction_context_id", "String"), ("_source_part_key", "String"),
)
STAGE_COLUMN_NAMES = tuple(name for name, _ in STAGE_COLUMNS)

RESULT_COLUMNS = (
    "event_id", "event_epoch_us", "instance_id", "host_instance_id", "source_file_name", "raw_event_type",
    "operation", "database_name", "table_name", "server_id", "thread_id", "transaction_id", "gtid",
    "start_position", "end_position", "row_index", "execution_time_ms", "error_code", "sql_kind",
    "before_json", "after_json", "row_query_hash", "connection_id", "connection_name", "database_account",
    "execution_status", "error_message", "affected_rows", "batch_id", "statement_index",
    "transaction_context_id",
)

# Parser NDJSON -> stage row; mirrors storage.ingest_ndjson_file (DuckDB) so the
# same file yields the same event_id through either the Parquet or the raw path.
PARSER_INPUT_STRUCTURE = ", ".join((
    "event_id Nullable(String)", "event_epoch_us Nullable(Int64)", "raw_event_type Nullable(String)",
    "operation Nullable(String)", "database_name Nullable(String)", "table_name Nullable(String)",
    "server_id Nullable(Int64)", "thread_id Nullable(Int64)", "transaction_id Nullable(String)",
    "gtid Nullable(String)", "start_position Nullable(Int64)", "end_position Nullable(Int64)",
    "row_index Nullable(Int32)", "execution_time_ms Nullable(Int64)", "error_code Nullable(Int32)",
    "sql_kind Nullable(String)", "sql_text Nullable(String)", "before_json Nullable(String)", "after_json Nullable(String)",
    "row_query Nullable(String)", "connection_id Nullable(String)", "connection_name Nullable(String)",
    "database_account Nullable(String)", "execution_status Nullable(String)", "error_message Nullable(String)",
    "affected_rows Nullable(Int64)", "started_epoch_us Nullable(Int64)", "finished_epoch_us Nullable(Int64)",
    "batch_id Nullable(String)", "statement_index Nullable(Int32)", "transaction_context_id Nullable(String)",
))


def parser_select_sql(*, rowbinary: bool = False) -> str:
    """SELECT list turning parser NDJSON (``input()``) into stage columns.

    Uses ``{file_id}``/``{instance_id}``/``{host_instance_id}``/``{source_file_name}``
    query parameters; the fallback event id is DuckDB's
    ``sha256(file_id || chr(31) || start || chr(31) || end || chr(31) || row || chr(31) || op)``.

    ``rowbinary``: the parser's RowBinary writer marks every field up to ``row_query`` present and the
    ROWBINARY_NULL_FIELDS after it NULL (writeRowBinary in parser-go), so the present ones are read through
    assumeNotNull and the others are their defaults. coalesce() materialized a copy of every string column,
    row images included, in each block (10-30: ~14% of the load's ClickHouse CPU).
    """
    def v(name: str, default: str) -> str:
        """The field with its default where it may be NULL."""
        if not rowbinary:
            return f"coalesce({name}, {default})"
        return default if name in ROWBINARY_NULL_FIELDS else f"assumeNotNull({name})"

    def bare(name: str) -> str:
        """The field where the NDJSON mapping uses it as is (an if() branch)."""
        return f"assumeNotNull({name})" if rowbinary else name

    e = "''"
    sep = "char(31)"
    fallback = (
        "lower(hex(SHA256(concat({file_id:String}, " + sep + ", toString(" + v("start_position", "0") + "), "
        + sep + ", toString(" + v("end_position", "0") + "), " + sep + ", toString(" + v("row_index", "0") + "), "
        + sep + ", " + v("operation", e) + "))))"
    )
    epoch = v("event_epoch_us", "0")
    return ", ".join((
        f"if({v('event_id', e)} = '', {fallback}, {bare('event_id')}) AS event_id",
        f"{epoch} AS event_epoch_us",
        f"fromUnixTimestamp64Micro({epoch}, 'UTC') AS event_time_utc",
        f"toDate(fromUnixTimestamp64Micro({epoch}, 'UTC')) AS event_date",
        "{instance_id:String} AS instance_id",
        "{host_instance_id:String} AS host_instance_id",
        "{source_file_name:String} AS source_file_name",
        f"{v('raw_event_type', e)} AS raw_event_type",
        f"upper(if({v('operation', e)} = '', 'OTHER', {bare('operation')})) AS operation",
        f"{v('database_name', e)} AS database_name",
        f"{v('table_name', e)} AS table_name",
        f"{v('server_id', '0')} AS server_id",
        f"{v('thread_id', '0')} AS thread_id",
        f"{v('transaction_id', e)} AS transaction_id",
        f"{v('gtid', e)} AS gtid",
        f"{v('start_position', '0')} AS start_position",
        f"{v('end_position', '0')} AS end_position",
        f"{v('row_index', '0')} AS row_index",
        f"{v('execution_time_ms', '0')} AS execution_time_ms",
        f"{v('error_code', '0')} AS error_code",
        f"{v('sql_kind', e)} AS sql_kind",
        f"{v('before_json', e)} AS before_json",
        f"{v('after_json', e)} AS after_json",
        f"toLowCardinality(if({v('row_query', e)} = '' AND {v('sql_kind', e)} = 'ORIGINAL', "
        f"{v('sql_text', e)}, {v('row_query', e)})) AS row_query",
        f"{v('connection_id', e)} AS connection_id",
        f"{v('connection_name', e)} AS connection_name",
        f"{v('database_account', e)} AS database_account",
        f"{v('execution_status', e)} AS execution_status",
        f"{v('error_message', e)} AS error_message",
        f"{v('affected_rows', '0')} AS affected_rows",
        f"{v('started_epoch_us', '0')} AS started_epoch_us",
        f"{v('finished_epoch_us', '0')} AS finished_epoch_us",
        f"{v('batch_id', e)} AS batch_id",
        f"{v('statement_index', '-1')} AS statement_index",
        f"{v('transaction_context_id', e)} AS transaction_context_id",
        "concat('raw:', {file_id:String}) AS _source_part_key",
    ))


# The PARSER_INPUT_STRUCTURE fields the RowBinary writer always sends as NULL (rowBinaryNullFields = 11 in parser-go).
ROWBINARY_NULL_FIELDS = frozenset((
    "connection_id", "connection_name", "database_account", "execution_status", "error_message", "affected_rows",
    "started_epoch_us", "finished_epoch_us", "batch_id", "statement_index", "transaction_context_id",
))


# A buffer is never merged, so one large file is many parts: a 23 GB test-instance binlog (46.6 M rows) made 2,846
# parts in one bucket, near the default limit of 3,000 that refuses the insert (TOO_MANY_PARTS, seen 10-30) and above the
# 1,000 that delays every further insert (that batch took 1,815 s). A buffer lives for one batch and is truncated.
BUFFER_PART_SETTINGS = "parts_to_delay_insert = 100000, parts_to_throw_insert = 200000, max_parts_in_total = 1000000"


def worker_buffer_schema() -> list[str]:
    """The per-lane worker buffers; the worker also creates them itself at start (they are scratch tables)."""
    create = [f"CREATE TABLE IF NOT EXISTS {WORKER_BUFFER_TABLE}_{lane} AS {STAGE_TABLE} ENGINE = MergeTree "
              f"PARTITION BY toUInt8({BUCKET_EXPR}) ORDER BY _source_part_key SETTINGS min_bytes_for_wide_part = 1073741824, "
              # never merged: a buffer lives for one batch and is truncated (10-22: 619 merges in 15 min on v3)
              "max_bytes_to_merge_at_max_space_in_pool = 1, max_bytes_to_merge_at_min_space_in_pool = 1, "
              + BUFFER_PART_SETTINGS
              for lane in range(WORKER_LANES_MAX)]
    alter = [f"ALTER TABLE {WORKER_BUFFER_TABLE}_{lane} MODIFY SETTING {BUFFER_PART_SETTINGS}" for lane in range(WORKER_LANES_MAX)]
    return create + alter


def build_schema() -> list[str]:
    """Idempotent DDL. The ``binlog_rows`` storage policy lives in the server config."""
    stage_cols = ",\n ".join(f"{name} {ctype}" for name, ctype in STAGE_COLUMNS)
    rows_cols = """
 event_id String CODEC(ZSTD(1)), event_epoch_us Int64 CODEC(DoubleDelta, ZSTD(1)),
 event_time_utc DateTime64(6, 'UTC') CODEC(DoubleDelta, ZSTD(1)), event_date Date, tbl_bucket UInt8,
 instance_id LowCardinality(String), host_instance_id LowCardinality(String), source_file_name LowCardinality(String),
 raw_event_type LowCardinality(String), operation LowCardinality(String), database_name LowCardinality(String),
 table_name LowCardinality(String), server_id Int64 CODEC(Delta(8), ZSTD(1)), thread_id Int64 CODEC(Delta(8), ZSTD(1)),
 transaction_id String CODEC(ZSTD(1)), gtid String CODEC(ZSTD(1)), start_position Int64 CODEC(Delta(8), ZSTD(1)),
 end_position Int64 CODEC(Delta(8), ZSTD(1)), row_index Int32 CODEC(Delta(4), ZSTD(1)),
 execution_time_ms Int64 CODEC(ZSTD(1)), error_code Int32 CODEC(ZSTD(1)), sql_kind LowCardinality(String),
 before_json String CODEC(ZSTD(3)), after_json String CODEC(ZSTD(3)), row_query_hash UInt64 CODEC(ZSTD(1)),
 connection_id String CODEC(ZSTD(1)), connection_name String CODEC(ZSTD(1)), database_account String CODEC(ZSTD(1)),
 execution_status LowCardinality(String), error_message String CODEC(ZSTD(1)), affected_rows Int64 CODEC(ZSTD(1)),
 started_epoch_us Int64 CODEC(ZSTD(1)), finished_epoch_us Int64 CODEC(ZSTD(1)), batch_id String CODEC(ZSTD(1)),
 statement_index Int32 CODEC(ZSTD(1)), transaction_context_id String CODEC(ZSTD(1)), _source_part_key String CODEC(ZSTD(1)),
 INDEX search """ + SEARCH_EXPR + " TYPE text(tokenizer = 'splitByNonAlpha')"
    event_select = []
    for name in STAGE_COLUMN_NAMES:
        if name == "row_query":
            event_select.append(f"if(row_query = '', 0, cityHash64(leftUTF8(row_query, {STATEMENT_MAX_BYTES}))) AS row_query_hash")
            continue
        event_select.append(name)
        if name == "event_date":
            event_select.append(f"toUInt8({BUCKET_EXPR}) AS tbl_bucket")
    return [
        f"""CREATE TABLE IF NOT EXISTS {ROWS_TABLE} ({rows_cols}
) ENGINE = MergeTree
PARTITION BY (event_date, tbl_bucket)
ORDER BY (instance_id, database_name, table_name, event_epoch_us)
TTL event_date + INTERVAL {RETENTION_DAYS} DAY
SETTINGS storage_policy = '{STORAGE_POLICY}', index_granularity = 8192,
 max_bytes_to_merge_at_max_space_in_pool = 2147483648, min_bytes_for_wide_part = 268435456, ttl_only_drop_parts = 1""",
        f"""CREATE TABLE IF NOT EXISTS {STATEMENTS_TABLE} (event_date Date, row_query_hash UInt64, row_query String CODEC(ZSTD(3)))
ENGINE = ReplacingMergeTree PARTITION BY event_date ORDER BY row_query_hash TTL event_date + INTERVAL {RETENTION_DAYS} DAY
SETTINGS storage_policy = '{STORAGE_POLICY}', index_granularity = 8192,
 max_bytes_to_merge_at_max_space_in_pool = 1073741824, ttl_only_drop_parts = 1""",
        f"CREATE TABLE IF NOT EXISTS {STAGE_TABLE} (\n {stage_cols}\n) ENGINE = Null",
        f"CREATE TABLE IF NOT EXISTS {BUFFER_TABLE} AS {STAGE_TABLE} ENGINE = MergeTree ORDER BY tuple() "
        "SETTINGS min_bytes_for_wide_part = 1073741824",
        *worker_buffer_schema(),
        f"""CREATE TABLE IF NOT EXISTS {FILES_TABLE} (
 instance_id LowCardinality(String), file_id String, host_instance_id LowCardinality(String), source_file_name String,
 lo_us Int64, hi_us Int64, rows UInt64, source LowCardinality(String), rq_complete UInt8,
 ingested_at DateTime64(3, 'UTC'), version UInt64
) ENGINE = ReplacingMergeTree(version) ORDER BY (instance_id, file_id)""",
        f"""CREATE MATERIALIZED VIEW IF NOT EXISTS {DATABASE}.binlog_rows_mv_events_v1 TO {ROWS_TABLE} AS
SELECT {", ".join(event_select)}
FROM {STAGE_TABLE}""",
        f"""CREATE MATERIALIZED VIEW IF NOT EXISTS {DATABASE}.binlog_rows_mv_statements_v1 TO {STATEMENTS_TABLE} AS
SELECT event_date, cityHash64(q) AS row_query_hash, q AS row_query
FROM (SELECT any(event_date) AS event_date, leftUTF8(row_query, {STATEMENT_MAX_BYTES}) AS q FROM {STAGE_TABLE}
 WHERE row_query != '' GROUP BY q)""",
        f"""CREATE TABLE IF NOT EXISTS {AGG_TABLE} (
 event_date Date, bucket_us Int64, instance_id LowCardinality(String), database_name LowCardinality(String),
 table_name LowCardinality(String), operation LowCardinality(String), fp UInt64,
 events SimpleAggregateFunction(sum, UInt64), executions SimpleAggregateFunction(sum, UInt64),
 payload_bytes SimpleAggregateFunction(sum, UInt64), slow_events SimpleAggregateFunction(sum, UInt64),
 exec_time_ms_total SimpleAggregateFunction(sum, UInt64), exec_time_ms_max SimpleAggregateFunction(max, Int64),
 first_epoch_us SimpleAggregateFunction(min, Int64), last_epoch_us SimpleAggregateFunction(max, Int64),
 normalized_sql SimpleAggregateFunction(any, String) CODEC(ZSTD(3)),
 sample_sql SimpleAggregateFunction(any, String) CODEC(ZSTD(3))
) ENGINE = AggregatingMergeTree PARTITION BY event_date
ORDER BY (instance_id, bucket_us, database_name, table_name, operation, fp)
TTL event_date + INTERVAL {RETENTION_DAYS} DAY
SETTINGS non_replicated_deduplication_window = {AGG_DEDUP_WINDOW}""",
        f"""CREATE TABLE IF NOT EXISTS {AGG_TXN_TABLE} (
 event_date Date, bucket_us Int64, instance_id LowCardinality(String), database_name LowCardinality(String),
 table_name LowCardinality(String), txns SimpleAggregateFunction(sum, UInt64)
) ENGINE = AggregatingMergeTree PARTITION BY event_date
ORDER BY (instance_id, bucket_us, database_name, table_name)
TTL event_date + INTERVAL {RETENTION_DAYS} DAY
SETTINGS non_replicated_deduplication_window = {AGG_DEDUP_WINDOW}""",
    ]


def aggregate_statements(source: str, where: str, *, with_text: bool = True) -> dict[str, str]:
    """INSERT ... SELECT statements filling AGG_TABLE and AGG_TXN_TABLE from ``source`` rows, by token kind.

    ``with_text`` reads ``row_query`` (the worker buffer). The row store has no statement text, so the
    history backfill passes False: fingerprint 0 and, to keep it from reading every row image, no payload.
    ``aggtxnall`` must see every table of its buckets at once (a transaction may touch several): the worker's
    file does; the history backfill runs it on time slices across all table buckets.
    Output is ordered so a retried insert produces the same blocks (the dedup token is per block). Aliases
    never equal a source column (ClickHouse aliases are query-global); INSERT maps columns by position.
    """
    bucket = f"intDiv(event_epoch_us, {AGG_BUCKET_US}) * {AGG_BUCKET_US}"
    if with_text:
        text = f"leftUTF8(row_query, {FINGERPRINT_CHARS})"
        fp, payload = f"if(row_query = '', toUInt64(0), normalizedQueryHash({text}))", \
            "sum(length(before_json) + length(after_json))"
        normalized, sample = f"any(if(row_query = '', '', normalizeQuery({text})))", f"any({text})"
    else:
        fp, payload, normalized, sample = "toUInt64(0)", "toUInt64(0)", "''", "''"
    keys = "event_date, bucket_us, instance_id, database_name, table_name, operation, fp"
    stats = f"""INSERT INTO {AGG_TABLE} ({keys}, events, executions, payload_bytes, slow_events, exec_time_ms_total,
 exec_time_ms_max, first_epoch_us, last_epoch_us, normalized_sql, sample_sql)
SELECT event_date, {bucket} AS bucket_us, instance_id, database_name, table_name, operation, {fp} AS fp, count(),
 countIf(row_index = 1), {payload}, countIf(row_index = 1 AND execution_time_ms > 0),
 sumIf(toUInt64(greatest(execution_time_ms, 0)), row_index = 1), max(execution_time_ms), min(event_epoch_us),
 max(event_epoch_us), {normalized}, {sample}
FROM {source} WHERE {where}
GROUP BY {keys} ORDER BY {keys}"""
    txn_keys = "event_date, bucket_us, instance_id, database_name, table_name"
    txns = "uniqExactIf(transaction_id, transaction_id != '')"
    per_table = f"""INSERT INTO {AGG_TXN_TABLE} ({txn_keys}, txns)
SELECT event_date, {bucket} AS bucket_us, instance_id, database_name, table_name, {txns}
FROM {source} WHERE {where}
GROUP BY {txn_keys} ORDER BY {txn_keys}"""
    all_tables = f"""INSERT INTO {AGG_TXN_TABLE} ({txn_keys}, txns)
SELECT event_date, {bucket} AS bucket_us, instance_id, '{ALL_TABLES}' AS a_db, '{ALL_TABLES}' AS a_tbl, {txns}
FROM {source} WHERE {where}
GROUP BY event_date, bucket_us, instance_id ORDER BY event_date, bucket_us, instance_id"""
    return {"agg": stats, "aggtxn": per_table, "aggtxnall": all_tables}


# --------------------------------------------------------------------------- coverage

def partition_filter(partitions: Iterable[Iterable[Any]]) -> str:
    """``event_date IN (...) AND tbl_bucket IN (...)`` for (event_date, bucket) pairs; values are validated."""
    dates, buckets = set(), set()
    for day, bucket in partitions:
        day, bucket = str(day), int(bucket)
        if not DATE_TEXT.fullmatch(day) or not 0 <= bucket < BUCKETS:
            raise ValueError(f"bad partition {day!r}/{bucket!r}")
        dates.add(day)
        buckets.add(bucket)
    return (f"event_date IN ({', '.join(repr(d) for d in sorted(dates))}) "
            f"AND tbl_bucket IN ({', '.join(str(b) for b in sorted(buckets))})")


def purge_file_rows(ch: Any, part_keys: list[str], lo_us: int | None = None, hi_us: int | None = None, *,
                    partitions: list[tuple[str, int]] | None = None, reason: str = "",
                    check_remaining: bool = False) -> None:
    """Delete one file's rows from the row store.

    Non-replicated MergeTree versions every part for a mutation, including with IN PARTITION on the
    deployed engine. Count within the known (event_date, bucket) pairs first and issue at most one
    delete for the batch. Unknown results keep the caller's durable marker. Markers without recorded
    partitions retain the older time-bounded fallback; an empty list means nothing was written.
    """
    where = "_source_part_key IN (SELECT arrayJoin(JSONExtract({k:String}, 'Array(String)')))"
    params: dict[str, Any] = {"k": json.dumps(part_keys)}
    if partitions is not None:
        if not partitions:
            LOGGER.info("BINLOG_ROWS_PURGE_SKIPPED parts=%s reason=%s (no partition written)", len(part_keys),
                        reason)
            return
        where = partition_filter(partitions) + " AND " + where
    elif lo_us and hi_us:
        params["d0"] = (datetime.fromtimestamp(int(lo_us) / 1e6, UTC).date() - timedelta(days=1)).isoformat()
        params["d1"] = (datetime.fromtimestamp(int(hi_us) / 1e6, UTC).date() + timedelta(days=1)).isoformat()
        where = "event_date BETWEEN {d0:Date} AND {d1:Date} AND " + where
    else:
        LOGGER.warning("BINLOG_ROWS_PURGE_UNBOUNDED parts=%s reason=%s", len(part_keys), reason or "no time span")
        ch.execute(f"DELETE FROM {ROWS_TABLE} WHERE {where}", params=params,
                   settings={"lightweight_deletes_sync": 2, "max_execution_time": 1800}, timeout=1900)
        return
    # A timed-out mutation keeps running on the server. Never schedule another if
    # checking the prior one failed; the caller must keep its recovery marker.
    pending = _pending_purges(ch, part_keys)
    if pending:
        LOGGER.warning("BINLOG_ROWS_PURGE_WAIT parts=%s mutations=%s reason=%s", len(part_keys), ",".join(pending), reason)
        _wait_mutations_done(ch, pending, timeout=PURGE_WAIT_SECONDS)

    def count_left(predicate: str) -> int:
        try:
            text = ch.execute(f"SELECT count() FROM {ROWS_TABLE} WHERE {predicate} FORMAT TSV", params=params,
                              settings={"max_execution_time": 120, "max_threads": 1}, timeout=140)
        except RawBinlogError as exc:
            LOGGER.warning("BINLOG_ROWS_PURGE_COUNT_FAILED parts=%s error=%s", len(part_keys), str(exc)[:200])
            raise
        if not isinstance(text, str) or not text.strip().isdigit():
            raise RawBinlogError("清理前行数不可用，保留恢复标记", "BINLOG_ROWS_PURGE_COUNT_UNKNOWN")
        return int(text.strip())

    # On ClickHouse 26.3, splitting into IN PARTITION mutations still versions
    # unrelated parts; doing so would multiply the cost. Keep one scoped delete.
    if (partitions is not None or pending or check_remaining) and count_left(where) == 0:
        LOGGER.info("BINLOG_ROWS_PURGE_NOTHING_LEFT parts=%s reason=%s", len(part_keys), reason)
        return
    ch.execute(f"DELETE FROM {ROWS_TABLE} WHERE {where}", params=params,
               settings={"lightweight_deletes_sync": 2, "max_execution_time": 1800}, timeout=1900)


PURGE_WAIT_SECONDS = 1800


def _pending_purges(ch: Any, part_keys: list[str]) -> list[str]:
    """Unfinished mutations of the row store that name any of ``part_keys`` (their command holds the key list)."""
    keys = [k for k in part_keys if re.fullmatch(r"[A-Za-z0-9:_\-./]{1,200}", str(k))]
    if not keys:
        return []
    try:
        rows = ch.rows(
            "SELECT mutation_id FROM system.mutations WHERE database = {db:String} AND table = {tbl:String} "
            "AND NOT is_done AND multiSearchAny(command, JSONExtract({k:String}, 'Array(String)')) ORDER BY create_time",
            params={"db": DATABASE, "tbl": ROWS_TABLE.split(".", 1)[1], "k": json.dumps(keys)},
            settings={"max_execution_time": 30}, timeout=40)
    except RawBinlogError as exc:
        LOGGER.warning("BINLOG_ROWS_PURGE_PENDING_CHECK_FAILED error=%s", str(exc)[:200])
        raise
    if (not isinstance(rows, list) or any(not isinstance(row, dict) or not row.get("mutation_id") for row in rows)):
        raise RawBinlogError("无法确认已有清理任务，保留恢复标记", "BINLOG_ROWS_PURGE_PENDING_UNKNOWN")
    return [str(row["mutation_id"]) for row in rows]


def _wait_mutations_done(ch: Any, mutation_ids: list[str], *, timeout: float) -> None:
    """Block until the mutations are done; raises like a timed-out DELETE so the caller keeps its marker."""
    deadline = time.monotonic() + timeout
    while True:
        rows = ch.rows(
            "SELECT count() AS n FROM system.mutations WHERE database = {db:String} AND table = {tbl:String} "
            "AND NOT is_done AND has(JSONExtract({ids:String}, 'Array(String)'), mutation_id)",
            params={"db": DATABASE, "tbl": ROWS_TABLE.split(".", 1)[1], "ids": json.dumps(mutation_ids)},
            settings={"max_execution_time": 30}, timeout=40)
        if (not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict)
                or not str(rows[0].get("n", "")).isdigit()):
            raise RawBinlogError("无法确认清理任务状态，保留恢复标记", "BINLOG_ROWS_PURGE_PENDING_UNKNOWN")
        if int(rows[0]["n"]) == 0:
            return
        if time.monotonic() >= deadline:
            raise RawBinlogError(f"等待清理 mutation 超时：{','.join(mutation_ids)}", "BINLOG_ROWS_PURGE_TIMEOUT")
        time.sleep(15)


def _epoch_us(text: str) -> int:
    return int(datetime.fromisoformat(str(text).replace("Z", "+00:00")).timestamp() * 1_000_000)


# Two files' spans that touch within this tolerance are one run (RDS writes the end of one file and the start of the
# next with the same second); a file with an empty span (one transaction, begin = end) covers one second.
COVER_TOLERANCE_US = 0
POINT_SPAN_US = 1_000_000
UNFINISHED_STATES = frozenset({"discovered", "failed", "downloading", "downloaded", "parsing", "stored"})
SETTLED_STATES = frozenset({"skipped", "superseded"})


def _union(spans: Iterable[tuple[int, int]], tolerance: int = 0) -> list[list[int]]:
    merged: list[list[int]] = []
    for lo, hi in sorted(spans):
        if merged and lo <= merged[-1][1] + tolerance:
            merged[-1][1] = max(merged[-1][1], hi)
        else:
            merged.append([lo, hi])
    return merged


def _subtract(intervals: list[list[int]], cuts: list[list[int]]) -> list[list[int]]:
    """``intervals`` minus ``cuts``; ``cuts`` sorted and merged (as ``_union`` returns them).

    Each interval looks up only the cuts that overlap it (binary search on the cut ends): one subtraction per missing
    file over the whole retention window was quadratic (11 s for a 60-day coverage of the production instance).
    """
    ends = [hi for _lo, hi in cuts]
    out: list[list[int]] = []
    for lo, hi in intervals:
        cursor, index = lo, bisect.bisect_right(ends, lo)
        while index < len(cuts) and cuts[index][0] < hi:
            c_lo, c_hi = cuts[index]
            if c_lo > cursor:
                out.append([cursor, c_lo])
            cursor = max(cursor, c_hi)
            if cursor >= hi:
                break
            index += 1
        if cursor < hi:
            out.append([cursor, hi])
    return out


def _span(item: dict[str, Any]) -> tuple[int, int]:
    lo, hi = int(item["lo"]), int(item["hi"])
    if hi < lo:raise RawBinlogError("源目录时间倒置，无法证明覆盖", "INVALID_SOURCE_INTERVAL")
    return (lo, hi) if hi > lo else (lo, lo + POINT_SPAN_US)


def coverage_runs(files: Iterable[dict[str, Any]], ingested: set[str],
                  start: int | None = None, end: int | None = None, *,
                  expired_before: int | None = None) -> dict[str, Any]:
    """Covered intervals and gaps of a window, from the collector catalog and the row-store manifest.

    ``files`` carry ``id, lo, hi, state`` and optionally ``host``. Covered = the union of ingested files' spans
    minus every gap. A file that is not ingested is a gap where no ingested file of *another* host covers it (a
    replica's copy holds the same changes); its reason follows its state: ``source_missing`` (the collector could not
    obtain it), ``collecting`` (not collected yet) or ``pending`` (collected, not in ClickHouse yet). A file with an
    empty span covers one second, so a missing single-transaction file is reported (it was hidden between its
    neighbours' boundary seconds). Time that no registered file covers at all is ``source_unlisted`` (discovery never
    saw a file there; ``source_missing`` once ``expired_before`` says the source is gone) instead of being merged into
    the covered run around it. ``skipped``/``superseded`` files are other copies and never a gap.
    Output is clipped to [start, end]; with a window, time after the newest file is ``not_collected_yet`` and time
    before the oldest is ``no_data``.
    """
    ordered = [f for f in sorted(files, key=lambda f: (f["lo"], f["hi"], f["id"]))
               if str(f.get("state") or "") not in SETTLED_STATES]
    good = [f for f in ordered if f["id"] in ingested]
    raw_gaps: list[dict[str, Any]] = []
    for item in ordered:
        if item["id"] in ingested:
            continue
        # Equal wall-clock windows from another host do not prove equal GTIDs.
        others = []
        state = str(item.get("state") or "")
        reason = ("source_missing" if state == "unavailable" else
                  "collecting" if state in UNFINISHED_STATES else "pending")
        for lo, hi in _subtract([list(_span(item))], others):
            raw_gaps.append({"start": lo, "end": hi, "reason": reason, "files": 1})
    registered = _union([_span(f) for f in ordered], COVER_TOLERANCE_US)
    for (_lo, left_hi), (right_lo, _hi) in zip(registered, registered[1:]):
        expired = expired_before is not None and right_lo <= expired_before
        raw_gaps.append({"start": left_hi, "end": right_lo, "reason": "source_missing" if expired else "source_unlisted",
                         "files": 0})
    raw_gaps.sort(key=lambda g: (g["start"], g["end"]))
    gaps: list[dict[str, Any]] = []
    for gap in raw_gaps:
        if gaps and gaps[-1]["reason"] == gap["reason"] and gap["start"] <= gaps[-1]["end"]:
            gaps[-1]["end"] = max(gaps[-1]["end"], gap["end"])
            gaps[-1]["files"] += gap["files"]
        else:
            gaps.append(dict(gap))
    intervals = _subtract(_union([_span(f) for f in good], COVER_TOLERANCE_US),
                          _union([[g["start"], g["end"]] for g in gaps]))
    if start is not None and end is not None:
        intervals = [[max(lo, start), min(hi, end)] for lo, hi in intervals if max(lo, start) < min(hi, end)]
        clipped = []
        for gap in gaps:
            lo, hi = max(gap["start"], start), min(gap["end"], end)
            if lo < hi:
                clipped.append({**gap, "start": lo, "end": hi})
        gaps = clipped
        covered = sum(hi - lo for lo, hi in intervals)
        latest = max((f["hi"] for f in ordered), default=None)
        earliest = min((f["lo"] for f in ordered), default=None)
        if latest is None:
            gaps.append({"start": start, "end": end, "reason": "no_data", "files": 0})
        else:
            if earliest > start:
                gaps.insert(0, {"start": start, "end": min(earliest, end), "reason": "no_data", "files": 0})
            if latest < end and max(latest, start) < end:
                gaps.append({"start": max(latest, start), "end": end, "reason": "not_collected_yet", "files": 0})
        return {"intervals": intervals, "gaps": gaps, "covered_us": covered, "requested_us": max(end - start, 0)}
    return {"intervals": intervals, "gaps": gaps}


GAP_LABELS = {
    "source_missing": "源 Binlog 缺失",
    "source_unlisted": "源未列出（补查中）",
    "collecting": "采集中",
    "pending": "未入库",
    "not_collected_yet": "尚未采集",
    "no_data": "无数据",
}


def coverage_note(summary: dict[str, Any]) -> str:
    gaps = summary.get("gaps") or []
    requested = summary.get("requested_us") or 0
    covered = summary.get("covered_us") or 0
    if not gaps and requested > 0 and covered == requested:
        return "目录覆盖时段已入库并检索；不是全库执行历史"
    if not gaps:
        return "覆盖证据不足，不能判定完整"
    counts: dict[str, int] = {}
    for gap in gaps:
        counts[gap["reason"]] = counts.get(gap["reason"], 0) + 1
    parts = "、".join(f"{GAP_LABELS.get(k, k)} {v} 段" for k, v in counts.items())
    pct = f"{covered / requested * 100:.1f}%" if requested else "0%"
    return f"已检索所选时长的 {pct}；未覆盖 {len(gaps)} 段（{parts}），这些时段没有被检索"


# --------------------------------------------------------------------------- query building

def ch_array(values: Iterable[str]) -> str:
    """ClickHouse Array(String) literal for a typed query parameter (constant for index analysis)."""
    escaped = (str(v).replace("\\", "\\\\").replace("'", "\\'") for v in values)
    return "[" + ",".join("'" + v + "'" for v in escaped) + "]"


def keyword_conditions(query: dict[str, Any], params: dict[str, Any]) -> str:
    """Terms are whitespace separated, case-insensitive, AND/OR by keyword_mode.

    - pure [a-z0-9] term: whole-token match served by the text index;
    - term with separators or non-ASCII characters that still contains [a-z0-9] runs
      (``shop_id``, ``订单157683``): index prefilter on those tokens plus the exact sequence;
    - term without any [a-z0-9] run (e.g. pure Chinese): bounded substring scan.
    """
    terms = str(query.get("keyword") or "").strip().lower().split()
    if not terms:
        return ""
    clauses = []
    for index, term in enumerate(terms):
        name = f"kw{index}"
        params[name] = term
        tokens = TOKEN.findall(term)
        if TOKEN.fullmatch(term):
            clauses.append(f"hasToken({SEARCH_EXPR}, {{{name}:String}})")
        elif tokens:
            params[name + "t"] = ch_array(tokens)
            clauses.append(
                f"(hasAllTokens({SEARCH_EXPR}, {{{name}t:Array(String)}}) "
                f"AND position({RAW_EXPR}, {{{name}:String}}) > 0)")
        else:
            clauses.append(f"position({RAW_EXPR}, {{{name}:String}}) > 0")
    joiner = " OR " if str(query.get("keyword_mode") or "").upper() == "OR" else " AND "
    return "(" + joiner.join(clauses) + ")"


def memory_limited(exc: BaseException) -> bool:
    """ClickHouse MEMORY_LIMIT_EXCEEDED (per query or server total)."""
    text = str(exc)
    return "Code: 241" in text or "MEMORY_LIMIT_EXCEEDED" in text


def keyword_uses_scan(query: dict[str, Any]) -> bool:
    return any(not TOKEN.findall(t) for t in str(query.get("keyword") or "").strip().lower().split())


def primary_key_condition(query: dict[str, Any], params: dict[str, Any], row_image_key: str | None,
                          *, archived: bool = False) -> str:
    exact = query.get("exact")
    if not exact:
        return ""
    if not isinstance(exact, dict) or str(exact.get("kind") or "").upper() != "PRIMARY_KEY":
        raise RawBinlogError("不支持此精确查询类型", "INDEX_QUERY_UNSUPPORTED")
    if not row_image_key:
        raise RawBinlogError("该表未登记主键列，不能按主键精确查询；可改用关键词", "INDEX_QUERY_UNSUPPORTED")
    raw_value = exact.get("value")
    if isinstance(raw_value, bool) or not isinstance(raw_value, (str, int)):
        raise RawBinlogError("主键值必须是字符串或整数", "INVALID_QUERY")
    value = str(raw_value)
    if not value:
        raise RawBinlogError("主键值不能为空", "INVALID_QUERY")
    params.update(pk_key=row_image_key, pk_raw=value, pk_quoted=json.dumps(value, ensure_ascii=False))
    if archived:
        return ("(JSONExtractRaw(key_after_json, {pk_key:String}) IN ({pk_raw:String}, {pk_quoted:String}) "
                "OR JSONExtractRaw(key_before_json, {pk_key:String}) IN ({pk_raw:String}, {pk_quoted:String}))")
    cond = ("(JSONExtractRaw(after_json, {pk_key:String}) IN ({pk_raw:String}, {pk_quoted:String}) "
            "OR JSONExtractRaw(before_json, {pk_key:String}) IN ({pk_raw:String}, {pk_quoted:String}))")
    low = value.lower()
    if TOKEN.fullmatch(low):
        params["pk_token"] = low
        cond = f"(hasToken({SEARCH_EXPR}, {{pk_token:String}}) AND {cond})"
    return cond


def build_query(query: dict[str, Any], start: int, end: int, *, row_image_key: str | None = None,
                archived: bool = False) -> tuple[str, dict[str, Any], int, int]:
    instance = str(query.get("instance") or "").strip()
    database = str(query.get("database") or "").strip()
    table = str(query.get("table") or "").strip()
    if not (instance and database and table):
        raise RawBinlogError("按表查询需要单实例、完整库名和表名", "INDEX_QUERY_SCOPE_REQUIRED")
    if str(query.get("source") or "binlog") != "binlog" or query.get("fingerprint"):
        raise RawBinlogError("此条件不支持按表查询", "INDEX_QUERY_UNSUPPORTED")
    limit = min(max(int(query.get("limit") or 100), 1), 1000)
    offset = int(query.get("offset") or 0)
    if offset < 0 or offset + limit + 1 > PAGE_DEPTH_LIMIT:
        raise RawBinlogError(f"分页深度超过{PAGE_DEPTH_LIMIT}，请缩小区间或加关键词", "RAW_QUERY_PAGE_LIMIT")
    params: dict[str, Any] = {"instance": instance, "db": database, "tbl": table, "lo": int(start), "hi": int(end),
                              "d0": datetime.fromtimestamp(start / 1e6, UTC).date().isoformat(),
                              "d1": datetime.fromtimestamp(end / 1e6, UTC).date().isoformat()}
    where = [
        "instance_id = {instance:String}",
        f"tbl_bucket = cityHash64(lower({{db:String}}), lower({{tbl:String}})) % {BUCKETS}",
        "database_name = {db:String}", "table_name = {tbl:String}",
        "event_date BETWEEN toDate({d0:String}) AND toDate({d1:String})",
        "event_epoch_us BETWEEN {lo:Int64} AND {hi:Int64}",
    ]
    requested_ops = query.get("operations") or []
    if not isinstance(requested_ops, (list, tuple)):
        raise RawBinlogError("操作条件必须是数组", "INVALID_QUERY")
    ops = [str(v).upper() for v in requested_ops if str(v).strip()]
    if ops:
        params["ops"] = ch_array(ops)
        where.append("has({ops:Array(String)}, operation)")
    transaction = str(query.get("transaction") or "").strip()
    if transaction:
        params["txn"] = transaction
        where.append("(transaction_id = {txn:String} OR gtid = {txn:String})")
    pk = primary_key_condition(query, params, row_image_key, archived=archived)
    for clause in (keyword_conditions(query, params), pk):
        if clause:
            where.append(clause)
    if archived:
        where.append("window_id = {wid:String}")
        columns = last_change.select_columns(RESULT_COLUMNS)
        columns += ", key_before_json, key_after_json"
        source = last_change.TABLE
    else:
        columns, source = ', '.join(RESULT_COLUMNS), ROWS_TABLE
    sql = (f"SELECT {columns} FROM {source} WHERE " + " AND ".join(where)
           + " ORDER BY event_epoch_us DESC, source_file_name DESC, end_position DESC, row_index DESC, event_id DESC")
    return sql, params, limit, offset


# --------------------------------------------------------------------------- presentation

def _literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return json.dumps(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def render_sql(row: dict[str, Any]) -> str:
    """Readable row-image statement (``sql_kind`` PSEUDO); the UI prefers row_query when present."""
    target = f"`{row.get('database_name', '')}`.`{row.get('table_name', '')}`"
    def image(text: Any) -> dict[str, Any]:
        try:
            value = json.loads(text) if text else {}
        except (TypeError, ValueError) as exc:
            raise ValueError('invalid row image JSON') from exc
        if not isinstance(value, dict):raise ValueError('row image is not an object')
        return value
    before, after = image(row.get("before_json")), image(row.get("after_json"))
    op = str(row.get("operation") or "").upper()
    pairs = lambda data, sep: sep.join(f"`{k}` = {_literal(v)}" for k, v in data.items())
    if op == "INSERT":
        return (f"INSERT INTO {target} (" + ", ".join(f"`{k}`" for k in after) + ") VALUES ("
                + ", ".join(_literal(v) for v in after.values()) + ")")
    if op == "UPDATE":
        return f"UPDATE {target} SET {pairs(after, ', ')}" + (f" WHERE {pairs(before, ' AND ')}" if before else "")
    if op == "DELETE":
        return f"DELETE FROM {target} WHERE {pairs(before, ' AND ')}"
    return ""


def encode_locator(row: dict[str, Any]) -> str:
    payload = json.dumps([row["instance_id"], row["database_name"], row["table_name"],
                          int(row["event_epoch_us"]), row["event_id"]], separators=(",", ":"), ensure_ascii=False)
    if row.get('sql_kind') == 'CORE_HISTORY':
        payload = json.dumps([row['instance_id'], row['database_name'], row['table_name'],
                              int(row['event_epoch_us']), row['change_id']], separators=(',',':'), ensure_ascii=False)
    return ("chc:" if row.get('sql_kind') == 'CORE_HISTORY' else "ch:") + base64.urlsafe_b64encode(payload.encode()).decode().rstrip("=")


def decode_locator(locator: str) -> tuple[str, str, str, int, str] | None:
    if not str(locator or "").startswith(("ch:", "chc:")):
        return None
    text = locator.split(':',1)[1]
    try:
        value = json.loads(base64.urlsafe_b64decode(text + "=" * (-len(text) % 4)))
        instance, database, table, epoch, event_id = value
        return str(instance), str(database), str(table), int(epoch), str(event_id)
    except (ValueError, TypeError, json.JSONDecodeError):
        return None


def present(row: dict[str, Any], statements: dict[int, str]) -> dict[str, Any]:
    out = dict(row)
    raw_epoch = out.get("event_epoch_us")
    epoch = int(raw_epoch) if raw_epoch is not None else None
    out["event_epoch_us"] = epoch
    out["event_time_utc"] = (datetime.fromtimestamp(epoch // 1_000_000, UTC).strftime("%Y-%m-%dT%H:%M:%S")
                             + f'.{epoch % 1_000_000:06d}Z') if epoch is not None else None
    day = out['event_time_utc'][:10] if epoch is not None else None
    rq_hash = int(out.pop("row_query_hash", 0) or 0)
    archived = out.get('sql_kind') in ('LAST_CHANGE', 'CORE_HISTORY')
    text = statements.get((day,rq_hash), statements.get(rq_hash,'')) if rq_hash and not archived else ''
    out['row_query'] = text if isinstance(text,str) else ''
    expired = day is not None and (datetime.now(UTC).date()-datetime.fromisoformat(day).date()).days >= 2
    out['original_sql_state'] = ('not_retained_in_this_layer' if archived else 'available_prefix' if text else
        'read_failed' if statements.get('_error') else 'ambiguous' if text is None else
        'not_recorded' if not rq_hash else 'expired' if expired else 'missing_dictionary')
    out['original_sql_source'] = 'RowsQuery dictionary; UTC event date + 2 days'
    out['original_sql_complete'] = None
    out['sql_replayable'] = False
    out['row_image_state'] = 'retained_columns_only' if archived else 'available'
    try:
        out["sql_text"] = "" if archived else render_sql(out)
    except ValueError:
        out['sql_text'] = '';out['row_image_state'] = 'invalid'
    if not out.get("sql_kind"):
        out["sql_kind"] = "PSEUDO"
    out['evidence_granularity'] = ('column_change' if out['sql_kind']=='CORE_HISTORY' else
        'last_effective_change' if out['sql_kind']=='LAST_CHANGE' else 'row_event')
    out["event_locator"] = encode_locator(out) if epoch is not None else None
    return out


# --------------------------------------------------------------------------- ClickHouse access

class ChHttp:
    """Minimal HTTP client with per-call settings, parameters and a request body."""

    def __init__(self, host: str, port: int, user: str, password: str):
        self.host, self.port, self.user, self.password = host, int(port), user, password

    @classmethod
    def from_env(cls) -> "ChHttp | None":
        user = os.environ.get("CLICKHOUSE_USER", "").strip()
        password = os.environ.get("CLICKHOUSE_PASSWORD", "")
        if not user:
            return None
        return cls(os.environ.get("RDS_BINLOG_CLICKHOUSE_HOST", "rds-binlog-insight-clickhouse").strip(),
                   int(os.environ.get("RDS_BINLOG_CLICKHOUSE_PORT", "8123") or 8123), user, password)

    def execute(self, sql: str, *, params: dict[str, Any] | None = None, settings: dict[str, Any] | None = None,
                body: bytes | Any = b"", timeout: float = 120, query_id: str = "") -> str:
        values: dict[str, Any] = {"query": sql, "use_query_cache": 0}
        values.update(settings or {})
        if query_id:
            values["query_id"] = query_id
        for key, value in (params or {}).items():
            values[f"param_{key}"] = value
        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout, blocksize=1024 * 1024)
        try:
            conn.request("POST", "/?" + urlencode(values), body=body,
                         headers={"X-ClickHouse-User": self.user, "X-ClickHouse-Key": self.password})
            response = conn.getresponse()
            text = response.read().decode("utf-8", errors="replace")
            if response.status != 200:
                raise RawBinlogError(f"ClickHouse 返回 {response.status}: {text[:300]}", "CLICKHOUSE_BINLOG_ROWS_UNAVAILABLE")
            return text
        except (OSError, http.client.HTTPException) as exc:
            raise RawBinlogError(f"ClickHouse 不可用：{exc}", "CLICKHOUSE_BINLOG_ROWS_UNAVAILABLE") from exc
        finally:
            conn.close()

    def rows(self, sql: str, **kwargs: Any) -> list[dict[str, Any]]:
        text = self.execute(sql + " FORMAT JSONEachRow", **kwargs)
        return [json.loads(line) for line in text.splitlines() if line]


def serving_enabled() -> bool:
    return os.environ.get("RDS_BINLOG_ROWS_SERVING", "0").strip() == "1"


class BinlogRows:
    """Query/coverage/detail over ``binlog_rows_v1``. Construction is side-effect free."""

    def __init__(self, metadata: Any, http_client: ChHttp, *, registry: Callable[[str, str], str | None] | None = None):
        self.metadata = metadata
        self.ch = http_client
        self.registry = registry or (lambda _db, _tbl: None)
        self._ingested_cache: dict[str, tuple[float, set[str]]] = {}
        meta_path = getattr(metadata, 'path', None)
        self.last_change_catalog = (meta_path.parent / last_change.CATALOG if isinstance(meta_path, Path) else None)

    def _archive_windows(self, instance: str, database: str, table: str) -> list[last_change.Window]:
        path = getattr(self, 'last_change_catalog', None)
        if path is None:
            return []
        try:
            return last_change.load(path, instance, database, table)
        except (OSError, ValueError) as exc:
            raise RawBinlogError("旧档切换目录不可用，不返回不完整结果", "CLICKHOUSE_BINLOG_ROWS_UNAVAILABLE") from exc

    @classmethod
    def from_env(cls, metadata: Any, *, registry: Callable[[str, str], str | None] | None = None) -> "BinlogRows | None":
        if not serving_enabled():
            return None
        client = ChHttp.from_env()
        if client is None:
            LOGGER.warning("BINLOG_ROWS_DISABLED reason=missing-clickhouse-credentials")
            return None
        return cls(metadata, client, registry=registry)

    # -- coverage -------------------------------------------------------------
    def _files(self, instance: str, start: int | None, end: int | None) -> list[dict[str, Any]]:
        sql = ("SELECT id, host_instance_id, log_file_name, log_begin_utc, log_end_utc, state FROM binlog_files "
               "WHERE instance_id = ?")
        args: list[Any] = [instance]
        if start is not None and end is not None:
            lo = datetime.fromtimestamp(start // 1_000_000, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            hi = datetime.fromtimestamp(end / 1e6, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
            sql += " AND log_end_utc >= ? AND log_begin_utc <= ?"
            args += [lo, hi]
        out = []
        with self.metadata.connection() as conn:
            for row in conn.execute(sql, args):
                if row["host_instance_id"] in NON_BINLOG_HOSTS or "/" in str(row["log_file_name"] or ""):
                    continue
                try:
                    lo_us, hi_us = _epoch_us(row["log_begin_utc"]), _epoch_us(row["log_end_utc"])
                except (ValueError,TypeError) as exc:
                    raise RawBinlogError("源目录时间无效，覆盖未知", "INVALID_SOURCE_INTERVAL") from exc
                if start is not None and end is not None and (hi_us < start or lo_us > end):
                    continue
                out.append({"id": row["id"], "lo": lo_us, "hi": hi_us, "state": row["state"],
                            "host": str(row["host_instance_id"] or "")})
        return out

    def ingested(self, instance: str, *, max_age: float = 15.0) -> set[str]:
        cached = self._ingested_cache.get(instance)
        if cached and time.monotonic() - cached[0] < max_age:
            return cached[1]
        text = self.ch.execute(f"SELECT file_id FROM {FILES_TABLE} FINAL WHERE instance_id = {{i:String}} FORMAT TSV",
                               params={"i": instance}, settings={"max_execution_time": 30}, timeout=40)
        ids = set(text.split())
        self._ingested_cache[instance] = (time.monotonic(), ids)
        return ids

    def coverage(self, instance: str, start: int | None = None, end: int | None = None) -> dict[str, Any]:
        if not instance:
            return {"intervals": [], "gaps": [], "reason": "请选择一个实例", "mode": "binlog-rows"}
        files = self._files(instance, start, end)
        ingested = self.ingested(instance)
        expired_before = int((time.time() - SOURCE_RETENTION_SECONDS) * 1_000_000)
        summary = coverage_runs(files, ingested, start, end, expired_before=expired_before)
        live = [f for f in files if f["state"] not in SETTLED_STATES]
        summary.update(mode="binlog-rows", indexedFiles=sum(1 for f in live if f["id"] in ingested),
                       pendingFiles=sum(1 for f in live if f["id"] not in ingested and f["state"] != "unavailable"),
                       collectingFiles=sum(1 for f in live if f["id"] not in ingested and f["state"] in UNFINISHED_STATES),
                       missingFiles=sum(1 for f in live if f["state"] == "unavailable"))
        summary["reason"] = "" if summary["intervals"] else "该实例尚无已入库的 Binlog 区间"
        return summary

    # -- query ----------------------------------------------------------------
    def analytics(self, query: dict[str, Any], start: int, end: int, *, control: Any | None = None
                  ) -> dict[str, Any] | None:
        """Analytics page summary from the aggregates; None when the row store has nothing in the window."""
        from .binlog_rows_analytics import BinlogRowsAnalytics
        return BinlogRowsAnalytics(self).summarize(query, start, end, control=control)

    def ddl_events(self, instance: str, start: int, end: int) -> list[dict[str, Any]]:
        """DDL statements of one instance between two instants (see ``BinlogRowsAnalytics.ddl_events``)."""
        from .binlog_rows_analytics import BinlogRowsAnalytics
        return BinlogRowsAnalytics(self).ddl_events(instance, start, end)

    def write_hotspots(self, instance: str, start: int, end: int) -> dict[str, Any]:
        """The busiest tables of one instance between two instants (see ``BinlogRowsAnalytics.write_hotspots``)."""
        from .binlog_rows_analytics import BinlogRowsAnalytics
        return BinlogRowsAnalytics(self).write_hotspots(instance, start, end)

    def query(self, query: dict[str, Any], start: int, end: int, *, control: Any | None = None) -> dict[str, Any]:
        bound = core_history.cutoff()
        if start < bound:
            configured = core_history.scope(getattr(getattr(self, 'metadata', None), 'path', None), query.get('instance'))
            if configured:
                return core_history.routed(self, query, start, end, bound, configured, control=control)
        result = self._query_full(query, start, end, control=control)
        if start < bound and not result.get('last_change_windows'):
            gap = {'start':start,'end':min(end,bound-1),'reason':'行明细已逾期且此实例未覆盖列语义','files':0}
            result['coverage_gaps'].insert(0,gap)
            result['coverage_gap_count'] += 1
            result['exact_index_complete'] = False
            result['covered_intervals'] = [[max(a,bound),b] for a,b in result['covered_intervals'] if b>bound]
            result['covered_us'] = sum(b-a for a,b in result['covered_intervals'])
            result['coverage_note'] = coverage_note({'gaps':result['coverage_gaps'],'requested_us':result['requested_us'],'covered_us':result['covered_us']})
        return result

    def _query_full(self, query: dict[str, Any], start: int, end: int, *, control: Any | None = None) -> dict[str, Any]:
        database, table = str(query.get("database") or "").strip(), str(query.get("table") or "").strip()
        row_key = self.registry(database, table)
        sql, params, limit, offset = build_query(query, start, end, row_image_key=row_key)
        if control is not None:
            control.check_cancelled()
        started = time.monotonic()
        instance = str(query.get("instance") or "").strip()
        windows = [w for w in self._archive_windows(instance, database, table)
                   if last_change.intersects(w, start, end)]
        archived_sql, archived_params = (build_query(query, start, end, row_image_key=row_key, archived=True)[:2]
                                         if windows else (None, None))
        summary = self.coverage(instance, start, end)
        # Newest-first day slices: each touches one day's partitions (bounded memory) and the scan stops as
        # soon as offset + limit + 1 rows exist, so common keywords over long ranges return quickly.
        wanted = offset + limit + 1
        rows: list[dict[str, Any]] = []
        deadline = time.monotonic() + QUERY_DEADLINE_SECONDS
        pending = [part for lo, hi in day_slices(start, end) for part in last_change.slices(lo, hi, windows)]
        try:
            while pending:
                lo, hi, window = pending.pop(0)
                remaining = deadline - time.monotonic()
                if remaining <= 1:
                    raise RawBinlogError("TIMEOUT_EXCEEDED across day slices", "CLICKHOUSE_BINLOG_ROWS_UNAVAILABLE")
                if control is not None:
                    control.check_cancelled()
                slice_params = dict(archived_params if window else params, lo=lo, hi=hi,
                                    d0=datetime.fromtimestamp(lo / 1e6, UTC).date().isoformat(),
                                    d1=datetime.fromtimestamp(hi / 1e6, UTC).date().isoformat())
                if window:
                    slice_params['wid'] = window.window_id
                # Wide row images: reading in-order across many parts keeps one block per part in memory;
                # 8192-row blocks and no per-part read-ahead buffering (read_in_order_use_buffering) keep it
                # near 26 MB per overlapping part.
                settings = {"max_threads": 4, "max_block_size": 8192, "max_execution_time": max(1, int(remaining)),
                            "max_memory_usage": QUERY_MEMORY_BYTES, "read_in_order_use_buffering": 0,
                            "timeout_overflow_mode": "throw", "log_comment": "binlog-rows-query"}
                try:
                    stmt = archived_sql if window else sql
                    rows += self.ch.rows(stmt + f" LIMIT {wanted - len(rows)}", params=slice_params,
                                         settings=settings, timeout=int(remaining) + 15,
                                         query_id=f"binlog-rows-{time.time_ns()}-{os.getpid()}")
                except RawBinlogError as exc:
                    if not memory_limited(exc) or hi - lo < 2 * QUERY_SPLIT_MIN_US:
                        raise
                    # a failed slice returned nothing; its halves keep the newest-first order
                    mid = lo + (hi - lo) // 2
                    LOGGER.warning("BINLOG_ROWS_QUERY_SPLIT table=%s.%s lo=%s hi=%s reason=%s",
                                   database, table, lo, hi, "total" if "(total)" in str(exc) else "query")
                    pending[0:0] = [(mid + 1, hi, window), (lo, mid, window)]
                    continue
                if len(rows) >= wanted:
                    break
        except RawBinlogError as exc:
            if "TIMEOUT_EXCEEDED" in str(exc) or "Timeout exceeded" in str(exc):
                raise RawBinlogError(
                    f"查询超过{QUERY_DEADLINE_SECONDS}秒，未返回不完整结果；"
                    + ("中文/无英文数字的关键词只能逐行扫描，请缩短时间或改用 ID/英文关键词" if keyword_uses_scan(query)
                       else "请缩短时间范围"), "QUERY_DEADLINE_EXCEEDED") from exc
            raise
        rows = rows[offset:]
        has_more = len(rows) > limit
        rows = rows[:limit]
        statements = self._statements(rows)
        presented = [present(r, statements) for r in rows]
        note = coverage_note(summary)
        if windows:
            note = f"{note}；" if note else ""
            note += "部分区间只保留末次有效修改，关键词也只查保留字段"
        return {
            "rows": presented, "has_more": has_more, "limit": limit, "offset": offset,
            "tiers_used": [TIER, last_change.TIER] if windows else [TIER], "range_requests": 0, "range_bytes": 0,
            "exact_index_complete": not summary["gaps"] and not windows, "coverage_found": bool(summary["intervals"]),
            "range_start_epoch_us": start, "range_end_epoch_us": end,
            "covered_intervals": summary["intervals"], "coverage_gaps": summary["gaps"][:200],
            "coverage_gap_count": len(summary["gaps"]), "covered_us": summary.get("covered_us", 0),
            "requested_us": summary.get("requested_us", 0), "coverage_note": note,
            "query_ms": int((time.monotonic() - started) * 1000),
            **({"last_change_windows": [w.for_display() for w in windows]} if windows else {}),
        }

    def _statements(self, rows: list[dict[str, Any]]) -> dict[int, str]:
        hashes = sorted({int(r.get("row_query_hash") or 0) for r in rows} - {0})
        if not hashes:
            return {}
        days = sorted({datetime.fromtimestamp(int(r["event_epoch_us"]) / 1e6, UTC).date().isoformat() for r in rows})
        try:
            found = self.ch.rows(
                f"SELECT event_date, row_query_hash, any(row_query) AS original_text, uniqExact(row_query) AS variants FROM {STATEMENTS_TABLE} "
                "WHERE event_date IN (SELECT arrayJoin(JSONExtract({days:String}, 'Array(Date)'))) "
                "AND row_query_hash IN (SELECT arrayJoin(JSONExtract({h:String}, 'Array(UInt64)'))) GROUP BY event_date, row_query_hash",
                params={"days": json.dumps(days), "h": json.dumps(hashes)},
                settings={"max_execution_time": 30, "max_threads": 4}, timeout=40)
        except RawBinlogError:
            return {'_error': 'dictionary_read_failed'}
        return {(str(r['event_date']),int(r['row_query_hash'])):
                r['original_text'] if int(r['variants'])==1 else None for r in found}

    # -- detail ---------------------------------------------------------------
    def detail(self, locator: str) -> dict[str, Any] | None:
        decoded = decode_locator(locator)
        if decoded is None:
            return None
        instance, database, table, epoch, event_id = decoded
        if epoch < core_history.cutoff() or locator.startswith('chc:'):
            configured = core_history.scope(getattr(self.metadata, 'path', None), instance)
            if configured:
                span, keys = core_history.source_span(self.metadata.path, configured, database, table)
                if span and span[0] <= epoch <= span[1]:
                    by_column = locator.startswith('chc:')
                    source_files = core_history.published_source_files(self.metadata.path, configured, instance, epoch, epoch)
                    identity = {'change_id':event_id} if by_column else {'legacy_id':event_id}
                    sql, params = core_history.statement({'instance': instance, 'database': database, 'table': table}, epoch, epoch, keys, source_files=source_files, **identity)
                    result = self.ch.rows(sql, params=params, settings=core_history.DETAIL_SETTINGS, timeout=22) if source_files else []
                    if result and not by_column and any(r['change_id']==event_id for r in result):
                        if any(r['change_id']!=event_id for r in result):
                            raise RawBinlogError('旧链接同时命中原事件和列标识','CORE_HISTORY_UNAVAILABLE')
                        by_column = True
                    if result:
                        if by_column and len(result)!=1:raise RawBinlogError('列链接命中冲突记录','CORE_HISTORY_UNAVAILABLE')
                        visible = [core_history.present(r) for r in result]
                        out = present(visible[0], {})
                        if not by_column:
                            if len({r['column'] for r in result})!=len(result):raise RawBinlogError('原事件有重复列证据','CORE_HISTORY_UNAVAILABLE')
                            for side in ('before','after'):
                                pieces = [r[side+'_json'][1:-1] for r in visible if r[side+'_json']]
                                out[side+'_json'] = '{'+','.join(pieces)+'}' if pieces else ''
                            out['retained_column_count'] = len(result)
                            out['change_ids'] = [r['change_id'] for r in result]
                            out['event_locator'] = locator
                        return out
                raise RawBinlogError('此旧链接不对应已覆盖的列审计记录，请重新按库表查询', 'EVENT_DETAIL_NOT_RETAINED')
        windows = self._archive_windows(instance, database, table)
        window = next((w for w in windows if last_change.intersects(w, epoch, epoch)), None)
        params = {"i": instance, "db": database, "tbl": table, "e": epoch, "id": event_id}
        if window:
            source = last_change.TABLE
            cols = last_change.select_columns(RESULT_COLUMNS) + ", key_before_json, key_after_json"
            extra = " AND window_id = {wid:String}"
            params['wid'] = window.window_id
        else:
            source, cols, extra = ROWS_TABLE, ', '.join(RESULT_COLUMNS), ""
        rows = self.ch.rows(
            f"SELECT {cols} FROM {source} WHERE instance_id = {{i:String}} "
            f"AND tbl_bucket = cityHash64(lower({{db:String}}), lower({{tbl:String}})) % {BUCKETS} "
            "AND database_name = {db:String} AND table_name = {tbl:String} "
            "AND event_date = toDate(fromUnixTimestamp64Micro({e:Int64}, 'UTC')) "
            "AND event_epoch_us = {e:Int64} AND event_id = {id:String}" + extra + " LIMIT 1",
            params=params, settings={"max_execution_time": 30, "max_threads": 4}, timeout=40)
        if not rows:
            if window:
                raise RawBinlogError("该旧窗口只留末次有效修改，这条事件未保留", "EVENT_DETAIL_NOT_RETAINED")
            return None
        return present(rows[0], self._statements(rows))


# --------------------------------------------------------------------------- ingestion

# How big each part written by a move is. A batch is moved per bucket, but parts were still cut at 16384 rows / 16 MiB:
# 10-22 with batches of four, 26 new binlog_rows_v1 parts per file and merges unchanged at ~27 CPU-s per file. The move
# squashes to 64 MiB; the query limit goes to 2 GB for the squashing buffer (the worker pauses its lanes when ClickHouse
# as a whole nears RDS_BINLOG_ROWS_CH_MEMORY_LIMIT_GIB).
MOVE_SQUASH = {"min_insert_block_size_rows": 4_000_000, "min_insert_block_size_bytes": 67_108_864,
               "max_memory_usage": 2_000_000_000}


class RowsIngestor:
    """Ingest one collected binlog file into binlog_rows_v1 through a local buffer.

    buffer -> row-count verification -> stage (materialized views) -> manifest.
    A failed load only truncates the buffer; a failed move purges the file's rows.
    """

    def __init__(self, http_client: ChHttp, *, buffer_table: str = WORKER_BUFFER_TABLE, oss_base: str = ""):
        self.ch = http_client
        self.buffer = buffer_table
        self.oss_base = oss_base

    LOAD_SETTINGS = {"max_threads": 1, "max_insert_threads": 1, "max_memory_usage": 1_200_000_000,
                     # Blocks close at 65,536 rows or 32 MB, whichever comes first: a quarter of the parts per file
                     # (1.35.0; 16,384 rows made ~2,800 parts of one 23 GB binlog).
                     "min_insert_block_size_rows": 65536, "min_insert_block_size_bytes": 33554432,
                     "max_insert_block_size": 65536, "max_execution_time": 0,
                     # Rows run to hundreds of KB (wide row images): 16384 of them overran the 1.2 GB query limit on
                     # RowBinary (10-22, mysql-bin.130020: a 1 GB column buffer); cut input blocks by bytes as well.
                     "input_format_max_block_size_bytes": 33554432, "max_insert_block_size_bytes": 33554432,
                     "max_insert_delayed_streams_for_parallel_write": 1, "input_format_null_as_default": 1,
                     "input_format_skip_unknown_fields": 1,
                     # ClickHouse lets aliases shadow columns; DuckDB (the Parquet path) does not.
                     "prefer_column_name_to_alias": 1}

    def truncate(self) -> None:
        self.ch.execute(f"TRUNCATE TABLE {self.buffer}", settings={"max_execution_time": 300}, timeout=320)

    def load_ndjson_chunk(self, path: Path, entry: dict[str, Any]) -> None:
        sql = (f"INSERT INTO {self.buffer} ({', '.join(STAGE_COLUMN_NAMES)}) SELECT {parser_select_sql()} "
               f"FROM input('{PARSER_INPUT_STRUCTURE}') FORMAT JSONEachRow")
        with path.open("rb") as handle:
            self.ch.execute(sql, params={"file_id": entry["file_id"], "instance_id": entry["instance_id"],
                                         "host_instance_id": entry["host_instance_id"],
                                         "source_file_name": entry["source_file_name"]},
                            settings={**self.LOAD_SETTINGS, "log_comment": "binlog-rows-raw-load"},
                            body=handle, timeout=1800)

    def load_ndjson_stream(self, stream: Any, entry: dict[str, Any]) -> None:
        """Stream parser stdout straight into the buffer (chunked HTTP body, no staging on disk)."""
        sql = (f"INSERT INTO {self.buffer} ({', '.join(STAGE_COLUMN_NAMES)}) SELECT {parser_select_sql()} "
               f"FROM input('{PARSER_INPUT_STRUCTURE}') FORMAT JSONEachRow")
        self.ch.execute(sql, params={"file_id": entry["file_id"], "instance_id": entry["instance_id"],
                                     "host_instance_id": entry["host_instance_id"],
                                     "source_file_name": entry["source_file_name"]},
                        settings={**self.LOAD_SETTINGS, "log_comment": "binlog-rows-raw-load"},
                        body=stream, timeout=3600)

    def load_rowbinary_stream(self, stream: Any, entry: dict[str, Any]) -> None:
        """Parser RowBinary (``--rowbinary``) straight into the buffer: same input structure and stage values as the
        JSON path, read without coalesce() (see parser_select_sql)."""
        sql = (f"INSERT INTO {self.buffer} ({', '.join(STAGE_COLUMN_NAMES)}) SELECT {parser_select_sql(rowbinary=True)} "
               f"FROM input('{PARSER_INPUT_STRUCTURE}') FORMAT RowBinary")
        self.ch.execute(sql, params={"file_id": entry["file_id"], "instance_id": entry["instance_id"],
                                     "host_instance_id": entry["host_instance_id"],
                                     "source_file_name": entry["source_file_name"]},
                        settings={**self.LOAD_SETTINGS, "log_comment": "binlog-rows-raw-load"},
                        body=stream, timeout=3600)

    def file_rows(self, file_id: str) -> int:
        """Buffered rows of one file (the buffer is sorted by source, so this reads that file only)."""
        if not re.fullmatch(r"[0-9a-f]{16,128}", file_id):
            raise ValueError("unexpected file id")
        return int(self.ch.execute(f"SELECT count() FROM {self.buffer} WHERE _source_part_key = 'raw:{file_id}' FORMAT TSV",
                                   settings={"max_execution_time": 120}, timeout=140).strip() or 0)

    def buffered_rows(self) -> int:
        return int(self.ch.execute(f"SELECT count() FROM {self.buffer} FORMAT TSV",
                                   settings={"max_execution_time": 120}, timeout=140).strip() or 0)

    def partitions(self) -> list[tuple[str, int]]:
        """(event_date, bucket) pairs the buffered rows will land in; the purge bound for a failed move."""
        text = self.ch.execute(
            f"SELECT DISTINCT toString(event_date), toUInt8({BUCKET_EXPR}) FROM {self.buffer} "
            f"WHERE {ROW_STORE_FILTER} ORDER BY 1, 2 FORMAT TSV", settings={"max_execution_time": 120}, timeout=140)
        pairs = []
        for line in text.splitlines():
            if line.strip():
                day, bucket = line.split("\t")
                pairs.append((day, int(bucket)))
        return pairs

    def move(self, part_keys: list[str], tag: str, *, lo_us: int | None = None, hi_us: int | None = None,
             partitions: list[tuple[str, int]] | None = None) -> None:
        """Buffer -> stage, one table bucket per INSERT.

        A mixed block splits into up to BUCKETS partitions, one tiny part each (~220 parts of ~480 KiB per
        500 MB binlog: an OSS object set each, then merges). Per-bucket blocks land as one part (~33 per
        binlog, ~2.9 MiB) with lower peak memory; bigger blocks instead exceed the 1.2 GB query limit.
        A failed move purges only the partitions of the buckets it attempted (``partitions`` from the buffer),
        after the failed INSERT has stopped on the server: a client timeout or dropped connection leaves it
        running, and a purge that starts first misses its later parts (mysql-bin.095753 kept 77,876 duplicate
        rows that way).
        The worker buffers are partitioned by bucket: ``_partition_id`` keeps each move to its own parts, and buckets the
        buffer does not hold (``partitions``) are skipped.
        """
        bucket, query_id = -1, ""
        present = range(BUCKETS) if partitions is None else sorted({b for _day, b in partitions})
        try:
            for bucket in present:
                query_id = f"{tag}-move-{uuid.uuid4().hex[:16]}-b{bucket}"
                self.ch.execute(
                    f"INSERT INTO {STAGE_TABLE} SELECT * FROM {self.buffer} "
                    f"WHERE _partition_id = '{int(bucket)}' AND {ROW_STORE_FILTER} AND {BUCKET_EXPR} = {bucket}",
                    settings={"max_threads": 1, "max_insert_threads": 1, "max_block_size": 16384,
                              **MOVE_SQUASH, "max_insert_block_size": 16384,
                              "max_execution_time": 0, "log_comment": tag + "-move"}, timeout=3600,
                    query_id=query_id)
        except RawBinlogError as exc:
            self.stop_query(query_id)
            attempted = None if partitions is None else [p for p in partitions if p[1] <= bucket]
            purge_file_rows(self.ch, part_keys, lo_us, hi_us, partitions=attempted, reason="move-failed",
                            check_remaining=True)
            exc.rows_purged = True  # the caller may drop its inflight marker: nothing of this file is left
            raise

    def stop_query(self, query_id: str) -> None:
        """Wait until the server-side query is gone; never purge while its state is unknown."""
        if not query_id:
            return
        try:
            self.ch.execute("KILL QUERY WHERE query_id = {q:String} SYNC", params={"q": query_id},
                            settings={"max_execution_time": 600}, timeout=660)
        except RawBinlogError as exc:
            LOGGER.warning("BINLOG_ROWS_KILL_FAILED query_id=%s error=%s", query_id, str(exc)[:200])
            raise

    def aggregate(self, file_id: str, tag: str, *, only_file: bool = False) -> None:
        """Buffer -> analytics aggregates, once per file (a retry with the same token is skipped).

        ``only_file`` restricts the read to this file's rows when the buffer holds a batch; the aggregates stay per
        file, so a retried batch of a different composition never counts a file twice.
        """
        where = ROW_STORE_FILTER
        if only_file:
            if not re.fullmatch(r"[0-9a-f]{16,128}", file_id):
                raise ValueError("unexpected file id")
            where = f"{ROW_STORE_FILTER} AND _source_part_key = 'raw:{file_id}'"
        for kind, sql in aggregate_statements(self.buffer, where).items():
            self.ch.execute(sql, settings={**AGG_INSERT_SETTINGS, "insert_deduplication_token": f"{kind}:{file_id}",
                                           "log_comment": tag + "-agg"}, timeout=1900)

    def record(self, entry: dict[str, Any], rows: int, source: str, rq_complete: bool) -> None:
        now = time.time()
        self.ch.execute(
            f"INSERT INTO {FILES_TABLE} (instance_id, file_id, host_instance_id, source_file_name, lo_us, hi_us, rows, "
            "source, rq_complete, ingested_at, version) VALUES ({i:String}, {f:String}, {h:String}, {n:String}, "
            "{lo:Int64}, {hi:Int64}, {r:UInt64}, {s:String}, {q:UInt8}, fromUnixTimestamp64Milli({ms:Int64}), {ms:UInt64})",
            params={"i": entry["instance_id"], "f": entry["file_id"], "h": entry["host_instance_id"],
                    "n": entry["source_file_name"], "lo": entry["lo"], "hi": entry["hi"], "r": rows, "s": source,
                    "q": 1 if rq_complete else 0, "ms": int(now * 1000)},
            settings={"max_execution_time": 60}, timeout=80)
