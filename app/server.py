from __future__ import annotations

import argparse
import faulthandler
import gzip
import hashlib
import json
import logging
import logging.handlers
import mimetypes
import os
import signal
import shutil
import sys
import threading
import time
import urllib.parse
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from . import __version__
from .analytics_index import DEFAULT_SQL_ORDER, SQL_ORDERS
from .config import (
    APP_ID,
    APP_NAME,
    APP_VERSION,
    NODE_ID_RE,
    Settings,
    app_root,
    data_root,
    ensure_data_dirs,
    load_general_log_instances,
    load_slow_log_instances,
    load_secondary_instances,
    parse_settings_payload,
    utc_now_text,
)
from .credentials import (
    CloudCredential,
    credential_status,
    delete_credential,
    load_credential,
    save_credential,
)
from .general_log_collector import GeneralLogCollector, GeneralLogConfig
from .live_sessions import MAX_DIRECT_READS, LiveSessions, LiveSessionsError
from .mongo_sessions import MongoNodeBook, is_mongo
from .session_collector import SessionCollector, load_config as load_session_retention
from .session_auto_kill import SessionAutoKill
from .session_service import SessionRequestError, SessionService
from .session_store import SessionStore
from .session_view import parse_thresholds
from .slow_log_collector import DAS_ENDPOINT, DasRpcClient, SlowLogCollector, SlowLogConfig
from .slowlog_impact_service import load_metric_points, query_resource_overlap
from .slowlog_tail import SlowLogTails
from .node_roles import NodeRoleBook
from .window_align import align_binlog_query
from .pod_inventory import PodInventory
from .pod_lookup import attach_pod_detail, inventory_path, name_ips
from .metadata import MetadataStore
from .pipeline import PipelineError, SyncManager
from .sync_lifecycle import CollectorLease
from .sync_watchdog import SyncWatchdog
from .query_tasks import QueryTaskManager
from .rds_api import RdsApiError, RdsRpcClient
from .schema_diff import SchemaDiffError, SchemaDiffService, load_instances
from .direct_sessions import DirectSessionReader
from .direct_mongo_sessions import DirectMongoReader
from .storage import EventStorage
from .tabularis_audit import AuditIngestError, TabularisAuditIngest
from .http_access import load_networks, peer_allowed, validate_event_query
import ipaddress

_LOOPBACK_NETWORKS = (ipaddress.ip_network('127.0.0.0/8'), ipaddress.ip_network('::1/128'))

LOGGER = logging.getLogger(__name__)
_LOCAL_ALLOWED_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
# /api/status is polled every few seconds by every open page, and behind it sit table scans of the metadata database that take a
# minute when the page cache is cold (the morning binlog peak). So the answer is computed by one background thread, callers get the
# last one at once, and a refresh may start again only after a pause of a few times what the last one took.
STATUS_FRESH_SECONDS = 5.0
STATUS_PAUSE_FACTOR = 2.0
STATUS_MAX_PAUSE_SECONDS = 90.0
STATUS_SLOW_SECONDS = 5.0


def _normalize_host(value: str) -> str:
    return value.strip().lower().rstrip(".")


def _allowed_hosts(raw: str | None = None) -> frozenset[str]:
    configured = (
        os.environ.get("RDS_BINLOG_ALLOWED_HOSTS", "") if raw is None else raw
    )
    return frozenset(
        _LOCAL_ALLOWED_HOSTS
        | {
            normalized
            for item in configured.split(",")
            if (normalized := _normalize_host(item))
        }
    )


def _host_allowed(authority: str, allowed_hosts: frozenset[str]) -> bool:
    try:
        hostname = urllib.parse.urlsplit(f"//{authority}").hostname
    except ValueError:
        return False
    return bool(hostname and _normalize_host(hostname) in allowed_hosts)


def _origin_allowed(
    origin: str, allowed_hosts: frozenset[str], server_port: int
) -> bool:
    if not origin:
        return True
    parsed = urllib.parse.urlparse(origin)
    try:
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
    except ValueError:
        return False
    return bool(
        parsed.scheme == "http"
        and parsed.hostname
        and _normalize_host(parsed.hostname) in allowed_hosts
        and port == server_port
    )


def _json_default(value: Any):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def _encode_json(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        default=_json_default,
    ).encode("utf-8")


def _query_value(query: dict[str, list[str]], key: str, default: str = "") -> str:
    values = query.get(key)
    return values[0] if values else default


def _event_query(query: dict[str, list[str]]) -> dict[str, Any]:
    operations = [
        item.strip().upper()
        for value in query.get("operation", [])
        for item in value.split(",")
        if item.strip()
    ]
    result: dict[str, Any] = {
        "keyword": _query_value(query, "keyword"),
        "keyword_mode": _query_value(query, "keywordMode", "AND"),
        # all（默认）/ audit（Tabularis 执行）/ database（除审计外的全部）
        # / slowlog（只看慢日志）/ binlog（只看 binlog 与 general log）
        "source": _query_value(query, "source"),
        # 事务钻取：GTID / XID / transaction_id 精确匹配，供「最长事务」等榜单点开看经过
        "transaction": _query_value(query, "transaction"),
        "fingerprint": _query_value(query, "fingerprint"),
        "instance": _query_value(query, "instance"),
        "database": _query_value(query, "database"),
        "table": _query_value(query, "table"),
        "connection": _query_value(query, "connection"),
        "account": _query_value(query, "account"),
        "status": _query_value(query, "status"),
        "operations": operations,
        "limit": int(_query_value(query, "limit", "100")),
        "offset": int(_query_value(query, "offset", "0")),
    }
    for source, target in (
        ("startEpochUs", "start_epoch_us"),
        ("endEpochUs", "end_epoch_us"),
    ):
        value = _query_value(query, source)
        if value:
            result[target] = int(value)
    validate_event_query(result)
    if result['source'].lower() == 'binlog':
        result['source'] = 'binlog'
        result['indexed_only'] = True
    return result


def _analytics_query(query: dict[str, list[str]]) -> dict[str, Any]:
    """分析请求参数。

    `scan` 控制未覆盖分区的即时扫描兜底数量。它有上界：单次请求不允许把整个
    保留窗口都拉下来扫描，否则会挤占同容器内的同步与查询。
    """

    scan_value = _query_value(query, "scan", "auto")
    node_id = _query_value(query, "nodeId").strip()
    if node_id and not NODE_ID_RE.fullmatch(node_id):
        raise ValueError("Node ID 格式无效")
    result: dict[str, Any] = {
        "source": _query_value(query, "source", "binlog").strip().lower(),
        "instance": _query_value(query, "instance"),
        "node_id": node_id,
        "database": _query_value(query, "database"),
        "table": _query_value(query, "table"),
        "connection": _query_value(query, "connection"),
        "account": _query_value(query, "account"),
        "status": _query_value(query, "status"),
        "operation": _query_value(query, "operation").upper(),
        "limit": int(_query_value(query, "limit", "50")),
        # auto（默认）= 由服务端按缺口大小自行决定即时补建数量；
        # 显式数字仅保留给 API 调用方兼容。
        "scan_limit": -1 if scan_value == "auto" else int(scan_value),
        "order": _query_value(query, "order", DEFAULT_SQL_ORDER),
    }
    if result["order"] not in SQL_ORDERS:
        raise ValueError("order 取值不受支持")
    if result["source"] not in {"", "binlog", "database", "slowlog"}:
        raise ValueError("source 取值不受支持")
    if not 1 <= result["limit"] <= 500:
        raise ValueError("limit 必须在 1 到 500 之间")
    if not -1 <= result["scan_limit"] <= 32:
        raise ValueError("scan 必须是 auto 或 0 到 32 之间")
    for source, target in (
        ("startEpochUs", "start_epoch_us"),
        ("endEpochUs", "end_epoch_us"),
    ):
        value = _query_value(query, source)
        if value:
            result[target] = int(value)
    return result


def _event_query_payload(payload: dict[str, Any]) -> dict[str, Any]:
    operations_value = payload.get("operations", payload.get("operation", []))
    if isinstance(operations_value, str):
        operations = [
            item.strip().upper()
            for item in operations_value.split(",")
            if item.strip()
        ]
    elif isinstance(operations_value, list):
        operations = [
            str(item).strip().upper()
            for item in operations_value
            if str(item).strip()
        ]
    else:
        raise ValueError("operations 必须是字符串或数组")
    result: dict[str, Any] = {
        "keyword": str(payload.get("keyword") or "").strip(),
        "keyword_mode": str(
            payload.get("keyword_mode", payload.get("keywordMode", "AND"))
            or "AND"
        ).upper(),
        "source": str(payload.get("source") or "").strip(),
        "transaction": str(payload.get("transaction") or "").strip(),
        "fingerprint": str(payload.get("fingerprint") or "").strip(),
        "instance": str(payload.get("instance") or "").strip(),
        "database": str(payload.get("database") or "").strip(),
        "table": str(payload.get("table") or "").strip(),
        "connection": str(payload.get("connection") or "").strip(),
        "account": str(payload.get("account") or "").strip(),
        "status": str(payload.get("status") or "").strip(),
        "operations": operations,
        "limit": int(payload.get("limit") or 100),
        "offset": int(payload.get("offset") or 0),
    }
    if result["keyword_mode"] not in {"AND", "OR"}:
        raise ValueError("keywordMode 只能是 AND 或 OR")
    for source, target in (
        ("startEpochUs", "start_epoch_us"),
        ("start_epoch_us", "start_epoch_us"),
        ("endEpochUs", "end_epoch_us"),
        ("end_epoch_us", "end_epoch_us"),
    ):
        value = payload.get(source)
        if value not in {None, ""}:
            result[target] = int(value)
    if not 1 <= result["limit"] <= 1000:
        raise ValueError("limit 必须在 1 到 1000 之间")
    if not 0 <= result["offset"] <= 100_000:
        raise ValueError("offset 必须在 0 到 100000 之间")
    validate_event_query(result)
    binlog_only = result['source'].lower() == 'binlog'
    indexed_only = payload.get('indexedOnly', payload.get('indexed_only', binlog_only))
    if not isinstance(indexed_only, bool):
        raise ValueError('indexedOnly 必须是布尔值')
    if binlog_only and not indexed_only:
        raise ValueError('Binlog 查询只允许完整已索引区间，不允许退回原档扫描')
    if binlog_only:
        result['source'] = 'binlog'
    result['indexed_only'] = indexed_only
    exact_value = payload.get("exact")
    if exact_value is not None:
        if not isinstance(exact_value, dict):
            raise ValueError("exact 必须是对象")
        kind = str(exact_value.get("kind") or "").strip().upper()
        value = exact_value.get("value")
        fallback = str(exact_value.get("fallback") or "error").strip().lower()
        if kind != "PRIMARY_KEY":
            raise ValueError("exact.kind 目前只支持 PRIMARY_KEY")
        if value is None or (isinstance(value, str) and not value.strip()):
            raise ValueError("exact.value 不能为空")
        if fallback not in {"scan", "error"}:
            raise ValueError("exact.fallback 只能是 scan 或 error")
        if not result["database"] or not result["table"]:
            raise ValueError("主键精确查询必须指定完整数据库名和表名")
        if result["keyword"]:
            raise ValueError("主键精确查询不能同时使用关键词")
        result["exact"] = {
            "kind": kind,
            "value": value.strip() if isinstance(value, str) else value,
            "fallback": fallback,
        }
    return result


class Application:
    def __init__(self, root: Path | None = None):
        self.data_dir = root or data_root()
        self.paths = ensure_data_dirs(self.data_dir)
        self.metadata = MetadataStore(
            self.data_dir / "metadata.sqlite3",
            run_migrations=False,
        )
        # Do not leak a root file handler when the explicit metadata migration
        # has not run yet.  The supervisor still reports that startup error on
        # stderr; the rotating application log begins after schema validation.
        self._configure_logging()
        self.storage = EventStorage(self.metadata, self.data_dir)
        # The status page is backed by a last-good snapshot. Build it off the
        # startup critical path so transient SQLite or disk contention cannot
        # delay either service readiness or the first /api/storage request.
        self.storage.start_storage_stats_snapshot_refresh()
        self._storage_response: tuple[Any, bytes] | None = None
        client_factory = None
        credential_loader = load_credential
        if os.environ.get("RDS_BINLOG_TEST_MODE") == "1":
            manifest = os.environ.get("RDS_BINLOG_MOCK_MANIFEST", "").strip()
            if manifest:
                from .mock_api import ManifestRdsClient

                client_factory = lambda _settings, _credential: ManifestRdsClient(
                    Path(manifest)
                )
                credential_loader = lambda _target: CloudCredential("test-ak", "test-secret")
        self.sync = SyncManager(
            self.metadata,
            self.storage,
            client_factory=client_factory,
            credential_loader=credential_loader,
        )
        self.queries = QueryTaskManager(
            self.metadata,
            self.storage,
            settings_loader=self.metadata.load_settings,
            archive_loader=self.sync.archive_for_settings,
        )
        self.audit_ingest = TabularisAuditIngest(
            self.metadata,
            self.storage,
            archiver=self.sync,
        )
        if os.environ.get('RDS_BINLOG_TEST_MODE') != '1':
            self.audit_ingest.start()
        self.secondary_syncs: list[SyncManager] = self._start_secondary_syncs(
            client_factory, credential_loader
        )
        # A stalled collector job is stopped and a stuck process restarted (sync_watchdog).
        self.sync_watchdog: SyncWatchdog | None = None
        if os.environ.get("RDS_BINLOG_TEST_MODE") != "1":
            self.sync_watchdog = SyncWatchdog(lambda: [self.sync, *self.secondary_syncs], self.data_dir / "logs")
            self.sync_watchdog.start()
        self._binlog_health_cache: dict[str, tuple[float, Any]] = {}
        self._binlog_health_lock = threading.Lock()
        self.general_logs = self._start_general_log_collectors()
        # 兼容既有调用与状态字段：第一个采集器仍作为 general_log 暴露。
        self.general_log = self.general_logs[0]
        self.slow_logs = self._start_slow_log_collectors(credential_loader)
        # The newest slow statements, read straight from DAS every 20 s and merged into the rise analysis (``slowlog_tail``).
        self.slow_tails = SlowLogTails(self.slow_logs)
        if os.environ.get("RDS_BINLOG_TEST_MODE") != "1":
            self.slow_tails.start()
        # Primary / secondary label of each collected node. Refreshed off the request path (the server is multi-threaded
        # and the page polls /api/status); skipped in the mock-API test mode, which has no cloud to ask.
        self.node_roles = NodeRoleBook(
            self.metadata.load_settings, credential_loader,
            lambda: [item.config.instance_id for item in self.slow_logs if item.config.instance_id],
            RdsRpcClient,
        )
        if os.environ.get("RDS_BINLOG_TEST_MODE") != "1":
            self.node_roles.start()
        # Client IP → Pod / ECS name for the pages, from a once-a-minute ACK + ECS listing (pod_inventory).
        self.pod_inventory = PodInventory(self.metadata.load_settings, credential_loader, inventory_path(self.data_dir))
        if os.environ.get("RDS_BINLOG_TEST_MODE") != "1":
            self.pod_inventory.start()

        def das_client(instance_id: str) -> DasRpcClient:
            """DAS client for one request, same identity as the slow-log collectors; built only when someone asks."""
            base = self.metadata.load_settings()
            credential = credential_loader(base.credential_target)
            if credential is None:
                raise RuntimeError(f"读不到凭据: target={base.credential_target}")
            return DasRpcClient(replace(base, db_instance_id=instance_id, endpoint=DAS_ENDPOINT), credential, timeout=20)

        # Sessions are read from the database itself where data/session-direct.json switches that on (the read-only account of schema-instances.json),
        # and from DAS otherwise or when a direct read cannot be trusted.
        self.direct_sessions = DirectSessionReader(self.data_dir, instances=load_instances, roles=lambda instance: self.node_roles.lookup(instance))
        # MongoDB members are read by their own reader ($currentOp with the collector's read-only identity); the lambdas run later,
        # when self.mongo and self.mongo_nodes exist.
        self.direct_sessions.attach_mongo(DirectMongoReader(self.data_dir, entries=lambda: self.mongo.entries,
                                                            roles=lambda instance: self.mongo_nodes.lookup(instance), config=self.direct_sessions.config))
        self.live_sessions = LiveSessions(das_client, direct=self.direct_sessions)
        from .mongo_collector import DdsClient
        from .mongo_service import MongoService
        self.mongo = MongoService(self.data_dir, self.metadata.load_settings, self.sync.archive_for_settings)
        from .starrocks_service import StarRocksService
        from .collector_health import UnavailableEngine
        try:
            self.starrocks = StarRocksService(self.data_dir, self.metadata.load_settings, credential_loader)
        except Exception:
            LOGGER.exception('Optional StarRocks initialization failed')
            self.starrocks = UnavailableEngine('starrocks')
        from .redis_service import RedisService
        from .redis_context import WorkloadReader
        try:
            self.redis = RedisService(self.data_dir, self.metadata.load_settings, credential_loader, context_reader=WorkloadReader(self.pod_inventory))
        except Exception:
            LOGGER.exception('Optional Redis initialization failed')
            self.redis = UnavailableEngine('redis')
        if os.environ.get("RDS_BINLOG_TEST_MODE") != "1":
            self.redis.start()
        # Members of the MongoDB instances configured for Mongo analytics (role id, role, VPC address), for session management.
        self.mongo_nodes = MongoNodeBook(self.metadata.load_settings, credential_loader, lambda: self.mongo.entries, DdsClient)
        if os.environ.get("RDS_BINLOG_TEST_MODE") != "1":
            self.mongo_nodes.start()
        # Session management: the page reads through live_sessions; the retention loop keeps abnormal sessions for a week.
        self.session_store = SessionStore(self.data_dir / "session-history.sqlite3")
        registered_nodes = lambda: [(item.config.instance_id, item.config.node_id) for item in self.slow_logs if item.config.node_id] + self.mongo_nodes.pairs()  # noqa: E731
        node_roles = lambda instance: self.mongo_nodes.lookup(instance) if is_mongo(instance) else self.node_roles.lookup(instance)  # noqa: E731
        self.session_auto_kill = SessionAutoKill(self.data_dir, self.direct_sessions, self.session_store, roles=node_roles)
        self.session_collector = SessionCollector(
            self.live_sessions, self.session_store, config_loader=lambda: load_session_retention(self.data_dir), nodes=registered_nodes,
            default_instances=lambda: [self.metadata.load_settings().db_instance_id] + [item["instanceId"] for item in self.mongo.entries if item.get("enabled")],
            action_status=self.session_auto_kill.status,
        )
        self.sessions = SessionService(self.live_sessions, self.session_store, self.session_collector, nodes=registered_nodes,
                                       roles=node_roles, mongo_instances=self.mongo_nodes.instances)
        if os.environ.get("RDS_BINLOG_TEST_MODE") != "1":
            self.session_collector.start()
            self.session_auto_kill.start(registered_nodes)
        try:
            self.schema_diff = SchemaDiffService(name_resolver=self._rds_instance_name)
        except SchemaDiffError as exc:
            LOGGER.warning("结构对比配置无效，该功能已禁用：%s", exc)
            self.schema_diff = SchemaDiffService([])
        self.httpd: ThreadingHTTPServer | None = None
        self._init_status_cache()
        if os.environ.get("RDS_BINLOG_TEST_MODE") != "1":
            self._start_status_refresh()  # warm the answer so the first page does not wait for it

    def _live_status_sections(self) -> dict[str, Any]:
        """The parts of the status that cost nothing to compute: collector and live-tail state, always read at request time."""
        return {
            'sync': self.sync.status() if getattr(self, 'sync', None) is not None else {},
            'secondarySyncs': [{'instanceId': m.scope_instance_id, 'label': m.display_name, 'sync': m.status()} for m in getattr(self, 'secondary_syncs', [])],
            'auditIngest': self.audit_ingest.status() if getattr(self, 'audit_ingest', None) is not None else {},
            'nodeRoleHealth': self.node_roles.status() if getattr(self,'node_roles',None) is not None else {},
            "redis": self.redis.status() if getattr(self, "redis", None) is not None else {},
            "generalLog": (self.general_log.status() if getattr(self, "general_log", None) is not None else {}),
            "generalLogs": [item.status() for item in getattr(self, "general_logs", [])],
            "slowLogs": [self._slow_log_status(item) for item in getattr(self, "slow_logs", [])],
            "slowTail": getattr(self, "slow_tails", None).status() if getattr(self, "slow_tails", None) is not None else [],
        }

    def _init_status_cache(self) -> None:
        self._status_lock = threading.Lock()
        self._status_cached: tuple[float, dict[str, Any]] | None = None
        self._status_flight: threading.Event | None = None
        self._status_next_refresh = 0.0

    def _start_status_refresh(self) -> threading.Event:
        """Start the one background computation of the status (the caller holds ``_status_lock``)."""
        flight = self._status_flight = threading.Event()
        threading.Thread(target=self._refresh_status, args=(flight,), name="status-refresh", daemon=True).start()
        return flight

    def _refresh_status(self, flight: threading.Event) -> None:
        started = time.monotonic()
        try:
            payload: dict[str, Any] | None = self.public_status()
        except Exception:  # noqa: BLE001 - a failing refresh must not take the previous answer away
            LOGGER.exception("status refresh failed; the previous answer, if any, stays")
            payload = None
        took = time.monotonic() - started
        with self._status_lock:
            if payload is not None:
                self._status_cached = (time.monotonic(), payload)
            self._status_next_refresh = time.monotonic() + min(STATUS_MAX_PAUSE_SECONDS, max(STATUS_FRESH_SECONDS, took * STATUS_PAUSE_FACTOR))
            self._status_flight = None
        if took > STATUS_SLOW_SECONDS:
            LOGGER.warning("status refresh was slow: %.1fs; pages keep the previous answer meanwhile", took)
        flight.set()

    def storage_response(self) -> bytes:
        """The /api/storage body, encoded once per published storage snapshot.

        The slow-log indexer and ingester probe this endpoint as their serving canary, together about once a second
        (10-30); deep-copying and encoding the ~290 KB snapshot for each probe was ~11 ms of the service's CPU.
        """
        settings = self.metadata.load_settings()
        token = self.storage.storage_stats_token(settings.retention_days)
        key = (token, int(settings.retention_days), settings.oss_retention_days, bool(settings.oss_enabled))
        cached = self._storage_response
        if token is not None and cached is not None and cached[0] == key:
            return cached[1]
        body = _encode_json(
            {
                "ok": True,
                "data": {
                    **self.storage.stats(settings.retention_days),
                    "oss_retention_days": settings.oss_retention_days,
                    "oss_enabled": settings.oss_enabled,
                },
            }
        )
        if token is not None:
            # Keyed by the token read before stats(): a refresh in between costs one more encoding, never a stale body.
            self._storage_response = (key, body)
        return body

    def status_snapshot(self) -> dict[str, Any]:
        """The /api/status answer: the last computed one at once, refreshed in the background (``statusAgeSeconds`` says how old).

        Only the very first request after a start has to wait, for the one computation that is running.
        """
        now = time.monotonic()
        with self._status_lock:
            cached = self._status_cached
            if cached is not None and now - cached[0] < STATUS_FRESH_SECONDS:
                return self._with_live_sections(cached, now)
            flight = self._status_flight
            if flight is None and (cached is None or now >= self._status_next_refresh):
                flight = self._start_status_refresh()
            if cached is not None:
                return self._with_live_sections(cached, now)
        flight.wait()
        with self._status_lock:
            cached = self._status_cached
        if cached is None:
            raise RuntimeError("状态暂时无法计算，原因见服务日志")
        return self._with_live_sections(cached, time.monotonic())

    def _with_live_sections(self, cached: tuple[float, dict[str, Any]], now: float) -> dict[str, Any]:
        return {**cached[1], **self._live_status_sections(), "statusAgeSeconds": round(now - cached[0], 1)}

    def binlog_guard(self, manager: SyncManager) -> dict[str, Any]:
        """``SyncManager.binlog_guard`` of one collector, cached 30 s (monitors poll the health endpoint)."""
        key = "guard:" + manager._job_scope()
        with self._binlog_health_lock:
            cached = self._binlog_health_cache.get(key)
            if cached and time.monotonic() - cached[0] < 30:
                return cached[1]
        try:
            value = manager.binlog_guard()
        except Exception as exc:  # noqa: BLE001 - a broken check is reported, not hidden
            LOGGER.warning("Binlog guard failed: %s", exc)
            value = {"ok": False, "state": "check_failed", "message": f"采集积压检查失败：{exc}", "issues": ["check_failed"]}
        with self._binlog_health_lock:
            self._binlog_health_cache[key] = (time.monotonic(), value)
        return value

    def rows_ingest_health(self, guards: list[dict[str, Any]], instances: list[str]) -> dict[str, Any]:
        """Row store behind the collector: newest ingested file end vs newest collected file end per instance.

        Raw originals stay in object storage 60 days, so this is about query visibility, not data loss; the worker's
        status file also lists files that keep failing (``stuckFiles``) and pauses.
        """
        with self._binlog_health_lock:
            cached = self._binlog_health_cache.get("rows")
            if cached and time.monotonic() - cached[0] < 60:
                return cached[1]
        rows = getattr(self.storage, "binlog_rows", None)
        result: dict[str, Any] = {"ok": True, "state": "ok", "message": "按表存储入库正常", "instances": {}}
        if rows is None:
            result.update(state="disabled", message="按表存储未启用")
            return result
        from .binlog_rows_worker import STATUS_NAME
        from .maintenance_status import read_json_status
        worker = read_json_status(self.storage.paths["index"] / STATUS_NAME)
        issues: list[str] = []
        try:
            text = rows.ch.execute(
                "SELECT instance_id, max(hi_us) FROM insight.binlog_rows_files_v1 GROUP BY instance_id FORMAT TSV",
                settings={"max_execution_time": 20}, timeout=30)
            ingested = {line.split("\t")[0]: int(line.split("\t")[1]) for line in text.splitlines() if "\t" in line}
        except Exception as exc:  # noqa: BLE001
            ingested = None
            issues.append(f"无法读取入库清单：{exc}")
        for instance, guard in zip(instances, guards):
            newest = str(guard.get("newestCollectedEnd") or "")
            if ingested is None:
                continue
            if newest and instance not in ingested:
                issues.append(f'{instance} 尚无按表入库记录，不能判为健康')
                result['instances'][instance] = {'state': 'not_ingested', 'behindSeconds': None}
                continue
            if not newest:
                continue
            try:
                collected_us = int(datetime.fromisoformat(newest.replace("Z", "+00:00")).timestamp() * 1_000_000)
            except ValueError:
                continue
            behind = max(collected_us - ingested.get(instance, 0), 0) / 1e6
            result["instances"][instance] = {"behindSeconds": round(behind, 1)}
            if behind > 3600:
                issues.append(f"{instance} 按表存储落后采集 {behind / 60:.0f} 分钟")
        stuck = worker.get("stuckFiles") or []
        if stuck:
            issues.append(f"按表存储有 {len(stuck)} 个文件反复失败")
        updated = [lane.get("updatedAt") for lane in (worker.get("lanes") or {}).values() if lane.get("updatedAt")]
        if not updated:
            issues.append('按表写入进程没有可用状态时间')
        if updated:
            newest_update = max(updated)
            try:
                observed = datetime.fromisoformat(newest_update.replace('Z', '+00:00'))
                if observed.tzinfo is None:
                    raise ValueError('timezone missing')
                age = (datetime.now(UTC) - observed).total_seconds()
            except (ValueError, TypeError):
                age = None
                issues.append('按表写入进程状态时间无效或缺少时区')
            if age is not None and age > 900:
                issues.append(f"按表存储写入进程 {age / 60:.0f} 分钟没有更新状态")
        result["stuckFiles"] = stuck[:20]
        if issues:
            result.update(ok=False, state="rows_behind", message="；".join(issues))
        with self._binlog_health_lock:
            self._binlog_health_cache["rows"] = (time.monotonic(), result)
        return result

    def _start_secondary_syncs(
        self,
        client_factory: Any,
        credential_loader: Any,
    ) -> list[SyncManager]:
        """为 data/binlog-instances.json 里的每个附加实例起一个同步器。

        配置文件不存在时返回空列表，运行形态与单实例时期完全一致。附加实例的
        Settings 每次现算(继承当前主设置)，这样在服务设置页改了 OSS 或凭据后，
        附加实例会跟着变，不需要在两个地方各配一遍。
        """

        try:
            configured = load_secondary_instances(self.data_dir)
        except Exception as exc:  # noqa: BLE001 - 附加配置异常不能挡住主实例启动
            LOGGER.warning("附加 binlog 实例配置读取失败，已忽略：%s", exc)
            return []
        if not configured:
            return []
        primary_id = str(self.metadata.load_settings().db_instance_id or "").strip()
        managers: list[SyncManager] = []
        for item in configured:
            if item.instance_id == primary_id:
                LOGGER.warning(
                    "附加实例 %s 与主实例相同，已跳过", item.instance_id
                )
                continue
            try:
                item.resolve(self.metadata.load_settings())
            except ValueError as exc:
                LOGGER.warning("附加实例 %s 配置无效：%s", item.instance_id, exc)
                continue
            managers.append(
                SyncManager(
                    self.metadata,
                    self.storage,
                    client_factory=client_factory,
                    credential_loader=credential_loader,
                    settings_loader=(
                        lambda entry=item: entry.resolve(
                            self.metadata.load_settings()
                        )
                    ),
                    role="secondary",
                    retention_owner=self.sync,
                    scope_instance_id=item.instance_id,
                    display_name=item.display_name(),
                )
            )
            LOGGER.info(
                "附加 binlog 实例已启用：%s(%s)",
                item.display_name(),
                item.instance_id,
            )
        return managers

    def _start_general_log_collectors(self) -> list[GeneralLogCollector]:
        """起 general log 采集器：环境变量那一份 + JSON 里配置的其余实例。

        JSON 文件不存在时只有环境变量那一个，与本功能上线前一致。任一实例配置
        坏掉只跳过它自己，不影响其他实例。
        """

        collectors = [
            GeneralLogCollector(self.metadata, self.storage, archiver=self.sync)
        ]
        try:
            extra = load_general_log_instances(self.data_dir)
        except Exception as exc:  # noqa: BLE001
            LOGGER.warning("general log 多实例配置读取失败，已忽略：%s", exc)
            extra = []
        env_instance = collectors[0].config.instance_id
        for item in extra:
            instance_id = str(item.get("instanceId") or "")
            if instance_id == env_instance:
                LOGGER.warning(
                    "general log 实例 %s 已由环境变量配置，JSON 中的同名项已跳过",
                    instance_id,
                )
                continue
            try:
                config = GeneralLogConfig(item)
            except (TypeError, ValueError) as exc:
                LOGGER.warning("general log 实例 %s 配置无效：%s", instance_id, exc)
                continue
            collectors.append(
                GeneralLogCollector(
                    self.metadata, self.storage, config=config, archiver=self.sync
                )
            )
            LOGGER.info(
                "general log 实例已登记：%s enabled=%s 采样上限=%s 分钟",
                instance_id,
                config.enabled,
                config.sample_max_minutes or "无",
            )
        for collector in collectors:
            collector.start()
        return collectors

    def _start_slow_log_collectors(
        self, credential_loader: Any
    ) -> list[SlowLogCollector]:
        """按 data/slow-log-instances.json 起慢日志采集器。

        文件不存在时返回空列表，与本功能上线前完全一致；任一实例配置坏掉只跳过
        它自己。凭据复用 binlog 同步的 AccessKey，配置文件里不含密码。
        """

        try:
            configured = load_slow_log_instances(self.data_dir)
        except Exception as exc:  # noqa: BLE001 - 附加配置异常不能挡住主实例启动
            LOGGER.warning("慢日志实例配置读取失败，已忽略：%s", exc)
            return []
        collectors: list[SlowLogCollector] = []
        for entry in configured:
            instance_id = str(entry.get("instanceId") or "")
            try:
                config = SlowLogConfig(entry)
            except (TypeError, ValueError) as exc:
                LOGGER.warning("慢日志实例 %s 配置无效：%s", instance_id, exc)
                continue
            collector = SlowLogCollector(
                self.metadata,
                self.storage,
                config=config,
                credential_loader=credential_loader,
                archiver=self.sync,
            )
            collectors.append(collector)
            LOGGER.info(
                "慢日志实例已登记：%s node=%s enabled=%s poll=%ss lag=%ss",
                instance_id,
                config.node_id or "(默认)",
                config.enabled,
                config.poll_seconds,
                config.lag_seconds,
            )
        # Spread the nodes over one poll interval. Started together they kept polling together, every node holding its
        # window at the same moment (2026-10-22: a stack dump of the service caught all of them inside one DAS call).
        for index, collector in enumerate(collectors):
            collector.start(delay_seconds=collector.config.poll_seconds * index / len(collectors))
        return collectors

    def secondary_sync(self, instance_id: str) -> SyncManager | None:
        target = str(instance_id or "").strip()
        for manager in self.secondary_syncs:
            if manager.scope_instance_id == target:
                return manager
        return None

    def _rds_instance_name(self, instance_id: str) -> str | None:
        """取 RDS 控制台里的实例名称(DBInstanceDescription)作为界面显示名。

        取不到时返回 None，由 SchemaDiffService 回退到配置里的名字。
        """
        cache = getattr(self, '_instance_name_cache', {})
        hit = cache.get(instance_id)
        if hit and time.monotonic() < hit[0]:
            return hit[1]
        settings = self.metadata.load_settings()
        credential = load_credential(settings.credential_target)
        if credential is None:
            return None
        payload = RdsRpcClient(settings, credential, timeout=15).call(
            "DescribeDBInstanceAttribute", {"DBInstanceId": instance_id}
        )
        items = payload.get("Items", {}).get("DBInstanceAttribute", [])
        if isinstance(items, dict):
            items = [items]
        if not items:
            return None
        name = str(items[0].get('DBInstanceDescription') or '').strip() or None
        cache[instance_id] = (time.monotonic()+300, name)
        self._instance_name_cache = cache
        return name

    def _configure_logging(self) -> None:
        log_path = self.paths["logs"] / "app.log"
        handler = logging.handlers.RotatingFileHandler(
            log_path,
            maxBytes=20 * 1024 * 1024,
            backupCount=5,
            encoding="utf-8",
        )
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
        )
        root = logging.getLogger()
        root.setLevel(logging.INFO)
        already_configured = any(
            isinstance(item, logging.handlers.RotatingFileHandler)
            and getattr(item, "baseFilename", "") == str(log_path.resolve())
            for item in root.handlers
        )
        if already_configured:
            handler.close()
        else:
            root.addHandler(handler)

    def _slow_log_status(self, collector: SlowLogCollector) -> dict[str, Any]:
        """Collector status plus the node's current role (empty until the first role refresh, or off cluster edition)."""
        status = collector.status()
        known = self.node_roles.lookup(status.get("instanceId") or "").get(status.get("nodeId") or "") or {}
        return {**status, "role": known.get("role", ""), "zone": known.get("zone", "")}

    def public_status(self) -> dict[str, Any]:
        settings = self.metadata.load_settings()
        stats = self.metadata.storage_metadata_stats()
        sync_status = self.sync.status()
        raw_status = sync_status.get('rawBinlog') or {}
        raw_end = raw_status.get('latest_file_end_utc')
        # Downloaded raw-file time is not the latest queryable event time.
        index_stats = sync_status.get("index") or {}
        catalog_stats = index_stats.get("catalog") or {}
        part_count = int(stats.get("part_count") or 0)
        indexed_parts = int(
            index_stats.get("part_count")
            or index_stats.get("indexedParts")
            or 0
        )
        structural_indexed_parts = int(
            index_stats.get("structural_part_count") or indexed_parts
        )
        cataloged_parts = int(
            catalog_stats.get("catalogedParts")
            or catalog_stats.get("cataloged_parts")
            or 0
        )
        local_body_bytes = int(index_stats.get("localBodyBytes") or 0)
        from .instance_registry import instance_registry
        known = self.metadata.known_instances() if callable(getattr(self.metadata, 'known_instances', None)) else []
        registry = instance_registry(known, getattr(getattr(self, 'starrocks', None), 'entries', []))
        return {
            "app": APP_ID,
            "name": APP_NAME,
            "instanceRegistry": registry,
            "version": APP_VERSION,
            "timeUtc": utc_now_text(),
            "sync": sync_status,
            "credential": credential_status(settings.credential_target),
            "auditIngest": self.audit_ingest.status() if getattr(self, 'audit_ingest', None) is not None else {},
            "summary": {
                "rawDownloadedThroughUtc": raw_end,
                "eventCount": stats.get("event_count", 0),
                "parquetBytes": stats.get("parquet_bytes", 0),
                "localParquetBytes": local_body_bytes,
                "ossArchivedBytes": stats.get("archived_bytes", 0),
                "oldestEpochUs": stats.get("oldest_epoch_us"),
                "latestEpochUs": stats.get("latest_epoch_us"),
                "partCount": stats.get("part_count", 0),
                "retentionDays": settings.retention_days,
                "localBodyBytes": local_body_bytes,
                "indexBytes": index_stats.get("size_bytes", 0),
                "indexedParts": indexed_parts,
                "structuralIndexedParts": structural_indexed_parts,
                "indexBlocks": index_stats.get("block_count", 0),
                "indexCoverage": (
                    indexed_parts / part_count
                    if part_count and indexed_parts <= part_count
                    else None
                ),
                "structuralIndexCoverage": (
                    structural_indexed_parts / part_count
                    if part_count and structural_indexed_parts <= part_count
                    else None
                ),
                "coverageIssues": (['no_parts'] if not part_count else [name + '_count_exceeds_parts' for name, count in [('index', indexed_parts), ('structural', structural_indexed_parts), ('catalog', cataloged_parts)] if count > part_count]),
                "catalogedParts": cataloged_parts,
                "catalogCoverage": (
                    cataloged_parts / part_count
                    if part_count and cataloged_parts <= part_count
                    else None
                ),
                "ossRetentionDays": settings.oss_retention_days,
            },
            "generalLog": (
                self.general_log.status()
                if getattr(self, "general_log", None) is not None
                else {}
            ),
            "generalLogs": [
                item.status() for item in getattr(self, "general_logs", [])
            ],
            "slowLogs": [self._slow_log_status(item) for item in getattr(self, "slow_logs", [])],
            "slowTail": getattr(self, "slow_tails", None).status() if getattr(self, "slow_tails", None) is not None else [],
            "instances": [item['id'] for item in registry],
            "configured": bool(settings.db_instance_id),
            "primaryInstance": {"instanceId": settings.db_instance_id},
            "secondarySyncs": [
                {
                    "instanceId": manager.scope_instance_id,
                    "label": manager.display_name,
                    "sync": manager.status(),
                }
                for manager in getattr(self, "secondary_syncs", [])
            ],
        }

    def stop(self) -> None:
        if getattr(self, 'audit_ingest', None) is not None:
            self.audit_ingest.shutdown()
        if getattr(self, 'sync_watchdog', None) is not None:
            self.sync_watchdog.stop()
        for collector in getattr(self, 'slow_logs', []):
            collector.shutdown()
        if getattr(self, 'redis', None) is not None:
            self.redis.stop()
        if getattr(self, 'slow_tails', None) is not None:
            self.slow_tails.shutdown()
        if getattr(self, 'node_roles', None) is not None:
            self.node_roles.shutdown()
        if getattr(self, 'pod_inventory', None) is not None:
            self.pod_inventory.shutdown()
        if getattr(self, 'session_auto_kill', None) is not None:
            self.session_auto_kill.shutdown()
        if getattr(self, 'session_collector', None) is not None:
            self.session_collector.shutdown()
        if getattr(self, 'mongo_nodes', None) is not None:
            self.mongo_nodes.shutdown()
        if getattr(self, 'mongo', None) is not None:
            self.mongo.shutdown()
        for collector in self.general_logs:
            collector.shutdown()
        self.queries.shutdown()
        for manager in self.secondary_syncs:
            manager.shutdown()
        self.sync.shutdown()
        if self.httpd:
            threading.Thread(target=self.httpd.shutdown, daemon=True).start()


class AppHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address: tuple[str, int], application: Application):
        self.application = application
        self.allowed_hosts = _allowed_hosts()
        self.trusted_networks = load_networks(getattr(application, 'data_dir', data_root()))
        self._request_slots = threading.BoundedSemaphore(32)
        self.analysis_slots = threading.BoundedSemaphore(2)
        # A visible MySQL watch reads one registered node per request. Keep it out of the heavy analysis queue,
        # with the same upper bound as the existing direct-read fanout. Bulk requests keep the original admission.
        self.session_node_slots = threading.BoundedSemaphore(MAX_DIRECT_READS)
        super().__init__(address, RequestHandler)

    def get_request(self):
        request, address = super().get_request()
        request.settimeout(15)
        return request, address

    def process_request(self, request, client_address):
        if not self._request_slots.acquire(blocking=False):
            try:
                request.sendall(b'HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\nRetry-After: 5\r\n\r\n')
            finally:
                self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._request_slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._request_slots.release()


class RequestHandler(BaseHTTPRequestHandler):
    server_version = "RDSBinlogInsight/1.0"

    @property
    def app(self) -> Application:
        return self.server.application  # type: ignore[attr-defined]

    def log_message(self, format: str, *args: Any) -> None:
        # Liveness must not depend on Docker's log delivery path.  Under host
        # I/O saturation a blocking stdout logger can otherwise hold Python's
        # logging lock long enough for every supervisor probe to time out.
        if str(getattr(self, "path", "")).partition("?")[0] == "/healthz":
            return
        LOGGER.info('%s %s %s', self.address_string(), getattr(self, 'command', ''),
                    str(getattr(self, 'path', '')).partition('?')[0])

    def _require_access(self) -> bool:
        if peer_allowed(self.client_address[0], getattr(self.server, 'trusted_networks', _LOOPBACK_NETWORKS)):
            return True
        self.close_connection = True
        self._error(403, 'PRIVATE_ACCESS_REQUIRED', '公网匿名接口已关闭；请使用受控内网或 SSH 转发入口')
        return False

    def _valid_host(self) -> bool:
        return _host_allowed(
            self.headers.get("Host", ""),
            self.server.allowed_hosts,  # type: ignore[attr-defined]
        )

    def _valid_origin(self) -> bool:
        return _origin_allowed(
            self.headers.get("Origin", ""),
            self.server.allowed_hosts,  # type: ignore[attr-defined]
            int(self.server.server_address[1]),  # type: ignore[attr-defined]
        )

    def _security_headers(self) -> None:
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'self'; script-src 'self'; style-src 'self'; "
            "img-src 'self' data:; connect-src 'self'; object-src 'none'; "
            "base-uri 'none'; frame-ancestors 'none'",
        )
        static = urllib.parse.urlsplit(getattr(self,'path','')).path.startswith('/assets/')
        self.send_header('Cache-Control', 'private, no-cache' if static else 'no-store')

    def _json(self, value: Any, status: int = 200) -> None:
        self._json_body(_encode_json(value), status)

    def _json_body(self, body: bytes, status: int = 200) -> None:
        compressed = len(body) >= 2048 and 'gzip' in [p.strip().lower() for p in self.headers.get('Accept-Encoding', '').split(',')]
        if compressed:
            body = gzip.compress(body, compresslevel=1, mtime=0)
        self.send_response(status)
        self.send_header('Vary', 'Accept-Encoding')
        if compressed:
            self.send_header('Content-Encoding', 'gzip')
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self._security_headers()
        self.end_headers()
        self.wfile.write(body)

    def _ddl_lookup(self, instance: str, start_us: int, end_us: int) -> list[dict[str, Any]]:
        """DDL the binlog row store holds for an instance between two instants (replication-lag origin); none without the store."""
        rows = getattr(self.app.storage, "binlog_rows", None)
        return rows.ddl_events(instance, start_us, end_us) if rows is not None else []

    def _write_hotspots(self, instance: str, start_us: int, end_us: int) -> dict[str, Any] | None:
        """The busiest tables the binlog row store holds for an instance between two instants (what the primary wrote while a replica lagged)."""
        rows = getattr(self.app.storage, "binlog_rows", None)
        if rows is None:
            LOGGER.warning("slowlog_resource_query write hotspots unavailable: the binlog row store is not configured")
            return None
        return rows.write_hotspots(instance, start_us, end_us)

    def _binlog_coverage(self, instance: str, start_us: int, end_us: int) -> dict[str, Any] | None:
        """How much of a window the binlog row store holds (shown next to the rise ranking); none without the store."""
        rows = getattr(self.app.storage, "binlog_rows", None)
        return rows.coverage(instance, start_us, end_us) if rows is not None else None

    def _error(self, status: int, code: str, message: str) -> None:
        try:
            self._json(
                {"ok": False, "error": {"code": code, "message": message}}, status
            )
        except (BrokenPipeError, ConnectionResetError):
            # Error handling must not emit a second socket exception after a
            # timed-out client has already closed the connection.
            return

    def _body_json(self) -> dict[str, Any]:
        if self.headers.get('Transfer-Encoding') or self.headers.get('Content-Length') is None:
            raise ValueError('需要 Content-Length，不支持分块请求体')
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError as exc:
            raise ValueError("Content-Length 无效") from exc
        if length < 0 or length > 1024 * 1024:
            raise ValueError("请求体过大")
        raw = self.rfile.read(length)
        if len(raw) != length:
            raise ValueError('请求体未完整接收')
        def unique_fields(pairs):
            result = {}
            for key, value in pairs:
                if key in result:raise ValueError('请求 JSON 包含重复字段')
                result[key] = value
            return result
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_fields) if raw else {}
        if not isinstance(value, dict):
            raise ValueError("请求 JSON 必须是对象")
        return value

    def _serve_static(self, relative: str) -> None:
        static_root = (app_root() / "web").resolve()
        path = (static_root / relative).resolve()
        try:
            path.relative_to(static_root)
        except ValueError:
            self._error(404, "NOT_FOUND", "资源不存在")
            return
        if not path.is_file():
            self._error(404, "NOT_FOUND", "资源不存在")
            return
        body = path.read_bytes()
        etag = '"'+hashlib.sha256(body).hexdigest()+'"'
        if self.headers.get('If-None-Match') == etag:
            self.send_response(304)
            self.send_header('ETag', etag)
            self._security_headers()
            self.end_headers()
            return
        content_type = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        self.send_response(200)
        self.send_header('ETag', etag)
        self.send_header(
            "Content-Type",
            content_type + ("; charset=utf-8" if content_type.startswith("text/") else ""),
        )
        self.send_header("Content-Length", str(len(body)))
        self._security_headers()
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path: Path, download_name: str) -> None:
        if not path.is_file():
            self._error(404, "FILE_NOT_FOUND", "导出文件不存在")
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/csv; charset=utf-8")
        self.send_header(
            "Content-Disposition",
            "attachment; filename*=UTF-8''"
            + urllib.parse.quote(download_name, safe=""),
        )
        self.send_header("Content-Length", str(path.stat().st_size))
        self._security_headers()
        self.end_headers()
        with path.open("rb") as handle:
            shutil.copyfileobj(handle, self.wfile, length=1024 * 1024)

    def do_GET(self) -> None:
        url = urllib.parse.urlsplit(self.path)
        path = url.path
        if path.startswith('/api/') and not self._require_access():
            return
        expensive = path in {'/api/slowlog-impact', '/api/mongo/investigate', '/api/mongo/analytics',
                             '/api/redis/investigate', '/api/starrocks/query', '/api/starrocks/metrics',
                             '/api/sessions', '/api/live-sessions'}
        single_node = (path == '/api/sessions' and bool(_query_value(urllib.parse.parse_qs(url.query), 'nodeId').strip()))
        gate = self.server.session_node_slots if single_node else self.server.analysis_slots if expensive else None
        if gate is not None and not gate.acquire(blocking=False):
            if single_node:
                self._error(429, 'SESSION_NODE_BUSY', '节点会话读取繁忙，稍后重试')
            else:
                self._error(429, 'ANALYSIS_BUSY', '分析并发已满，请稍后重试')
            return
        try:
            self._get()
        finally:
            if gate is not None:
                gate.release()

    def _get(self) -> None:
        if not self._valid_host():
            self._error(421, "INVALID_HOST", "请求 Host 不在允许列表")
            return
        parsed = urllib.parse.urlparse(self.path)
        query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        try:
            if parsed.path in {"/", "/index.html"}:
                self._serve_static("index.html")
            elif parsed.path == "/assets/app.css":
                self._serve_static("app.css")
            elif parsed.path == "/assets/app.js":
                self._serve_static("app.js")
            elif parsed.path == "/assets/indexed-range.js":
                self._serve_static("indexed-range.js")
            elif parsed.path == "/assets/workspace.js":
                self._serve_static("workspace.js")
            elif parsed.path == "/assets/workspace.css":
                self._serve_static("workspace.css")
            elif parsed.path == "/assets/mongo.js":
                self._serve_static("mongo.js")
            elif parsed.path == "/assets/redis-evidence.js":
                self._serve_static("redis-evidence.js")
            elif parsed.path == "/assets/redis.js":
                self._serve_static("redis.js")
            elif parsed.path == "/assets/starrocks.js":
                self._serve_static("starrocks.js")
            elif parsed.path == "/assets/instances.js":
                self._serve_static("instances.js")
            elif parsed.path == "/assets/rise.js":
                self._serve_static("rise.js")
            elif parsed.path == "/assets/sessions.js":
                self._serve_static("sessions.js")
            elif parsed.path == "/api/mongo/status":
                self._json({"ok": True, "data": self.app.mongo.status()})
            elif parsed.path == "/api/mongo/analytics":
                self._json({"ok": True, "data": self.app.mongo.query(query)})
            elif parsed.path == "/api/mongo/sources":
                self._json({"ok": True, "data": self.app.mongo.sources(query)})
            elif parsed.path == "/api/mongo/investigate":
                self._json({"ok": True, "data": self.app.mongo.investigator.run(query)})
            elif parsed.path == "/api/redis/status":
                self._json({"ok": True, "data": self.app.redis.status()})
            elif parsed.path == "/api/redis/history":
                self._json({"ok": True, "data": self.app.redis.history_query(query)})
            elif parsed.path == "/api/redis/investigate":
                self._json({"ok": True, "data": self.app.redis.query(query)})
            elif parsed.path == "/api/starrocks/status":
                self._json({"ok": True, "data": self.app.starrocks.status()})
            elif parsed.path == "/api/starrocks/metrics":
                self._json({"ok": True, "data": self.app.starrocks.query(query)})
            elif parsed.path == "/api/starrocks/query":
                self._json({"ok": True, "data": self.app.starrocks.database_query(query)})
            elif parsed.path == "/favicon.svg":
                self._serve_static("favicon.svg")
            elif parsed.path == "/healthz":
                self._json(
                    {
                        "ok": True,
                        "app": APP_ID,
                        "version": __version__,
                        "pid": os.getpid(),
                    }
                )
            elif parsed.path == "/api/index-coverage" and self.app.storage.binlog_rows is not None:
                settings = self.app.metadata.load_settings()
                identity = _query_value(query, 'instance') or settings.db_instance_id
                known = {settings.db_instance_id, *(m.scope_instance_id for m in getattr(self.app, 'secondary_syncs', []))}
                if identity not in known and not self.app.metadata.has_known_instance(identity):
                    raise ValueError('只能查询已登记的Binlog实例覆盖度')
                floor, ceiling = self.app.storage._query_window({}, settings.retention_days)
                coverage = self.app.storage.binlog_rows.coverage(identity, floor, ceiling)
                from .binlog_rows_worker import STATUS_NAME
                from .maintenance_status import read_json_status
                coverage['worker'] = read_json_status(self.app.storage.paths['index'] / STATUS_NAME)
                coverage['gaps'] = coverage.get('gaps', [])[-500:]
                coverage['scope_instance_id'] = identity
                self._json({'ok': True, 'data': coverage})
            elif parsed.path == "/api/index-coverage":
                settings = self.app.metadata.load_settings()
                scope = {key: _query_value(query, key) for key in ('instance', 'database', 'table')}
                scope['instance'] = scope['instance'] or settings.db_instance_id
                known = {settings.db_instance_id, *(m.scope_instance_id for m in getattr(self.app, 'secondary_syncs', []))}
                if scope['instance'] not in known and not self.app.metadata.has_known_instance(scope['instance']):
                    raise ValueError('只能查询已登记的Binlog实例覆盖度')
                scope['exact'] = {'kind': 'SCOPE'}
                coverage = self.app.storage.raw_event_index.coverage(scope)
                coverage.pop('_valid_files', None)
                from .maintenance_status import WORKER_PROGRESS_NAME, read_json_status
                progress = read_json_status(self.app.storage.paths['index'] / WORKER_PROGRESS_NAME)
                coverage['worker'] = progress.get('rawEvents', {})
                settings = self.app.metadata.load_settings()
                floor, ceiling = self.app.storage._query_window({}, settings.retention_days)
                coverage['intervals'] = [[max(lo, floor), min(hi, ceiling)]
                    for lo, hi in coverage['intervals'] if max(lo, floor) <= min(hi, ceiling)]
                if not coverage['intervals'] and not coverage['reason']:
                    coverage['reason'] = '保留窗口内尚无连续完整的索引区间'
                self._json({'ok': True, 'data': coverage})
            elif parsed.path == '/api/health':
                from .collector_health import collector_health
                health = collector_health(self.app)
                self._json({'ok': health['ok'], 'data': health}, 200 if health['ok'] else 503)
            elif parsed.path == "/api/status":
                snapshot = getattr(self.app, "status_snapshot", None)
                self._json({"ok": True, "data": snapshot() if snapshot is not None else self.app.public_status()})
            elif parsed.path == "/api/sync/health":
                managers = [self.app.sync, *self.app.secondary_syncs]
                data, guards = [], []
                for manager in managers:
                    guard = self.app.binlog_guard(manager)
                    item = {"instanceId": manager._job_scope(), **manager.status()["health"], "binlog": guard}
                    if not guard.get("ok", False):
                        # The collector may be running fine and still be about to lose data (backlog near the
                        # source retention, files that keep failing, sources that went unavailable).
                        item["ok"] = False
                        item["message"] = f'{item.get("message", "")}；{guard.get("message", "")}'.strip("；")
                    data.append(item)
                    guards.append(guard)
                rows = self.app.rows_ingest_health(guards, [item["instanceId"] for item in data])
                from .audit_status import detail_health
                details = detail_health(self.app.metadata.path, [item['instanceId'] for item in data])
                ok = all(item["ok"] for item in data) and rows.get("ok", True) and details['ok']
                self._json({"ok": ok, "data": data, "rows": rows, "details": details}, 200 if ok else 503)
            elif parsed.path == "/api/settings":
                settings = self.app.metadata.load_settings()
                self._json(
                    {
                        "ok": True,
                        "data": {
                            **settings.public_dict(),
                            "credential": credential_status(
                                settings.credential_target
                            ),
                        },
                    }
                )
            elif parsed.path == "/api/jobs":
                self._json(
                    {"ok": True, "data": self.app.metadata.jobs(limit=50)}
                )
            elif parsed.path == "/api/query-tasks":
                limit = int(_query_value(query, "limit", "50"))
                if not 1 <= limit <= 100:
                    raise ValueError('limit 必须在 1 到 100 之间')
                self._json(
                    {"ok": True, "data": self.app.queries.list(limit=limit)}
                )
            elif parsed.path == "/api/query-task":
                task_id = _query_value(query, "id")
                result = self.app.queries.get(task_id)
                if result is None:
                    self._error(404, "QUERY_TASK_NOT_FOUND", "查询任务不存在")
                else:
                    self._json({"ok": True, "data": result})
            elif parsed.path == "/api/events":
                settings = self.app.metadata.load_settings()
                event_query = _event_query(query)
                archive = None
                archive_options = {}
                if str(event_query.get("source") or "").lower() == "slowlog":
                    archive_options["archive_factory"] = (
                        lambda: self.app.sync.archive_for_settings(settings)
                    )
                elif not event_query.get('indexed_only'):
                    archive = self.app.sync.archive_for_settings(settings)
                result = self.app.storage.query_events_tiered(
                    event_query,
                    settings,
                    archive,
                    **archive_options,
                )
                self._json({"ok": True, "data": result})
            elif parsed.path == "/api/event":
                settings = self.app.metadata.load_settings()
                event_id = _query_value(query, "id")
                locator = _query_value(query, "locator")
                instance = _query_value(query, "instance")
                result = self.app.storage.local_execution_event_detail(
                    event_id, instance
                )
                if result is None:
                    result = self.app.storage.slowlog_event_detail(
                        event_id, settings, instance
                    )
                if result is None and getattr(self.app, "slow_tails", None) is not None:
                    # A statement of the last minutes may exist only in the live tail.
                    result = self.app.slow_tails.event_detail(event_id, instance)
                if result is None and locator.startswith(('ch:', 'chc:')) and self.app.storage.binlog_rows is not None:
                    result = self.app.storage.binlog_rows.detail(locator)
                if result is None and locator.startswith('raw:'):
                    result = self.app.storage.raw_event_index.detail(event_id, locator, instance)
                if result is None:
                    archive = self.app.sync.archive_for_settings(settings)
                    result = self.app.storage.event_detail_tiered(
                        event_id,
                        settings,
                        archive,
                        locator,
                        instance,
                    )
                if result is None:
                    self._error(404, "EVENT_NOT_FOUND", "事件不存在或已超过保留期")
                else:
                    if result.get("raw_event_type") == "SLOW_LOG":
                        attach_pod_detail(result, self.app.storage.paths["root"])
                    self._json({"ok": True, "data": result})
            elif parsed.path == "/api/slowlog-impact":
                settings = self.app.metadata.load_settings()
                # order=correlation is this endpoint's own ranking (not one of the analytics SQL orders);
                # metric picks the CMS series (cpu, iops, rows_read, row_lock, threads).
                impact_query = _analytics_query({**query, "order": ["executions"]})
                impact_query["metric"] = _query_value(query, "metric").strip().lower()
                impact_query["impact_order"] = _query_value(query, "order").strip().lower()
                result = query_resource_overlap(
                    self.app.metadata,
                    self.app.storage.clickhouse_slowlog_backend,
                    impact_query, settings,
                    roles=self.app.node_roles.lookup,
                    ddl_lookup=self._ddl_lookup,
                    peer_loader=load_metric_points,
                    writes_lookup=self._write_hotspots,
                    tail=getattr(self.app, "slow_tails", None),
                    counter_loader=load_metric_points,
                    binlog_coverage=self._binlog_coverage,
                )
                if str(result.get("status") or "").startswith("incomplete_"):
                    # The index gap is ClickHouse's; say why its lane is behind (10-20: disk safety floor).
                    from .maintenance_status import clickhouse_slowlog_ingest_note
                    result["ingest"] = clickhouse_slowlog_ingest_note(self.app.storage.paths["logs"])
                self._json({"ok": True, "data": result})
            elif parsed.path == "/api/live-sessions":
                # Running statements of one node, read from DAS when asked; only nodes whose slow log is collected here.
                instance = _query_value(query, "instance").strip()
                node_id = _query_value(query, "nodeId").strip()
                known = {(item.config.instance_id, item.config.node_id) for item in self.app.slow_logs if item.config.node_id}
                if (instance, node_id) not in known or not NODE_ID_RE.fullmatch(node_id):
                    self._error(400, "LIVE_SESSIONS_UNKNOWN_NODE", "只能查已登记采集慢日志的实例节点")
                    return
                try:
                    result = self.app.live_sessions.snapshot(instance, node_id)
                except LiveSessionsError as exc:
                    self._error(403 if exc.code == "das_permission_denied" else 502, exc.code.upper(), str(exc))
                    return
                self._json({"ok": True, "data": result})
            elif parsed.path == "/api/sessions":
                # Session management: every collected node of one instance (or one node), read from DAS when asked.
                node_id = _query_value(query, "nodeId").strip()
                if node_id and not NODE_ID_RE.fullmatch(node_id):
                    raise SessionRequestError("SESSIONS_UNKNOWN_NODE", "Node ID 格式无效")
                thresholds = parse_thresholds({name: _query_value(query, name) for name in ("blockingSeconds", "trxSeconds", "idleTrxSeconds")})
                source = _query_value(query, "source").strip().lower() or "auto"
                if source not in ("auto", "das"):
                    raise SessionRequestError("SESSIONS_BAD_SOURCE", "source 只能是 auto 或 das")
                scope = _query_value(query, "scope").strip() or "all"
                if scope not in ("all", "active"):
                    raise SessionRequestError("SESSIONS_BAD_SCOPE", "scope 只能是 all 或 active")
                self._json({"ok": True, "data": self.app.sessions.overview(
                    _query_value(query, "instance").strip(), node_id, thresholds, source, scope=scope)})
            elif parsed.path == "/api/sessions/history":
                node_id = _query_value(query, "nodeId").strip()
                if node_id and not NODE_ID_RE.fullmatch(node_id):
                    raise SessionRequestError("SESSIONS_UNKNOWN_NODE", "Node ID 格式无效")
                end_us = int(_query_value(query, "endEpochUs") or time.time_ns() // 1000)
                start_us = int(_query_value(query, "startEpochUs") or end_us - 3600 * 1_000_000)
                self._json({"ok": True, "data": self.app.sessions.history(_query_value(query, "instance").strip(), node_id, start_us, end_us,
                                                                          int(_query_value(query, "limit") or 200), **({'cursor': _query_value(query, 'cursor')} if _query_value(query, 'cursor') else {}))})
            elif parsed.path == "/api/ip-names":
                # Pod (at that moment) or ECS name of each client IP; IPs with neither are left out.
                ips = [value for value in _query_value(query, "ips").split(",") if value.strip()][:500]
                at_us = int(_query_value(query, "atUs") or time.time_ns() // 1000)
                self._json({"ok": True, "data": {"names": name_ips(ips, at_us, inventory_path(self.app.data_dir)),
                                                 "inventory": self.app.pod_inventory.state}})
            elif parsed.path == "/api/sessions/status":
                self._json({"ok": True, "data": self.app.sessions.status()})
            elif parsed.path == "/api/analytics":
                settings = self.app.metadata.load_settings()
                analytics_query = _analytics_query(query)
                # Binlog windows the row store does not fully cover are repaired here (cut back to the indexed edge, or
                # moved to the nearest covered period) and the change is reported next to the result.
                binlog_window = analytics_query["source"] in ("", "binlog")
                adjusted, ready_through = (align_binlog_query(
                    getattr(self.app.storage, "binlog_rows", None), analytics_query, settings.retention_days)
                    if binlog_window else (None, None))
                archive = None
                archive_options = {}
                if str(analytics_query.get("source") or "").lower() == "slowlog":
                    archive_options["archive_factory"] = (
                        lambda: self.app.sync.archive_for_settings(settings)
                    )
                else:
                    archive = self.app.sync.archive_for_settings(settings)
                result = self.app.storage.analytics_summary(
                    analytics_query,
                    settings,
                    archive,
                    scan_limit=int(analytics_query.pop("scan_limit")),
                    **archive_options,
                )
                if binlog_window and isinstance(result, dict):
                    result["adjusted"], result["ready_through_us"] = adjusted, ready_through
                self._json({"ok": True, "data": result})
            elif parsed.path == "/api/storage":
                self._json_body(self.app.storage_response())
            elif parsed.path == "/api/export":
                settings = self.app.metadata.load_settings()
                event_query = _event_query(query)
                archive = None if event_query.get('indexed_only') else self.app.sync.archive_for_settings(settings)
                try:
                    path, count = self.app.storage.export_csv_tiered(
                        event_query,
                        settings,
                        archive,
                    )
                except Exception as exc:
                    if getattr(exc, "code", "") != "TIER_COVERAGE_MISSING":
                        raise
                    raise PipelineError('导出区间未完整覆盖；请通过采集管理显式回补后重试',
                                        'TIER_COVERAGE_MISSING') from exc
                self._send_file(path, f"{event_query.get('source') or 'all'}-events-{count}.csv")
            elif parsed.path == "/api/schema/instances":
                self._json(
                    {
                        "ok": True,
                        "data": {
                            "enabled": self.app.schema_diff.enabled,
                            "instances": self.app.schema_diff.instances(),
                            "defaultCompare": self.app.schema_diff.default_compare(),
                        },
                    }
                )
            elif parsed.path == "/api/schema/databases":
                instance = _query_value(query, "instance")
                self._json(
                    {"ok": True, "data": {"databases": self.app.schema_diff.databases(instance)}}
                )
            elif parsed.path == "/api/schema/tables":
                instance = _query_value(query, "instance")
                database = _query_value(query, "database")
                self._json(
                    {"ok": True, "data": {"tables": self.app.schema_diff.tables(instance, database)}}
                )
            else:
                self._error(404, "NOT_FOUND", "接口或资源不存在")
        except (BrokenPipeError, ConnectionResetError):
            # The client already went away. Sending a JSON error would only
            # raise a second socket exception and amplify log I/O pressure.
            return
        except SchemaDiffError as exc:
            self._error(400, "SCHEMA_DIFF_ERROR", str(exc))
        except SessionRequestError as exc:
            self._error(400, exc.code, str(exc))
        except ValueError as exc:
            if str(exc).endswith('_busy') or str(exc).endswith('_rate_limit'):
                self._error(429, 'RESOURCE_BUSY', '当前查询资源忙，请稍后重试')
                return
            LOGGER.warning('Invalid GET path=%s', parsed.path, exc_info=True)
            self._error(400, "INVALID_REQUEST", str(exc))
        except Exception as exc:
            LOGGER.exception("GET request failed")
            code = getattr(exc, "code", "INTERNAL_ERROR")
            if str(exc).endswith('_busy'):
                self._error(429, 'RESOURCE_BUSY', '当前查询资源忙，请稍后重试')
                return
            status = (
                404
                if code in {"BINLOG_RANGE_NOT_FOUND", "EVENT_DETAIL_NOT_RETAINED"}
                else 422
                if code in {"QUERY_END_AFTER_LATEST", "QUERY_BINLOG_LIMIT", "QUERY_BINLOG_BYTE_LIMIT", "RAW_QUERY_PAGE_LIMIT"}
                else 409
                if code == "BINLOG_BACKFILL_QUEUED"
                else 503
                if code in {"CLICKHOUSE_RAW_OSS_QUERY_UNAVAILABLE", "CLICKHOUSE_BINLOG_ROWS_UNAVAILABLE"}
                else 500
            )
            self._error(status, code, str(exc) if status < 500 else '服务暂时不可用，请查看服务端日志')

    def do_POST(self) -> None:
        if not self._require_access():
            return
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in ("/api/ingest/redis-aggregates","/api/ingest/redis-profiles"):
            if not self._valid_host():
                self._error(421, "INVALID_HOST", "请求 Host 不受信任")
                return
            if not self.app.redis.authorized(self.headers.get("Authorization", "")) or self.app.redis.aggregates is None:
                self._error(401, "REDIS_AUTH_REQUIRED", "Redis aggregate authentication required")
                return
            try:
                receiver=self.app.redis.aggregates.import_profile if parsed.path.endswith('redis-profiles') else self.app.redis.aggregates.ingest
                self._json({"ok": True, "data": receiver(self._body_json())},202)
            except (ValueError, TypeError, KeyError):
                self._error(400,"REDIS_INVALID_AGGREGATE","全量计数批次字段、时间或去重ID不符合约束")
            except Exception:
                LOGGER.exception('Redis aggregate ingestion failed')
                self._error(503,"REDIS_AGGREGATE_UNAVAILABLE","聚合队列不可用；请用原批次ID重试")
            return
        if parsed.path == "/api/ingest/redis-samples":
            if not self._valid_host():
                self._error(421, "INVALID_HOST", "请求 Host 不受信任")
                return
            if not self.app.redis.authorized(self.headers.get("Authorization", "")):
                self._error(401, "REDIS_AUTH_REQUIRED", "Redis sample authentication required")
                return
            try:
                self._json({"ok": True, "data": self.app.redis.ingest(self._body_json())}, 202)
            except (ValueError, TypeError, KeyError) as exc:
                self._error(429 if str(exc).endswith('_rate_limit') else 400, 'REDIS_RATE_LIMIT' if str(exc).endswith('_rate_limit') else 'REDIS_INVALID_SAMPLE', '采样限流，请退避重试' if str(exc).endswith('_rate_limit') else '采样字段或窗口不符合约束')
            except Exception:
                LOGGER.exception('Redis sample ingestion failed')
                self._error(503, "REDIS_INGEST_FAILED", "采样写入不可用；原ID可去重重试")
            return
        if parsed.path == "/api/ingest/mongo-commands":
            if not self._valid_host():
                self._error(421, "INVALID_HOST", "请求 Host 不受信任")
                return
            if not self.app.mongo.authorized(self.headers.get("Authorization", "")):
                self._error(401, "MONGO_AUTH_REQUIRED", "Mongo aggregate authentication required")
                return
            try:
                self._json({"ok": True, "data": self.app.mongo.ingest(self._body_json())}, 202)
            except (ValueError, TypeError, KeyError) as exc:
                self._error(400, "MONGO_INVALID_PAYLOAD", str(exc))
            except Exception:
                LOGGER.exception("Mongo command aggregate ingestion failed")
                self._error(503, "MONGO_INGEST_FAILED", "聚合写入失败；请按同一 batch_id 重试")
            return
        if parsed.path == "/api/ingest/tabularis-audit":
            if not self._valid_host():
                self._error(421, "INVALID_HOST", "请求 Host 不受信任")
                return
            audit_ingest = self.app.audit_ingest
            authorization = self.headers.get("Authorization", "")
            authorize = getattr(audit_ingest, "authorized", None)
            if not authorization or not callable(authorize) or not authorize(authorization):
                self._error(401, "AUDIT_AUTH_REQUIRED", "Tabularis audit authentication failed")
                return
            try:
                payload = self._body_json()
                result = audit_ingest.ingest(payload)
                self._json({'ok': not bool(result.get('rejected')), 'data': result}, 207 if result.get('rejected') else 202)
            except (AuditIngestError, ValueError, TypeError) as exc:
                self._error(400, getattr(exc, "code", "AUDIT_INVALID_PAYLOAD"), str(exc))
            except Exception as exc:
                LOGGER.exception("Tabularis audit ingest failed")
                self._error(503, 'AUDIT_INGEST_FAILED', '审计持久化失败；请按原事件ID重试')
            return
        if not self._valid_host() or not self._valid_origin():
            self._error(403, "LOCAL_ORIGIN_REQUIRED", "请求 Host 或 Origin 不在允许列表")
            return
        try:
            payload = self._body_json()
            LOGGER.warning('API_OPERATION path=%s peer=%s transport=trusted-network', parsed.path, self.client_address[0])
            if parsed.path == "/api/settings":
                current = self.app.metadata.load_settings()
                updated = parse_settings_payload(payload, current)
                if current.auto_sync and not updated.auto_sync and payload.get("confirmDisableAutoSync") is not True:
                    raise PipelineError("关闭自动同步会无限期停止后续采集；请显式确认 confirmDisableAutoSync=true。临时维护请使用带 resumeAfterSeconds 的暂停接口", "AUTO_SYNC_DISABLE_CONFIRMATION_REQUIRED")
                if (updated.db_instance_id, updated.region_id) != (current.db_instance_id, current.region_id):
                    raise ValueError('运行中不允许切换实例或地域；请在受控配置发布后重启')
                if updated.oss_auth_mode == 'ecs_ram_role' and any(payload.get(k) for k in ('accessKeyId', 'accessKeySecret', 'securityToken')):
                    raise ValueError('ECS角色模式不接受长期凭据')
                if payload.get("clearCredentials"):
                    delete_credential(current.credential_target)
                access_id = str(payload.get("accessKeyId") or "").strip()
                access_secret = str(payload.get("accessKeySecret") or "").strip()
                token = str(payload.get("securityToken") or "").strip()
                if access_id or access_secret or token:
                    save_credential(
                        updated.credential_target,
                        CloudCredential(access_id, access_secret, token),
                    )
                self.app.metadata.save_settings(updated)
                if current.auto_sync != updated.auto_sync:
                    LOGGER.warning("AUTO_SYNC_CHANGED instance=%s old=%s new=%s source=api/settings",
                                   updated.db_instance_id, current.auto_sync, updated.auto_sync)
                query_cache = self.app.storage.enforce_query_cache_limit(0)
                if query_cache["errors"]:
                    LOGGER.warning(
                        "Query cache limit applied with %d errors",
                        len(query_cache["errors"]),
                    )
                self._json(
                    {
                        "ok": True,
                        "data": {
                            **updated.public_dict(),
                            "credential": credential_status(
                                updated.credential_target
                            ),
                        },
                    }
                )
            elif parsed.path == "/api/settings/test":
                settings = self.app.metadata.load_settings()
                settings.validate(require_identity=True)
                credential = load_credential(settings.credential_target)
                if os.environ.get("RDS_BINLOG_TEST_MODE") == "1":
                    credential = credential or CloudCredential("test-ak", "test-secret")
                if not credential:
                    raise PipelineError("未找到阿里云凭据", "CREDENTIAL_MISSING")
                if os.environ.get("RDS_BINLOG_TEST_MODE") == "1" and os.environ.get(
                    "RDS_BINLOG_MOCK_MANIFEST"
                ):
                    from .mock_api import ManifestRdsClient

                    client = ManifestRdsClient(
                        Path(os.environ["RDS_BINLOG_MOCK_MANIFEST"])
                    )
                else:
                    client = RdsRpcClient(settings, credential)
                identity = client.verify_instance()
                primary_host_instance_id = client.primary_host_instance_id()
                now = datetime.now(UTC)
                logs = [
                    item
                    for item in client.list_binlogs(
                        (now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        now.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    )
                    if item.host_instance_id == primary_host_instance_id
                    and item.remote_status.lower() == "completed"
                ]
                if not logs:
                    raise RdsApiError(
                        "最近 10 分钟无主节点 Completed Binlog，未能验证下载能力",
                        code="BINLOG_DOWNLOAD_PROBE_UNAVAILABLE",
                    )
                download_probe = logs[-1].probe_intranet_download()
                oss_result = None
                if settings.oss_enabled:
                    archive = self.app.sync.archive_for_settings(settings)
                    if archive is None:
                        raise PipelineError("OSS 客户端未就绪", "OSS_DISABLED")
                    oss_result = archive.ensure_ready()
                self._json(
                    {
                        "ok": True,
                        "data": {
                            "identity": identity,
                            "primaryHostInstanceId": primary_host_instance_id,
                            "recentBinlogCount": len(logs),
                            "binlogWindowMinutes": 10,
                            "intranetDownload": download_probe,
                            "oss": oss_result,
                            "message": (
                                "实例身份、Binlog 内网实际读取、OSS 访问和生命周期均已验证"
                                if oss_result
                                else "实例身份和 Binlog 内网实际读取均已验证"
                            ),
                        },
                    }
                )
            elif parsed.path == "/api/sync/start":
                # instanceId 省略即主实例，与单实例时期一致。
                target_id = str(payload.get("instanceId") or "").strip()
                manager = self.app.sync
                if target_id:
                    found = self.app.secondary_sync(target_id)
                    if found is None:
                        primary_id = str(
                            self.app.metadata.load_settings().db_instance_id or ""
                        )
                        if target_id != primary_id:
                            raise ValueError(f"未配置该同步实例：{target_id}")
                    else:
                        manager = found
                job_id = manager.start(
                    reason="manual",
                    start_utc=str(payload.get("startTimeUtc") or ""),
                    end_utc=str(payload.get("endTimeUtc") or ""),
                )
                self._json({"ok": True, "data": {"jobId": job_id}}, 202)
            elif parsed.path == "/api/query-tasks":
                event_query = _event_query_payload(payload)
                task_id = self.app.queries.submit(event_query)
                self._json(
                    {
                        "ok": True,
                        "data": {
                            "taskId": task_id,
                            "status": "queued",
                            "message": "查询任务已创建",
                        },
                    },
                    202,
                )
            elif parsed.path == "/api/query-task/cancel":
                task_id = str(payload.get("id") or "").strip()
                if not task_id:
                    raise ValueError("缺少查询任务 ID")
                try:
                    result = self.app.queries.cancel(task_id)
                except KeyError:
                    self._error(404, "QUERY_TASK_NOT_FOUND", "查询任务不存在")
                else:
                    self._json({"ok": True, "data": result})
            elif parsed.path == "/api/sync/pause":
                pause_id = str(payload.get("instanceId") or "").strip()
                pause_target = self.app.secondary_sync(pause_id) if pause_id else None
                if pause_id and pause_target is None and pause_id != self.app.sync._job_scope():
                    raise PipelineError("采集实例不存在；未暂停任何其他实例", "SYNC_INSTANCE_NOT_FOUND")
                target = pause_target or self.app.sync
                seconds = payload.get("resumeAfterSeconds")
                if "resumeAfterSeconds" in payload and (isinstance(seconds, bool) or not isinstance(seconds, int) or not 1 <= seconds <= 86400):
                    raise ValueError("resumeAfterSeconds 必须为 1 到 86400 的整数")
                running = target.request_pause(resume_after_seconds=seconds)
                self._json({"ok": True, "data": {
                    "requested": running or seconds is not None,
                    "pause": dict(target._pause_control().state),
                    "message": (f"维护暂停已登记；当前文件原子提交后暂停，{seconds} 秒后按原自动同步设置恢复"
                                if seconds is not None else "将在当前文件完成后暂停，需手动恢复"
                                if running else "当前没有运行中的任务"),
                }})
            elif parsed.path == "/api/storage/cleanup":
                settings = self.app.metadata.load_settings()
                result = self.app.storage.cleanup(
                    settings.retention_days,
                    archive_enabled=settings.oss_enabled,
                )
                cache = self.app.storage.enforce_local_cache_limit(0)
                query_cache = self.app.storage.enforce_query_cache_limit(0)
                result["cache"] = cache
                result["query_cache"] = query_cache
                result["errors"].extend(cache["errors"])
                result["errors"].extend(query_cache["errors"])
                self._json({"ok": not bool(result["errors"]), "data": result})
            elif parsed.path == "/api/schema/diff":
                result = self.app.schema_diff.compare(
                    source_instance=str(payload.get("sourceInstance") or "").strip(),
                    source_database=str(payload.get("sourceDatabase") or "").strip(),
                    target_instance=str(payload.get("targetInstance") or "").strip(),
                    target_database=str(payload.get("targetDatabase") or "").strip(),
                    scope=str(payload.get("scope") or "all").strip(),
                    include_views=bool(payload.get("includeViews")),
                    generated_at=utc_now_text(),
                )
                self._json({"ok": True, "data": result})
            elif parsed.path == "/api/sessions/kill-statements":
                # Ending a session is a text for a person to run on the node: the service has no database account.
                self._json({"ok": True, "data": self.app.sessions.kill_statements(payload)})
            elif parsed.path == "/api/system/stop":
                self._json({"ok": True, "data": {"message": "后台服务正在停止"}})
                self.app.stop()
            else:
                self._error(404, "NOT_FOUND", "接口不存在")
        except SchemaDiffError as exc:
            self._error(400, "SCHEMA_DIFF_ERROR", str(exc))
        except SessionRequestError as exc:
            self._error(400, exc.code, str(exc))
        except ValueError as exc:
            LOGGER.warning('Invalid POST path=%s', parsed.path, exc_info=True)
            self._error(400, 'INVALID_REQUEST', str(exc))
        except Exception as exc:
            code = getattr(exc, 'code', 'INTERNAL_ERROR')
            status = 409 if code == 'JOB_ALREADY_RUNNING' else 500
            LOGGER.exception('POST request failed')
            self._error(status, code, str(exc) if status < 500 else '服务端处理失败，请查看服务端日志')


def run_server(
    port: int,
    *,
    root: Path | None = None,
    host: str = "127.0.0.1",
) -> None:
    # Acquire before Application starts collectors or reconciles interrupted jobs.
    # A second port/container is not a second owner of the same data directory.
    with CollectorLease(root or data_root()):
        _run_server_owned(port, root=root, host=host)


def _run_server_owned(port: int, *, root: Path | None, host: str) -> None:
    try:
        faulthandler.enable(file=sys.stderr, all_threads=True)
        diagnostic_signal = getattr(signal, "SIGUSR1", None)
        if diagnostic_signal is not None:
            faulthandler.register(
                diagnostic_signal,
                file=sys.stderr,
                all_threads=True,
                chain=False,
            )
    except (OSError, RuntimeError, ValueError):
        LOGGER.exception("Unable to enable service stack dumps")
    application = Application(root)
    httpd = AppHTTPServer((host, port), application)
    application.httpd = httpd
    interrupted = application.metadata.reconcile_interrupted_jobs()
    if interrupted:
        LOGGER.warning("Reconciled %d interrupted job(s)", interrupted)
    runtime = application.data_dir / "runtime.json"
    runtime.write_text(
        json.dumps(
            {
                "app": APP_ID,
                "pid": os.getpid(),
                "host": host,
                "port": port,
                "startedAt": utc_now_text(),
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    LOGGER.info("%s %s listening on %s:%s", APP_NAME, APP_VERSION, host, port)
    try:
        httpd.serve_forever(poll_interval=0.25)
    finally:
        application.stop()
        httpd.server_close()
        try:
            current = json.loads(runtime.read_text(encoding="utf-8"))
            if int(current.get("pid") or 0) == os.getpid():
                runtime.unlink()
        except (OSError, ValueError, json.JSONDecodeError):
            pass


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", choices=("127.0.0.1", "0.0.0.0"), default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8769)
    parser.add_argument("--data-dir", type=Path)
    args = parser.parse_args()
    run_server(args.port, root=args.data_dir, host=args.host)


if __name__ == "__main__":
    main()
