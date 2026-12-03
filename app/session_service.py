"""What the session management endpoints do, kept out of the HTTP handler so it can be tested without a server.

Only nodes whose slow log this service collects can be asked about (the same rule as the running-statements view), and the
members of the MongoDB instances configured for Mongo analytics: the service must never spend its cloud identity on an
arbitrary instance a caller names. A ``dds-…`` instance is MongoDB (``mongo_sessions``): same page, retention and history,
its own view and its own text.
"""
from __future__ import annotations

import logging
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

from .live_sessions import LiveSessions, LiveSessionsError
from .mongo_sessions import build_mongo_kill_statements, build_mongo_session_view, combine_mongo_kill_statements, is_mongo
from .session_collector import SessionCollector
from .session_store import SessionStore
from .session_view import build_kill_statements, build_session_view, combine_kill_statements

LOGGER = logging.getLogger(__name__)

MAX_HISTORY_DAYS = 31
MAX_PARALLEL_NODES = 3
STALE_MAX_SECONDS = 90.0     # a node without a direct path (MongoDB hidden member) in a directly read instance: the retention loop's snapshot will do
ROLE_ORDER = {"primary": 0, "secondary": 1, "hidden": 2}


class SessionRequestError(ValueError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class SessionService:
    def __init__(self, live: LiveSessions, store: SessionStore, collector: SessionCollector, *,
                 nodes: Callable[[], list[tuple[str, str]]], roles: Callable[[str], dict[str, dict[str, str]]],
                 mongo_instances: Callable[[], list[dict[str, Any]]] = lambda: [],
                 wall_us: Callable[[], int] = lambda: time.time_ns() // 1000) -> None:
        self.live, self.store, self.collector = live, store, collector
        self._nodes, self._roles, self._mongo_instances, self._wall_us = nodes, roles, mongo_instances, wall_us

    # -- which nodes may be asked ---------------------------------------------
    def _known(self, instance: str) -> list[str]:
        return sorted({node for inst, node in self._nodes() if inst == instance and node})

    def _role(self, instance: str, node: str) -> dict[str, str]:
        try:
            known = self._roles(instance).get(node) or {}
        except Exception:  # noqa: BLE001 - a label, never a reason to fail
            LOGGER.warning("session management: node roles unavailable for %s", instance, exc_info=True)
            known = {}
        label = {"role": known.get("role", ""), "zone": known.get("zone", "")}
        if is_mongo(instance):
            label["host"] = known.get("host", "")
        return label

    def _resolve(self, instance: str, node_id: str) -> list[str]:
        known = self._known(instance)
        if not known:
            raise SessionRequestError("SESSIONS_UNKNOWN_INSTANCE", "只能查已登记采集慢日志的实例")
        if node_id:
            if node_id not in known:
                raise SessionRequestError("SESSIONS_UNKNOWN_NODE", "只能查已登记采集慢日志的实例节点")
            return [node_id]
        return sorted(known, key=lambda node: (ROLE_ORDER.get(self._role(instance, node)["role"], 2), node))

    # -- the page -------------------------------------------------------------
    def overview(self, instance: str, node_id: str, thresholds: dict[str, int], source: str = "auto", *,
                 scope: str = "all") -> dict[str, Any]:
        """Every wanted node's session view, read in parallel (``source="das"`` forces the DAS read, which still lets only two
        reads run at once; the default reads the database directly where that is switched on)."""
        nodes = self._resolve(instance, node_id)
        engine = "mongo" if is_mongo(instance) else "mysql"
        def build(data: dict[str, Any], now_us: int) -> dict[str, Any]:
            if engine == "mongo":
                return build_mongo_session_view(data, now_us, thresholds)
            return build_session_view(data, now_us, thresholds, scope=scope)

        def one(node: str) -> dict[str, Any]:
            label = {"node_id": node, **self._role(instance, node)}
            # the page must not wait ~1 s for DAS on the one member that has no direct path while the others answer in milliseconds
            max_age = STALE_MAX_SECONDS if source != "das" and self.live.direct_enabled(instance) and not self.live.direct_supports(instance, node) else 0.0
            try:
                return {**self.live.view(instance, node, build, source, max_age), **label}
            except LiveSessionsError as exc:
                return {**label, "status": "error", "code": exc.code.upper(), "message": str(exc)}

        if len(nodes) == 1:
            results = [one(nodes[0])]
        else:
            with ThreadPoolExecutor(max_workers=min(MAX_PARALLEL_NODES, len(nodes))) as pool:
                results = list(pool.map(one, nodes))
        return {"instance_id": instance, "engine": engine, "thresholds": dict(thresholds), "nodes": results,
                "partial": any(item["status"] != "ok" for item in results), "generated_us": self._wall_us()}

    def history(self, instance: str, node_id: str, start_us: int, end_us: int, limit: int, cursor: str = '') -> dict[str, Any]:
        self._resolve(instance, node_id)
        if not 0 < end_us - start_us <= MAX_HISTORY_DAYS * 86400 * 1_000_000:
            raise SessionRequestError("SESSIONS_INVALID_WINDOW", f"时间窗必须大于 0 且不超过 {MAX_HISTORY_DAYS} 天")
        result = self.store.history(instance, node_id, start_us, end_us, limit, cursor=cursor) if cursor else self.store.history(instance, node_id, start_us, end_us, limit)
        retention = self.collector.status()
        floor = self._wall_us() - int(retention.get('retention_days', 7)) * 86400 * 1_000_000
        result['outside_retention'] = start_us < floor
        result['retention_floor_us'] = floor
        labels = {node: self._role(instance, node) for node in self._known(instance)}
        result.update(instance_id=instance, start_us=start_us, end_us=end_us,
                      nodes=[{"node_id": node, **label} for node, label in sorted(labels.items())], retention=self.collector.status())
        return result

    def status(self) -> dict[str, Any]:
        """The retention state, plus the MongoDB instances and members the page may pick (RDS ones come from /api/status)."""
        try:
            mongo = self._mongo_instances()
        except Exception:  # noqa: BLE001 - the RDS part of the page must not depend on it
            LOGGER.warning("session management: MongoDB members unavailable", exc_info=True)
            mongo = []
        return {**self.collector.status(), "mongo": mongo, "direct": self.live.direct_status()}

    # -- ending sessions is a text -------------------------------------------
    def kill_statements(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Generate only, from an uncached node read. A stale/finished selection cannot invalidate other live selections."""
        instance, mode = str(payload.get("instance") or "").strip(), str(payload.get("mode") or "connection")
        purpose = str(payload.get("purpose") or "selected")
        if purpose not in ("selected", "mdl_blockers"):
            raise ValueError("purpose 必须是 selected 或 mdl_blockers")
        nodes = payload.get("nodes")
        if nodes is None:
            nodes = [{key: payload[key] for key in ("node_id", "snapshot_us", "sessions", "identity") if key in payload}]
        if not isinstance(nodes, list) or not nodes or not all(isinstance(item, dict) for item in nodes):
            raise ValueError("nodes 必须是非空的节点数组")
        known, generated_us = self._known(instance), self._wall_us()
        mongo = is_mongo(instance)
        if purpose == "mdl_blockers":
            mode = "connection"
        hint_style = "FORCE_NODE" if mongo else self.live.standby_hint(instance)
        parts = []
        for item in nodes:
            node = str(item.get("node_id") or "").strip()
            if not node or node not in known:
                raise SessionRequestError("SESSIONS_UNKNOWN_NODE", "只能为已登记采集慢日志的实例节点生成")
            if any(part["node_id"] == node for part in parts):
                raise ValueError("同一个节点只能出现一次")
            sessions = item.get("sessions")
            if not isinstance(sessions, list) or not sessions or not all(isinstance(row, dict) for row in sessions):
                raise ValueError("sessions 必须是非空的会话对象数组")
            if any(type(row.get("session_id")) is not int for row in sessions):
                raise ValueError("会话号必须是整数")
            snapshot_us = item.get("snapshot_us")
            if type(snapshot_us) is not int or snapshot_us <= 0:
                raise ValueError("snapshot_us 必须是快照时间（微秒）")
            if mongo and (generated_us - snapshot_us > 30_000_000 or snapshot_us > generated_us + 5_000_000):
                raise SessionRequestError('SESSIONS_STALE_SNAPSHOT', '快照已过期，请刷新并重新核对；未生成KILL')
            builder = build_mongo_session_view if mongo else build_session_view
            trusted = self.live.view(instance, node, lambda data, stamp: builder(data, stamp), fresh=True)
            if purpose == "mdl_blockers" and trusted.get("holders", {}).get("status") not in ("ok", "not_needed"):
                raise SessionRequestError("SESSIONS_LOCKS_UNAVAILABLE", "没有取得完整锁关系，未生成解锁语句；仍可在会话列表核对并选择连接")
            current = {row["session_id"]: row for row in trusted["sessions"]}
            verified, skipped = [], []
            old_identity, identity = item.get("identity") or {}, trusted.get("identity") or {}
            changed_node = any(old_identity.get(k) and old_identity[k] != identity.get(k) for k in ("server_id", "server_uuid", "hostname"))
            for ident, seen in {row["session_id"]: row for row in sessions}.items():
                row = current.get(ident)
                reason = "节点身份已变化" if changed_node else "会话已结束或不在该节点" if row is None else ""
                if not reason and not row["protected"]:
                    fields = ("connection",) if mongo else ("user", "client", "client_endpoint", "thread_id")
                    if any(seen.get(k) not in (None, "") and seen[k] != row.get(k) for k in fields):
                        reason = "连接身份已变化"
                    elif (purpose == "mdl_blockers" or seen.get("holder")) and not row.get("holder"):
                        reason = "该连接已不再持锁阻塞"
                    elif seen.get("holder") and seen.get("trx_started") and seen["trx_started"] != row.get("trx_started"):
                        reason = "原持锁事务已结束"
                if reason:
                    if mongo:
                        raise SessionRequestError("SESSIONS_CHANGED", f"会话 {ident}：{reason}，请刷新；未生成KILL")
                    skipped.append({"session_id": ident, "reason": reason})
                else:
                    verified.append(row)
            label = {"node_id": node, **self._role(instance, node)}
            if mongo:
                part = build_mongo_kill_statements(label, verified, snapshot_us=trusted["observed_at_us"], generated_us=generated_us)
            else:
                # No statements is a useful result: all selected connections may have finished naturally.
                part = build_kill_statements({**label, "hint_style": hint_style}, verified, mode=mode,
                                            snapshot_us=trusted["observed_at_us"], generated_us=generated_us) if verified else {
                    **label, "text": "", "checks": [], "statements": [], "session_ids": [], "skipped": [],
                    "snapshot_us": trusted["observed_at_us"], "hint": "", "mode": mode}
                part["identity"] = identity
            part["skipped"].extend(skipped)
            parts.append(part)
        parts.sort(key=lambda part: (ROLE_ORDER.get(part["role"], 3), part["node_id"]))
        result = combine_mongo_kill_statements(parts, generated_us=generated_us) if mongo else combine_kill_statements(parts, mode=mode, generated_us=generated_us)
        result["purpose"] = purpose
        if not mongo:
            for output, part in zip(result["nodes"], parts):
                output["identity"] = part["identity"]
        LOGGER.info("session management: kill statements written instance=%s nodes=%s mode=%s sessions=%d skipped=%d (nothing was executed)",
                    instance, ",".join(part["node_id"] for part in parts), mode, len(result["session_ids"]), len(result["skipped"]))
        return result
