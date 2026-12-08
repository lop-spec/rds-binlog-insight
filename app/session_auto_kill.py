"""Owner-enabled automatic connection kills, only after the existing background node scan.

No HTTP execution endpoint. The primary stays read-only to this feature. Reuse the direct
reader, MDL classifier, routed statement generator, and session history/audit database.
"""
from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path
from typing import Any, Callable

from .session_view import build_kill_statements, build_session_view

LOGGER = logging.getLogger(__name__)
CONFIG_NAME = "session-auto-kill.json"
HOUR_SECONDS = 3600


def load_config(data_dir: Path) -> dict[str, Any]:
    try:
        raw = json.loads((data_dir / CONFIG_NAME).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"enabled": False, "instances": []}
    if not isinstance(raw, dict) or type(raw.get("enabled")) is not bool:
        raise ValueError("session-auto-kill.json 要求 enabled 布尔值")
    instances = raw.get("instances")
    if not isinstance(instances, list) or not all(isinstance(x, str) and x.startswith("rm-") for x in instances):
        raise ValueError("instances 必须是本次授权的 MySQL 实例 ID 数组")
    return {"enabled": raw["enabled"], "instances": list(dict.fromkeys(instances))}


def reasons(row: dict[str, Any], view: dict[str, Any]) -> list[str]:
    if row.get("protected"):
        return []
    result = []
    if row.get("holder") and view.get("holders", {}).get("status") == "ok":
        result.append("mdl_blocker")
    if row.get("running") and row.get("seconds", 0) > HOUR_SECONDS:
        result.append("sql_over_1h")
    if row.get("trx_seconds", 0) > HOUR_SECONDS:
        result.append("transaction_over_1h")
    return result


def same_node(before: dict[str, Any], after: dict[str, Any]) -> bool:
    return (after.get("read_only") == 1 and
            all(before.get(k) not in (None, "") and before[k] == after.get(k)
                for k in ("server_id", "hostname", "server_uuid")))


class SessionAutoKill:
    def __init__(self, data_dir: Path, reader, store, *, roles: Callable,
                 wall_us: Callable[[], int] = lambda: time.time_ns() // 1000) -> None:
        self.data_dir, self.reader, self.store, self.roles, self.wall_us = Path(data_dir), reader, store, roles, wall_us
        self._nodes: dict[tuple[str, str], dict[str, Any]] = {}
        self._lock = threading.Lock()

    def _view(self, instance: str, node: str, connection) -> dict[str, Any]:
        return build_session_view(self.reader.read(instance, node, connection=connection), self.wall_us())

    def process(self, instance: str, node: str, snapshot: dict[str, Any]) -> dict[str, Any]:
        state: dict[str, Any] = {"checked_us": self.wall_us(), "eligible": 0, "terminated": 0, "skipped": 0, "errors": []}
        try:
            config = load_config(self.data_dir)
            if not config["enabled"] or instance not in config["instances"]:
                return state
            if (self.roles(instance).get(node) or {}).get("role") != "secondary":
                state["scope"] = "primary_or_unknown_not_killed"
                return state
            state["scope"] = "secondary"
            candidates = [row for row in snapshot["sessions"] if reasons(row, snapshot)]
            state["eligible"] = len(candidates)
            if not candidates:
                return state
            if snapshot.get("source") != "mysql" or snapshot.get("identity", {}).get("read_only") != 1:
                raise ValueError("缺少备节点直连身份，不能将 DAS 或旧节点快照用于自动 KILL")
            with self.reader.connection(instance, node) as (hint, connection):
                if not hint:
                    raise ValueError("自动 KILL 只能走带备节点 Hint 的只读代理，不允许主地址")
                for seen in candidates:
                    if (self.roles(instance).get(node) or {}).get("role") != "secondary":
                        raise ValueError("节点角色已变化，主节点不自动 KILL")
                    fresh = self._view(instance, node, connection)
                    if not same_node(snapshot["identity"], fresh["identity"]):
                        raise ValueError("节点身份已变化，未发送 KILL")
                    current = next((r for r in fresh["sessions"] if r["session_id"] == seen["session_id"]), None)
                    why = reasons(current, fresh) if current else []
                    fields = ("user", "client", "client_endpoint", "thread_id")
                    changed = current is None or any(seen.get(k) not in (None, "") and seen[k] != current.get(k) for k in fields)
                    if current and seen.get("holder") and seen.get("trx_started") and seen["trx_started"] != current.get("trx_started"):
                        changed = True
                    if changed or not why:
                        state["skipped"] += 1
                        continue
                    plan = build_kill_statements({"node_id": node, "role": "secondary", "hint_style": self.reader.config()["instances"][instance].get("standbyHint", "FORCE_NODE")},
                                                 [current], mode="connection", snapshot_us=fresh["observed_at_us"], generated_us=self.wall_us())
                    if not plan["statements"]:
                        state["skipped"] += 1
                        continue
                    sql = plan["statements"][0]
                    if not sql.startswith(hint):
                        raise ValueError("读取与执行的备节点路由不一致")
                    action = self.store.action_started(instance, node, current["session_id"], self.wall_us(),
                                                       {"identity": fresh["identity"], "session": current, "reasons": why, "statement": sql})
                    result: dict[str, Any] = {"kill_returned_ok": False}
                    try:
                        with connection.cursor() as cursor:
                            cursor.execute(sql)
                        result["kill_returned_ok"] = True
                        after = self._view(instance, node, connection)
                        if not same_node(fresh["identity"], after["identity"]):
                            raise ValueError("KILL 后核对落点变化，执行结果未知")
                        # The UI list may truncate ordinary sessions; query the exact backend ID for the verdict.
                        with connection.cursor() as cursor:
                            cursor.execute(hint + "SELECT ID FROM information_schema.PROCESSLIST WHERE ID=%s", (current["session_id"],))
                            remaining = list(cursor.fetchall())
                        result.update(checked_us=self.wall_us(), connection_remaining=bool(remaining),
                                      blocker_remaining=any(r["session_id"] == current["session_id"] and r.get("holder") for r in after["sessions"]),
                                      locks_after=after["holders"])
                        status = "still_present" if remaining else "terminated"
                        self.store.action_finished(action, status, result)
                        state["terminated"] += int(not remaining)
                        if remaining:
                            state["errors"].append({"session_id": current["session_id"], "message": "KILL 已返回，但服务端连接仍存在"})
                        LOGGER.warning("session auto kill: instance=%s node=%s session=%s reasons=%s status=%s action=%s",
                                       instance, node, current["session_id"], ",".join(why), status, action)
                    except Exception as exc:
                        result.update(error_type=type(exc).__name__, error=str(exc)[:300], checked_us=self.wall_us())
                        self.store.action_finished(action, "unknown" if result["kill_returned_ok"] else "error", result)
                        state["errors"].append({"session_id": current["session_id"], "message": result["error"]})
                        LOGGER.exception("session auto kill failed: instance=%s node=%s action=%s", instance, node, action)
                        # A permission or broken-channel error cannot succeed on other sessions on this same connection.
                        break
        except Exception as exc:
            state["errors"].append({"message": f"{type(exc).__name__}: {str(exc)[:300]}"})
            LOGGER.exception("session auto kill scan failed: instance=%s node=%s", instance, node)
        finally:
            with self._lock:
                self._nodes[instance, node] = state
        return state

    def status(self) -> dict[str, Any]:
        try:
            config = load_config(self.data_dir)
        except Exception as exc:
            config = {"enabled": False, "instances": [], "error": str(exc)[:300]}
        with self._lock:
            nodes = [{"instance_id": inst, "node_id": node, **state} for (inst, node), state in sorted(self._nodes.items())
                     if inst in config["instances"]]
        return {**config, "roles": ["secondary"], "sql_over_seconds": HOUR_SECONDS, "transaction_over_seconds": HOUR_SECONDS,
                "mdl_immediate": True, "nodes": nodes, "recent_actions": self.store.recent_actions()}
