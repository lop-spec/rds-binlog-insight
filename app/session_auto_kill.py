from __future__ import annotations

import json
import logging
import threading
import time
from contextlib import nullcontext
from pathlib import Path
from typing import Any, Callable

from .session_view import build_kill_statements, build_session_view
from .session_kill_client import SessionKillClient
from .session_kill_policy import HOUR_SECONDS, reasons
from .session_kill_reader import KillSessionReader

LOGGER = logging.getLogger(__name__)
CONFIG_NAME = "session-auto-kill.json"
MDL_INTERVAL_SECONDS = 1.0
LONG_SCAN_SECONDS = 60.0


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


class SessionAutoKill:
    def __init__(self, data_dir: Path, reader, store, *, roles: Callable,
                 wall_us: Callable[[], int] = lambda: time.time_ns() // 1000) -> None:
        self.data_dir, self.reader, self.store, self.roles, self.wall_us = Path(data_dir), reader, store, roles, wall_us
        self.executor = SessionKillClient(self.data_dir)
        self.target_reader = KillSessionReader(reader)
        self._nodes: dict[tuple[str, str], dict[str, Any]] = {}
        self._workers: dict[tuple[str, str], threading.Thread] = {}
        self._targets: set[tuple[str, str]] = set()
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._loop_error = ""

    def _enabled(self, instance: str, node: str) -> bool:
        config = load_config(self.data_dir)
        return bool(config["enabled"] and instance in config["instances"] and
                    (self.roles(instance).get(node) or {}).get("role") == "secondary" and self.reader.enabled_for(instance))

    def process(self, instance: str, node: str, snapshot: dict[str, Any], *, connection=None) -> dict[str, Any]:
        started = time.monotonic()
        state: dict[str, Any] = {"checked_us": self.wall_us(), "eligible": 0, "terminated": 0, "skipped": 0, "errors": []}
        try:
            if not self._enabled(instance, node):
                state["scope"] = "disabled_or_primary_not_killed"
                return state
            state["scope"] = "secondary"
            candidates = [row for row in snapshot["sessions"] if reasons(row, snapshot)]
            state["eligible"] = len(candidates)
            if not candidates:
                return state
            if snapshot.get("source") != "mysql" or snapshot.get("identity", {}).get("read_only") != 1:
                raise ValueError("缺少备节点直连身份，不能将 DAS 或旧节点快照用于自动 KILL")
            hint = self.reader._endpoint(instance, node)[0]
            opened = self.reader.connection(instance, node) if connection is None else nullcontext((hint, connection))
            with opened as (hint, readonly):
                if not hint:
                    raise ValueError("自动 KILL 只能走带备节点 Hint 的只读代理，不允许主地址")
                for current in candidates:
                    if self._stop.is_set() or not self._enabled(instance, node):
                        break
                    plan = build_kill_statements({"node_id": node, "role": "secondary", "hint_style": self.reader.config()["instances"][instance].get("standbyHint", "FORCE_NODE")},
                                                 [current], mode="connection", snapshot_us=snapshot["observed_at_us"], generated_us=self.wall_us())
                    if not plan["statements"]:
                        state["skipped"] += 1
                        continue
                    sql = plan["statements"][0]
                    if not sql.startswith(hint):
                        raise ValueError("读取与执行的备节点路由不一致")
                    action = self.store.action_started(instance, node, current["session_id"], self.wall_us(),
                                                       {"identity": snapshot["identity"], "session": current,
                                                        "reasons": reasons(current, snapshot), "statement": sql})
                    result: dict[str, Any] = {"kill_returned_ok": False}
                    try:
                        result.update(self.executor.terminate(instance, node, snapshot["identity"], current))
                        remaining = self.target_reader.remaining(instance, node, readonly, snapshot["identity"], current["session_id"])
                        result.update(checked_us=self.wall_us(), connection_remaining=remaining)
                        if not remaining:
                            result["blocker_remaining"] = False
                        status = "skipped" if result.get("skipped") else "still_present" if remaining else "terminated"
                        self.store.action_finished(action, status, result)
                        state["terminated"] += int(status == "terminated")
                        state["skipped"] += int(status == "skipped")
                        if status == "still_present":
                            state["errors"].append({"session_id": current["session_id"], "message": "KILL 已返回，但服务端连接仍存在"})
                    except Exception as exc:
                        result.update(error_type=type(exc).__name__, error=str(exc)[:300], checked_us=self.wall_us())
                        result["kill_returned_ok"] = getattr(exc, "kill_returned_ok", None)
                        self.store.action_finished(action, "error" if result["kill_returned_ok"] is False else "unknown", result)
                        state["errors"].append({"session_id": current["session_id"], "message": result["error"]})
                        LOGGER.exception("session auto kill failed: instance=%s node=%s action=%s", instance, node, action)
                        break
        except Exception as exc:
            state["errors"].append({"message": f"{type(exc).__name__}: {str(exc)[:300]}"})
            LOGGER.exception("session auto kill scan failed: instance=%s node=%s", instance, node)
        finally:
            state["elapsed_ms"] = round((time.monotonic() - started) * 1000, 1)
            with self._lock:
                previous = self._nodes.get((instance, node), {})
                state["total_terminated"] = previous.get("total_terminated", 0) + state["terminated"]
                self._nodes[instance, node] = {**previous, **state}
        return state

    def _node_loop(self, instance: str, node: str) -> None:
        long_due = 0.0
        while not self._stop.is_set():
            started = time.monotonic()
            try:
                with self._lock:
                    selected = (instance, node) in self._targets
                if selected and self._enabled(instance, node):
                    with self.reader.connection(instance, node) as (_, connection):
                        while not self._stop.is_set() and self._enabled(instance, node):
                            view = self.target_reader.read(instance, node, connection)
                            state = self.process(instance, node, view, connection=connection)
                            with self._lock:
                                self._nodes[instance, node].update(pending_lock_requests=view["pending_lock_requests"],
                                    last_scan_us=self.wall_us(), scan_elapsed_ms=view["identity"]["elapsed_ms"])
                            if not state["eligible"] or state["errors"] or not state["terminated"]:
                                break
                        if not self._stop.is_set() and time.monotonic() >= long_due and self._enabled(instance, node):
                            long_due = time.monotonic() + LONG_SCAN_SECONDS
                            view = build_session_view(self.reader.read(instance, node, connection=connection), self.wall_us())
                            view["source"] = "mysql"
                            self.process(instance, node, view, connection=connection)
            except Exception as exc:
                with self._lock:
                    self._nodes.setdefault((instance, node), {}).update(checked_us=self.wall_us(),
                        errors=[{"message": f"{type(exc).__name__}: {str(exc)[:300]}"}])
                LOGGER.exception("session auto kill worker failed: instance=%s node=%s", instance, node)
            self._stop.wait(max(0.0, MDL_INTERVAL_SECONDS - (time.monotonic() - started)))

    def start(self, nodes: Callable[[], list[tuple[str, str]]]) -> None:
        if self._thread is not None:
            return

        def manage() -> None:
            while not self._stop.is_set():
                try:
                    targets = {pair for pair in nodes() if self._enabled(*pair)}
                    with self._lock:
                        self._targets = targets
                        for pair in targets:
                            if pair not in self._workers or not self._workers[pair].is_alive():
                                worker = threading.Thread(target=self._node_loop, args=pair, name="session-kill-" + pair[1], daemon=True)
                                self._workers[pair] = worker
                                worker.start()
                    self._loop_error = ""
                except Exception as exc:
                    self._loop_error = f"{type(exc).__name__}: {str(exc)[:300]}"
                    LOGGER.exception("session auto kill target discovery failed")
                self._stop.wait(MDL_INTERVAL_SECONDS)

        self._thread = threading.Thread(target=manage, name="session-kill-manager", daemon=True)
        self._thread.start()

    def shutdown(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1)

    def status(self) -> dict[str, Any]:
        try:
            config = load_config(self.data_dir)
        except Exception as exc:
            config = {"enabled": False, "instances": [], "error": str(exc)[:300]}
        with self._lock:
            nodes = [{"instance_id": inst, "node_id": node, **state,
                      "worker_running": bool(self._workers.get((inst, node)) and self._workers[inst, node].is_alive())}
                     for (inst, node), state in sorted(self._nodes.items()) if inst in config["instances"]]
        return {**config, "roles": ["secondary"], "sql_over_seconds": HOUR_SECONDS, "transaction_over_seconds": HOUR_SECONDS,
                "mdl_immediate": True, "mdl_interval_seconds": MDL_INTERVAL_SECONDS, "long_scan_seconds": LONG_SCAN_SECONDS,
                "parallel_nodes": True, "loop_error": self._loop_error,
                "read_user": "registered_readonly", "kill_executor": "isolated_root",
                "executor_available": self.executor.socket_path.is_socket(), "nodes": nodes, "recent_actions": self.store.recent_actions()}
