from __future__ import annotations

import argparse
import configparser
import json
import logging
import os
import socket
import socketserver
import threading
from pathlib import Path
from typing import Any

import pymysql

from .direct_sessions import DirectSessionReader
from .schema_diff import load_instances
from .session_kill_client import MAX_MESSAGE_BYTES, SOCKET_RELATIVE
from .session_kill_policy import reasons, same_node, same_session
from .session_kill_reader import KillSessionReader

LOGGER = logging.getLogger(__name__)
IDENTITY_SQL = "SELECT CURRENT_USER(),@@server_id,@@hostname,@@server_uuid,@@read_only"


class RootKillExecutor:
    def __init__(self, data_dir: Path, policy_path: Path) -> None:
        self.data_dir = Path(data_dir)
        self.policy = json.loads(Path(policy_path).read_text(encoding="utf-8"))
        if set(self.policy) != {"instance", "host", "port", "readUser", "credentialFile"}:
            raise ValueError("专用执行器配置字段不完整")
        self.reader = DirectSessionReader(self.data_dir, instances=self._instances, roles=self._roles)
        self.target_reader = KillSessionReader(self.reader)
        self._node_locks: dict[str, threading.Lock] = {}
        self._lock = threading.Lock()

    def _instances(self):
        items = load_instances({"RDS_BINLOG_SCHEMA_CONFIG": str(self.data_dir / "schema-instances.json")})
        selected = [item for item in items if item.instance_id == self.policy["instance"]]
        if len(selected) != 1 or selected[0].user != self.policy["readUser"] or selected[0].user.lower() == "root" or selected[0].host != self.policy["host"] or selected[0].port != self.policy["port"]:
            raise ValueError("只读身份或实例地址与执行器配置不一致")
        return selected

    def _roles(self, instance: str):
        registry = json.loads((self.data_dir / "slow-log-instances.json").read_text(encoding="utf-8"))
        # 只提供代理节点路径；实际 read_only 必须为 1，主节点不能通过执行检查。
        return {item["nodeId"]: {"role": "secondary"} for item in registry["instances"]
                if item["instanceId"] == instance and item.get("nodeId") and item.get("enabled", True)}

    @staticmethod
    def validate(request: Any) -> None:
        if not isinstance(request, dict) or set(request) != {"instance", "node", "identity", "session"}:
            raise ValueError("仅接受固定的结束连接请求，不接受 SQL")
        identity, session = request["identity"], request["session"]
        if not isinstance(identity, dict) or set(identity) != {"server_id", "hostname", "server_uuid", "read_only"}:
            raise ValueError("必须提供完整节点身份")
        fields = {"session_id", "user", "client_endpoint", "trx_started", "thread_id"}
        if not isinstance(session, dict) or not set(session).issubset(fields) or not {"session_id", "user", "client_endpoint"}.issubset(session):
            raise ValueError("连接身份字段不完整")
        if type(session["session_id"]) is not int or session["session_id"] <= 0:
            raise ValueError("连接号必须是正整数")
        if identity["read_only"] != 1 or not session["user"] or not session["client_endpoint"]:
            raise ValueError("仅接受备节点上的已识别连接")

    def terminate(self, request: dict[str, Any]) -> dict[str, Any]:
        self.validate(request)
        instance, node = request["instance"], request["node"]
        if instance != self.policy["instance"] or node not in self._roles(instance):
            raise ValueError("实例或节点不属于本执行器")
        if not self.reader.enabled_for(instance):
            raise ValueError("实例直连读取未启用")
        auto = json.loads((self.data_dir / "session-auto-kill.json").read_text(encoding="utf-8"))
        if auto.get("enabled") is not True or instance not in auto.get("instances", []):
            raise ValueError("自动处理已关闭")
        with self._lock:
            node_lock = self._node_locks.setdefault(node, threading.Lock())
        with node_lock, self.reader.connection(instance, node) as (hint, readonly):
            if not hint:
                raise ValueError("缺少备节点路由")
            # 口令只在这个进程原位读取，不通过 socket、环境或命令参数传递。
            credential = configparser.ConfigParser(interpolation=None, strict=False)
            if not credential.read(self.policy["credentialFile"], encoding="utf-8") or credential["mysql"].get("user") != "root":
                raise ValueError("专用执行器缺少指定的 root 凭据")
            root = pymysql.connect(host=self.policy["host"], port=self.policy["port"], user="root",
                                   password=credential["mysql"]["password"], autocommit=True, charset="utf8mb4",
                                   connect_timeout=3, read_timeout=8, write_timeout=8)
            try:
                with root.cursor() as cursor:
                    cursor.execute(hint + IDENTITY_SQL)
                    account, sid, hostname, server_uuid, ro = cursor.fetchone()
                    identity = {"server_id": int(sid), "hostname": str(hostname), "server_uuid": str(server_uuid), "read_only": int(ro)}
                    if account.split("@")[0] != "root" or not same_node(request["identity"], identity):
                        raise ValueError("root 连接的身份或节点不符合要求")
                    fresh = self.target_reader.read(instance, node, readonly, request["session"]["session_id"])
                    if not same_node(identity, fresh["identity"]):
                        raise ValueError("只读复核与执行连接的节点不同")
                    current = next((row for row in fresh["sessions"] if row["session_id"] == request["session"]["session_id"]), None)
                    why = reasons(current, fresh) if current else []
                    if current is None or not same_session(request["session"], current) or not why:
                        return {"ok": True, "kill_returned_ok": False, "skipped": "连接已变化或不再满足处理条件"}
                    # root 的业务动作只有这一条，由整数连接号生成，调用方不能提供 SQL。
                    try:
                        cursor.execute(hint + "KILL CONNECTION " + str(current["session_id"]))
                    except pymysql.err.OperationalError as exc:
                        if exc.args[0] != 1094:
                            raise
                        return {"ok": True, "kill_returned_ok": False, "already_gone": True,
                                "skipped": "连接在执行前已结束", "executor": account, "identity": identity}
                    LOGGER.warning("root connection terminated instance=%s node=%s id=%s reasons=%s", instance, node, current["session_id"], ",".join(why))
                    return {"ok": True, "kill_returned_ok": True, "executor": account, "identity": identity, "reasons": why}
            finally:
                root.close()


class KillServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = False
    daemon_threads = True

    def __init__(self, path: Path, executor: RootKillExecutor):
        self.address_family = socket.AF_UNIX
        self.executor = executor
        super().__init__(str(path), KillHandler)

    def server_bind(self):
        self.socket.bind(self.server_address)


class KillHandler(socketserver.StreamRequestHandler):
    timeout = 30

    def handle(self):
        raw = self.rfile.readline(MAX_MESSAGE_BYTES + 1)
        try:
            if len(raw) > MAX_MESSAGE_BYTES or not raw.endswith(b"\n"):
                raise ValueError("请求格式不符合要求")
            result = self.server.executor.terminate(json.loads(raw))
        except ValueError as exc:
            result = {"ok": False, "message": str(exc), "kill_returned_ok": False}
        except Exception as exc:
            # 不回传配置正文或数据库异常原文，防止凭据进入接口与日志。
            code = exc.args[0] if exc.args and type(exc.args[0]) is int else None
            LOGGER.error("root kill executor failed type=%s code=%s", type(exc).__name__, code)
            result = {"ok": False, "message": f"专用执行器失败：{type(exc).__name__}（{code}）", "kill_returned_ok": None}
        self.wfile.write(json.dumps(result).encode() + b"\n")


def serve(data_dir: Path, policy_path: Path, socket_path: Path) -> None:
    socket_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(socket_path.parent, 0o700)
    socket_path.unlink(missing_ok=True)
    with KillServer(socket_path, RootKillExecutor(data_dir, policy_path)) as server:
        os.chmod(socket_path, 0o600)
        server.serve_forever()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--socket", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    serve(args.data_dir, args.policy, args.socket)


if __name__ == "__main__":
    main()
