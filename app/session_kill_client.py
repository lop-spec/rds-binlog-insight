from __future__ import annotations

import json
import socket
from pathlib import Path
from typing import Any

SOCKET_RELATIVE = "session-kill-executor/executor.sock"
MAX_MESSAGE_BYTES = 32768


class KillExecutorError(RuntimeError):
    def __init__(self, message: str, kill_returned_ok: bool | None = None) -> None:
        super().__init__(message)
        self.kill_returned_ok = kill_returned_ok


class SessionKillClient:
    def __init__(self, data_dir: Path) -> None:
        self.socket_path = Path(data_dir) / SOCKET_RELATIVE

    def terminate(self, instance: str, node: str, identity: dict[str, Any], session: dict[str, Any]) -> dict[str, Any]:
        request = {"instance": instance, "node": node,
                   "identity": {k: identity[k] for k in ("server_id", "hostname", "server_uuid", "read_only")},
                   "session": {k: session[k] for k in ("session_id", "user", "client_endpoint", "trx_started", "thread_id") if k in session}}
        payload = json.dumps(request).encode() + b"\n"
        if len(payload) > MAX_MESSAGE_BYTES:
            raise ValueError("结束连接请求过长")
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(30)
            client.connect(str(self.socket_path))
            client.sendall(payload)
            with client.makefile("rb") as stream:
                raw = stream.readline(MAX_MESSAGE_BYTES + 1)
        if not raw.endswith(b"\n") or len(raw) > MAX_MESSAGE_BYTES:
            raise KillExecutorError("专用执行器未返回完整结果，执行结果未知")
        result = json.loads(raw)
        if not result.get("ok"):
            raise KillExecutorError(str(result.get("message") or "专用执行器拒绝请求"), result.get("kill_returned_ok"))
        return result
