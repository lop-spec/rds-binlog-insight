from __future__ import annotations

import time
from typing import Any

from .direct_sessions import INTERNAL_USERS, SESSION_SQL, build_data
from .session_kill_policy import same_node
from .session_locks import lock_data
from .session_view import build_session_view

IDENTITY_SQL = "SELECT @@server_id,@@read_only,@@hostname,@@server_uuid"
PENDING_SQL = """SELECT /*+ MAX_EXECUTION_TIME({max_ms}) */
 m.OBJECT_SCHEMA,m.OBJECT_NAME,m.LOCK_TYPE,COUNT(*),MIN(m.OWNER_THREAD_ID),MAX(m.OWNER_THREAD_ID),
 SUM(pt.PROCESSLIST_ID IS NULL)
 FROM performance_schema.metadata_locks m
 LEFT JOIN performance_schema.threads pt ON pt.THREAD_ID=m.OWNER_THREAD_ID
 WHERE m.OBJECT_TYPE='TABLE' AND m.LOCK_STATUS='PENDING' {target}
 GROUP BY m.OBJECT_SCHEMA,m.OBJECT_NAME,m.LOCK_TYPE"""
LOCK_SQL = """SELECT /*+ MAX_EXECUTION_TIME({max_ms}) */ @@server_id,@@hostname,
 m.OBJECT_SCHEMA,m.OBJECT_NAME,m.LOCK_TYPE,m.LOCK_DURATION,m.LOCK_STATUS,m.OWNER_THREAD_ID,
 t.PROCESSLIST_ID,t.PROCESSLIST_USER,t.PROCESSLIST_HOST,t.PROCESSLIST_DB,
 t.PROCESSLIST_COMMAND,t.PROCESSLIST_TIME,t.PROCESSLIST_STATE,t.PROCESSLIST_INFO,t.NAME
 FROM performance_schema.metadata_locks m
 LEFT JOIN performance_schema.threads t ON t.THREAD_ID=m.OWNER_THREAD_ID
 WHERE m.OBJECT_TYPE='TABLE' AND ({objects}) AND
 ((m.LOCK_STATUS='GRANTED' {target}) OR (m.LOCK_STATUS='PENDING' AND m.OWNER_THREAD_ID IN ({waiters})))"""


class KillSessionReader:
    def __init__(self, reader) -> None:
        self.reader = reader

    def read(self, instance: str, node: str, connection, session_id: int | None = None) -> dict[str, Any]:
        started = time.monotonic()
        config = self.reader.config()
        hint, host, port, _, _ = self.reader._endpoint(instance, node)
        if not hint or not self.reader.enabled_for(instance):
            raise ValueError("自动处理要求已启用的备节点只读路径")
        max_ms = int(config["maxExecutionMs"])
        with connection.cursor() as cursor:
            cursor.execute(hint + IDENTITY_SQL)
            sid, ro, hostname, uuid = cursor.fetchone()
            identity = {"server_id": int(sid), "read_only": int(ro), "hostname": str(hostname), "server_uuid": str(uuid),
                        "endpoint": f"{host}:{port}"}
            if not same_node(identity, identity):
                raise ValueError("自动处理只允许实际 read_only=1 的节点")
            target = ""
            params = ()
            if session_id is not None:
                if type(session_id) is not int or session_id <= 0:
                    raise ValueError("会话号必须是正整数")
                target = """AND EXISTS (SELECT 1 FROM performance_schema.metadata_locks own
 JOIN performance_schema.threads ot ON ot.THREAD_ID=own.OWNER_THREAD_ID
 WHERE own.OBJECT_TYPE=m.OBJECT_TYPE AND own.OBJECT_SCHEMA <=> m.OBJECT_SCHEMA
 AND own.OBJECT_NAME <=> m.OBJECT_NAME AND own.LOCK_STATUS='GRANTED' AND ot.PROCESSLIST_ID=%s)"""
                params = (session_id,)
            cursor.execute(hint + PENDING_SQL.format(max_ms=max_ms, target=target), params)
            pending = list(cursor.fetchall())
            locks = []
            missing = sum(int(r[6]) for r in pending)
            if pending:
                objects = sorted({(r[0], r[1]) for r in pending}, key=repr)
                # 两个不同等待线程的代表足以排除同线程自有锁，不随排队数量展开关系。
                waiters = sorted({int(t) for r in pending for t in (r[4], r[5]) if t is not None})
                object_filter = " OR ".join("(m.OBJECT_SCHEMA <=> %s AND m.OBJECT_NAME <=> %s)" for _ in objects)
                lock_params = [value for obj in objects for value in obj]
                if session_id is not None:
                    lock_params.append(session_id)
                lock_params.extend(waiters)
                sql = LOCK_SQL.format(max_ms=max_ms, objects=object_filter,
                                      target="AND t.PROCESSLIST_ID=%s" if session_id is not None else "",
                                      waiters=",".join("%s" for _ in waiters) or "NULL")
                cursor.execute(hint + sql, lock_params)
                evidence = lock_data(list(cursor.fetchall()), identity["server_id"], identity["hostname"])
                locks = evidence["locks"]
                missing += evidence["missing_owners"]
                returned_waiters = {lock["thread_id"] for lock in locks if lock["status"] == "PENDING"}
                missing += len(set(waiters) - returned_waiters)
            ids = {lock["session_id"] for lock in locks if lock["status"] == "GRANTED"}
            if session_id is not None:
                ids.add(session_id)
            rows = []
            users = list(dict.fromkeys([*INTERNAL_USERS, *config["excludeUsers"]]))
            if ids:
                sql = SESSION_SQL.format(max_ms=max_ms, users=",".join("%s" for _ in users))
                sql += " AND p.ID IN (" + ",".join("%s" for _ in ids) + ")"
                cursor.execute(hint + sql, [*users, *sorted(ids)])
                rows = list(cursor.fetchall())
                if any(not same_node(identity, {"server_id": int(r[0]), "read_only": int(r[1]),
                                               "hostname": str(r[-2]), "server_uuid": str(r[-1])}) for r in rows):
                    raise ValueError("锁关系与连接身份来自不同节点")
        with self.reader._lock:
            key = (instance, identity["server_id"])
            if key in self.reader._owner and self.reader._owner[key] != node:
                raise ValueError("实际节点已被其他节点路由认领")
            self.reader._owner[key] = node
        data, _, _ = build_data(rows, time.time())
        known = {item["SessionId"]: item for item in data["SessionData"]["SessionList"]}
        for lock in locks:
            if lock["session_id"] not in known:
                known[lock["session_id"]] = {"SessionId": lock["session_id"], "User": lock["user"], "Client": lock["client"],
                    "DbName": lock["database"], "Command": lock["command"], "State": lock["state"],
                    "Time": lock["seconds"], "SqlText": lock["sql"]}
        for item in known.values():
            if item["User"] in users:
                item["ProtectedReason"] = "云内部账号"
        data["SessionData"]["SessionList"] = list(known.values())
        data["SessionData"]["TotalSessionCount"] = len(known)
        data["MetadataLocks"] = {"status": "partial" if missing else "ok", "missing_owners": missing, "locks": locks}
        identity["elapsed_ms"] = round((time.monotonic() - started) * 1000, 1)
        data["Direct"] = identity
        view = build_session_view(data, time.time_ns() // 1000)
        view.update(source="mysql", pending_lock_requests=sum(int(r[3]) for r in pending),
                    waiter_scope="representative_threads", session_scope="kill_candidates")
        return view

    def remaining(self, instance: str, node: str, connection, identity: dict[str, Any], session_id: int) -> bool:
        hint = self.reader._endpoint(instance, node)[0]
        with connection.cursor() as cursor:
            cursor.execute(hint + "SELECT @@server_id,@@read_only,@@hostname,@@server_uuid,"
                           "EXISTS(SELECT 1 FROM information_schema.PROCESSLIST WHERE ID=%s)", (session_id,))
            sid, ro, hostname, uuid, exists = cursor.fetchone()
        if not same_node(identity, {"server_id": int(sid), "read_only": int(ro), "hostname": str(hostname), "server_uuid": str(uuid)}):
            raise ValueError("KILL 后节点身份变化，执行结果未知")
        return bool(exists)
