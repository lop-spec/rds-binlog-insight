"""Read table MDL owners, not age-based guesses. All SQL here is SELECT only."""
from collections import defaultdict

# MySQL 8.0 sql/mdl.cc, MDL_lock::m_object_lock_strategy granted compatibility matrix.
# Only TABLE objects use this matrix here; a pending request is never treated as a granted lock.
X = {"EXCLUSIVE"}
NR = X | {"SHARED_NO_READ_WRITE"}
INCOMPATIBLE = {
    "SHARED": X, "SHARED_HIGH_PRIO": X, "SHARED_READ": NR,
    "SHARED_WRITE": NR | {"SHARED_READ_ONLY", "SHARED_NO_WRITE"},
    "SHARED_WRITE_LOW_PRIO": NR | {"SHARED_READ_ONLY", "SHARED_NO_WRITE"},
    "SHARED_UPGRADABLE": NR | {"SHARED_UPGRADABLE", "SHARED_NO_WRITE"},
    "SHARED_READ_ONLY": NR | {"SHARED_WRITE", "SHARED_WRITE_LOW_PRIO"},
    "SHARED_NO_WRITE": NR | {"SHARED_UPGRADABLE", "SHARED_NO_WRITE", "SHARED_WRITE", "SHARED_WRITE_LOW_PRIO"},
    "SHARED_NO_READ_WRITE": NR | {"SHARED_READ", "SHARED_WRITE", "SHARED_WRITE_LOW_PRIO", "SHARED_UPGRADABLE", "SHARED_READ_ONLY", "SHARED_NO_WRITE"},
    "EXCLUSIVE": {"SHARED", "SHARED_HIGH_PRIO", "SHARED_READ", "SHARED_WRITE", "SHARED_WRITE_LOW_PRIO", "SHARED_UPGRADABLE", "SHARED_READ_ONLY", "SHARED_NO_WRITE", "SHARED_NO_READ_WRITE", "EXCLUSIVE"},
}

# Fetch each lock once, not a waiter x owner SQL cross product. The object index restricts the second scan.
MDL_SQL = """SELECT /*+ MAX_EXECUTION_TIME({max_ms}) */ @@server_id, @@hostname,
 m.OBJECT_SCHEMA,m.OBJECT_NAME,m.LOCK_TYPE,m.LOCK_DURATION,m.LOCK_STATUS,m.OWNER_THREAD_ID,
 t.PROCESSLIST_ID,t.PROCESSLIST_USER,t.PROCESSLIST_HOST,t.PROCESSLIST_DB,
 t.PROCESSLIST_COMMAND,t.PROCESSLIST_TIME,t.PROCESSLIST_STATE,t.PROCESSLIST_INFO,t.NAME
 FROM performance_schema.metadata_locks m
 JOIN (SELECT DISTINCT OBJECT_TYPE,OBJECT_SCHEMA,OBJECT_NAME FROM performance_schema.metadata_locks
       WHERE OBJECT_TYPE='TABLE' AND LOCK_STATUS='PENDING') w
 ON m.OBJECT_TYPE=w.OBJECT_TYPE AND m.OBJECT_SCHEMA <=> w.OBJECT_SCHEMA AND m.OBJECT_NAME <=> w.OBJECT_NAME
 LEFT JOIN performance_schema.threads t ON t.THREAD_ID=m.OWNER_THREAD_ID
 WHERE m.LOCK_STATUS IN ('GRANTED','PENDING')"""


def lock_data(rows, server_id, hostname):
    locks, missing = [], 0
    for sid, host, schema, table, kind, duration, status, thread, ident, user, client, db, cmd, seconds, state, sql, name in rows:
        if int(sid) != server_id or str(host) != hostname:
            raise ValueError("锁明细与会话落在不同节点")
        if ident is None:
            missing += 1
            continue
        locks.append({"schema": str(schema or ""), "table": str(table or ""), "type": str(kind),
                      "duration": str(duration), "status": str(status), "thread_id": int(thread), "session_id": int(ident),
                      "user": str(user or ""), "client": str(client or ""), "database": str(db or ""),
                      "command": str(cmd or ""), "seconds": int(seconds or 0), "state": str(state or ""),
                      "sql": str(sql or ""), "thread_name": str(name or "")})
    return {"status": "partial" if missing else "ok", "missing_owners": missing, "locks": locks}


def apply_locks(sessions, evidence):
    """Attach proven blockers and their direct victims. Compatible reads and unrelated old transactions stay out."""
    by_id = {r["session_id"]: r for r in sessions}
    objects = defaultdict(list)
    for lock in evidence.get("locks", []):
        objects[(lock["schema"], lock["table"])].append(lock)
        row = by_id.get(lock["session_id"])
        if row:
            row["thread_id"] = lock["thread_id"]
            if lock["thread_name"].startswith(("thread/sql/replica", "thread/sql/slave")):
                row["protected"] = "复制 / 系统线程"
            if lock["status"] == "PENDING":
                row["waiting"] = row["active"] = True
                if "lock_wait" not in row["kinds"]:
                    row["kinds"].append("lock_wait")
                row.setdefault("waiting_locks", []).append({k: lock[k] for k in ("schema", "table", "type")})
    for (schema, table), locks in objects.items():
        granted = [l for l in locks if l["status"] == "GRANTED"]
        for waiter in (l for l in locks if l["status"] == "PENDING"):
            incompatible = INCOMPATIBLE.get(waiter["type"], set())
            for owner in granted:
                if owner["thread_id"] == waiter["thread_id"] or owner["type"] not in incompatible:
                    continue
                row = by_id.get(owner["session_id"])
                if row is None:
                    continue
                edge = {"schema": schema, "table": table, "held_lock": owner["type"], "requested_lock": waiter["type"],
                        "waiting_session_id": waiter["session_id"], "waiting_sql": waiter["sql"]}
                if edge not in row.setdefault("blocking", []):
                    row["blocking"].append(edge)
                row.update(holder=True, holder_basis="metadata_locks", active=True)
                if "mdl_blocker" not in row["kinds"]:
                    row["kinds"].insert(0, "mdl_blocker")
                victim = by_id.get(waiter["session_id"])
                if victim is not None:
                    ids = victim.setdefault("blocking_session_ids", [])
                    if row["session_id"] not in ids:
                        ids.append(row["session_id"])
    waiters = [r for r in sessions if r["waiting"]]
    holders = [r for r in sessions if r["holder"]]
    for rank, row in enumerate(sorted(holders, key=lambda r: (-len(r["blocking"]), r["session_id"])), 1):
        row["holder_rank"] = rank
    return {"waiters": len(waiters), "oldest_wait_s": max((r["seconds"] for r in waiters), default=0),
            "candidates": 0, "confirmed": len(holders), "status": evidence.get("status", "unavailable"),
            "message": evidence.get("message", ""), "missing_owners": evidence.get("missing_owners", 0)}
