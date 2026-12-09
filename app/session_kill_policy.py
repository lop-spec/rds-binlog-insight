from __future__ import annotations

from typing import Any

HOUR_SECONDS = 3600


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


def same_session(before: dict[str, Any], after: dict[str, Any]) -> bool:
    return all(before.get(k) in (None, "") or before[k] == after.get(k)
               for k in ("session_id", "user", "client_endpoint", "thread_id", "trx_started"))
