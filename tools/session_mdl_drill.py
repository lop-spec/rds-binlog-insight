"""Disposable MySQL 8.0 drill: idle read transactions -> rename -> COM_STMT_PREPARE.
Run only in the CI-created session-mysql network namespace; no production config is read.
"""
import json
import os
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pymysql
from pymysql.constants import COMMAND

from app.direct_sessions import DirectSessionReader
from app.live_sessions import LiveSessions
from app.session_collector import SessionCollector, DEFAULT_CONFIG
from app.session_auto_kill import SessionAutoKill
from app.session_service import SessionService
from app.session_store import SessionStore


def connect(user="root"):
    return pymysql.connect(host="127.0.0.1", port=3306, user=user, password="", autocommit=True,
                           connect_timeout=2, read_timeout=20)


def query(c, sql):
    with c.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def until(fn):
    end = time.monotonic() + 20
    while True:
        result = fn()
        if result:
            return result
        if time.monotonic() > end:
            raise AssertionError("native MySQL did not reach the required state")
        time.sleep(.05)


def main():
    assert os.environ.get("SESSION_MDL_CI") == "1", "Only run in the disposable CI database"
    admin = until(lambda: try_connect())
    query(admin, "CREATE DATABASE mdl_drill")
    query(admin, "CREATE TABLE mdl_drill.products (id BIGINT PRIMARY KEY)")
    query(admin, "INSERT INTO mdl_drill.products VALUES (1)")
    query(admin, "CREATE TABLE mdl_drill.unrelated (id BIGINT PRIMARY KEY)")
    query(admin, "CREATE USER 'session_reader'@'%' IDENTIFIED BY ''")
    query(admin, "GRANT SELECT, PROCESS ON *.* TO 'session_reader'@'%'")
    query(admin, "CREATE USER 'session_app'@'%' IDENTIFIED BY ''")
    query(admin, "GRANT SELECT ON mdl_drill.* TO 'session_app'@'%'")
    query(admin, "SET GLOBAL read_only=ON")
    unrelated = connect()
    query(unrelated, "START TRANSACTION READ ONLY")
    query(unrelated, "SELECT * FROM mdl_drill.unrelated")
    holders, ids = [], []
    for _ in range(2):
        c = connect("session_app")
        query(c, "START TRANSACTION READ ONLY")
        query(c, "SELECT * FROM mdl_drill.products")
        holders.append(c)
        ids.append(query(c, "SELECT CONNECTION_ID()")[0][0])
    ddl, prepared = connect(), connect()
    ddl_id = query(ddl, "SELECT CONNECTION_ID()")[0][0]
    prep_id = query(prepared, "SELECT CONNECTION_ID()")[0][0]
    errors = []
    def rename():
        try:
            query(ddl, "RENAME TABLE mdl_drill.products TO mdl_drill.old_products")
        except Exception as exc:
            errors.append(str(exc))
    def prepare():
        try:
            prepared._execute_command(COMMAND.COM_STMT_PREPARE, b"SELECT * FROM mdl_drill.products")
            prepared._read_packet()
        except pymysql.err.ProgrammingError as exc:
            # The rename completed: the original table name no longer exists, proving this prepare resumed.
            assert exc.args[0] == 1146, str(exc)
        except Exception as exc:
            errors.append(str(exc))
    rename_thread = threading.Thread(target=rename)
    rename_thread.start()
    until(lambda: query(admin, f"SELECT ID FROM information_schema.PROCESSLIST WHERE ID={ddl_id} AND STATE='Waiting for table metadata lock'"))
    prepare_thread = threading.Thread(target=prepare)
    prepare_thread.start()
    until(lambda: query(admin, f"SELECT ID FROM information_schema.PROCESSLIST WHERE ID={prep_id} AND COMMAND='Prepare' AND STATE='Waiting for table metadata lock'"))
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        (d / "session-direct.json").write_text(json.dumps({"enabled":True,"instances":{"rm-drill":{"primaryHost":"127.0.0.1"}}}))
        instance = SimpleNamespace(instance_id="rm-drill",host="127.0.0.1",port=3306,user="session_reader",password="")
        roles = lambda _: {"rn-drill":{"role":"secondary","zone":"test"}}
        reader = DirectSessionReader(d, instances=lambda:[instance], roles=roles)
        live = LiveSessions(lambda _: (_ for _ in ()).throw(AssertionError("DAS not used in native drill")), direct=reader)
        store = SessionStore(d / "sessions.sqlite3")
        pairs = lambda:[("rm-drill","rn-drill")]
        collector = SessionCollector(live,store,config_loader=lambda:dict(DEFAULT_CONFIG),nodes=pairs,default_instances=lambda:["rm-drill"])
        service = SessionService(live,store,collector,nodes=pairs,roles=roles)
        view = service.overview("rm-drill","rn-drill",{"blocking_s":30,"trx_s":30,"idle_trx_s":10})["nodes"][0]
        blockers = [s for s in view["sessions"] if s["holder"]]
        assert {s["session_id"] for s in blockers} == set(ids), blockers
        assert all(s["command"] == "Sleep" and "mdl_blocker" in s["kinds"] for s in blockers)
        assert view["holders"]["status"] == "ok"
        prep = next(s for s in view["sessions"] if s["session_id"] == prep_id)
        assert prep["command"] == "Prepare" and prep["waiting"] and "lock_wait" in prep["kinds"]
        payload = {"instance":"rm-drill","purpose":"mdl_blockers","mode":"connection","nodes":[{
            "node_id":"rn-drill","snapshot_us":view["observed_at_us"],"identity":view["identity"],"sessions":blockers}]}
        generated = service.kill_statements(payload)
        assert set(generated["session_ids"]) == set(ids)
        assert all("KILL CONNECTION" in s and s.startswith("/*FORCE_NODE='rn-drill'*/") for s in generated["statements"])
        store.record("rm-drill","rn-drill",view)
        history = store.history("rm-drill","rn-drill",view["observed_at_us"],view["observed_at_us"])
        assert len([s for s in history["sessions"] if s["holder"] and s["blocking"]]) == 2
        # The same feature must also work as the owner-enabled background action, on a read-only node.
        # Native MySQL ignores proxy comments; the RDS per-node route is independently checked in deployment.
        (d / "session-auto-kill.json").write_text(json.dumps({"enabled": True, "instances": ["rm-drill"]}))
        auto = SessionAutoKill(d, reader, store, roles=roles)
        collector._after_record = auto.process
        collector._action_status = auto.status
        live.view("rm-drill", "rn-drill", lambda data, stamp: data, fresh=True)
        assert collector.read_one("rm-drill", "rn-drill", DEFAULT_CONFIG)
        denied = store.recent_actions()[0]
        assert denied["status"] == "error" and "1095" in denied["result"]["error"], denied
        assert query(admin, "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID IN (%s,%s)" % tuple(ids))[0][0] == 2
        query(admin, "GRANT CONNECTION_ADMIN ON *.* TO 'session_reader'@'%'")
        assert collector.read_one("rm-drill", "rn-drill", DEFAULT_CONFIG)
        actions = [a for a in store.recent_actions() if a["status"] == "terminated"]
        assert {a["session_id"] for a in actions} == set(ids), actions
        assert all(a["evidence"]["reasons"] == ["mdl_blocker"] and not a["result"]["connection_remaining"] for a in actions)
        assert query(unrelated, "SELECT 1") == ((1,),), "unrelated read transaction must survive"
        rename_thread.join(10)
        prepare_thread.join(10)
        assert not rename_thread.is_alive() and not prepare_thread.is_alive() and not errors, errors
        assert query(admin,"SHOW TABLES FROM mdl_drill LIKE 'old_products'")
        final = live.view("rm-drill","rn-drill",lambda data,stamp: __import__('app.session_view',fromlist=['build_session_view']).build_session_view(data,stamp),fresh=True)
        assert final["holders"]["waiters"] == 0 and final["holders"]["confirmed"] == 0
        assert service.kill_statements(payload)["statements"] == [], "old ended connections must not be generated again"
        print(json.dumps({"native_mysql":query(admin,"SELECT VERSION()")[0][0],"proven_idle_read_holders":2,"prepare_abnormal":True,
                          "automatic_kills_executed":2,"connection_admin_required":True,"unrelated_transaction_preserved":True,
                          "rename_completed":True,"lock_waits_after":0,"stale_selection_kills":0}))
    for c in [unrelated,ddl,prepared,*holders,admin]:
        try:c.close()
        except Exception:pass


def try_connect():
    try:return connect()
    except pymysql.err.OperationalError:return None


if __name__ == "__main__":
    main()
