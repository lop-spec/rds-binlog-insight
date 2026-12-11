import json
import os
import socket
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pymysql
from pymysql.constants import COMMAND

from app.direct_sessions import DirectSessionReader
from app.live_sessions import LiveSessions
from app.session_auto_kill import SessionAutoKill
from app.session_collector import SessionCollector, DEFAULT_CONFIG
from app.session_kill_client import SessionKillClient, SOCKET_RELATIVE
from app.session_kill_executor import RootKillExecutor, KillServer, IDENTITY_SQL
from app.session_service import SessionService
from app.session_store import SessionStore
from app.session_view import build_session_view


def connect(user="root"):
    return pymysql.connect(host="127.0.0.1", port=3306, user=user, password="", autocommit=True,
                           connect_timeout=2, read_timeout=20)


def query(connection, sql):
    with connection.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchall()


def until(fn):
    end = time.monotonic() + 20
    while True:
        result = fn()
        if result:
            return result
        if time.monotonic() > end:
            raise AssertionError("MySQL 未进入演练要求的状态")
        time.sleep(.05)


def main():
    assert os.environ.get("SESSION_MDL_CI") == "1", "仅供隔离 CI 数据库"
    admin = until(try_connect)
    query(admin, "CREATE DATABASE mdl_drill")
    query(admin, "CREATE TABLE mdl_drill.products (id BIGINT PRIMARY KEY)")
    query(admin, "INSERT INTO mdl_drill.products VALUES (1)")
    query(admin, "CREATE TABLE mdl_drill.unrelated (id BIGINT PRIMARY KEY)")
    query(admin, "CREATE USER 'session_reader'@'%' IDENTIFIED BY ''")
    query(admin, "GRANT SELECT, PROCESS ON *.* TO 'session_reader'@'%'")
    query(admin, "CREATE USER 'session_app'@'%' IDENTIFIED BY ''")
    query(admin, "GRANT SELECT ON mdl_drill.* TO 'session_app'@'%'")
    query(admin, "SET GLOBAL log_output='TABLE'")
    query(admin, "SET GLOBAL general_log=ON")
    query(admin, "SET GLOBAL read_only=ON")
    unrelated = connect("session_app")
    query(unrelated, "START TRANSACTION READ ONLY")
    query(unrelated, "SELECT * FROM mdl_drill.unrelated")
    holders, ids = [], []
    for _ in range(2):
        connection = connect("session_app")
        query(connection, "START TRANSACTION READ ONLY")
        query(connection, "SELECT * FROM mdl_drill.products")
        holders.append(connection)
        ids.append(query(connection, "SELECT CONNECTION_ID()")[0][0])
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
            assert exc.args[0] == 1146, str(exc)
        except Exception as exc:
            errors.append(str(exc))

    rename_thread = threading.Thread(target=rename)
    rename_thread.start()
    until(lambda: query(admin, f"SELECT ID FROM information_schema.PROCESSLIST WHERE ID={ddl_id} AND STATE='Waiting for table metadata lock'"))
    prepare_thread = threading.Thread(target=prepare)
    prepare_thread.start()
    until(lambda: query(admin, f"SELECT ID FROM information_schema.PROCESSLIST WHERE ID={prep_id} AND COMMAND='Prepare' AND STATE='Waiting for table metadata lock'"))
    with tempfile.TemporaryDirectory(dir=os.environ["SESSION_DRILL_DIR"]) as work:
        d = Path(work)
        instance = SimpleNamespace(instance_id="rm-drill", host="127.0.0.1", port=3306, user="session_reader", password="")
        (d / "session-direct.json").write_text(json.dumps({"enabled": True, "instances": {"rm-drill": {"primaryHost": "127.0.0.1"}}}))
        (d / "schema-instances.json").write_text(json.dumps({"instances": [{"name":"drill","instanceId":"rm-drill","host":"127.0.0.1","port":3306,"user":"session_reader","password":""}]}))
        (d / "slow-log-instances.json").write_text(json.dumps({"instances": [{"instanceId":"rm-drill","nodeId":"rn-drill"}]}))
        (d / "session-auto-kill.json").write_text(json.dumps({"enabled": True, "instances": ["rm-drill"]}))
        credential = d / "cron.ini"
        credential.write_text("[mysql]\nuser=root\npassword=\n[delete]\na=1\n[delete]\nb=2\n")
        os.chmod(credential, 0o600)
        policy = d / "executor-policy.json"
        policy.write_text(json.dumps({"instance":"rm-drill","host":"127.0.0.1","port":3306,"readUser":"session_reader","credentialFile":str(credential)}))
        socket_path = d / SOCKET_RELATIVE
        socket_path.parent.mkdir(mode=0o700)
        server = KillServer(socket_path, RootKillExecutor(d, policy))
        os.chmod(socket_path, 0o600)
        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        server_thread.start()
        try:
            roles = lambda _: {"rn-drill":{"role":"secondary","zone":"test"}}
            reader = DirectSessionReader(d, instances=lambda:[instance], roles=roles)
            live = LiveSessions(lambda _: (_ for _ in ()).throw(AssertionError("演练不使用 DAS")), direct=reader)
            store = SessionStore(d / "sessions.sqlite3")
            pairs = lambda:[("rm-drill","rn-drill")]
            auto = SessionAutoKill(d, reader, store, roles=roles)
            collector = SessionCollector(live, store, config_loader=lambda:dict(DEFAULT_CONFIG), nodes=pairs,
                                         default_instances=lambda:["rm-drill"], after_record=auto.process, action_status=auto.status)
            service = SessionService(live, store, collector, nodes=pairs, roles=roles)
            view = service.overview("rm-drill", "rn-drill", {"blocking_s":30,"trx_s":30,"idle_trx_s":10})["nodes"][0]
            blockers = [row for row in view["sessions"] if row["holder"]]
            assert {row["session_id"] for row in blockers} == set(ids)
            assert all(row["command"] == "Sleep" and "mdl_blocker" in row["kinds"] for row in blockers)
            assert next(row for row in view["sessions"] if row["session_id"] == prep_id)["waiting"]
            # 对真实 socket 提交任意 SQL，必须拒绝请求且保持演练表不变。
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.connect(str(socket_path))
                client.sendall(json.dumps({"sql":"DROP TABLE mdl_drill.unrelated"}).encode() + b"\n")
                with client.makefile("rb") as stream:
                    rejection = json.loads(stream.readline())
            assert rejection["ok"] is False and rejection["kill_returned_ok"] is False
            quiet = next(row for row in view["sessions"] if row["user"] == "session_app" and not row["holder"] and not row["waiting"])
            skipped = SessionKillClient(d).terminate("rm-drill", "rn-drill", view["identity"], quiet)
            assert skipped.get("skipped") and not skipped["kill_returned_ok"]
            # 主节点路径保持人工处理，后台不得终止任何连接。
            roles = lambda _: {"rn-drill":{"role":"primary","zone":"test"}}
            auto.roles = roles
            assert auto.process("rm-drill", "rn-drill", view)["eligible"] == 0
            assert store.recent_actions() == []
            auto.roles = lambda _: {"rn-drill":{"role":"secondary","zone":"test"}}
            assert collector.read_one("rm-drill", "rn-drill", DEFAULT_CONFIG)
            actions = store.recent_actions()
            assert {action["session_id"] for action in actions if action["status"] == "terminated"} == set(ids), actions
            assert all(action["result"]["executor"].startswith("root@") and action["evidence"]["reasons"] == ["mdl_blocker"] for action in actions)
            assert query(unrelated, "SELECT 1") == ((1,),)
            rename_thread.join(10)
            prepare_thread.join(10)
            assert not rename_thread.is_alive() and not prepare_thread.is_alive() and not errors, errors
            assert query(admin, "SHOW TABLES FROM mdl_drill LIKE 'old_products'")
            final = live.view("rm-drill", "rn-drill", build_session_view, fresh=True)
            assert final["holders"]["waiters"] == final["holders"]["confirmed"] == 0
            # 核对数据库原始日志中专用 root 连接实际执行的全部语句。
            with admin.cursor() as cursor:
                cursor.execute("SELECT DISTINCT thread_id FROM mysql.general_log WHERE command_type='Query' AND argument=%s", ("/*FORCE_NODE='rn-drill'*/ " + IDENTITY_SQL,))
                executor_ids = [r[0] for r in cursor.fetchall()]
                assert len(executor_ids) == 3, executor_ids
                for ident in executor_ids:
                    cursor.execute("SELECT command_type,argument FROM mysql.general_log WHERE thread_id=%s ORDER BY event_time", (ident,))
                    for command, sql in cursor.fetchall():
                        sql = sql.decode("utf-8") if isinstance(sql, bytes) else sql
                        if command in ("Connect", "Quit"):
                            continue
                        assert command == "Query" and (sql.startswith("SET NAMES ") or sql == "/*FORCE_NODE='rn-drill'*/ " + IDENTITY_SQL or sql in ["/*FORCE_NODE='rn-drill'*/ KILL CONNECTION " + str(i) for i in ids]), (command, sql)
            fast_holders, fast_ids = [], []
            for _ in range(24):
                holder = connect("session_app")
                query(holder, "START TRANSACTION READ ONLY")
                query(holder, "SELECT * FROM mdl_drill.old_products")
                fast_holders.append(holder)
                fast_ids.append(query(holder, "SELECT CONNECTION_ID()")[0][0])
            fast_ddl = connect()
            fast_ddl_id = query(fast_ddl, "SELECT CONNECTION_ID()")[0][0]
            fast_errors = []

            def alter():
                try:
                    query(fast_ddl, "ALTER TABLE mdl_drill.old_products ADD COLUMN fast_release INT")
                except Exception as exc:
                    fast_errors.append(str(exc))

            fast_thread = threading.Thread(target=alter)
            fast_thread.start()
            until(lambda: query(admin, f"SELECT ID FROM information_schema.PROCESSLIST WHERE ID={fast_ddl_id} AND STATE='Waiting for table metadata lock'"))
            with reader.connection("rm-drill", "rn-drill") as (_, checked):
                fast_view = auto.target_reader.read("rm-drill", "rn-drill", checked)
            assert {row["session_id"] for row in fast_view["sessions"] if row["holder"]} == set(fast_ids)
            query(fast_holders[0], "ROLLBACK")
            fast_holders[0].close()
            started = time.monotonic()
            # 原始候选里一个连接已自然结束，仍须继续处理其余真实持锁者。
            state = auto.process("rm-drill", "rn-drill", fast_view)
            assert state["skipped"] == 1 and state["terminated"] == 23 and not state["errors"], state
            fast_thread.join(5)
            fast_seconds = time.monotonic() - started
            assert not fast_thread.is_alive() and not fast_errors and fast_seconds < 5, (fast_errors, fast_seconds)
            auto.start(pairs)
            detected = connect("session_app")
            query(detected, "START TRANSACTION READ ONLY")
            query(detected, "SELECT * FROM mdl_drill.old_products")
            detected_id = query(detected, "SELECT CONNECTION_ID()")[0][0]
            detector_ddl = connect()
            detector_errors = []

            def drop_column():
                try:
                    query(detector_ddl, "ALTER TABLE mdl_drill.old_products DROP COLUMN fast_release")
                except Exception as exc:
                    detector_errors.append(str(exc))

            detector_started = time.monotonic()
            detector_thread = threading.Thread(target=drop_column)
            detector_thread.start()
            detector_thread.join(5)
            detector_seconds = time.monotonic() - detector_started
            auto.shutdown()
            assert not detector_thread.is_alive() and not detector_errors and detector_seconds < 5, (detector_errors, detector_seconds)
            assert not query(admin, f"SELECT ID FROM information_schema.PROCESSLIST WHERE ID={detected_id}")
            assert query(unrelated, "SELECT 1") == ((1,),)
            for holder in fast_holders[1:] + [detected, fast_ddl, detector_ddl]:
                holder.close()
            reader_connection = connect("session_reader")
            assert "CONNECTION_ADMIN" not in str(query(reader_connection, "SHOW GRANTS"))
            reader_connection.close()
            print(json.dumps({"native_mysql":query(admin,"SELECT VERSION()")[0][0],"automatic_root_kills":2,"mdl_waits_after":0,
                              "root_sql_scope_verified":True,"arbitrary_sql_rejected":True,"quiet_transaction_preserved":True,
                              "primary_not_killed":True,"readonly_account_unchanged":True,
                              "fast_batch_kills":23,"fast_batch_seconds":round(fast_seconds,3),
                              "independent_detection_seconds":round(detector_seconds,3),"naturally_ended_continues_batch":True}))
        finally:
            server.shutdown()
            server.server_close()
            server_thread.join(5)
    for connection in [unrelated,ddl,prepared,*holders,admin]:
        connection.close()


def try_connect():
    try:
        return connect()
    except pymysql.err.OperationalError:
        return None


if __name__ == "__main__":
    main()
