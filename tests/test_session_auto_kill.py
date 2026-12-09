import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from app.direct_sessions import DirectSessionError, DirectSessionReader, build_data
from app.general_log_collector import GeneralLogCollector
from app.schema_diff import InstanceConfig, SchemaDiffError, SchemaReader
from app.select_explain import SelectExplainConfig, SelectExplainWorker
from app.session_auto_kill import load_config
from app.session_kill_executor import RootKillExecutor
from app.session_kill_policy import reasons, same_node, same_session
from app.session_view import build_session_view


def view(command="Query", seconds=0, trx_seconds=0, user="app"):
    row = (11, 1, 2, user, "10.0.0.1:51000", "shop", command, seconds, "", "SELECT 1",
           0 if trx_seconds else None, trx_seconds, "2026-01-01" if trx_seconds else None, True, "node-host", "node-uuid")
    data, _, _ = build_data([row], 1790000000)
    return build_session_view(data, 0)


class PolicyTests(unittest.TestCase):
    def test_sql_strict_hour_and_all_running_commands(self):
        for command in ("Query", "Execute", "Prepare", "Fetch", "Field List"):
            for seconds, expected in ((3599, False), (3600, False), (3601, True)):
                v = view(command, seconds=seconds)
                self.assertEqual("sql_over_1h" in reasons(v["sessions"][0], v), expected)

    def test_transactions_include_readonly_zero_id_and_sleep(self):
        for command in ("Sleep", "Query", "Prepare"):
            for seconds, expected in ((3600, False), (3601, True)):
                v = view(command, trx_seconds=seconds)
                self.assertEqual("transaction_over_1h" in reasons(v["sessions"][0], v), expected)
        v = view("Sleep", seconds=90000)
        self.assertEqual(reasons(v["sessions"][0], v), [])

    def test_complete_mdl_evidence_triggers_without_duration(self):
        v = view()
        r = v["sessions"][0]
        r["holder"] = True
        v["holders"]["status"] = "ok"
        self.assertEqual(reasons(r, v), ["mdl_blocker"])
        v["holders"]["status"] = "partial"
        self.assertEqual(reasons(r, v), [])

    def test_system_and_replication_connections_remain_protected(self):
        for user, command in (("rdsinternal", "Query"), ("system user", "Query"), ("event_scheduler", "Daemon"), ("app", "Binlog Dump GTID")):
            v = view(command, seconds=99999, trx_seconds=99999, user=user)
            self.assertEqual(reasons(v["sessions"][0], v), [])

    def test_identity_includes_backend_uuid_source_port_and_transaction_start(self):
        identity = {"read_only":1,"server_id":11,"hostname":"node-host","server_uuid":"node-uuid"}
        self.assertTrue(same_node(identity, identity))
        for key, value in (("read_only",0),("server_id",12),("server_uuid","restarted"),("hostname","other")):
            self.assertFalse(same_node(identity, {**identity,key:value}))
        session = {"session_id":2,"user":"app","client_endpoint":"10.0.0.1:51000","thread_id":77,"trx_started":"2026-01-01"}
        self.assertTrue(same_session(session, session))
        for key, value in (("session_id",3),("user","other"),("client_endpoint","10.0.0.1:51001"),("thread_id",78),("trx_started","2026-01-02")):
            self.assertFalse(same_session(session, {**session,key:value}))

    def test_auto_kill_config_does_not_contain_root_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            self.assertFalse(load_config(path)["enabled"])
            (path / "session-auto-kill.json").write_text(json.dumps({"enabled":True,"instances":["rm-example"]}))
            self.assertEqual(load_config(path), {"enabled":True,"instances":["rm-example"]})


class RootRestrictionTests(unittest.TestCase):
    def test_socket_accepts_only_typed_session_identity(self):
        request = {"instance":"rm-example","node":"rn-example","identity":{"read_only":1,"server_id":11,"hostname":"h","server_uuid":"u"},
                   "session":{"session_id":2,"user":"app","client_endpoint":"10.0.0.1:12345"}}
        RootKillExecutor.validate(request)
        for bad in ({**request,"sql":"DROP TABLE shop.products"}, {**request,"session":{**request["session"],"session_id":"2; DROP TABLE t"}},
                    {**request,"session":{**request["session"],"session_id":True}}, {**request,"identity":{**request["identity"],"read_only":0}},
                    {**request,"session":{**request["session"],"sql":"SELECT 1"}}):
            with self.assertRaises(ValueError):
                RootKillExecutor.validate(bad)

    def test_schema_reader_rejects_root_before_connecting(self):
        cfg = InstanceConfig("example","example","rm-example","example.invalid",3306,"root")
        with self.assertRaises(SchemaDiffError):
            SchemaReader(cfg)._connect()

    def test_session_reader_rejects_root_before_connecting(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / "session-direct.json").write_text(json.dumps({"enabled":True,"instances":{"rm-example":{"primaryHost":"example.invalid"}}}))
            cfg = InstanceConfig("example","example","rm-example","example.invalid",3306,"root")
            reader = DirectSessionReader(path, instances=lambda:[cfg], roles=lambda _: {"rn-example":{"role":"secondary"}})
            with self.assertRaises(DirectSessionError):
                reader.read("rm-example", "rn-example")

    def test_general_log_rejects_root_before_connecting(self):
        with self.assertRaises(ValueError):
            GeneralLogCollector._connect(None, "root", "")

    def test_explain_rejects_root_before_connecting(self):
        cfg = SelectExplainConfig()
        cfg.user = "root"
        with self.assertRaises(ValueError):
            SelectExplainWorker("unused", cfg)._mysql()


if __name__ == "__main__":
    unittest.main()
