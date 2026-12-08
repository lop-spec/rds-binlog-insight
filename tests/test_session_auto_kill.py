import copy
import json
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path

from app.session_auto_kill import CONFIG_NAME, SessionAutoKill, load_config, reasons
from app.session_collector import DEFAULT_CONFIG, SessionCollector
from app.session_store import SessionStore
from app.session_view import build_session_view
from tests.test_direct_sessions import build_data, row

IDENTITY = {"server_id": 11, "hostname": "node-host", "server_uuid": "node-uuid", "read_only": 1}


def view(*items, locks=None, identity=None):
    data, _, _ = build_data(list(items), 1790000000)
    data["Direct"] = dict(IDENTITY if identity is None else identity)
    data["MetadataLocks"] = locks or {"status": "not_needed", "locks": []}
    result = build_session_view(data, 1790000000000000)
    result["source"] = "mysql"
    return result


def lock(ident, kind="SHARED_READ", status="GRANTED", user="app", thread_name="thread/sql/one_connection"):
    return dict(schema="shop", table="products", type=kind, duration="TRANSACTION", status=status, thread_id=ident + 100,
                session_id=ident, user=user, client="10.0.0.1", database="shop", command="Sleep", seconds=1,
                state="", sql="", thread_name=thread_name)


def mdl_view():
    return view(row(2, trx_id=0, trx_s=2), row(3, command="Prepare", state="Waiting for table metadata lock"),
                locks={"status": "ok", "locks": [lock(2), lock(3, "EXCLUSIVE", "PENDING")]})


class FakeReader:
    def __init__(self):
        self.snapshots = []
        self.reads = []
        self.statements = []
        self.remaining = []
        self.kill_error = None
        self.opened = 0

    @contextmanager
    def connection(self, instance, node):
        self.opened += 1
        yield "/*FORCE_NODE='rn-a'*/ ", self

    def config(self):
        return {"instances": {"rm-x": {}}}

    def read(self, instance, node, *, connection):
        assert connection is self
        self.reads.append((instance, node))
        return self.snapshots.pop(0)

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def execute(self, sql, args=None):
        self.statements.append((sql, args))
        if " KILL " in sql and self.kill_error:
            raise self.kill_error

    def fetchall(self):
        return self.remaining



class PolicyTests(unittest.TestCase):
    def test_strict_hour_for_query_prepare_execute_and_sleep_transactions(self):
        for command in ("Query", "Execute", "Prepare", "Fetch", "Field List"):
            for seconds, expected in ((3599, False), (3600, False), (3601, True)):
                v = view(row(1, command=command, seconds=seconds, info="SELECT 1"))
                self.assertEqual("sql_over_1h" in reasons(v["sessions"][0], v), expected)
        for command in ("Sleep", "Query", "Prepare"):
            for seconds, expected in ((3600, False), (3601, True)):
                v = view(row(1, command=command, seconds=0, trx_id=0, trx_s=seconds))
                self.assertEqual("transaction_over_1h" in reasons(v["sessions"][0], v), expected)
        v = view(row(1, command="Sleep", seconds=90000))
        self.assertEqual(reasons(v["sessions"][0], v), [])

    def test_mdl_has_no_age_threshold_and_waiter_is_not_a_holder(self):
        v = mdl_view()
        by_id = {r["session_id"]: r for r in v["sessions"]}
        self.assertEqual(reasons(by_id[2], v), ["mdl_blocker"])
        self.assertEqual(reasons(by_id[3], v), [])
        v["holders"]["status"] = "partial"
        self.assertEqual(reasons(by_id[2], v), [])
        by_id[2]["trx_seconds"] = 3601
        self.assertEqual(reasons(by_id[2], v), ["transaction_over_1h"])

    def test_system_threads_remain_protected_even_over_an_hour(self):
        for user, command in (("rdsinternal", "Query"), ("system user", "Query"), ("event_scheduler", "Daemon"), ("app", "Binlog Dump GTID")):
            v = view(row(1, user=user, command=command, seconds=99999, trx_id=1, trx_s=99999))
            self.assertEqual(reasons(v["sessions"][0], v), [])


class AutoKillTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        self.config = self.path / CONFIG_NAME
        self.config.write_text(json.dumps({"enabled": True, "instances": ["rm-x"]}))
        self.reader = FakeReader()
        self.store = SessionStore(self.path / "history.sqlite3")
        self.roles = {"rn-a": {"role": "secondary"}}
        self.auto = SessionAutoKill(self.path, self.reader, self.store, roles=lambda _: self.roles, wall_us=lambda: 1790000000000000)
        self.auto._view = lambda inst, node, conn: self.reader.read(inst, node, connection=conn)
        self.long = view(row(2, command="Query", seconds=3601, info="SELECT SLEEP(90000)"))
        self.gone = view(row(99))

    def test_missing_or_disabled_config_other_instance_and_primary_never_connect(self):
        self.config.unlink()
        self.auto.process("rm-x", "rn-a", self.long)
        self.assertFalse(load_config(self.path)["enabled"])
        self.config.write_text(json.dumps({"enabled": True, "instances": ["rm-x"]}))
        self.auto.process("rm-other", "rn-a", self.long)
        self.roles["rn-a"]["role"] = "primary"
        self.auto.process("rm-x", "rn-a", self.long)
        self.assertEqual(self.reader.opened, 0)
        self.assertEqual(self.store.recent_actions(), [])

    def test_each_reason_executes_once_then_confirms_backend_connection_disappearance(self):
        for snapshot in (self.long, view(row(2, trx_id=0, trx_s=3601)), mdl_view()):
            self.reader.snapshots = [snapshot, self.gone]
            result = self.auto.process("rm-x", "rn-a", snapshot)
            self.assertEqual((result["eligible"], result["terminated"], result["errors"]), (1, 1, []))
            audit = self.store.recent_actions()[0]
            self.assertEqual(audit["status"], "terminated")
            self.assertFalse(audit["result"]["connection_remaining"])
            self.assertIn("/*FORCE_NODE='rn-a'*/ KILL CONNECTION 2;", audit["evidence"]["statement"])
        self.assertEqual(len([s for s, _ in self.reader.statements if " KILL " in s]), 3)

    def test_multiple_reasons_are_one_kill_and_no_200_session_generation_limit(self):
        snapshot = view(*(row(i, command="Query", seconds=3601, trx_id=i, trx_s=3601) for i in range(1, 203)))
        self.reader.snapshots = [v for _ in range(202) for v in (snapshot, self.gone)]
        with self.assertLogs("app.session_auto_kill", "WARNING"):
            result = self.auto.process("rm-x", "rn-a", snapshot)
        self.assertEqual(result["terminated"], 202)
        self.assertEqual(len([s for s, _ in self.reader.statements if " KILL " in s]), 202)
        self.assertEqual(self.store.recent_actions()[0]["evidence"]["reasons"], ["sql_over_1h", "transaction_over_1h"])

    def test_ended_changed_connection_ended_transaction_and_no_longer_blocking_are_skipped(self):
        variants = [self.gone, view(row(2, user="new", command="Query", seconds=3601)),
                    view(row(2, host="10.0.0.1:51001", command="Query", seconds=3601)), view(row(2, command="Query", seconds=2))]
        for fresh in variants:
            self.reader.snapshots = [fresh]
            self.assertEqual(self.auto.process("rm-x", "rn-a", self.long)["skipped"], 1)
        seen = mdl_view()
        fresh = copy.deepcopy(seen)
        next(r for r in fresh["sessions"] if r["session_id"] == 2)["trx_started"] = "new transaction"
        self.reader.snapshots = [fresh]
        self.assertEqual(self.auto.process("rm-x", "rn-a", seen)["skipped"], 1)
        self.assertEqual(self.reader.statements, [])

    def test_changed_node_or_non_direct_source_never_sends_kill(self):
        for key, value in (("read_only", 0), ("server_uuid", "restarted"), ("server_id", 12)):
            changed = copy.deepcopy(self.long)
            changed["identity"][key] = value
            self.reader.snapshots = [changed]
            with self.assertLogs("app.session_auto_kill", "ERROR"):
                result = self.auto.process("rm-x", "rn-a", self.long)
            self.assertTrue(result["errors"])
        bad = {**self.long, "source": "das"}
        with self.assertLogs("app.session_auto_kill", "ERROR"):
            self.assertTrue(self.auto.process("rm-x", "rn-a", bad)["errors"])
        self.assertEqual(self.reader.statements, [])

    def test_returning_ok_is_not_enough_when_backend_connection_still_exists(self):
        self.reader.snapshots = [self.long, self.gone]
        self.reader.remaining = [(2,)]
        result = self.auto.process("rm-x", "rn-a", self.long)
        self.assertEqual(result["terminated"], 0)
        self.assertTrue(result["errors"])
        self.assertEqual(self.store.recent_actions()[0]["status"], "still_present")

    def test_permission_error_is_audited_and_next_scan_still_runs(self):
        self.reader.snapshots = [self.long]
        self.reader.kill_error = RuntimeError("1095 You are not owner of thread")
        with self.assertLogs("app.session_auto_kill", "ERROR"):
            result = self.auto.process("rm-x", "rn-a", self.long)
        self.assertTrue(result["errors"])
        self.assertEqual(self.store.recent_actions()[0]["status"], "error")
        self.reader.kill_error = None
        self.reader.snapshots = [self.long, self.gone]
        self.assertEqual(self.auto.process("rm-x", "rn-a", self.long)["terminated"], 1)

    def test_post_action_read_failure_is_unknown_not_a_claim_of_success(self):
        self.reader.snapshots = [self.long]
        with self.assertLogs("app.session_auto_kill", "ERROR"):
            result = self.auto.process("rm-x", "rn-a", self.long)
        self.assertEqual(result["terminated"], 0)
        audit = self.store.recent_actions()[0]
        self.assertEqual(audit["status"], "unknown")
        self.assertTrue(audit["result"]["kill_returned_ok"])

    def test_collector_persists_before_action_and_uses_the_original_interval(self):
        calls = []
        class Live:
            def view(_, inst, node, build):
                return self.long
        def action(inst, node, snapshot):
            calls.append(self.store.stats()["snapshots"])
        collector = SessionCollector(Live(), self.store, config_loader=lambda: DEFAULT_CONFIG,
                                     nodes=lambda: [("rm-x", "rn-a")], default_instances=lambda: ["rm-x"], after_record=action,
                                     action_status=self.auto.status)
        self.assertTrue(collector.read_one("rm-x", "rn-a", DEFAULT_CONFIG))
        self.assertEqual(calls, [1])
        self.assertEqual(collector.status()["interval_seconds"], 60)
        self.assertTrue(collector.status()["auto_kill"]["mdl_immediate"])

    def test_audit_is_durable_and_pending_actions_are_not_purged_as_completed(self):
        action = self.store.action_started("rm-x", "rn-a", 2, 1, {"reasons": ["mdl_blocker"]})
        reopened = SessionStore(self.store.path)
        self.assertEqual(reopened.recent_actions()[0]["status"], "pending")
        reopened.purge(2)
        self.assertEqual(len(reopened.recent_actions()), 1)
        reopened.action_finished(action, "terminated", {})
        reopened.purge(2)
        self.assertEqual(reopened.recent_actions(), [])


if __name__ == "__main__":
    unittest.main()
