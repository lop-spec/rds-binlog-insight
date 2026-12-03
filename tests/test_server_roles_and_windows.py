"""HTTP-level wiring of 1.30.0: node roles on /api/status and /api/slowlog-impact, repaired Binlog windows on /api/analytics."""
import json
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from app.config import Settings
from app.live_sessions import LiveSessionsError
from app.session_service import SessionRequestError
from app.server import Application, AppHTTPServer
from app.window_align import HOUR_US, MINUTE_US, floor_to

STEP = 5 * MINUTE_US
SETTINGS = Settings(retention_days=60, oss_retention_days=60)


class Metadata:
    @staticmethod
    def load_settings():
        return SETTINGS

    @staticmethod
    def storage_metadata_stats():
        return {"event_count": 1, "parquet_bytes": 1, "archived_bytes": 1, "oldest_epoch_us": 1, "latest_epoch_us": 2,
                "part_count": 1, "archived_part_count": 1, "files": {}}


class Sync:
    @staticmethod
    def archive_for_settings(_settings):
        return None

    @staticmethod
    def status():
        return {"running": False, "latestJob": {}, "index": {}}


def get(application, path):
    httpd = AppHTTPServer(("127.0.0.1", 0), application)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{httpd.server_address[1]}{path}", timeout=5) as response:
            return json.loads(response.read().decode("utf-8"))
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=2)


def post(application, path, payload):
    httpd = AppHTTPServer(("127.0.0.1", 0), application)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        request = urllib.request.Request(f"http://127.0.0.1:{httpd.server_address[1]}{path}", data=json.dumps(payload).encode("utf-8"),
                                         headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                return response.status, json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read().decode("utf-8"))
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=2)


def get_error(application, path):
    try:
        get(application, path)
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read().decode("utf-8"))
    raise AssertionError("the request was expected to fail")


class StatusRoleTests(unittest.TestCase):
    def test_status_labels_each_collected_node_with_its_current_role_and_zone(self):
        def collector(node):
            return SimpleNamespace(status=lambda: {"instanceId": "rm-prod", "nodeId": node, "label": "demo-main"})
        application = Application.__new__(Application)
        application.metadata, application.storage, application.sync = Metadata(), SimpleNamespace(), Sync()
        application.slow_logs = [collector("rn-1"), collector("rn-2"), collector("")]
        application.node_roles = SimpleNamespace(status=lambda: {}, lookup=lambda instance: (
            {"rn-1": {"role": "primary", "zone": "cn-chengdu-a", "status": "active"}} if instance == "rm-prod" else {}))
        with patch("app.server.credential_status", return_value={"configured": True}):
            slow = application.public_status()["slowLogs"]
        self.assertEqual([(item["nodeId"], item["role"], item["zone"]) for item in slow],
                         [("rn-1", "primary", "cn-chengdu-a"), ("rn-2", "", ""), ("", "", "")])
        self.assertEqual(slow[0]["label"], "demo-main")  # the collector's own fields are untouched


class ImpactEndpointTests(unittest.TestCase):
    def test_roles_lookup_and_the_new_order_reach_the_analysis(self):
        captured = {}

        def fake_query(_metadata, _backend, query, _settings, **kwargs):
            captured.update(query=dict(query), kwargs=kwargs)
            return {"status": "ok", "nodes": []}

        roles = {"rn-1": {"role": "primary", "zone": "cn-chengdu-a"}}
        application = SimpleNamespace(metadata=Metadata(), sync=Sync(), storage=SimpleNamespace(clickhouse_slowlog_backend=object()),
                                      node_roles=SimpleNamespace(lookup=lambda instance: roles if instance == "rm-x" else {}))
        with patch("app.server.query_resource_overlap", fake_query):
            payload = get(application, "/api/slowlog-impact?source=slowlog&instance=rm-x&order=growth&metric=iops"
                                       "&startEpochUs=1775000000000000&endEpochUs=1775003600000000")
        self.assertTrue(payload["ok"])
        self.assertEqual((captured["query"]["impact_order"], captured["query"]["metric"]), ("growth", "iops"))
        self.assertEqual(captured["kwargs"]["roles"]("rm-x"), roles)
        # the old callers' spellings keep working: executions (alert cards) and correlation
        for order in ("executions", "correlation"):
            with patch("app.server.query_resource_overlap", fake_query):
                get(application, f"/api/slowlog-impact?source=slowlog&instance=rm-x&order={order}")
            self.assertEqual(captured["query"]["impact_order"], order)


class DdlLookupTests(unittest.TestCase):
    """The replication-lag origin asks the Binlog row store which DDL sat at a timestamp; without the store it finds none."""

    @staticmethod
    def call(storage):
        captured = {}

        def fake_query(_metadata, _backend, query, _settings, **kwargs):
            captured.update(query=dict(query), kwargs=kwargs)
            return {"status": "ok", "nodes": []}
        application = SimpleNamespace(metadata=Metadata(), sync=Sync(), storage=storage,
                                      node_roles=SimpleNamespace(lookup=lambda instance: {}))
        with patch("app.server.query_resource_overlap", fake_query):
            get(application, "/api/slowlog-impact?source=slowlog&instance=rm-x&metric=replication_lag&order=growth")
        return captured

    def test_the_lookup_reads_the_row_store(self):
        asked = []
        rows = SimpleNamespace(ddl_events=lambda instance, low, high: asked.append((instance, low, high)) or [{"event_epoch_us": low}])
        captured = self.call(SimpleNamespace(clickhouse_slowlog_backend=object(), binlog_rows=rows))
        self.assertEqual(captured["query"]["metric"], "replication_lag")
        self.assertEqual(captured["kwargs"]["ddl_lookup"]("rm-x", 5, 9), [{"event_epoch_us": 5}])
        self.assertEqual(asked, [("rm-x", 5, 9)])

    def test_without_the_row_store_there_is_nothing_to_find(self):
        captured = self.call(SimpleNamespace(clickhouse_slowlog_backend=object(), binlog_rows=None))
        self.assertEqual(captured["kwargs"]["ddl_lookup"]("rm-x", 5, 9), [])

    def test_the_peer_series_come_from_cloud_monitor_and_the_writes_from_the_row_store(self):
        from app.slowlog_impact_service import load_metric_points
        asked = []
        rows = SimpleNamespace(ddl_events=lambda *_: [], write_hotspots=lambda instance, low, high: asked.append((instance, low, high)) or {"status": "ok"})
        captured = self.call(SimpleNamespace(clickhouse_slowlog_backend=object(), binlog_rows=rows))
        self.assertIs(captured["kwargs"]["peer_loader"], load_metric_points)
        self.assertEqual(captured["kwargs"]["writes_lookup"]("rm-x", 5, 9), {"status": "ok"})
        self.assertEqual(asked, [("rm-x", 5, 9)])

    def test_without_the_row_store_the_writes_are_unavailable_and_say_so_in_the_log(self):
        captured = self.call(SimpleNamespace(clickhouse_slowlog_backend=object(), binlog_rows=None))
        with self.assertLogs("app.server", "WARNING") as logs:
            self.assertIsNone(captured["kwargs"]["writes_lookup"]("rm-x", 5, 9))
        self.assertIn("write hotspots unavailable", logs.output[0])


class LiveTailEndpointTests(unittest.TestCase):
    """The live tail (slowlog_tail) reaches the analysis, the detail drawer and the status; an app without one behaves as before."""

    @staticmethod
    def impact(application):
        captured = {}

        def fake_query(_metadata, _backend, _query, _settings, **kwargs):
            captured.update(kwargs=kwargs)
            return {"status": "ok", "nodes": []}
        with patch("app.server.query_resource_overlap", fake_query):
            get(application, "/api/slowlog-impact?source=slowlog&instance=rm-x&metric=iops")
        return captured["kwargs"]

    def test_the_analysis_gets_the_tail_and_an_app_without_one_still_answers(self):
        tails = object()
        application = SimpleNamespace(metadata=Metadata(), sync=Sync(), storage=SimpleNamespace(clickhouse_slowlog_backend=object()),
                                      node_roles=SimpleNamespace(lookup=lambda instance: {}), slow_tails=tails)
        self.assertIs(self.impact(application)["tail"], tails)
        del application.slow_tails
        self.assertIsNone(self.impact(application)["tail"])

    def test_a_statement_only_the_tail_holds_still_opens_in_the_detail_drawer(self):
        detail = {"event_id": "slow-1", "raw_event_type": "SLOW_LOG", "instance_id": "rm-x", "tiers_used": ["live-tail"],
                  "connection_name": "10.0.0.8", "event_epoch_us": 1}
        asked = []
        with tempfile.TemporaryDirectory() as directory:
            storage = SimpleNamespace(local_execution_event_detail=lambda *_: None, slowlog_event_detail=lambda *_: None,
                                      paths={"root": Path(directory)})
            tails = SimpleNamespace(event_detail=lambda event_id, instance: asked.append((event_id, instance)) or detail)
            application = SimpleNamespace(metadata=Metadata(), sync=Sync(), storage=storage, slow_tails=tails)
            payload = get(application, "/api/event?id=slow-1&instance=rm-x")
        self.assertEqual(payload["data"]["tiers_used"], ["live-tail"])
        self.assertEqual(asked, [("slow-1", "rm-x")])

    def test_the_status_lists_the_tails_and_is_empty_without_them(self):
        application = Application.__new__(Application)
        application.metadata, application.storage, application.sync = Metadata(), SimpleNamespace(), Sync()
        application.slow_logs = []
        application.node_roles = SimpleNamespace(lookup=lambda instance: {}, status=lambda: {})
        with patch("app.server.credential_status", return_value={"configured": True}):
            self.assertEqual(application.public_status()["slowTail"], [])
            application.slow_tails = SimpleNamespace(status=lambda: [{"nodeId": "rn-1", "scans": 3}])
            self.assertEqual(application.public_status()["slowTail"], [{"nodeId": "rn-1", "scans": 3}])


def wait_idle(application, seconds=5.0):
    """Wait until no status refresh is running."""
    deadline = time.monotonic() + seconds
    while application._status_flight is not None and time.monotonic() < deadline:
        time.sleep(0.01)
    assert application._status_flight is None, "the status refresh did not finish"


class StatusSnapshotTests(unittest.TestCase):
    """/api/status is answered from the last computation: one background thread refreshes it, and a slow refresh never blocks a page."""

    @staticmethod
    def application(compute):
        application = Application.__new__(Application)
        application._init_status_cache()
        application.public_status = compute
        return application

    def test_the_first_request_waits_for_the_one_computation_and_concurrent_ones_share_it(self):
        release, started, calls, results = threading.Event(), threading.Event(), [], []

        def compute():
            calls.append(1)
            started.set()
            release.wait(5)
            return {"version": "x", "n": len(calls)}
        application = self.application(compute)
        callers = [threading.Thread(target=lambda: results.append(application.status_snapshot())) for _ in range(5)]
        for caller in callers:
            caller.start()
        self.assertTrue(started.wait(5))
        time.sleep(0.1)  # the other callers queue behind the computation that is running
        release.set()
        for caller in callers:
            caller.join(5)
        self.assertEqual(len(calls), 1)
        self.assertEqual([item["n"] for item in results], [1] * 5)

    def test_a_fresh_answer_is_reused_and_a_stale_one_is_served_at_once_while_it_refreshes(self):
        gate, calls = threading.Event(), []

        def compute():
            calls.append(1)
            if len(calls) > 1:
                gate.wait(5)
            return {"n": len(calls)}
        application = self.application(compute)
        self.assertEqual(application.status_snapshot()["n"], 1)
        wait_idle(application)
        self.assertEqual(application.status_snapshot()["n"], 1)  # fresh: nothing recomputed
        self.assertEqual(len(calls), 1)
        application._status_cached = (time.monotonic() - 100, {"n": 1})  # stale now
        application._status_next_refresh = 0.0
        started = time.monotonic()
        stale = application.status_snapshot()
        self.assertLess(time.monotonic() - started, 1.0)  # the page does not wait for the refresh that has just started
        self.assertEqual(stale["n"], 1)
        self.assertGreaterEqual(stale["statusAgeSeconds"], 99)
        application.status_snapshot()
        time.sleep(0.1)
        self.assertEqual(len(calls), 2)  # one refresh in flight, however many pages ask
        gate.set()
        wait_idle(application)
        self.assertEqual(application.status_snapshot()["n"], 2)

    def test_a_failing_refresh_keeps_the_previous_answer_and_a_cold_failure_is_an_error(self):
        def broken():
            raise RuntimeError("db down")
        application = self.application(broken)
        with self.assertLogs("app.server", "ERROR"):
            with self.assertRaises(RuntimeError):
                application.status_snapshot()
        application._status_cached = (time.monotonic() - 100, {"n": 1})
        application._status_next_refresh = 0.0
        with self.assertLogs("app.server", "ERROR"):
            answer = application.status_snapshot()
            wait_idle(application)
        self.assertEqual(answer["n"], 1)
        self.assertGreaterEqual(application.status_snapshot()["statusAgeSeconds"], 99)  # still the old answer, and it says how old

    def test_a_refresh_waits_out_its_pause_and_the_pause_grows_with_a_slow_one(self):
        calls = []
        application = self.application(lambda: calls.append(1) or {"n": len(calls)})
        application.status_snapshot()
        wait_idle(application)
        application._status_cached = (time.monotonic() - 100, {"n": 1})
        application._status_next_refresh = time.monotonic() + 60  # the pause is still on
        application.status_snapshot()
        time.sleep(0.2)
        self.assertEqual(len(calls), 1)  # no new refresh
        application._status_next_refresh = 0.0
        application.status_snapshot()
        wait_idle(application)
        self.assertEqual(len(calls), 2)

        def slow():
            time.sleep(0.2)
            return {"n": 9}
        application = self.application(slow)
        with patch("app.server.STATUS_FRESH_SECONDS", 0.05):
            application.status_snapshot()
            self.assertGreater(application._status_next_refresh - time.monotonic(), 0.3)  # 3 x the 0.2 s it took

    def test_collector_and_tail_state_in_the_answer_is_always_live(self):
        states = iter(range(1, 100))
        application = self.application(lambda: {"slowLogs": ["old"], "slowTail": ["old"], "generalLog": {}, "generalLogs": [], "n": 1})
        application.slow_logs = [SimpleNamespace(status=lambda: {"instanceId": "rm-prod", "nodeId": "rn-1", "poll": next(states)})]
        application.node_roles = SimpleNamespace(lookup=lambda instance: {}, status=lambda: {})
        application.slow_tails = SimpleNamespace(status=lambda: [{"nodeId": "rn-1", "scans": next(states)}])
        first, second = application.status_snapshot(), application.status_snapshot()
        wait_idle(application)
        self.assertEqual(first["n"], 1)  # the heavy part is the cached one
        self.assertNotEqual(first["slowLogs"], second["slowLogs"])  # the cheap parts are read again every time
        self.assertEqual((first["slowLogs"][0]["nodeId"], first["slowTail"][0]["nodeId"]), ("rn-1", "rn-1"))
        self.assertNotIn("old", first["slowLogs"] + first["slowTail"])

    def test_the_endpoint_serves_the_snapshot_and_an_app_without_one_still_answers(self):
        self.assertEqual(get(SimpleNamespace(status_snapshot=lambda: {"version": "snap"}), "/api/status")["data"], {"version": "snap"})
        self.assertEqual(get(SimpleNamespace(public_status=lambda: {"version": "direct"}), "/api/status")["data"], {"version": "direct"})


class FakeSessions:
    def __init__(self, error=None):
        self.calls, self.error = [], error

    def _go(self, name, *args):
        self.calls.append((name, *args))
        if self.error:
            raise self.error
        return {"called": name}

    def overview(self, instance, node_id, thresholds, source="auto", *, scope="all"):
        return self._go("overview", instance, node_id, dict(thresholds), source, scope)

    def history(self, instance, node_id, start_us, end_us, limit):
        return self._go("history", instance, node_id, start_us, end_us, limit)

    def status(self):
        return self._go("status")

    def kill_statements(self, payload):
        return self._go("kill", dict(payload))


class SessionEndpointTests(unittest.TestCase):
    """Session management: the page's reads, the retention history and the KILL text, with the service behind them faked."""

    @staticmethod
    def app(sessions):
        return SimpleNamespace(metadata=Metadata(), sync=Sync(), storage=SimpleNamespace(), sessions=sessions)

    def test_the_overview_passes_the_instance_node_and_thresholds_through(self):
        sessions = FakeSessions()
        payload = get(self.app(sessions), "/api/sessions?instance=rm-x&nodeId=rn-1&blockingSeconds=45&idleTrxSeconds=5")
        self.assertEqual((payload["ok"], payload["data"]), (True, {"called": "overview"}))
        self.assertEqual(sessions.calls, [("overview", "rm-x", "rn-1", {"blocking_s": 45, "trx_s": 30, "idle_trx_s": 5}, "auto", "all")])
        get(self.app(sessions), "/api/sessions?instance=rm-x")
        self.assertEqual(sessions.calls[-1][2], "")          # no node means every collected node of the instance
        get(self.app(sessions), "/api/sessions?instance=rm-x&source=DAS")
        self.assertEqual(sessions.calls[-1][-2:], ("das", "all"))
        get(self.app(sessions), "/api/sessions?instance=rm-x&nodeId=rn-1&scope=active")
        self.assertEqual(sessions.calls[-1][-2:], ("auto", "active"))

    def test_bad_thresholds_and_node_ids_are_refused_before_anything_is_read(self):
        sessions = FakeSessions()
        for query, status, code in (("blockingSeconds=0", 400, "INVALID_REQUEST"), ("trxSeconds=abc", 400, "INVALID_REQUEST"),
                                    ("nodeId=rn-1%27%3B--", 400, "SESSIONS_UNKNOWN_NODE"), ("source=mysql", 400, "SESSIONS_BAD_SOURCE"),
                                    ("source=das%27", 400, "SESSIONS_BAD_SOURCE"), ("scope=typo", 400, "SESSIONS_BAD_SCOPE")):
            got, body = get_error(self.app(sessions), f"/api/sessions?instance=rm-x&{query}")
            self.assertEqual((got, body["error"]["code"]), (status, code), query)
        self.assertEqual(sessions.calls, [])

    def test_node_reads_have_room_for_all_direct_nodes_without_consuming_analysis_slots(self):
        from concurrent.futures import ThreadPoolExecutor
        from app.live_sessions import MAX_DIRECT_READS

        both = threading.Barrier(MAX_DIRECT_READS + 1, timeout=4)
        release = threading.Event()

        class HeldSessions(FakeSessions):
            def overview(self, instance, node_id, thresholds, source="auto", *, scope="all"):
                both.wait()
                if not release.wait(4):
                    raise RuntimeError("test did not release the node requests")
                return {"node": node_id}

        with AppHTTPServer(("127.0.0.1", 0), self.app(HeldSessions())) as server:
            worker = threading.Thread(target=server.serve_forever, daemon=True)
            worker.start()
            self.addCleanup(worker.join, 2)
            base = f"http://127.0.0.1:{server.server_address[1]}/api/sessions?instance=rm-x"

            def request(path=""):
                with urllib.request.urlopen(base + path, timeout=7) as response:
                    return json.load(response)["data"]

            for _ in range(2):
                self.assertTrue(server.analysis_slots.acquire(blocking=False))
            try:
                with ThreadPoolExecutor(max_workers=MAX_DIRECT_READS) as pool:
                    reads = [pool.submit(request, f"&nodeId=rn-{idx}&scope=active") for idx in range(MAX_DIRECT_READS)]
                    try:
                        both.wait()
                        for suffix, code in (("", "ANALYSIS_BUSY"), ("&nodeId=rn-extra", "SESSION_NODE_BUSY")):
                            with self.assertRaises(urllib.error.HTTPError) as returned:
                                request(suffix)
                            self.assertEqual(returned.exception.code, 429)
                            self.assertEqual(json.load(returned.exception)["error"]["code"], code)
                    finally:
                        release.set()
                    self.assertEqual([read.result()["node"] for read in reads], [f"rn-{i}" for i in range(MAX_DIRECT_READS)])
            finally:
                server.shutdown()

    def test_a_request_the_service_refuses_keeps_its_own_code(self):
        sessions = FakeSessions(SessionRequestError("SESSIONS_UNKNOWN_NODE", "只能查已登记采集慢日志的实例节点"))
        got, body = get_error(self.app(sessions), "/api/sessions?instance=rm-x&nodeId=rn-9")
        self.assertEqual((got, body["error"]["code"]), (400, "SESSIONS_UNKNOWN_NODE"))
        got, body = get_error(self.app(sessions), "/api/sessions/history?instance=rm-x")
        self.assertEqual((got, body["error"]["code"]), (400, "SESSIONS_UNKNOWN_NODE"))

    def test_the_history_window_defaults_to_the_last_hour_and_takes_explicit_bounds(self):
        sessions = FakeSessions()
        get(self.app(sessions), "/api/sessions/history?instance=rm-x&nodeId=rn-1&startEpochUs=1000000&endEpochUs=5000000&limit=50")
        self.assertEqual(sessions.calls[-1], ("history", "rm-x", "rn-1", 1_000_000, 5_000_000, 50))
        get(self.app(sessions), "/api/sessions/history?instance=rm-x")
        _name, _instance, node, start, end, limit = sessions.calls[-1]
        self.assertEqual((node, end - start, limit), ("", 3600 * 1_000_000, 200))

    def test_the_status_endpoint_reports_the_retention_loop(self):
        sessions = FakeSessions()
        self.assertEqual(get(self.app(sessions), "/api/sessions/status")["data"], {"called": "status"})

    def test_kill_statements_are_written_by_post_and_a_bad_request_is_a_400(self):
        sessions = FakeSessions()
        status, body = post(self.app(sessions), "/api/sessions/kill-statements", {"instance": "rm-x", "node_id": "rn-1", "sessions": []})
        self.assertEqual((status, body["data"]), (200, {"called": "kill"}))
        self.assertEqual(sessions.calls[0][1]["node_id"], "rn-1")
        status, body = post(self.app(FakeSessions(ValueError("没有选中会话"))), "/api/sessions/kill-statements", {})
        self.assertEqual((status, body["error"]["code"]), (400, "INVALID_REQUEST"))
        status, body = post(self.app(FakeSessions(SessionRequestError("SESSIONS_UNKNOWN_NODE", "x"))), "/api/sessions/kill-statements", {})
        self.assertEqual((status, body["error"]["code"]), (400, "SESSIONS_UNKNOWN_NODE"))


class LiveSessionsEndpointTests(unittest.TestCase):
    @staticmethod
    def serve(snapshot):
        collectors = [SimpleNamespace(config=SimpleNamespace(instance_id="rm-x", node_id="rn-1")),
                      SimpleNamespace(config=SimpleNamespace(instance_id="rm-x", node_id=""))]
        return SimpleNamespace(metadata=Metadata(), sync=Sync(), slow_logs=collectors, live_sessions=SimpleNamespace(snapshot=snapshot))

    def test_a_collected_node_is_read_and_returned(self):
        calls = []

        def snapshot(instance, node):
            calls.append((instance, node))
            return {"status": "ok", "sessions": []}
        payload = get(self.serve(snapshot), "/api/live-sessions?instance=rm-x&nodeId=rn-1")
        self.assertEqual((payload["ok"], payload["data"]["status"], calls), (True, "ok", [("rm-x", "rn-1")]))

    def test_only_nodes_whose_slow_log_is_collected_here_can_be_read(self):
        calls = []
        application = self.serve(lambda instance, node: calls.append((instance, node)))
        for path in ("/api/live-sessions?instance=rm-x&nodeId=rn-other", "/api/live-sessions?instance=rm-other&nodeId=rn-1",
                     "/api/live-sessions?instance=rm-x", "/api/live-sessions"):
            status, body = get_error(application, path)
            self.assertEqual((status, body["error"]["code"]), (400, "LIVE_SESSIONS_UNKNOWN_NODE"))
        self.assertEqual(calls, [])   # DAS is never asked about a node this service does not collect

    def test_a_missing_permission_and_a_failing_api_are_different_errors(self):
        for code, status in (("das_permission_denied", 403), ("das_timeout", 502)):
            def snapshot(_instance, _node, code=code):
                raise LiveSessionsError(code, "reason " + code)
            got, body = get_error(self.serve(snapshot), "/api/live-sessions?instance=rm-x&nodeId=rn-1")
            self.assertEqual((got, body["error"]["code"], body["error"]["message"]), (status, code.upper(), "reason " + code))


class BinlogWindowEndpointTests(unittest.TestCase):
    def serve(self, binlog_rows):
        seen = {}

        class Storage:
            @staticmethod
            def analytics_summary(query, _settings, _archive, **_kwargs):
                seen.update(query)
                return {"coverage": {"complete": True}, "sql": {}}

        Storage.binlog_rows = binlog_rows
        return SimpleNamespace(metadata=Metadata(), sync=Sync(), storage=Storage), seen

    def test_a_missing_tail_is_cut_back_before_the_query_runs_and_reported(self):
        now = int(time.time() * 1_000_000)
        edge = now - 12 * MINUTE_US
        calls = []
        rows = SimpleNamespace(coverage=lambda instance, lo, hi: calls.append((instance, lo, hi)) or {"intervals": [[now - 3 * HOUR_US, edge]]})
        application, seen = self.serve(rows)
        start = now - 2 * HOUR_US
        payload = get(application, f"/api/analytics?source=binlog&instance=rm-x&startEpochUs={start}&endEpochUs={now}")["data"]
        cut = floor_to(edge, STEP)
        self.assertEqual((seen["start_epoch_us"], seen["end_epoch_us"]), (start, cut))
        self.assertEqual(payload["adjusted"]["kind"], "truncated")
        self.assertEqual(payload["adjusted"]["truncated_us"], now - cut)
        self.assertEqual(payload["adjusted"]["reason"], "incomplete_binlog_coverage")
        self.assertEqual(payload["ready_through_us"], edge)
        self.assertEqual([c[0] for c in calls], ["rm-x"])

    def test_a_covered_window_runs_as_asked_and_still_reports_how_far_behind_the_row_store_is(self):
        now = int(time.time() * 1_000_000)
        edge = now - 8 * MINUTE_US
        application, seen = self.serve(SimpleNamespace(coverage=lambda *_a: {"intervals": [[now - 3 * HOUR_US, edge]]}))
        start, end = now - 2 * HOUR_US, now - 30 * MINUTE_US
        payload = get(application, f"/api/analytics?source=binlog&instance=rm-x&startEpochUs={start}&endEpochUs={end}")["data"]
        self.assertEqual((seen["start_epoch_us"], seen["end_epoch_us"]), (start, end))
        self.assertIsNone(payload["adjusted"])
        self.assertEqual(payload["ready_through_us"], edge)

    def test_without_the_row_store_the_window_is_never_touched(self):
        application, seen = self.serve(None)
        now = int(time.time() * 1_000_000)
        payload = get(application, f"/api/analytics?source=binlog&instance=rm-x&startEpochUs={now - HOUR_US}&endEpochUs={now}")["data"]
        self.assertEqual((seen["start_epoch_us"], seen["end_epoch_us"]), (now - HOUR_US, now))
        self.assertIsNone(payload["adjusted"])
        self.assertIsNone(payload["ready_through_us"])

    def test_the_slow_log_analytics_response_is_left_exactly_as_before(self):
        application, _seen = self.serve(SimpleNamespace(coverage=lambda *_a: self.fail("slow-log analytics must not read Binlog coverage")))
        now = int(time.time() * 1_000_000)
        payload = get(application, f"/api/analytics?source=slowlog&instance=rm-x&startEpochUs={now - HOUR_US}&endEpochUs={now}")["data"]
        self.assertNotIn("adjusted", payload)
        self.assertNotIn("ready_through_us", payload)


if __name__ == "__main__":
    unittest.main()
