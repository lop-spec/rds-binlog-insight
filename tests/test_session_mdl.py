"""Regression for a read-only idle transaction missed by the old SQL Insight view."""
import json
import tempfile
import unittest
from pathlib import Path

from app.session_locks import lock_data
from app.session_view import build_session_view
from tests.test_session_service import ServiceTests, das, idle_trx
from tests.test_session_view import item, lock, snapshot


class MdlEvidenceTests(unittest.TestCase):
    def test_zero_innodb_transaction_id_is_still_an_open_read_transaction(self):
        data=snapshot(dict(item(1,"Sleep",100,trx="0",trx_seconds=200),TrxStarted="2026-01-01 00:00:00",TrxReadOnly=True))
        row=build_session_view(data,7)["sessions"][0]
        self.assertEqual(row["trx_seconds"],200)
        self.assertIn("idle_trx",row["kinds"])

    def test_incident_two_nodes_have_exactly_ten_and_four_blockers_not_791_victims(self):
        for count,waiters in ((10,395),(4,396)):
            holders=[item(i,"Sleep",22000,trx=str(i),trx_seconds=22100) for i in range(1,count+1)]
            victims=[item(1000+i,"Prepare",21900,state="Waiting for table metadata lock") for i in range(waiters)]
            replica=dict(item(900,"Query",22000,user="rdsinternal",state="Waiting for table metadata lock",sql="RENAME TABLE shop.products TO shop.old_products"))
            data=snapshot(*holders,*victims,replica,item(999,"Sleep",50000,trx="999",trx_seconds=50000))
            data["MetadataLocks"]={"status":"ok","locks":[*[lock(i) for i in range(1,count+1)],
                *[lock(1000+i,"SHARED","PENDING") for i in range(waiters)],
                dict(lock(900,"EXCLUSIVE","PENDING",sql=replica['SqlText']),thread_name="thread/sql/replica_worker")]}
            v=build_session_view(data,7)
            self.assertEqual({r["session_id"] for r in v["sessions"] if r["holder"]},set(range(1,count+1)))
            self.assertEqual(v["holders"]["waiters"],waiters+1)
            self.assertTrue(next(r for r in v["sessions"] if r["session_id"]==900)["protected"])
            self.assertFalse(next(r for r in v["sessions"] if r["session_id"]==999)["holder"])

    def test_lock_rows_from_the_wrong_node_are_not_combined(self):
        row=(22,"other-host","shop","products","SHARED_READ","TRANSACTION","GRANTED",100,7,"app","10.0.0.1","shop","Sleep",100,"","","thread/sql/one_connection")
        with self.assertRaises(ValueError):lock_data([row],21,"node-host")


class MdlGenerationTests(unittest.TestCase):
    setUp = ServiceTests.setUp

    def data(self):
        d=das(idle_trx(2),dict(idle_trx(3),Command="Prepare",State="Waiting for table metadata lock"))
        d["MetadataLocks"]={"status":"ok","locks":[lock(2),lock(3,"EXCLUSIVE","PENDING")]}
        d["Direct"]={"server_id":21,"hostname":"node-host","server_uuid":"uuid"}
        self.answers['rm-x','rn-b']=d
        v=build_session_view(d,7)
        rows=v['sessions']
        return {'instance':'rm-x','purpose':'mdl_blockers','nodes':[{'node_id':'rn-b','snapshot_us':v['observed_at_us'],'identity':v['identity'],'sessions':rows}]}

    def test_unlock_ignores_victims_even_when_manually_included(self):
        p=self.data()
        result=self.service.kill_statements(p)
        self.assertEqual(result['statements'],["/*FORCE_NODE='rn-b'*/ KILL CONNECTION 2;"])
        self.assertEqual(result['skipped'][0]['session_id'],3)

    def test_node_restart_does_not_kill_an_id_reused_for_a_new_connection(self):
        p=self.data()
        self.answers['rm-x','rn-b']['Direct']={**self.answers['rm-x','rn-b']['Direct'],'server_id':22}
        self.assertEqual(self.service.kill_statements(p)['statements'],[])

    def test_released_lock_is_not_generated_again_and_pending_copy_is_empty(self):
        p=self.data()
        self.answers['rm-x','rn-b']['MetadataLocks']={'status':'ok','locks':[]}
        self.assertEqual(self.service.kill_statements(p)['statements'],[])
