"""Synthetic evidence and lifecycle checks; no production SQL or credentials."""
import gzip
import hashlib
import io
import json
import tempfile
import threading
import time
import unittest
from concurrent.futures import Future
from datetime import UTC,datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock,patch
from app import binlog_rows as rows, binlog_core_history as core, audit_status
from app.binlog_lite import RawBinlogError
from app.query_tasks import QueryTaskManager
from app.server import RequestHandler

class TrustTests(unittest.TestCase):
    def row(self,**kw):
        return dict(event_id='event',change_id='column',instance_id='fixture',database_name='demo',table_name='items',
                    event_epoch_us=int(time.time()*1e6),before_json='{"id":9007199254740993}',after_json='{"id":9007199254740995}',
                    operation='UPDATE',row_query_hash=7,**kw)
    def test_original_prefix_not_reconstruction(self):
        r=self.row();day=datetime.now(UTC).date().isoformat();out=rows.present(r,{(day,7):'fixture original'})
        self.assertEqual(out['original_sql_state'],'available_prefix');self.assertFalse(out['sql_replayable'])
        self.assertIn('9007199254740993',out['sql_text']);self.assertEqual(out['row_query'],'fixture original')
    def test_expired_missing_unrecorded_ambiguous_and_error(self):
        r=self.row();r['event_epoch_us']-=4*rows.DAY_US
        self.assertEqual(rows.present(r,{})['original_sql_state'],'expired')
        r=self.row();day=datetime.now(UTC).date().isoformat()
        self.assertEqual(rows.present(r,{('2000-01-01',7):'other day'})['original_sql_state'],'missing_dictionary')
        self.assertEqual(rows.present(r,{(day,7):None})['original_sql_state'],'ambiguous')
        self.assertEqual(rows.present(r,{'_error':'failed'})['original_sql_state'],'read_failed')
        r['row_query_hash']=0;self.assertEqual(rows.present(r,{})['original_sql_state'],'not_recorded')
    def test_invalid_image_and_unknown_timestamp(self):
        r=self.row();r['after_json']='[1]';out=rows.present(r,{})
        self.assertEqual(out['row_image_state'],'invalid');self.assertEqual(out['sql_text'],'')
        r['event_epoch_us']=None;out=rows.present(r,{})
        self.assertIsNone(out['event_time_utc']);self.assertIsNone(out['event_locator'])
    def test_column_id_and_source_id_do_not_alias(self):
        r=core.present(dict(self.row(),column='status',before_value='null',after_value='"ok"',before_present=True,after_present=True,redacted=False))
        out=rows.present(r,{})
        self.assertEqual(out['event_id'],'event');self.assertEqual(rows.decode_locator(out['event_locator'])[-1],'column')
        self.assertTrue(out['event_locator'].startswith('chc:'));self.assertEqual(out['original_sql_state'],'not_retained_in_this_layer')
    def test_detail_uses_published_file_filter_and_detects_duplicate_columns(self):
        r=core.present(dict(self.row(),column='status',before_value='null',after_value='"ok"',before_present=True,after_present=True,redacted=False))
        b=rows.BinlogRows(SimpleNamespace(path=Path('/fixture/metadata.sqlite3')),Mock())
        locator=rows.encode_locator(r);epoch=r['event_epoch_us'];fid='a'*64
        with patch.object(core,'scope',return_value=(Path('/fixture'),{})), patch.object(core,'source_span',return_value=((epoch,epoch),())), patch.object(core,'published_source_files',return_value=[fid]):
            b.ch.rows.return_value=[r]
            self.assertEqual(b.detail(locator)['event_id'],'event')
            sql=b.ch.rows.call_args.args[0];kw=b.ch.rows.call_args.kwargs
            self.assertNotIn(' FINAL',sql)
            self.assertIn('source_file_id IN {fids:Array(String)}',sql)
            self.assertIn(fid,kw['params']['fids'])
            b.ch.rows.return_value=[r,r]
            with self.assertRaisesRegex(RawBinlogError,'冲突'):b.detail(locator)
            with patch.object(core,'published_source_files',return_value=[]):
                b.ch.rows.reset_mock()
                with self.assertRaises(RawBinlogError):b.detail(locator)
                b.ch.rows.assert_not_called()
    def test_covered_history_range_reads_verified_files_and_rejects_physical_duplicates(self):
        r=dict(self.row(),column='status',source_file_id='a'*64,before_value='null',after_value='"ok"',before_present=True,after_present=True,redacted=False)
        b=rows.BinlogRows(SimpleNamespace(path=Path('/fixture/metadata.sqlite3')),Mock())
        t=r['event_epoch_us'];q=dict(instance='fixture',database='demo',table='items',limit=1)
        with patch.object(core,'source_span',return_value=((t,t),())), patch.object(core,'published_source_files',return_value=[r['source_file_id']]):
            b.ch.rows.return_value=[r]
            out=core.routed(b,q,t,t,t+1,(Path('/fixture'),{}))
            self.assertEqual(out['rows'][0]['change_id'],'column')
            sql=b.ch.rows.call_args.args[0]
            self.assertIn('source_file_id IN {fids:Array(String)}',sql)
            self.assertNotIn(' FINAL',sql)
            b.ch.rows.return_value=[r,r]
            with self.assertRaisesRegex(RawBinlogError,'重复证据'):
                core.routed(b,q,t,t,t+1,(Path('/fixture'),{}))
    def test_sorted_query_uses_columns_present_in_both_read_tiers(self):
        for archived in (False, True):
            sql, *_ = rows.build_query(dict(instance='fixture',database='test',table='items'),0,1,archived=archived)
            self.assertIn('ORDER BY event_epoch_us DESC, source_file_name DESC',sql)
            self.assertNotIn('source_file_id',sql)
    def test_zero_whitespace_and_unsupported_exact(self):
        for value in (0,'  id  '):
            p={};rows.primary_key_condition({'exact':{'kind':'PRIMARY_KEY','value':value}},p,'id')
            self.assertEqual(p['pk_raw'],str(value))
        with self.assertRaises(RawBinlogError):rows.primary_key_condition({'exact':{'kind':'OTHER','value':1}},{},'id')
    def test_unproved_replica_and_short_gap_stay_gaps(self):
        files=[dict(id='one',lo=0,hi=10,host='a',state='done'),dict(id='two',lo=2,hi=5,host='b',state='failed')]
        r=rows.coverage_runs(files,{'one'},0,10);self.assertTrue(r['gaps']);self.assertEqual(r['covered_us'],7)
        r=rows.coverage_runs([dict(id='a',lo=0,hi=10,state='done'),dict(id='b',lo=11,hi=20,state='done')],{'a','b'},0,20)
        self.assertEqual(r['covered_us'],19);self.assertTrue(r['gaps'])
        with self.assertRaises(RawBinlogError):rows._span(dict(lo=2,hi=1))
    def test_duplicate_http_fields_rejected(self):
        obj=SimpleNamespace(headers={'Content-Length':'13'},rfile=io.BytesIO(b'{"x":1,"x":2}'))
        with self.assertRaisesRegex(ValueError,'重复'):RequestHandler._body_json(obj)
    def test_dictionary_conflicts_and_errors_are_not_arbitrary_original(self):
        b=rows.BinlogRows(Mock(),Mock());r=self.row();day=datetime.now(UTC).date().isoformat()
        b.ch.rows.return_value=[dict(event_date=day,row_query_hash=7,original_text='one',variants=2)]
        self.assertIsNone(b._statements([r])[(day,7)])
        b.ch.rows.side_effect=RawBinlogError('fixture','FIXTURE')
        self.assertIn('_error',b._statements([r]))
    def test_result_is_durable_bound_and_detects_corruption(self):
        with tempfile.TemporaryDirectory() as td:
            manager=QueryTaskManager.__new__(QueryTaskManager);manager.result_dir=Path(td)
            name,size=manager._write_result('fixture',{'rows':[{'id':'9007199254740993'}]})
            self.assertEqual(manager._read_result(name)['rows'][0]['id'],'9007199254740993')
            p=Path(td)/name;self.assertEqual(p.stat().st_size,size)
            self.assertEqual(hashlib.sha256(p.read_bytes()).hexdigest(),name.split('.')[1])
            p.write_bytes(gzip.compress(b'{"rows":[]}'));self.assertIsNone(manager._read_result(name))
    def test_future_cancel_releases_slot(self):
        m=QueryTaskManager.__new__(QueryTaskManager);m._lock=threading.RLock();m._controls={'x':object()};m._futures={'x':object()};m.metadata=Mock()
        f=Future();f.cancel();m._release('x',f)
        self.assertFalse(m._controls);self.assertFalse(m._futures);m.metadata.finish_query_task.assert_called_once()
    def test_not_covered_is_not_complete_data(self):
        with patch.object(core,'scope',return_value=None):
            out=audit_status.detail_health(Path('/tmp/metadata.db'),['fixture'])
        self.assertEqual(out['instances'][0]['state'],'not_covered')
        self.assertIsNone(out['retention']['transaction_details']['days'])

if __name__=='__main__':unittest.main()
