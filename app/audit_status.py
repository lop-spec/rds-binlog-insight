"""Read the existing dual-publication receipts; never infer detail health from buckets."""
from __future__ import annotations
import json
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from . import binlog_core_history as core

RETENTION = {
    'original_binlog': {'expiry': 'verified tagged objects: last modified + 2 days; asynchronous', 'compressed_copies': 'separate policy'},
    'rows_query_dictionary': {'days': 2, 'clock': 'UTC event date', 'content': 'available RowsQuery prefix, not all executed SQL'},
    'row_events': {'days': 14, 'clock': 'event timestamp; physical TTL asynchronous'},
    'column_changes': {'days': None, 'scope': 'verified schema epochs and selected columns; no table TTL'},
    'transaction_details': {'days': None, 'scope': 'GTIDs with retained column changes; 30-day enrichment selection is not TTL'},
    'five_minute_buckets': {'days': 62, 'scope': 'counts and samples; cannot reconstruct transactions'},
}

def detail_health(meta, instances):
    if not isinstance(meta,(str,Path)):
        return {'ok':False,'instances':[{'state':'unknown','reason':'metadata path unavailable'}],'retention':RETENTION}
    meta = Path(meta)
    result = []
    for instance in instances:
        entry = {'instance_id':instance, 'scope':'selected column changes and their GTIDs',
                 'time_kind':'source event / earliest visible column change, not transaction start or commit'}
        try:
            configured = core.scope(meta,instance)
            if not configured:
                result.append({**entry,'state':'not_covered','ok':True,'reason':'No semantic scope registered; not a zero-change claim'})
                continue
            root, _ = configured
            path = root/'dual-status.json'
            if not path.exists():
                result.append({**entry,'state':'unknown','ok':False,'reason':'No dual-readback progress receipt'})
                continue
            s = core.load(path)
            marker = core.load(root/('sample-'+s['last_file_id'])/'published.json')
            if (marker.get('instance_id')!=instance or marker.get('file')!=f"mysql-bin.{s['last_verified_file']:06d}"
                or marker.get('changes_sha256')!=s['changes_sha256']
                or marker.get('readback_rows')!=marker.get('expected_rows')):
                raise ValueError('progress does not match publication')
            with closing(sqlite3.connect(meta.as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
                raw = db.execute("SELECT b.log_file_name,a.hi FROM binlog_files b JOIN raw_binlog_archives a ON a.file_id=b.id WHERE b.instance_id=? AND b.state='done' AND a.completed IS NOT NULL ORDER BY b.log_file_name DESC LIMIT 1",(instance,)).fetchone()
            latest = int(raw[0].rsplit('.',1)[1]) if raw else None
            source = s.get('source_epoch_us')
            behind = latest is not None and latest>s['last_verified_file']
            state = 'blocked' if s.get('state')=='blocked' else 'behind_archived' if behind else 'at_archived_tail' if latest is not None else 'unknown'
            result.append({**entry,'state':state,'ok':state=='at_archived_tail',
                'columns':{'last_verified_file':s['last_verified_file'],'last_batch_rows':s.get('columns')},
                'transactions':{'last_verified_file':s['last_verified_file'],'last_batch_rows':s.get('transactions'),
                    'attribution':'separate evidence; enriched does not imply actor/IP/task known'},
                'continuity_verified_from':s.get('continuity_verified_from'),
                'source_epoch_us':source,'source_age_seconds':max(0,time.time()-source/1e6) if source else None,
                'raw_archived_file':latest,'raw_archived_epoch_us':raw[1] if raw else None,
                'backlog_files':max(0,latest-s['last_verified_file']) if latest else None,
                'verified_at':s.get('verified_at'),'receipt_updated_at':s.get('updated_at'),
                'blocked_file':s.get('blocked_file'),'error_type':s.get('error_type'),
                'basis':'both detail stores exactly read back before publication; not container or aggregate health'})
        except (OSError,ValueError,KeyError,TypeError,sqlite3.Error):
            result.append({**entry,'state':'invalid_receipt','ok':False,'reason':'Cannot prove dual publication from the current receipt'})
    return {'ok':all(x['ok'] for x in result),'instances':result,'retention':RETENTION}
