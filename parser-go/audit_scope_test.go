package main

import (
 "bytes"
 "encoding/json"
 "strings"
 "testing"
 "github.com/go-mysql-org/go-mysql/replication"
)

func compareScopedOutput(t *testing.T, scoped bool) outputEvent {
 var out bytes.Buffer
 x:=newExtractor(&out,"file-probe","mysql"); x.slim=true
 if scoped {x.auditTables=map[string]struct{}{"fixture_db\x00keep":{}}}
 x.currentThreadID=123; x.currentRowQuery=strings.Repeat("synthetic SQL ",13000)
 x.currentGTID="00000000-0000-4000-8000-000000000001:123"
 header:=&replication.EventHeader{Timestamp:1760000000,EventType:replication.PARTIAL_UPDATE_ROWS_EVENT,ServerID:2,LogPos:500,EventSize:100}
 event:=&replication.BinlogEvent{Header:header}
 emit:=func(name string) {
    t.Helper(); rows:=&replication.RowsEvent{Table:&replication.TableMapEvent{Schema:[]byte("fixture_db"),Table:[]byte(name),ColumnCount:1,ColumnType:[]byte{3},NullBitmap:[]byte{0}},Rows:[][]any{{int64(122)},{int64(123)}}}
    if err:=x.handleRows(event,rows,nil,nil);err!=nil {t.Fatal(err)}
 }
 if err:=x.emit(outputEvent{Operation:"QUERY",EventEpochUS:1760000000000000,SQLText:"synthetic"});err!=nil {t.Fatal(err)}
 emit("skip");emit("keep")
 if x.outputSequence!=3 {t.Fatalf("sequence changed: %d",x.outputSequence)}
 if scoped && (x.emitted!=1 || bytes.Contains(out.Bytes(),[]byte("synthetic"))) {t.Fatal("scope emitted SQL or an unrelated row")}
 dec:=json.NewDecoder(&out); var record outputEvent
 for dec.More() {if err:=dec.Decode(&record);err!=nil {t.Fatal(err)}}
 return record
}

func TestAuditScopeKeepsStableRowAndTransactions(t *testing.T) {
 a:=compareScopedOutput(t,false); b:=compareScopedOutput(t,true)
 if a.EventID!=b.EventID || a.EventEpochUS!=b.EventEpochUS || a.StartPosition!=b.StartPosition || a.EndPosition!=b.EndPosition || a.AfterJSON!=b.AfterJSON || a.GTID!=b.GTID || a.TransactionID!=b.TransactionID || a.ThreadID!=b.ThreadID || a.ServerID!=b.ServerID || len(a.RowQuery)==0 || b.RowQuery!="" || b.TableName!="keep" {t.Fatal("scope changed retained audit evidence")}
}

func TestAuditScopeRejectsBadSkippedRow(t *testing.T) {
 var out bytes.Buffer
 x:=newExtractor(&out,"test","mysql");x.slim=true;x.auditTables=map[string]struct{}{"fixture_db\x00keep":{}}
 h:=&replication.EventHeader{EventType:replication.PARTIAL_UPDATE_ROWS_EVENT,LogPos:100,EventSize:50}
 b:=&replication.BinlogEvent{Header:h};r:=&replication.RowsEvent{Table:&replication.TableMapEvent{Schema:[]byte("fixture_db"),Table:[]byte("skip")},Rows:[][]any{{1}}}
 if err:=x.handleRows(b,r,nil,nil);err==nil {t.Fatal("malformed unselected update was accepted")}
}
