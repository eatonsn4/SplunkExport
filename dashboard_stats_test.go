package main

import (
 "path/filepath"
 "testing"
)
func TestDashboardSQLStats(t *testing.T){
 db,e:=openState(filepath.Join(t.TempDir(),"state.db"));if e!=nil{t.Fatal(e)};defer db.Close()
 a:=Job{Index:"main",Bucket:"a",Source:"a",Size:100}
 b:=Job{Index:"main",Bucket:"b",Source:"b",Size:200}
 if e=addJob(db,a);e!=nil{t.Fatal(e)}
 if e=addJob(db,b);e!=nil{t.Fatal(e)}
 jobs,e:=allJobs(db);if e!=nil{t.Fatal(e)}
 jobs[0].BytesCSV=450
 if e=transition(db,jobs[0].ID,"export_pending","done",jobs[0]);e!=nil{t.Fatal(e)}
 c:=defaults();c.Gzip=true
 d,active,candidates,e:=dashboardStats(db,c);if e!=nil{t.Fatal(e)}
 if d.Total!=2||d.ExportDone!=1||d.TransferDone!=1||d.ExportPct!=33||d.CSVBytes!=450{t.Fatalf("stats %+v",d)}
 if active["export"]!=0||candidates["export"]!=200{t.Fatalf("queue: %+v %+v",active,candidates)}
 c.Gzip=false
 d,_,_,e=dashboardStats(db,c);if e!=nil||d.CompressDone!=2{t.Fatalf("no-gzip stats %+v %v",d,e)}
}
