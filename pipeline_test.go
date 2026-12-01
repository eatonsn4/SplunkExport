package main

import (
 "database/sql"
 "os"
 "path/filepath"
 "testing"
)

func TestStageRecoveryAndRetry(t *testing.T){
 db,e:=openState(filepath.Join(t.TempDir(),"state.sqlite"));if e!=nil{t.Fatal(e)};defer db.Close()
 for _,stage:=range []string{"export_running","gzip_running","transfer_running"}{
  id:=stage
  _,e=db.Exec("INSERT INTO jobs(idx,bucket,source,source_size,stage) VALUES(?,?,?,?,?)","test",id,id,12,stage)
  if e!=nil{t.Fatal(e)}
 }
 if e=resetRunning(db);e!=nil{t.Fatal(e)}
 for from,to:=range map[string]string{"export_running":"export_pending","gzip_running":"gzip_pending","transfer_running":"transfer_pending"}{
  var n int
  e=db.QueryRow("SELECT COUNT(*) FROM jobs WHERE source=? AND stage=?",from,to).Scan(&n)
  if e!=nil||n!=1{t.Fatalf("reset %s: %d %v",from,n,e)}
 }
 var id int64
 if e=db.QueryRow("SELECT id FROM jobs WHERE source='export_running'").Scan(&id);e!=nil{t.Fatal(e)}
 j:=Job{Error:"example failure"}
 if e=recordFailure(db,id,"export_pending","export_pending",j);e!=nil{t.Fatal(e)}
 var count int
 if e=db.QueryRow("SELECT attempts FROM jobs WHERE id=?",id).Scan(&count);e!=nil||count!=1{t.Fatalf("retry count %d %v",count,e)}
}
func TestGzipAndCopy(t *testing.T){
 dir:=t.TempDir()
 csv:=filepath.Join(dir,"in.csv")
 if e:=os.WriteFile(csv,[]byte("a,b\n1,2\n"),0600);e!=nil{t.Fatal(e)}
 name,size,e:=compressCSV(csv);if e!=nil||size<=0{t.Fatalf("gzip %v %d",e,size)}
 if _,e=os.Stat(name);e!=nil{t.Fatal(e)}
}
var _ *sql.DB
