package main

import (
 "bytes"
 "os"
 "path/filepath"
 "strings"
 "testing"
 "time"
)

func TestCLIStatusStagesAndCompletedTransferRate(t *testing.T){
 path:=filepath.Join(t.TempDir(),"migration.db")
 db,err:=openState(path);if err!=nil{t.Fatal(err)}
 for _,row:=range []struct{stage string;size int64;err string}{
  {"export_pending",100,""},{"transfer_pending",200,"retry"},{"done",300,""},
 }{
  if _,err=db.Exec("INSERT INTO jobs(idx,bucket,source,source_size,stage,csv_bytes,error) VALUES('i',?,?,?, ?,?,?)",row.stage+"-bucket",row.stage+"-source",row.size,row.stage,row.size,row.err);err!=nil{t.Fatal(err)}
 }
 started:=time.Now().Add(-20*time.Second).UnixNano()
 ended:=time.Now().Add(-10*time.Second).UnixNano()
 if _,err=db.Exec("INSERT INTO transfer_timings(job_id,started_unix_ns,completed_unix_ns,bytes) VALUES(3,?,?,?)",started,ended,int64(10<<20));err!=nil{t.Fatal(err)}
 if err=db.Close();err!=nil{t.Fatal(err)}
 var out bytes.Buffer
 if err=printCLIStatus(path,&out);err!=nil{t.Fatal(err)}
 text:=out.String()
 for _,want:=range []string{"Completed: 1 / 3 buckets","export_pending","transfer_pending","done","Last hour: 1.00 MiB/s","Jobs with errors: 1"}{
  if !strings.Contains(text,want){t.Fatalf("missing %q in status:\n%s",want,text)}
 }
}

func TestCLIStatusWithoutTimingHistory(t *testing.T){
 path:=filepath.Join(t.TempDir(),"migration.db")
 db,err:=openState(path);if err!=nil{t.Fatal(err)}
 db.Close()
 var out bytes.Buffer
 if err=printCLIStatus(path,&out);err!=nil{t.Fatal(err)}
 if !strings.Contains(out.String(),"N/A (no completed timed transfers)"){t.Fatalf("misleading throughput for empty database: %s",out.String())}
}

func TestCLIStatusMissingDatabaseFailsWithoutCreating(t *testing.T){
 path:=filepath.Join(t.TempDir(),"does-not-exist.db")
 var out bytes.Buffer
 if err:=printCLIStatus(path,&out);err==nil{t.Fatal("missing DB was accepted")}
 if _,err:=os.Stat(path);!os.IsNotExist(err){t.Fatalf("status created a missing database: %v",err)}
}
