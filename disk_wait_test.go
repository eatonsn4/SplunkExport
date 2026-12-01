package main

import (
 "path/filepath"
 "testing"
)
func TestDiskWaitPersistsAndClears(t *testing.T){
 db,err:=openState(filepath.Join(t.TempDir(),"jobs.sqlite"));if err!=nil{t.Fatal(err)};defer db.Close()
 if err=addJob(db,Job{Index:"idx",Bucket:"large",Source:"bucket",Size:100});err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 id:=jobs[0].ID
 if err=markDiskWait(db,id,"export",12,225);err!=nil{t.Fatal(err)}
 var stage string
 var free,need int64
 if err=db.QueryRow("SELECT stage,free_bytes,required_bytes FROM disk_waits WHERE job_id=?",id).Scan(&stage,&free,&need);err!=nil{t.Fatal(err)}
 if stage!="export"||free!=12||need!=225{t.Fatalf("wrong disk wait: %s %d %d",stage,free,need)}
 if err=clearDiskWait(db,id);err!=nil{t.Fatal(err)}
 var count int
 if err=db.QueryRow("SELECT count(*) FROM disk_waits WHERE job_id=?",id).Scan(&count);err!=nil||count!=0{t.Fatalf("wait not cleared %d %v",count,err)}
}
