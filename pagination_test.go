package main

import (
 "context"
 "fmt"
 "path/filepath"
 "testing"
 "time"
)

func TestAdmissionPagesBeyondFirstBatch(t *testing.T){
 db,err:=openState(filepath.Join(t.TempDir(),"jobs.db"));if err!=nil{t.Fatal(err)};defer db.Close()
 for i:=0;i<260;i++{
  size:=int64(100000000000)
  if i==259{size=1}
  if err=addJob(db,Job{Source:fmt.Sprintf("source-%03d",i),Index:"main",Bucket:fmt.Sprintf("db_%d",i),Size:size});err!=nil{t.Fatal(err)}
 }
 c:=defaults();c.Stage=t.TempDir();c.MinFreeGB=0;c.ExportWorkers=1;c.Multiplier=1
 // Avoid requiring particular host disk free capacity: make the first
 // 259 buckets mathematically impossible to admit.
 _,err=db.Exec("UPDATE jobs SET source_size=9223372036854775807 WHERE id<=259")
 if err!=nil{t.Fatal(err)}
 job,claimed,err:=claimAdmissible(context.Background(),db,c,"export",map[int64]time.Time{})
 if err!=nil{t.Fatal(err)}
 if !claimed||job.Source!="source-259"{t.Fatalf("expected last fitting job: claimed=%v job=%+v",claimed,job)}
 var waits int
 if err=db.QueryRow("SELECT COUNT(*) FROM disk_waits").Scan(&waits);err!=nil{t.Fatal(err)}
 if waits!=259{t.Fatalf("expected 259 disk waits got %d",waits)}
}
func TestUnfinishedJobs(t *testing.T){
 db,err:=openState(filepath.Join(t.TempDir(),"jobs.db"));if err!=nil{t.Fatal(err)};defer db.Close()
 if err=addJob(db,Job{Source:"one",Index:"main",Bucket:"b",Size:1});err!=nil{t.Fatal(err)}
 exists,err:=unfinishedJobs(db);if err!=nil||!exists{t.Fatalf("pending: %v %v",exists,err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 if err=transition(db,jobs[0].ID,"export_pending","done",jobs[0]);err!=nil{t.Fatal(err)}
 exists,err=unfinishedJobs(db);if err!=nil||exists{t.Fatalf("completed: %v %v",exists,err)}
}
