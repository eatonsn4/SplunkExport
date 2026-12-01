package main

import (
 "path/filepath"
 "testing"
 "time"
)
func TestRetrySchedulePersists(t *testing.T){
 db,err:=openState(filepath.Join(t.TempDir(),"state.db"));if err!=nil{t.Fatal(err)};defer db.Close()
 j:=Job{Index:"main",Bucket:"db_1_0_1",Source:"source",Size:100}
 if err=addJob(db,j);err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)};j=jobs[0]
 if err=transition(db,j.ID,"export_pending","export_running",j);err!=nil{t.Fatal(err)}
 j.Error="temporary failure"
 if err=recordFailure(db,j.ID,"export_running","export_pending",j);err!=nil{t.Fatal(err)}
 var deadline int64
 if err=db.QueryRow("SELECT next_attempt_unix FROM retry_schedule WHERE job_id=?",j.ID).Scan(&deadline);err!=nil{t.Fatal(err)}
 if deadline<=time.Now().Unix(){t.Fatal("retry deadline not in future")}
 jobs,err=allJobs(db);if err!=nil{t.Fatal(err)}
 if jobs[0].Stage!="export_pending"||jobs[0].Attempts!=1{t.Fatalf("wrong recovery state: %+v",jobs[0])}
}
func TestRetryDelayBounded(t *testing.T){
 if retryDelay(1)!=30*time.Second{t.Fatal("initial delay")}
 if retryDelay(100)!=time.Hour{t.Fatal("max delay")}
 if retryDelay(2)!=time.Minute{t.Fatal("second delay")}
}
