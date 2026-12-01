package main

import (
 "bytes"
 "context"
 "database/sql"
 "errors"
 "os"
 "path/filepath"
 "strings"
 "testing"
 "time"
)

func testPolicyDB(t *testing.T)*sql.DB{
 t.Helper()
 db,e:=openState(filepath.Join(t.TempDir(),"state.db"));if e!=nil{t.Fatal(e)}
 t.Cleanup(func(){db.Close()})
 return db
}
func testPolicyJob(t *testing.T,db *sql.DB,bucket string)Job{
 t.Helper()
 j:=Job{Index:"idx",Bucket:bucket,Source:"/fake/"+bucket,Size:100}
 if e:=addJob(db,j);e!=nil{t.Fatal(e)}
 if e:=db.QueryRow("SELECT id FROM jobs WHERE bucket=?",bucket).Scan(&j.ID);e!=nil{t.Fatal(e)}
 return j
}
func setPolicyRunning(t *testing.T,db *sql.DB,j Job){
 t.Helper()
 if _,e:=db.Exec("UPDATE jobs SET stage='export_running' WHERE id=?",j.ID);e!=nil{t.Fatal(e)}
}
func checkPolicyStage(t *testing.T,db *sql.DB,id int64,want string,attempts,noEvents int){
 t.Helper()
 var got string;var a,n int
 if e:=db.QueryRow("SELECT stage,attempts,no_events_attempts FROM jobs WHERE id=?",id).Scan(&got,&a,&n);e!=nil{t.Fatal(e)}
 if got!=want||a!=attempts||n!=noEvents{t.Fatalf("got stage=%q attempts=%d noEvents=%d want=%q,%d,%d",got,a,n,want,attempts,noEvents)}
}
func TestNoEventsReplicaSkipsOnlyAfterOneRetry(t *testing.T){
 db:=testPolicyDB(t)
 j:=testPolicyJob(t,db,"rb_100_10_1")
 setPolicyRunning(t,db,j)
 j.Error="exporttool exit status 12: no events"
 if e:=recordClassifiedFailure(db,j.ID,"export_running","export_pending",j,3,true);e!=nil{t.Fatal(e)}
 checkPolicyStage(t,db,j.ID,"export_pending",1,1)
 var deadline int64
 if e:=db.QueryRow("SELECT next_attempt_unix FROM retry_schedule WHERE job_id=?",j.ID).Scan(&deadline);e!=nil{t.Fatal(e)}
 if deadline<time.Now().Unix()+15{t.Fatalf("retry deadline not scheduled: %d",deadline)}
 setPolicyRunning(t,db,j)
 if e:=recordClassifiedFailure(db,j.ID,"export_running","export_pending",j,3,true);e!=nil{t.Fatal(e)}
 checkPolicyStage(t,db,j.ID,stageSkippedReplica,2,2)
 var retryCount int
 if e:=db.QueryRow("SELECT COUNT(*) FROM retry_schedule WHERE job_id=?",j.ID).Scan(&retryCount);e!=nil{t.Fatal(e)}
 if retryCount!=0{t.Fatal("terminal bucket retained retry schedule")}
 unfinished,e:=unfinishedJobs(db);if e!=nil{t.Fatal(e)}
 if unfinished{t.Fatal("skipped replica keeps exporter running")}
}
func TestNoEventsPrimaryDoesNotCountAsExported(t *testing.T){
 db:=testPolicyDB(t);j:=testPolicyJob(t,db,"db_100_10_1")
 j.Error="no events"
 for i:=1;i<=2;i++{
  setPolicyRunning(t,db,j)
  if e:=recordClassifiedFailure(db,j.ID,"export_running","export_pending",j,3,true);e!=nil{t.Fatal(e)}
 }
 checkPolicyStage(t,db,j.ID,stageSkippedNoEvents,2,2)
 c:=defaults()
 d,_,_,e:=dashboardStats(db,c);if e!=nil{t.Fatal(e)}
 if d.ExportDone!=0||d.TransferDone!=0||d.CSVBytes!=0||d.DeliveredBytes!=0{t.Fatalf("skipped job counted as success: %+v",d)}
}
func TestOtherErrorsStopAtConfiguredMaxRetries(t *testing.T){
 db:=testPolicyDB(t);j:=testPolicyJob(t,db,"db_100_10_1")
 j.Error="permission denied"
 for n:=1;n<=4;n++{
  setPolicyRunning(t,db,j)
  if e:=recordClassifiedFailure(db,j.ID,"export_running","export_pending",j,3,false);e!=nil{t.Fatal(e)}
  want:="export_pending";if n==4{want=stageFailedReview}
  checkPolicyStage(t,db,j.ID,want,n,0)
 }
 unfinished,e:=unfinishedJobs(db);if e!=nil{t.Fatal(e)}
 if unfinished{t.Fatal("failed terminal job keeps exporter running")}
}
func TestNoEventsTrackedSeparatelyFromOtherFailures(t *testing.T){
 db:=testPolicyDB(t);j:=testPolicyJob(t,db,"db_100_10_1")
 j.Error="no events"
 setPolicyRunning(t,db,j)
 if e:=recordClassifiedFailure(db,j.ID,"export_running","export_pending",j,3,true);e!=nil{t.Fatal(e)}
 j.Error="other error"
 setPolicyRunning(t,db,j)
 if e:=recordClassifiedFailure(db,j.ID,"export_running","export_pending",j,3,false);e!=nil{t.Fatal(e)}
 checkPolicyStage(t,db,j.ID,"export_pending",2,1)
 j.Error="no events"
 setPolicyRunning(t,db,j)
 if e:=recordClassifiedFailure(db,j.ID,"export_running","export_pending",j,3,true);e!=nil{t.Fatal(e)}
 checkPolicyStage(t,db,j.ID,stageSkippedNoEvents,3,2)
}
func TestNoEventsRecognizesMessageNotExitCode(t *testing.T){
 if !errors.Is(errExportNoEvents,errExportNoEvents){t.Fatal("sentinel identity lost")}
 root:=t.TempDir()
 script:=filepath.Join(root,"mock-exporttool.sh")
 if err:=os.WriteFile(script,[]byte("#!/bin/sh\necho 'no events' >&2\nexit 7\n"),0755);err!=nil{t.Fatal(err)}
 if os.PathSeparator=='\\'{t.Skip("shell script test runs on Unix")}
 c:=defaults();c.DB=filepath.Join(root,"state.db");c.Stage=root;c.ExportTool=script
 db,e:=openState(c.DB);if e!=nil{t.Fatal(e)};defer db.Close()
 j:=testPolicyJob(t,db,"rb_100_10_1")
 err:=doExport(context.Background(),c,j,"host")
 if !errors.Is(err,errExportNoEvents){t.Fatalf("no-events output with exit 7 not recognized: %v",err)}
}
func TestNoEventsIsBasedOnOutputEvenWhenExitZero(t *testing.T){
 if os.PathSeparator=='\\'{t.Skip("shell script test runs on Unix")}
 root:=t.TempDir()
 script:=filepath.Join(root,"mock-exporttool.sh")
 if err:=os.WriteFile(script,[]byte("#!/bin/sh\\necho 'NO EVENTS'\\nexit 0\\n"),0755);err!=nil{t.Fatal(err)}
 c:=defaults();c.DB=filepath.Join(root,"state.db");c.Stage=root;c.ExportTool=script
 db,e:=openState(c.DB);if e!=nil{t.Fatal(e)};defer db.Close()
 j:=testPolicyJob(t,db,"db_100_10_1")
 err:=doExport(context.Background(),c,j,"host")
 if !errors.Is(err,errExportNoEvents){t.Fatalf("no-events output with exit 0 not recognized: %v",err)}
}

func TestFailedTransferCountsExportButNotDelivery(t *testing.T){
 db:=testPolicyDB(t)
 j:=testPolicyJob(t,db,"db_100_10_1")
 if _,err:=db.Exec("UPDATE jobs SET stage=?,csv_bytes=1024 WHERE id=?",stageFailedReview,j.ID);err!=nil{t.Fatal(err)}
 d,_,_,err:=dashboardStats(db,defaults());if err!=nil{t.Fatal(err)}
 if d.ExportDone!=1||d.CSVBytes!=1024||d.TransferDone!=0||d.DeliveredBytes!=0{
  t.Fatalf("incorrect counts for failed delivery: %+v",d)
 }
}

func TestFailureDetailAndStatusCodes(t *testing.T){
 root:=t.TempDir();c:=defaults();c.DB=filepath.Join(root,"state.db");c.Stage=root;c.Destination=root
 db,e:=openState(c.DB);if e!=nil{t.Fatal(e)};defer db.Close()
 j:=testPolicyJob(t,db,"rb_100_10_1")
 if _,e=db.Exec("UPDATE jobs SET stage=?,error='no events',attempts=2,no_events_attempts=2 WHERE id=?",stageSkippedReplica,j.ID);e!=nil{t.Fatal(e)}
 var out bytes.Buffer
 if e=printFailureDetailWithConfig(c,&out);e!=nil{t.Fatal(e)}
 for _,want:=range []string{stageSkippedReplica,"rb_100_10_1","no events","idx"}{
  if !strings.Contains(out.String(),want){t.Fatalf("failuredetail missing %q: %s",want,out.String())}
 }
 d,e:=collectStatus(db,c,time.Now());if e!=nil{t.Fatal(e)}
 if d.FailureCodes[0].Buckets!=1||d.FailureCodes[1].Buckets!=0||d.FailureCodes[2].Buckets!=0{t.Fatalf("incorrect failure counts %+v",d.FailureCodes)}
 var status bytes.Buffer
 if e=printCLIStatusWithConfig(c,&status);e!=nil{t.Fatal(e)}
 if !strings.Contains(status.String(),stageSkippedReplica){t.Fatal("CLI missing failure code")}
}
