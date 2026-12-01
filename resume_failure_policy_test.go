package main

import (
 "bytes"
 "errors"
 "os"
 "path/filepath"
 "strings"
 "testing"
 "time"
)

func TestResumeRechecksTerminalFailuresAndPreservesCompleted(t *testing.T){
 db:=testPolicyDB(t)
 rb:=testPolicyJob(t,db,"rb_10_1_1")
 cold:=testPolicyJob(t,db,"db_10_1_1")
 delivered:=testPolicyJob(t,db,"db_11_1_1")
 for _,row:=range []struct{job Job;stage string;attempts,noEvents,tool int}{
  {rb,stageSkippedReplica,2,2,2},
  {cold,stageSkippedNoEvents,2,2,2},
  {delivered,"done",1,0,1},
 }{
  if _,err:=db.Exec("UPDATE jobs SET stage=?,attempts=?,no_events_attempts=?,exporttool_attempts=?,error='previous attempt' WHERE id=?",row.stage,row.attempts,row.noEvents,row.tool,row.job.ID);err!=nil{t.Fatal(err)}
 }
 rechecked,err:=recheckFailuresOnResume(db,true);if err!=nil{t.Fatal(err)}
 if rechecked!=2{t.Fatalf("requeued %d; want two",rechecked)}
 checkPolicyStage(t,db,rb.ID,"export_pending",0,0)
 checkPolicyStage(t,db,cold.ID,"export_pending",0,0)
 checkPolicyStage(t,db,delivered.ID,"done",1,0)
 var errText string
 if err=db.QueryRow("SELECT error FROM jobs WHERE id=?",cold.ID).Scan(&errText);err!=nil{t.Fatal(err)}
 if errText!="previous attempt"{t.Fatalf("lost previous diagnostic: %q",errText)}
}

func TestResumeRecheckCanBeDisabledAndReplicaOptInPreserved(t *testing.T){
 db:=testPolicyDB(t)
 rb:=testPolicyJob(t,db,"rb_10_1_1")
 dbbucket:=testPolicyJob(t,db,"db_10_1_1")
 if _,err:=db.Exec("UPDATE jobs SET stage=?,error='no events' WHERE id IN (?,?)",stageSkippedReplica,rb.ID,dbbucket.ID);err!=nil{t.Fatal(err)}
 // With replicas excluded, a restart must not override the replica safety rule.
 count,err:=recheckFailuresOnResume(db,false);if err!=nil{t.Fatal(err)}
 if count!=1{t.Fatalf("wanted only the eligible bucket, got %d",count)}
 checkPolicyStage(t,db,rb.ID,stageSkippedReplica,0,0)
 checkPolicyStage(t,db,dbbucket.ID,"export_pending",0,0)
}

func TestResumeRechecksFailedAfterTransferFromStoredStage(t *testing.T){
 db:=testPolicyDB(t)
 job:=testPolicyJob(t,db,"db_11_1_1")
 if _,err:=db.Exec("UPDATE jobs SET stage=?,failed_from_stage='transfer_running',csv='staged.csv',csv_bytes=100,attempts=21,error='delivery error' WHERE id=?",stageFailedReview,job.ID);err!=nil{t.Fatal(err)}
 n,err:=recheckFailuresOnResume(db,true);if err!=nil{t.Fatal(err)}
 if n!=1{t.Fatalf("not requeued: %d",n)}
 checkPolicyStage(t,db,job.ID,"transfer_pending",0,0)
 var csv string
 if err=db.QueryRow("SELECT csv FROM jobs WHERE id=?",job.ID).Scan(&csv);err!=nil{t.Fatal(err)}
 if csv!="staged.csv"{t.Fatalf("recheck removed existing CSV: %q",csv)}
}

func TestResumeClearsRetryWaitForAlreadyPendingFailures(t *testing.T){
 db:=testPolicyDB(t)
 j:=testPolicyJob(t,db,"db_10_1_1")
 if _,err:=db.Exec("UPDATE jobs SET error='exporttool previously failed',attempts=3 WHERE id=?",j.ID);err!=nil{t.Fatal(err)}
 if _,err:=db.Exec("INSERT INTO retry_schedule(job_id,next_attempt_unix) VALUES(?,?)",j.ID,time.Now().Add(20*time.Minute).Unix());err!=nil{t.Fatal(err)}
 if _,err:=recheckFailuresOnResume(db,true);err!=nil{t.Fatal(err)}
 var count int
 if err:=db.QueryRow("SELECT COUNT(*) FROM retry_schedule WHERE job_id=?",j.ID).Scan(&count);err!=nil{t.Fatal(err)}
 if count!=0{t.Fatal("failed pending job still blocked by old backoff")}
}

func TestOnlyExporttoolCommandErrorsConsumeMaxRetries(t *testing.T){
 db:=testPolicyDB(t)
 j:=testPolicyJob(t,db,"db_10_1_1")
 j.Error="disk filesystem error after command"
 for i:=0;i<25;i++{
  setPolicyRunning(t,db,j)
  if err:=recordClassifiedFailure(db,j.ID,"export_running","export_pending",j,2,false,false);err!=nil{t.Fatal(err)}
 }
 checkPolicyStage(t,db,j.ID,"export_pending",25,0)
 var toolAttempts int
 if err:=db.QueryRow("SELECT exporttool_attempts FROM jobs WHERE id=?",j.ID).Scan(&toolAttempts);err!=nil{t.Fatal(err)}
 if toolAttempts!=0{t.Fatalf("non-exporttool failure consumed %d exporttool attempts",toolAttempts)}
 j.Error="exporttool failed"
 for i:=1;i<=3;i++{
  setPolicyRunning(t,db,j)
  if err:=recordClassifiedFailure(db,j.ID,"export_running","export_pending",j,2,false,true);err!=nil{t.Fatal(err)}
 }
 checkPolicyStage(t,db,j.ID,stageFailedReview,28,0)
 if err:=db.QueryRow("SELECT exporttool_attempts FROM jobs WHERE id=?",j.ID).Scan(&toolAttempts);err!=nil{t.Fatal(err)}
 if toolAttempts!=3{t.Fatalf("expected three actual exporttool failures, got %d",toolAttempts)}
}

func TestNonExportStagesDoNotConsumeExporterRetryBudget(t *testing.T){
 db:=testPolicyDB(t)
 job:=testPolicyJob(t,db,"db_10_1_1")
 if _,err:=db.Exec("UPDATE jobs SET stage='transfer_running' WHERE id=?",job.ID);err!=nil{t.Fatal(err)}
 job.Error="NFS destination not writable"
 for i:=1;i<=22;i++{
  if _,err:=db.Exec("UPDATE jobs SET stage='transfer_running' WHERE id=?",job.ID);err!=nil{t.Fatal(err)}
  if err:=recordClassifiedFailure(db,job.ID,"transfer_running","transfer_pending",job,1,false,false);err!=nil{t.Fatal(err)}
 }
 var stage string;var tool int
 if err:=db.QueryRow("SELECT stage,exporttool_attempts FROM jobs WHERE id=?",job.ID).Scan(&stage,&tool);err!=nil{t.Fatal(err)}
 if stage!="transfer_pending"||tool!=0{t.Fatalf("transfer error affected exporter cap: %s %d",stage,tool)}
}

func TestNoEventsStillOnlyOneRetryWithExporterLimitTwenty(t *testing.T){
 db:=testPolicyDB(t);j:=testPolicyJob(t,db,"rb_1_2_3")
 j.Error="exporttool reported no events"
 for i:=0;i<2;i++{
  setPolicyRunning(t,db,j)
  if err:=recordClassifiedFailure(db,j.ID,"export_running","export_pending",j,20,true,true);err!=nil{t.Fatal(err)}
 }
 checkPolicyStage(t,db,j.ID,stageSkippedReplica,2,2)
}

func TestRetryConfigurationDefaultsAndOverrides(t *testing.T){
 if defaults().MaxExporterRetries!=20||!defaults().RecheckFailuresOnResume{t.Fatalf("wrong defaults: %+v",defaults())}
 root:=t.TempDir()
 cfg:=filepath.Join(root,"config.ini")
 if err:=os.WriteFile(cfg,[]byte("[main]\nmax_exporter_retries = 7\nrecheck_failures_on_resume = false\n"),0600);err!=nil{t.Fatal(err)}
 c,err:=loadConfig([]string{"--config",cfg});if err!=nil{t.Fatal(err)}
 if c.MaxExporterRetries!=7||c.RecheckFailuresOnResume{t.Fatalf("INI overrides ignored: %+v",c)}
 c,err=loadConfig([]string{"--config",cfg,"--max-exporter-retries","20","--recheck-failures-on-resume=true"});if err!=nil{t.Fatal(err)}
 if c.MaxExporterRetries!=20||!c.RecheckFailuresOnResume{t.Fatalf("CLI overrides ignored: %+v",c)}
}

func TestCommandErrorSentinelDistinctFromNoEvents(t *testing.T){
 if errors.Is(errExportToolFailure,errExportNoEvents){t.Fatal("ordinary failure incorrectly marked no events")}
 if !strings.Contains(errExportNoEvents.Error(),"no events"){t.Fatal("no-events marker lost")}
 var b bytes.Buffer
 b.WriteString(errExportToolFailure.Error())
 if !strings.Contains(b.String(),"exporttool"){t.Fatal("invalid marker")}
}

func TestResumeFlagOnlyControlsNoEvents(t *testing.T){
 for _,allowNoEvents:=range []bool{false,true}{
  t.Run(map[bool]string{false:"no_events_disabled",true:"no_events_enabled"}[allowNoEvents],func(t *testing.T){
   db:=testPolicyDB(t)
   ordinary:=testPolicyJob(t,db,"db_ordinary_terminal")
   noEvents:=testPolicyJob(t,db,"db_no_events_terminal")
   replica:=testPolicyJob(t,db,"rb_no_events_terminal")
   delivered:=testPolicyJob(t,db,"db_delivered")
   for _,x:=range []struct{j Job;stage,errText string}{
    {ordinary,stageFailedReview,"exporttool permission denied"},
    {noEvents,stageSkippedNoEvents,"exporttool reported no events"},
    {replica,stageSkippedReplica,"exporttool reported no events"},
    {delivered,"done",""},
   }{
    if _,err:=db.Exec("UPDATE jobs SET stage=?,error=?,attempts=3 WHERE id=?",x.stage,x.errText,x.j.ID);err!=nil{t.Fatal(err)}
   }
   n,err:=recheckFailuresOnResume(db,true,allowNoEvents);if err!=nil{t.Fatal(err)}
   wantCount:=int64(1);if allowNoEvents{wantCount=3}
   if n!=wantCount{t.Fatalf("requeued %d, expected %d",n,wantCount)}
   checkPolicyStage(t,db,ordinary.ID,"export_pending",0,0)
   expectedNoEvents,expectedReplica:=stageSkippedNoEvents,stageSkippedReplica
   if allowNoEvents{expectedNoEvents="export_pending";expectedReplica="export_pending"}
   var stage string
   for _,item:=range []struct{id int64;expected string}{{noEvents.ID,expectedNoEvents},{replica.ID,expectedReplica},{delivered.ID,"done"}}{
    if err:=db.QueryRow("SELECT stage FROM jobs WHERE id=?",item.id).Scan(&stage);err!=nil{t.Fatal(err)}
    if stage!=item.expected{t.Fatalf("job %d stage %s, expected %s",item.id,stage,item.expected)}
   }
  })
 }
}

func TestResumeAlwaysClearsOrdinaryPendingFailures(t *testing.T){
 for _,allowNoEvents:=range []bool{false,true}{
  t.Run(map[bool]string{false:"disabled",true:"enabled"}[allowNoEvents],func(t *testing.T){
   db:=testPolicyDB(t)
   ordinary:=testPolicyJob(t,db,"db_ordinary_pending")
   noEvents:=testPolicyJob(t,db,"db_noevents_pending")
   for _,x:=range []struct{j Job;errText string}{
    {ordinary,"exporttool returned permission denied"},
    {noEvents,"exporttool reported no events"},
   }{
    if _,err:=db.Exec("UPDATE jobs SET error=?,attempts=1 WHERE id=?",x.errText,x.j.ID);err!=nil{t.Fatal(err)}
    if _,err:=db.Exec("INSERT INTO retry_schedule(job_id,next_attempt_unix) VALUES(?,?)",x.j.ID,time.Now().Add(time.Hour).Unix());err!=nil{t.Fatal(err)}
   }
   if _,err:=recheckFailuresOnResume(db,true,allowNoEvents);err!=nil{t.Fatal(err)}
   for _,x:=range []struct{id int64;expected int}{{ordinary.ID,0},{noEvents.ID,map[bool]int{false:1,true:0}[allowNoEvents]}}{
    var n int
    if err:=db.QueryRow("SELECT COUNT(*) FROM retry_schedule WHERE job_id=?",x.id).Scan(&n);err!=nil{t.Fatal(err)}
    if n!=x.expected{t.Fatalf("job %d retry rows=%d, expected %d",x.id,n,x.expected)}
   }
  })
 }
}

func TestDisabledNoEventsRecheckHonorsReplicaSafety(t *testing.T){
 db:=testPolicyDB(t)
 replica:=testPolicyJob(t,db,"rb_noevents")
 ordinary:=testPolicyJob(t,db,"db_ordinary")
 if _,err:=db.Exec("UPDATE jobs SET stage=?,error='no events' WHERE id=?",stageSkippedReplica,replica.ID);err!=nil{t.Fatal(err)}
 if _,err:=db.Exec("UPDATE jobs SET stage=?,error='permission denied' WHERE id=?",stageFailedReview,ordinary.ID);err!=nil{t.Fatal(err)}
 n,err:=recheckFailuresOnResume(db,false,false);if err!=nil{t.Fatal(err)}
 if n!=1{t.Fatalf("rechecked %d, wanted 1",n)}
 var stage string
 if err:=db.QueryRow("SELECT stage FROM jobs WHERE id=?",replica.ID).Scan(&stage);err!=nil{t.Fatal(err)}
 if stage!=stageSkippedReplica{t.Fatalf("replica modified: %s",stage)}
}
