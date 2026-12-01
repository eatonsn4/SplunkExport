package main

import (
 "context"
 "database/sql"
 "fmt"
 "path/filepath"
 "testing"
 "time"
)

// Scheduler tests use live SQLite and the actual claimAdmissible function,
// not a separate mock implementation of the selection algorithm.
func newDeferredClaimDB(t *testing.T)(*sql.DB,Config){
 t.Helper()
 root:=t.TempDir()
 c:=defaults()
 c.DB=filepath.Join(root,"state.sqlite")
 c.Stage=root
 c.Destination=root
 c.Protocol="local"
 c.ExportWorkers=2
 c.TransferWorkers=2
 c.MinFreeGB=0
 c.Multiplier=1
 db,e:=openState(c.DB);if e!=nil{t.Fatal(e)}
 t.Cleanup(func(){db.Close()})
 return db,c
}

func insertDeferredClaimJob(t *testing.T,db *sql.DB,bucket,stage string,attempts int,delay time.Duration)int64{
 t.Helper()
 source:="/fake/"+bucket
 lastFailure:=int64(0)
 if attempts>0{lastFailure=time.Now().Add(-2*time.Minute).Unix()}
 r,e:=db.Exec("INSERT INTO jobs(idx,bucket,source,source_size,stage,attempts,last_failure_unix) VALUES('idx',?,?,1,?,?,?)",
  bucket,source,stage,attempts,lastFailure)
 if e!=nil{t.Fatal(e)}
 id,e:=r.LastInsertId();if e!=nil{t.Fatal(e)}
 if delay>0{
  _,e=db.Exec("INSERT INTO retry_schedule(job_id,next_attempt_unix) VALUES(?,?)",id,time.Now().Add(delay).Unix())
  if e!=nil{t.Fatal(e)}
 }
 return id
}

func claimDeferred(t *testing.T,db *sql.DB,c Config,stage string)(Job,bool){
 t.Helper()
 ctx,cancel:=context.WithTimeout(context.Background(),5*time.Second)
 defer cancel()
 j,claimed,e:=claimAdmissible(ctx,db,c,stage,map[int64]time.Time{})
 if e!=nil{t.Fatal(e)}
 return j,claimed
}

func TestDeferredRetriesRunImmediatelyWhenOnlyFailuresRemain(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 id:=insertDeferredClaimJob(t,db,"db_retry","export_pending",1,45*time.Minute)
 before:=time.Now()
 job,claimed:=claimDeferred(t,db,c,"export")
 if !claimed||job.ID!=id{t.Fatalf("deferred bucket was not reclaimed immediately: claimed=%v job=%+v",claimed,job)}
 if time.Since(before)>4*time.Second{t.Fatal("scheduler waited for retry deadline")}
 var stage string
 if e:=db.QueryRow("SELECT stage FROM jobs WHERE id=?",id).Scan(&stage);e!=nil{t.Fatal(e)}
 if stage!="export_running"{t.Fatalf("incorrect state after claim: %s",stage)}
 var count int
 if e:=db.QueryRow("SELECT COUNT(*) FROM retry_schedule WHERE job_id=?",id).Scan(&count);e!=nil{t.Fatal(e)}
 if count!=0{t.Fatal("claim failed to clear selected retry deadline")}
}

func TestNeverAttemptedBucketsPreventEarlyRetries(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 retryID:=insertDeferredClaimJob(t,db,"db_retry","export_pending",1,45*time.Minute)
 freshID:=insertDeferredClaimJob(t,db,"db_fresh","export_pending",0,0)
 job,claimed:=claimDeferred(t,db,c,"export")
 if !claimed||job.ID!=freshID{t.Fatalf("first-time work did not take precedence: claimed=%v job=%+v",claimed,job)}
 // A started first-attempt job counts as already tried; however, the
 // normal first claim must have prioritized fresh work over deferred retry.
 var stage string
 if e:=db.QueryRow("SELECT stage FROM jobs WHERE id=?",retryID).Scan(&stage);e!=nil{t.Fatal(e)}
 if stage!="export_pending"{t.Fatalf("early retry incorrectly changed stage: %s",stage)}
}

func TestDeferredFallbackRespectsOriginalRetryDeadlineOrder(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 firstID:=insertDeferredClaimJob(t,db,"db_first_inserted","export_pending",1,90*time.Minute)
 secondID:=insertDeferredClaimJob(t,db,"db_second_inserted","export_pending",1,30*time.Minute)
 thirdID:=insertDeferredClaimJob(t,db,"db_third_inserted","export_pending",1,60*time.Minute)
 for i,want:=range []int64{secondID,thirdID,firstID}{
  j,ok:=claimDeferred(t,db,c,"export")
  if !ok||j.ID!=want{t.Fatalf("claim %d: got %d, want %d",i+1,j.ID,want)}
  // Release a worker slot to test ordering of the full remaining queue.
  if _,e:=db.Exec("UPDATE jobs SET stage='done' WHERE id=?",j.ID);e!=nil{t.Fatal(e)}
 }
}

func TestEligibleRetriesKeepOriginalIDBasedClaimOrder(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 firstID:=insertDeferredClaimJob(t,db,"db_first","export_pending",1,time.Second)
 secondID:=insertDeferredClaimJob(t,db,"db_second","export_pending",1,time.Second)
 // Set earlier deadlines in the past, but keep the first ID's deadline
 // later than the second ID's. The existing query must still win by ID.
 for _,x:=range []struct{id int64;seconds int64}{{firstID,-10},{secondID,-100}}{
  if _,e:=db.Exec("UPDATE retry_schedule SET next_attempt_unix=? WHERE job_id=?",time.Now().Add(time.Duration(x.seconds)*time.Second).Unix(),x.id);e!=nil{t.Fatal(e)}
 }
 j,claimed:=claimDeferred(t,db,c,"export")
 if !claimed||j.ID!=firstID{t.Fatalf("existing eligible ordering changed: claimed=%v job=%+v",claimed,j)}
}

func TestFallbackDoesNotBypassDiskAdmission(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 c.MinFreeGB=1e12 // far more than test disk capacity
 id:=insertDeferredClaimJob(t,db,"db_retry","export_pending",1,45*time.Minute)
 j,ok:=claimDeferred(t,db,c,"export")
 if ok{t.Fatalf("deferred job bypassed disk space check: %+v",j)}
 var stage string
 if e:=db.QueryRow("SELECT stage FROM jobs WHERE id=?",id).Scan(&stage);e!=nil{t.Fatal(e)}
 if stage!="export_pending"{t.Fatalf("disk-blocked retry changed state to %s",stage)}
}

func TestFallbackIsStageSpecific(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 // New exports may exist while transfer workers finish retrying errors.
 _=insertDeferredClaimJob(t,db,"db_new_export","export_pending",0,0)
 id:=insertDeferredClaimJob(t,db,"db_retry_transfer","transfer_pending",1,30*time.Minute)
 j,claimed:=claimDeferred(t,db,c,"transfer")
 if !claimed||j.ID!=id{t.Fatalf("transfer retry was blocked by unrelated new export: %+v",j)}
}

func TestFallbackClaimRespectsWorkerCapacity(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 c.ExportWorkers=1
 for i:=0;i<3;i++{
  insertDeferredClaimJob(t,db,fmt.Sprintf("db_retry_%d",i),"export_pending",1,time.Hour)
 }
 _,claimed:=claimDeferred(t,db,c,"export")
 if !claimed{t.Fatal("first retry was not claimed")}
 _,claimed=claimDeferred(t,db,c,"export")
 if claimed{t.Fatal("retry fallback exceeded export worker cap")}
}

func TestRetryOnlyFallbackHonorsHardSixtySecondFloor(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 id:=insertDeferredClaimJob(t,db,"db_recent_failure","export_pending",1,45*time.Minute)
 if _,err:=db.Exec("UPDATE jobs SET last_failure_unix=? WHERE id=?",time.Now().Unix(),id);err!=nil{t.Fatal(err)}
 job,claimed:=claimDeferred(t,db,c,"export")
 if claimed{t.Fatalf("job with failure less than 60 seconds old was claimed: %+v",job)}
 if _,err:=db.Exec("UPDATE jobs SET last_failure_unix=? WHERE id=?",time.Now().Add(-61*time.Second).Unix(),id);err!=nil{t.Fatal(err)}
 job,claimed=claimDeferred(t,db,c,"export")
 if !claimed||job.ID!=id{t.Fatalf("aged retry was not claimed: claimed=%v job=%+v",claimed,job)}
}

func TestNormalEligibleRetryHonorsHardSixtySecondFloor(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 id:=insertDeferredClaimJob(t,db,"db_recent_retry","export_pending",1,45*time.Minute)
 if _,err:=db.Exec("UPDATE jobs SET last_failure_unix=? WHERE id=?",time.Now().Unix(),id);err!=nil{t.Fatal(err)}
 if _,err:=db.Exec("UPDATE retry_schedule SET next_attempt_unix=? WHERE job_id=?",time.Now().Add(-10*time.Second).Unix(),id);err!=nil{t.Fatal(err)}
 job,claimed:=claimDeferred(t,db,c,"export")
 if claimed{t.Fatalf("normal claim ignored minimum interval: %+v",job)}
 if _,err:=db.Exec("UPDATE jobs SET last_failure_unix=? WHERE id=?",time.Now().Add(-61*time.Second).Unix(),id);err!=nil{t.Fatal(err)}
 job,claimed=claimDeferred(t,db,c,"export")
 if !claimed||job.ID!=id{t.Fatalf("eligible retry was not claimed: claimed=%v job=%+v",claimed,job)}
}

func TestRecordedFailureCannotImmediatelyRetryEvenInDrainMode(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 id:=insertDeferredClaimJob(t,db,"db_repeated_failure","export_pending",0,0)
 if _,err:=db.Exec("UPDATE jobs SET stage='export_running' WHERE id=?",id);err!=nil{t.Fatal(err)}
 j:=Job{ID:id,Bucket:"db_repeated_failure",Error:"exporttool error"}
 if err:=recordClassifiedFailure(db,id,"export_running","export_pending",j,20,false,true);err!=nil{t.Fatal(err)}
 var retryAt,lastFailure int64
 if err:=db.QueryRow("SELECT last_failure_unix FROM jobs WHERE id=?",id).Scan(&lastFailure);err!=nil{t.Fatal(err)}
 if err:=db.QueryRow("SELECT next_attempt_unix FROM retry_schedule WHERE job_id=?",id).Scan(&retryAt);err!=nil{t.Fatal(err)}
 if lastFailure<=time.Now().Unix()||retryAt<time.Now().Unix()+59{t.Fatalf("missing hard retry floor: last=%d next=%d",lastFailure,retryAt)}
 if j,claimed:=claimDeferred(t,db,c,"export");claimed{t.Fatalf("freshly failed bucket requeued immediately: %+v",j)}
 if _,err:=db.Exec("UPDATE jobs SET last_failure_unix=? WHERE id=?",time.Now().Add(-61*time.Second).Unix(),id);err!=nil{t.Fatal(err)}
 j2,claimed:=claimDeferred(t,db,c,"export")
 if !claimed||j2.ID!=id{t.Fatalf("aged bucket not reclaimed in drain mode: claimed=%v job=%+v",claimed,j2)}
}

func TestRetryFloorPersistsOnResumeEvenWhenScheduleClears(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 id:=insertDeferredClaimJob(t,db,"db_failed_on_restart","export_pending",1,45*time.Minute)
 if _,err:=db.Exec("UPDATE jobs SET last_failure_unix=?,error='previous failure' WHERE id=?",time.Now().Unix()+1,id);err!=nil{t.Fatal(err)}
 if _,err:=recheckFailuresOnResume(db,true);err!=nil{t.Fatal(err)}
 var count int
 if err:=db.QueryRow("SELECT COUNT(*) FROM retry_schedule WHERE job_id=?",id).Scan(&count);err!=nil{t.Fatal(err)}
 if count!=0{t.Fatal("resume did not clear old retry deadline")}
 if j,claimed:=claimDeferred(t,db,c,"export");claimed{t.Fatalf("resume bypassed 60-second minimum: %+v",j)}
 if _,err:=db.Exec("UPDATE jobs SET last_failure_unix=? WHERE id=?",time.Now().Add(-61*time.Second).Unix(),id);err!=nil{t.Fatal(err)}
 j,claimed:=claimDeferred(t,db,c,"export")
 if !claimed||j.ID!=id{t.Fatalf("rechecked bucket not eligible after minute: %+v %v",j,claimed)}
}

func TestSuccessfulExportDoesNotDelayFirstTransfer(t *testing.T){
 db,c:=newDeferredClaimDB(t)
 id:=insertDeferredClaimJob(t,db,"db_export_success","export_pending",1,0)
 if _,err:=db.Exec("UPDATE jobs SET stage='export_running',last_failure_unix=? WHERE id=?",time.Now().Unix()+1,id);err!=nil{t.Fatal(err)}
 j:=Job{ID:id,CSV:"/fake/staged.csv",BytesCSV:10}
 if err:=transition(db,id,"export_running","transfer_pending",j);err!=nil{t.Fatal(err)}
 var last int64
 if err:=db.QueryRow("SELECT last_failure_unix FROM jobs WHERE id=?",id).Scan(&last);err!=nil{t.Fatal(err)}
 if last!=0{t.Fatalf("success did not clear prior export retry age: %d",last)}
 next,claimed:=claimDeferred(t,db,c,"transfer")
 if !claimed||next.ID!=id{t.Fatalf("first transfer blocked by old export failure: claimed=%v job=%+v",claimed,next)}
}
