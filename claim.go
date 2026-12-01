package main

import (
 "context"
 "database/sql"
 "fmt"
 "log"
 "time"
)

// claimAdmissible serializes discovery, active-job sizing, disk admission,
// disk-wait updates, and the pending -> running transition in one SQLite
// BEGIN IMMEDIATE transaction. Separate worker connections cannot both pass
// admission based on the same previous running set.
func claimAdmissible(ctx context.Context, db *sql.DB, c Config, stage string, lastLog map[int64]time.Time)(Job,bool,error){
 pending,running:=stageNames(stage)
 // Network queries must not hold the SQLite write lock. A remote probe is
 // advisory; the final upload still relies on server-side errors and checks.
 remoteFree,remoteKnown:=uint64(0),false
 if stage=="transfer"&&c.Protocol=="sftp"{
  var probeErr error
  remoteFree,probeErr=remoteFreeSpace(c)
  if probeErr!=nil{log.Printf("remote free-space query unavailable (proceeding): %v",probeErr)}else{remoteKnown=true}
 }
 // Probe the filesystem BEFORE taking SQLite's writer lock. No mount
 // check or disk syscall belongs inside a database transaction.
 folder:=c.Destination
 if stage=="export"||stage=="gzip"{folder=c.Stage}
 localFree:=uint64(0)
 if stage!="transfer"||c.Protocol=="local"||c.Protocol=="nfs"{
  if stage=="transfer"&&c.Protocol=="nfs"{if err:=requireNFSMount(c.Destination);err!=nil{return Job{},false,err}}
  free,probeErr:=diskFree(folder)
  if probeErr!=nil{return Job{},false,fmt.Errorf("disk query %s: %w",folder,probeErr)}
  localFree=free
 }
 conn,err:=db.Conn(ctx);if err!=nil{return Job{},false,err};defer conn.Close()
 if _,err=conn.ExecContext(ctx,"BEGIN IMMEDIATE");err!=nil{return Job{},false,err}
 committed:=false
 defer func(){if !committed{_,_=conn.ExecContext(context.Background(),"ROLLBACK")}}()
 var activeMax int64
 var activeCount int
 if err=conn.QueryRowContext(ctx,"SELECT COALESCE(MAX(source_size),0), COUNT(*) FROM jobs WHERE stage=?",running).Scan(&activeMax,&activeCount);err!=nil{return Job{},false,err}
 workers,multiplier:=c.TransferWorkers,1.0
 if stage=="export"{workers=c.ExportWorkers;multiplier=c.Multiplier}
 if stage=="gzip"{workers=c.GzipWorkers}
 if activeCount>=workers {
  if _,err=conn.ExecContext(ctx,"COMMIT");err!=nil{return Job{},false,err}
  committed=true
  return Job{},false,nil
 }
 // Keyset paging bounds allocations even with millions of pending buckets.
 // SQL rows are fully closed before any write to avoid SQLite cursor locks.
 var chosen Job
 var cursor int64
 for {
  rows,qerr:=conn.QueryContext(ctx,`SELECT id,idx,bucket,source,source_size,stage,csv,final,csv_bytes,final_bytes,attempts,error
   FROM jobs WHERE stage=? AND id>? AND (jobs.last_failure_unix=0 OR jobs.last_failure_unix<=?) AND NOT EXISTS (SELECT 1 FROM retry_schedule r WHERE r.job_id=jobs.id AND r.next_attempt_unix>?) ORDER BY id LIMIT 256`,pending,cursor,time.Now().Add(-minimumRetryInterval).Unix(),time.Now().Unix())
  if qerr!=nil{return Job{},false,qerr}
  batch:=make([]Job,0,256)
  for rows.Next(){
   var j Job
   if qerr=rows.Scan(&j.ID,&j.Index,&j.Bucket,&j.Source,&j.Size,&j.Stage,&j.CSV,&j.Final,&j.BytesCSV,&j.BytesFinal,&j.Attempts,&j.Error);qerr!=nil{break}
   batch=append(batch,j)
  }
  if qerr==nil{qerr=rows.Err()}
  rows.Close()
  if qerr!=nil{return Job{},false,qerr}
  if len(batch)==0{break}
  cursor=batch[len(batch)-1].ID
  for _,j:=range batch {
   required:=requiredSpace(largestWithCandidate([]int64{activeMax},j.Size),workers,multiplier,c.minBytes())
   free,known:=localFree,true
   if stage=="transfer"&&c.Protocol!="local"&&c.Protocol!="nfs"{
    free,known=remoteFree,remoteKnown
    if c.Protocol!="sftp"{known=false}
   }
   if !known||free>=required{chosen=j;break}
   if _,err=conn.ExecContext(ctx,`INSERT INTO disk_waits(job_id,stage,free_bytes,required_bytes,updated_at) VALUES(?,?,?,?,CURRENT_TIMESTAMP)
   ON CONFLICT(job_id) DO UPDATE SET stage=excluded.stage,free_bytes=excluded.free_bytes,required_bytes=excluded.required_bytes,updated_at=CURRENT_TIMESTAMP`,
   j.ID,stage,clampSQLiteUint(free),clampSQLiteUint(required));err!=nil{return Job{},false,err}
   if time.Since(lastLog[j.ID])>=5*time.Minute{
    log.Printf("waiting for disk bucket=%s stage=%s free=%d required=%d",j.Bucket,stage,free,required)
    lastLog[j.ID]=time.Now()
   }
  }
  if chosen.ID!=0||len(batch)<256{break}
 }
 // When every waiting job has already been attempted, there is no
 // productive reason to idle for an artificial retry deadline. Preserve
 // the normal claim query above, and use this fallback ONLY when it found
 // no disk-admissible work and no first-attempt pending jobs remain.
 //
 // Deferred retries are ordered by their existing next_attempt_unix, then
 // job ID. This preserves scheduled retry order without waiting for time
 // to pass. Every selected job still passes the normal disk-admission test.
 if chosen.ID==0{
  var fresh int
  if err=conn.QueryRowContext(ctx,`SELECT EXISTS(
   SELECT 1 FROM jobs WHERE stage=? AND attempts=0 AND last_failure_unix=0 LIMIT 1)`,pending).Scan(&fresh);err!=nil{return Job{},false,err}
  if fresh==0{
   var deadlineCursor int64
   var idCursor int64
   for {
    rows,qerr:=conn.QueryContext(ctx,`SELECT j.id,j.idx,j.bucket,j.source,j.source_size,j.stage,j.csv,j.final,j.csv_bytes,j.final_bytes,j.attempts,j.error,r.next_attempt_unix
     FROM jobs j JOIN retry_schedule r ON r.job_id=j.id
     WHERE j.stage=? AND r.next_attempt_unix>? AND (j.last_failure_unix=0 OR j.last_failure_unix<=?)
     AND (r.next_attempt_unix>? OR (r.next_attempt_unix=? AND j.id>?))
     ORDER BY r.next_attempt_unix,j.id LIMIT 256`,
     pending,time.Now().Unix(),time.Now().Add(-minimumRetryInterval).Unix(),deadlineCursor,deadlineCursor,idCursor)
    if qerr!=nil{return Job{},false,qerr}
    type deferredJob struct{job Job;deadline int64}
    batch:=make([]deferredJob,0,256)
    for rows.Next(){
     var entry deferredJob
     if qerr=rows.Scan(&entry.job.ID,&entry.job.Index,&entry.job.Bucket,&entry.job.Source,&entry.job.Size,
      &entry.job.Stage,&entry.job.CSV,&entry.job.Final,&entry.job.BytesCSV,&entry.job.BytesFinal,
      &entry.job.Attempts,&entry.job.Error,&entry.deadline);qerr!=nil{break}
     batch=append(batch,entry)
    }
    if qerr==nil{qerr=rows.Err()}
    rows.Close()
    if qerr!=nil{return Job{},false,qerr}
    if len(batch)==0{break}
    deadlineCursor=batch[len(batch)-1].deadline
    idCursor=batch[len(batch)-1].job.ID
    for _,entry:=range batch{
     j:=entry.job
     required:=requiredSpace(largestWithCandidate([]int64{activeMax},j.Size),workers,multiplier,c.minBytes())
     free,known:=localFree,true
     if stage=="transfer"&&c.Protocol!="local"&&c.Protocol!="nfs"{
      free,known=remoteFree,remoteKnown
      if c.Protocol!="sftp"{known=false}
     }
     if !known||free>=required{chosen=j;break}
     if _,err=conn.ExecContext(ctx,`INSERT INTO disk_waits(job_id,stage,free_bytes,required_bytes,updated_at) VALUES(?,?,?,?,CURRENT_TIMESTAMP)
      ON CONFLICT(job_id) DO UPDATE SET stage=excluded.stage,free_bytes=excluded.free_bytes,required_bytes=excluded.required_bytes,updated_at=CURRENT_TIMESTAMP`,
      j.ID,stage,clampSQLiteUint(free),clampSQLiteUint(required));err!=nil{return Job{},false,err}
     if time.Since(lastLog[j.ID])>=5*time.Minute{
      log.Printf("waiting for disk bucket=%s stage=%s free=%d required=%d",j.Bucket,stage,free,required)
      lastLog[j.ID]=time.Now()
     }
    }
    if chosen.ID!=0||len(batch)<256{break}
   }
  }
 }
 if chosen.ID!=0{
  result,e:=conn.ExecContext(ctx,"UPDATE jobs SET stage=? WHERE id=? AND stage=?",running,chosen.ID,pending)
  if e!=nil{return Job{},false,e}
  count,e:=result.RowsAffected();if e!=nil{return Job{},false,e}
  if count!=1{return Job{},false,fmt.Errorf("job claim changed concurrently: %d",chosen.ID)}
  if _,e=conn.ExecContext(ctx,"DELETE FROM disk_waits WHERE job_id=?",chosen.ID);e!=nil{return Job{},false,e}
  if _,e=conn.ExecContext(ctx,"DELETE FROM retry_schedule WHERE job_id=?",chosen.ID);e!=nil{return Job{},false,e}
 }
 if _,err=conn.ExecContext(ctx,"COMMIT");err!=nil{return Job{},false,err}
 committed=true
 return chosen,chosen.ID!=0,nil
}

func clampSQLiteUint(n uint64)int64{
 if n>uint64(^uint64(0)>>1){return int64(^uint64(0)>>1)}
 return int64(n)
}
