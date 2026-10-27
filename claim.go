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
 conn,err:=db.Conn(ctx);if err!=nil{return Job{},false,err};defer conn.Close()
 if _,err=conn.ExecContext(ctx,"BEGIN IMMEDIATE");err!=nil{return Job{},false,err}
 committed:=false
 defer func(){if !committed{_,_=conn.ExecContext(context.Background(),"ROLLBACK")}}()
 var activeMax int64
 var activeCount int
 if err=conn.QueryRowContext(ctx,"SELECT COALESCE(MAX(source_size),0), COUNT(*) FROM jobs WHERE stage=?",running).Scan(&activeMax,&activeCount);err!=nil{return Job{},false,err}
 rows,err:=conn.QueryContext(ctx,"SELECT id,idx,bucket,source,source_size,stage,csv,final,csv_bytes,final_bytes,attempts,error FROM jobs WHERE stage=? ORDER BY id",pending)
 if err!=nil{return Job{},false,err}
 jobs:=[]Job{}
 for rows.Next(){
  var j Job
  if err=rows.Scan(&j.ID,&j.Index,&j.Bucket,&j.Source,&j.Size,&j.Stage,&j.CSV,&j.Final,&j.BytesCSV,&j.BytesFinal,&j.Attempts,&j.Error);err!=nil{rows.Close();return Job{},false,err}
  jobs=append(jobs,j)
 }
 if err=rows.Err();err!=nil{rows.Close();return Job{},false,err}
 rows.Close()
 workers,multiplier,folder:=c.TransferWorkers,1.0,c.Destination
 if stage=="export"{workers=c.ExportWorkers;multiplier=c.Multiplier;folder=c.Stage}
 if stage=="gzip"{workers=c.GzipWorkers;folder=c.Stage}
 if activeCount>=workers {
  if _,err=conn.ExecContext(ctx,"COMMIT");err!=nil{return Job{},false,err}
  committed=true
  return Job{},false,nil
 }
 var chosen Job
 for _,j:=range jobs {
  largest:=largestWithCandidate([]int64{activeMax},j.Size)
  required:=requiredSpace(largest,workers,multiplier,c.minBytes())
  free:=uint64(0)
  admissionKnown:=true
  if stage=="transfer"&&c.Protocol!="local"{
   if c.Protocol=="sftp"{free=remoteFree;admissionKnown=remoteKnown}else{admissionKnown=false}
  }else{
   free,err=diskFree(folder)
   if err!=nil{return Job{},false,fmt.Errorf("disk query %s: %w",folder,err)}
  }
  if !admissionKnown||free>=required{chosen=j;break}
  if _,err=conn.ExecContext(ctx,`INSERT INTO disk_waits(job_id,stage,free_bytes,required_bytes,updated_at) VALUES(?,?,?,?,CURRENT_TIMESTAMP)
   ON CONFLICT(job_id) DO UPDATE SET stage=excluded.stage,free_bytes=excluded.free_bytes,required_bytes=excluded.required_bytes,updated_at=CURRENT_TIMESTAMP`,
   j.ID,stage,int64(free),int64(required));err!=nil{return Job{},false,err}
  if time.Since(lastLog[j.ID])>=5*time.Minute {
   log.Printf("waiting for disk bucket=%s stage=%s free=%d required=%d",j.Bucket,stage,free,required)
   lastLog[j.ID]=time.Now()
  }
 }
 if chosen.ID!=0{
  result,e:=conn.ExecContext(ctx,"UPDATE jobs SET stage=? WHERE id=? AND stage=?",running,chosen.ID,pending)
  if e!=nil{return Job{},false,e}
  count,e:=result.RowsAffected();if e!=nil{return Job{},false,e}
  if count!=1{return Job{},false,fmt.Errorf("job claim changed concurrently: %d",chosen.ID)}
  if _,e=conn.ExecContext(ctx,"DELETE FROM disk_waits WHERE job_id=?",chosen.ID);e!=nil{return Job{},false,e}
 }
 if _,err=conn.ExecContext(ctx,"COMMIT");err!=nil{return Job{},false,err}
 committed=true
 return chosen,chosen.ID!=0,nil
}
