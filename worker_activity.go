package main

import (
 "context"
 "crypto/rand"
 "database/sql"
 "encoding/hex"
 "fmt"
 "log"
 "strings"
 "time"
)

const workerHeartbeatInterval = 2 * time.Second
const workerHeartbeatTTL = 10 * time.Second

type workerMetric struct{
 ID,Stage,Status,Bucket,Reason string
 RunningSeconds int64
}
type workerSummary struct{
 Stage string
 Configured,Running,Idle int
}
func newWorkerRunID()(string,error){
 b:=make([]byte,16)
 if _,err:=rand.Read(b);err!=nil{return "",err}
 return hex.EncodeToString(b),nil
}

// beginWorkerRuntime invalidates workers from previous process lifetimes.
// The heartbeat allows the standalone CLI to distinguish crashed exporters
// from genuinely idle workers; a running 50 GB export need not update its row.
func beginWorkerRuntime(db *sql.DB)(string,error){
 id,err:=newWorkerRunID();if err!=nil{return "",err}
 tx,err:=db.Begin();if err!=nil{return "",err}
 defer tx.Rollback()
 if _,err=tx.Exec("DELETE FROM worker_activity");err!=nil{return "",err}
 if _,err=tx.Exec(`INSERT INTO worker_runtime(id,run_id,heartbeat_unix_ns)
 VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET run_id=excluded.run_id,
 heartbeat_unix_ns=excluded.heartbeat_unix_ns`,id,time.Now().UnixNano());err!=nil{return "",err}
 if err=tx.Commit();err!=nil{return "",err}
 return id,nil
}
func heartbeatWorkerRuntime(ctx context.Context,db *sql.DB,runID string){
 ticker:=time.NewTicker(workerHeartbeatInterval)
 defer ticker.Stop()
 for{
  select{
  case <-ctx.Done():return
  case <-ticker.C:
   if _,err:=db.Exec("UPDATE worker_runtime SET heartbeat_unix_ns=? WHERE id=1 AND run_id=?",time.Now().UnixNano(),runID);err!=nil{
    log.Printf("component=worker-monitor heartbeat failed: %v",err)
   }
  }
 }
}
func endWorkerRuntime(db *sql.DB,runID string){
 if _,err:=db.Exec("DELETE FROM worker_runtime WHERE id=1 AND run_id=?",runID);err!=nil{
  log.Printf("component=worker-monitor cleanup failed: %v",err)
 }
 if _,err:=db.Exec("DELETE FROM worker_activity WHERE run_id=?",runID);err!=nil{
  log.Printf("component=worker-monitor cleanup failed: %v",err)
 }
}
func workerState(db *sql.DB,runID,id,stage,status,bucket string,started int64,reasons ...string)error{
 reason:=""
 if len(reasons)>0{reason=reasons[0]}
 _,err:=db.Exec(`INSERT INTO worker_activity(run_id,worker_id,stage,status,bucket,started_unix_ns,reason)
 VALUES(?,?,?,?,?,?,?) ON CONFLICT(run_id,worker_id) DO UPDATE SET
 stage=excluded.stage,status=excluded.status,bucket=excluded.bucket,
 started_unix_ns=excluded.started_unix_ns,reason=excluded.reason`,runID,id,stage,status,bucket,started,reason)
 return err
}
func unregisterWorker(db *sql.DB,runID,id string)error{
 _,err:=db.Exec("DELETE FROM worker_activity WHERE run_id=? AND worker_id=?",runID,id)
 return err
}

// collectWorkerMetrics creates the configured worker roster, then fills in
// live activity only when the owning exporter has a fresh heartbeat.
func collectWorkerMetrics(db *sql.DB,c Config,now time.Time)([]workerMetric,[]workerSummary,bool,error){
 var runID string
 var heartbeat int64
 err:=db.QueryRow("SELECT run_id,heartbeat_unix_ns FROM worker_runtime WHERE id=1").Scan(&runID,&heartbeat)
 if err!=nil&&err!=sql.ErrNoRows{return nil,nil,false,err}
 online:=err==nil&&heartbeat>0&&now.UnixNano()-heartbeat>=0&&now.UnixNano()-heartbeat<int64(workerHeartbeatTTL)
 recorded:=map[string]workerMetric{}
 if online{
  rows,e:=db.Query("SELECT worker_id,stage,status,bucket,started_unix_ns,reason FROM worker_activity WHERE run_id=?",runID)
  if e!=nil{return nil,nil,false,e}
  for rows.Next(){
   var w workerMetric;var started int64
   if e=rows.Scan(&w.ID,&w.Stage,&w.Status,&w.Bucket,&started,&w.Reason);e!=nil{rows.Close();return nil,nil,false,e}
   if w.Status=="running"&&started>0&&now.UnixNano()>started{w.RunningSeconds=int64(now.Sub(time.Unix(0,started)).Seconds())}
   recorded[w.ID]=w
  }
  if e=rows.Err();e!=nil{rows.Close();return nil,nil,false,e}
  rows.Close()
 }
 stages:=[]struct{stage string;configured int}{
  {"export",c.ExportWorkers},{"gzip",0},{"transfer",c.TransferWorkers},
 }
 if c.Gzip{stages[1].configured=c.GzipWorkers}
 var workers []workerMetric
 var summary []workerSummary
 for _,s:=range stages{
  if s.configured==0{continue}
  group:=workerSummary{Stage:s.stage,Configured:s.configured}
  for i:=1;i<=s.configured;i++{
   id:=fmt.Sprintf("%s-%02d",s.stage,i)
   w,found:=recorded[id]
   if !online{w=workerMetric{ID:id,Stage:s.stage,Status:"offline",Reason:"Exporter not running"}
   }else if !found{w=workerMetric{ID:id,Stage:s.stage,Status:"starting",Reason:"Worker initializing"}}
   if w.Status=="running"{group.Running++}
   if w.Status=="idle"{group.Idle++}
   workers=append(workers,w)
  }
  summary=append(summary,group)
 }
 return workers,summary,online,nil
}


// idleStageReason classifies why a worker cannot claim work at this instant.
// It queries the existing scheduler state instead of inferring from the total
// inventory. In particular, a retry-deferred job is not "ready" work.
func idleStageReason(db *sql.DB,c Config,stage string,now time.Time)(string,error){
 pending,_:=stageNames(stage)
 var pendingCount,readyCount,blockedCount int64
 err:=db.QueryRow(`SELECT
 COUNT(*),
 COALESCE(SUM(CASE WHEN COALESCE(r.next_attempt_unix,0)<=? THEN 1 ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN COALESCE(r.next_attempt_unix,0)<=?
 AND w.required_bytes>w.free_bytes
 AND w.updated_at>=? THEN 1 ELSE 0 END),0)
 FROM jobs j
 LEFT JOIN retry_schedule r ON r.job_id=j.id
 LEFT JOIN disk_waits w ON w.job_id=j.id
 WHERE j.stage=?`,now.Unix(),now.Unix(),now.Add(-time.Duration(2*c.RetrySeconds+10)*time.Second).UTC().Format("2006-01-02 15:04:05"),pending).Scan(&pendingCount,&readyCount,&blockedCount)
 if err!=nil{return "",err}
 if pendingCount==0{
  var upstream int64
  switch stage{
  case "transfer":
   err=db.QueryRow("SELECT COUNT(*) FROM jobs WHERE stage IN ('export_pending','export_running','gzip_pending','gzip_running')").Scan(&upstream)
  case "gzip":
   err=db.QueryRow("SELECT COUNT(*) FROM jobs WHERE stage IN ('export_pending','export_running')").Scan(&upstream)
  }
  if err!=nil{return "",err}
  if upstream>0{return "Waiting for upstream stage",nil}
  if c.DiscoverySeconds>0{return "No jobs pending; awaiting discovery",nil}
  return "No jobs pending",nil
 }
 if readyCount==0{
  var next int64
  err=db.QueryRow(`SELECT MIN(r.next_attempt_unix) FROM jobs j JOIN retry_schedule r ON r.job_id=j.id WHERE j.stage=? AND r.next_attempt_unix>?`,pending,now.Unix()).Scan(&next)
  if err!=nil{return "",err}
  return "Retry backoff until "+time.Unix(next,0).Local().Format("15:04:05"),nil
 }
 if blockedCount==readyCount{return "Disk too full to start",nil}
 if blockedCount>0{return "Waiting for disk-admissible job",nil}
 return "Waiting for scheduler",nil
}

// Compact error text helps the status view without storing large failure logs.
func workerAdmissionReason(err error)string{
 reason:="Admission error: "+strings.ReplaceAll(err.Error(),"\\n"," ")
 if len(reason)>240{reason=reason[:240]}
 return reason
}
