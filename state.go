package main
import("context";"database/sql";"fmt";"time";_ "modernc.org/sqlite")
// Job is the durable metadata for one logical (index, bucket) identity.
// CSV event payloads are never stored in SQLite. Source can change when a
// pending bucket moves between Splunk's warm and cold directories.
type Job struct{ID int64;Index,Bucket,Source,Stage,CSV,Final,Error string;Size,BytesCSV,BytesFinal int64;Attempts int}
// openState configures a single-connection SQLite handle, WAL mode, and the
// idempotent state schema. Different workers use separate database handles.
func openState(path string)(*sql.DB,error){
 db,e:=sql.Open("sqlite",path);if e!=nil{return nil,e}
 db.SetMaxOpenConns(1)
 for _,q:=range []string{"PRAGMA journal_mode=WAL","PRAGMA busy_timeout=5000",
 "CREATE TABLE IF NOT EXISTS jobs(id INTEGER PRIMARY KEY,idx TEXT,bucket TEXT,source TEXT UNIQUE,source_size INTEGER,stage TEXT DEFAULT 'export_pending',csv TEXT DEFAULT '',final TEXT DEFAULT '',csv_bytes INTEGER DEFAULT 0,final_bytes INTEGER DEFAULT 0,attempts INTEGER DEFAULT 0,no_events_attempts INTEGER NOT NULL DEFAULT 0,exporttool_attempts INTEGER NOT NULL DEFAULT 0,failed_from_stage TEXT NOT NULL DEFAULT '',last_failure_unix INTEGER NOT NULL DEFAULT 0,error TEXT DEFAULT '')",
 "CREATE INDEX IF NOT EXISTS jobs_stage_size ON jobs(stage,source_size)",
 "CREATE UNIQUE INDEX IF NOT EXISTS jobs_identity ON jobs(idx,bucket)",
 "CREATE TABLE IF NOT EXISTS retry_schedule(job_id INTEGER PRIMARY KEY,next_attempt_unix INTEGER NOT NULL)",
 "CREATE TABLE IF NOT EXISTS delivery_integrity(job_id INTEGER PRIMARY KEY, sha256 TEXT NOT NULL, bytes INTEGER NOT NULL, verified_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)",
 "CREATE TABLE IF NOT EXISTS disk_waits(job_id INTEGER PRIMARY KEY, stage TEXT NOT NULL, free_bytes INTEGER NOT NULL, required_bytes INTEGER NOT NULL, updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)",
 "CREATE TABLE IF NOT EXISTS transfer_timings(job_id INTEGER PRIMARY KEY, started_unix_ns INTEGER NOT NULL, completed_unix_ns INTEGER, bytes INTEGER)",
 "CREATE TABLE IF NOT EXISTS worker_runtime(id INTEGER PRIMARY KEY CHECK(id=1), run_id TEXT NOT NULL, heartbeat_unix_ns INTEGER NOT NULL)",
 "CREATE TABLE IF NOT EXISTS worker_activity(run_id TEXT NOT NULL, worker_id TEXT NOT NULL, stage TEXT NOT NULL, status TEXT NOT NULL, bucket TEXT NOT NULL DEFAULT '', started_unix_ns INTEGER NOT NULL DEFAULT 0, reason TEXT NOT NULL DEFAULT '', PRIMARY KEY(run_id,worker_id))"}{if _,e:=db.Exec(q);e!=nil{return nil,e}}
 // Existing installations have a delivery_integrity table without a mode
 // column. Add it in place and preserve all historic SHA-256 audit records.
 rows,e:=db.Query("PRAGMA table_info(delivery_integrity)")
 if e!=nil{db.Close();return nil,e}
 hasMode:=false
 for rows.Next(){
  var seq,notnull,pk int;var name,typ string;var defaultValue sql.NullString
  if e=rows.Scan(&seq,&name,&typ,&notnull,&defaultValue,&pk);e!=nil{break}
  if name=="verification_mode"{hasMode=true}
 }
 if e==nil{e=rows.Err()}
 rows.Close()
 if e!=nil{db.Close();return nil,e}
 if !hasMode{
  if _,e=db.Exec("ALTER TABLE delivery_integrity ADD COLUMN verification_mode TEXT NOT NULL DEFAULT 'sha256'");e!=nil{db.Close();return nil,e}
 }
 // Preserve existing SQLite inventories while tracking consecutive/observed no-events failures.
 jobColumns,e:=db.Query("PRAGMA table_info(jobs)")
 if e!=nil{db.Close();return nil,e}
 hasNoEvents:=false
 for jobColumns.Next(){
  var seq,notnull,pk int;var name,typ string;var defaultValue sql.NullString
  if e=jobColumns.Scan(&seq,&name,&typ,&notnull,&defaultValue,&pk);e!=nil{break}
  if name=="no_events_attempts"{hasNoEvents=true}
 }
 if e==nil{e=jobColumns.Err()}
 jobColumns.Close()
 if e!=nil{db.Close();return nil,e}
 if !hasNoEvents{
  if _,e=db.Exec("ALTER TABLE jobs ADD COLUMN no_events_attempts INTEGER NOT NULL DEFAULT 0");e!=nil{db.Close();return nil,e}
  // A legacy last error proves at least one prior no-events occurrence.
  // The original number of occurrences is unknown; seed conservatively to one.
  if _,e=db.Exec(`UPDATE jobs SET no_events_attempts=1
    WHERE stage IN ('export_pending','export_running')
    AND LOWER(error) LIKE '%no events%'`);e!=nil{db.Close();return nil,e}
 }
 // The exporttool limit must not include disk-admission, gzip or transfer failures.
 for _,column:=range []struct{name,definition string}{
  {"exporttool_attempts","INTEGER NOT NULL DEFAULT 0"},
  {"failed_from_stage","TEXT NOT NULL DEFAULT ''"},
  {"last_failure_unix","INTEGER NOT NULL DEFAULT 0"},
 }{
  rows,e:=db.Query("PRAGMA table_info(jobs)");if e!=nil{db.Close();return nil,e}
  found:=false
  for rows.Next(){
   var seq,notnull,pk int;var name,typ string;var defaultValue sql.NullString
   if e=rows.Scan(&seq,&name,&typ,&notnull,&defaultValue,&pk);e!=nil{break}
   if name==column.name{found=true}
  }
  if e==nil{e=rows.Err()}
  rows.Close()
  if e!=nil{db.Close();return nil,e}
  if !found{
   if _,e=db.Exec("ALTER TABLE jobs ADD COLUMN "+column.name+" "+column.definition);e!=nil{db.Close();return nil,e}
   if column.name=="last_failure_unix"{
    // Legacy attempts have no reliable recorded time. Require at least
    // one minute from upgrade rather than accidentally retrying too soon.
    if _,e=db.Exec("UPDATE jobs SET last_failure_unix=? WHERE attempts>0",time.Now().Unix()+1);e!=nil{db.Close();return nil,e}
   }
   if column.name=="exporttool_attempts"{
    // Legacy total attempts are best-effort evidence only when the latest
    // failure was from exporttool; older inventories lack per-command counts.
    if _,e=db.Exec(`UPDATE jobs SET exporttool_attempts=attempts
      WHERE stage IN ('export_pending','export_running')
      AND (LOWER(error) LIKE '%exporttool%' OR LOWER(error) LIKE '%no events%')`);e!=nil{db.Close();return nil,e}
   }
  }
 }
 // Older worker tables predate the optional idle-reason column.
 workerColumns,e:=db.Query("PRAGMA table_info(worker_activity)")
 if e!=nil{db.Close();return nil,e}
 hasReason:=false
 for workerColumns.Next(){
  var seq,notnull,pk int;var name,typ string;var defaultValue sql.NullString
  if e=workerColumns.Scan(&seq,&name,&typ,&notnull,&defaultValue,&pk);e!=nil{break}
  if name=="reason"{hasReason=true}
 }
 if e==nil{e=workerColumns.Err()}
 workerColumns.Close()
 if e!=nil{db.Close();return nil,e}
 if !hasReason{
  if _,e=db.Exec("ALTER TABLE worker_activity ADD COLUMN reason TEXT NOT NULL DEFAULT ''");e!=nil{db.Close();return nil,e}
 }
 return db,nil
}
func addJob(db *sql.DB,j Job)error{_,e:=db.Exec("INSERT INTO jobs(idx,bucket,source,source_size) VALUES(?,?,?,?) ON CONFLICT DO NOTHING",j.Index,j.Bucket,j.Source,j.Size);return e}
func allJobs(db *sql.DB)([]Job,error){
 rows,e:=db.Query("SELECT id,idx,bucket,source,source_size,stage,csv,final,csv_bytes,final_bytes,attempts,error FROM jobs ORDER BY id ASC");if e!=nil{return nil,e};defer rows.Close()
 out:=[]Job{};for rows.Next(){var j Job;if e:=rows.Scan(&j.ID,&j.Index,&j.Bucket,&j.Source,&j.Size,&j.Stage,&j.CSV,&j.Final,&j.BytesCSV,&j.BytesFinal,&j.Attempts,&j.Error);e!=nil{return nil,e};out=append(out,j)}
 return out,rows.Err()
}
// transition performs a compare-and-swap stage update; zero rows affected
// means the job is no longer in the expected source stage.
func transition(db *sql.DB,id int64,from,to string,j Job)error{
 return transitionContext(context.Background(),db,id,from,to,j)
}
func transitionContext(ctx context.Context,db *sql.DB,id int64,from,to string,j Job)error{
 return retrySQLiteBusy(ctx,"stage transition",func()error{
  r,e:=db.ExecContext(ctx,"UPDATE jobs SET stage=?,csv=?,final=?,csv_bytes=?,final_bytes=?,error=?,last_failure_unix=0 WHERE id=? AND stage=?",to,j.CSV,j.Final,j.BytesCSV,j.BytesFinal,j.Error,id,from)
  if e!=nil{return persistenceError("stage transition",e)}
  n,e:=r.RowsAffected();if e!=nil{return persistenceError("transition row count",e)}
  if n!=1{return persistenceError("stage transition",fmt.Errorf("transition rejected %d",id))}
  return nil
 })
}
// resetRunning requeues work left in a running state after process restart.
// Stage-specific handlers must reconcile any artifacts created before the crash.
func resetRunning(db *sql.DB)error{
 _,e:=db.Exec(`UPDATE jobs SET stage=CASE stage
 WHEN 'export_running' THEN 'export_pending'
 WHEN 'gzip_running' THEN 'gzip_pending'
 WHEN 'transfer_running' THEN 'transfer_pending'
 ELSE stage END
 WHERE stage IN ('export_running','gzip_running','transfer_running')`)
 return e
}

const minimumRetryInterval = 60*time.Second

func retryDelay(attempt int)time.Duration{
 if attempt<1{attempt=1}
 if attempt>11{attempt=11}
 d:=time.Duration(1<<uint(attempt-1))*30*time.Second
 if d>time.Hour{d=time.Hour}
 return d
}
// recordFailure is retained for existing stage-handler tests. Production
// workers use recordClassifiedFailure to enforce bounded retry policies.
func recordFailure(db *sql.DB,id int64,from,to string,j Job)error{
 return recordClassifiedFailure(db,id,from,to,j,defaults().MaxExporterRetries,false)
}
const (
 stageSkippedReplica="skipped_nonsearchable_replica"
 stageSkippedNoEvents="skipped_no_events_in_bucket"
 stageFailedReview="failed_needs_review"
)
func terminalStage(stage string)bool{
 return stage=="done"||stage==stageSkippedReplica||stage==stageSkippedNoEvents||stage==stageFailedReview
}

// Only failed exporttool command executions consume max_exporter_retries.
// An ordinary stage error remains pending with normal exponential backoff.
// Explicitly pass exportToolFailed=true from doExport's command error path;
// direct legacy test calls default to true for the export_running stage.
func recordClassifiedFailure(db *sql.DB,id int64,from,to string,j Job,maxRetries int,noEvents bool,exportToolFailed ...bool)error{
 return recordClassifiedFailureContext(context.Background(),db,id,from,to,j,maxRetries,noEvents,exportToolFailed...)
}

func recordClassifiedFailureContext(ctx context.Context,db *sql.DB,id int64,from,to string,j Job,maxRetries int,noEvents bool,exportToolFailed ...bool)error{
 return retrySQLiteBusy(ctx,"record failure and retry",func()error{
 tx,e:=db.BeginTx(ctx,nil);if e!=nil{return e};defer tx.Rollback()
 var previousFailures,previousNoEvents,previousToolFailures int
 if e=tx.QueryRow("SELECT attempts,no_events_attempts,exporttool_attempts FROM jobs WHERE id=? AND stage=?",id,from).Scan(&previousFailures,&previousNoEvents,&previousToolFailures);e!=nil{return e}
 isTool:=from=="export_running"
 if len(exportToolFailed)>0{isTool=exportToolFailed[0]&&from=="export_running"}
 attempts:=previousFailures+1
 noEventsAttempts:=previousNoEvents
 toolAttempts:=previousToolFailures
 if isTool{toolAttempts++}
 if isTool&&noEvents{noEventsAttempts++}
 target:=to
 failedFrom:=""
 if isTool&&noEvents&&noEventsAttempts>=2{
  target=stageSkippedNoEvents
  if len(j.Bucket)>=3&&j.Bucket[:3]=="rb_"{target=stageSkippedReplica}
 }else if isTool&&!noEvents&&previousToolFailures>=maxRetries{
  target=stageFailedReview
  failedFrom=from
 }
 r,e:=tx.Exec("UPDATE jobs SET stage=?,error=?,attempts=?,no_events_attempts=?,exporttool_attempts=?,failed_from_stage=?,last_failure_unix=? WHERE id=? AND stage=?",target,j.Error,attempts,noEventsAttempts,toolAttempts,failedFrom,time.Now().Unix()+1,id,from)
 if e!=nil{return e}
 n,e:=r.RowsAffected();if e!=nil{return e}
 if n!=1{return fmt.Errorf("failure transition rejected %d",id)}
 if terminalStage(target){
  if _,e=tx.Exec("DELETE FROM retry_schedule WHERE job_id=?",id);e!=nil{return e}
  if _,e=tx.Exec("DELETE FROM disk_waits WHERE job_id=?",id);e!=nil{return e}
 }else{
  now:=time.Now()
  delay:=retryDelay(attempts)
  if delay<minimumRetryInterval{delay=minimumRetryInterval}
  next:=now.Add(delay).Unix()
  if _,e=tx.Exec(`INSERT INTO retry_schedule(job_id,next_attempt_unix) VALUES(?,?)
  ON CONFLICT(job_id) DO UPDATE SET next_attempt_unix=excluded.next_attempt_unix`,id,next);e!=nil{return e}
 }
 return tx.Commit()
 })
}

// recheckFailuresOnResume reclaims terminal exporttool failures on every
// ordinary restart. Do not reset a successful delivery or staged artifacts.
// Reset the per-command retry budget so a new invocation can reassess errors.
// Preserve the prior diagnostic until the retry actually succeeds.
// recheckFailuresOnResume always reopens ordinary terminal failures and
// clears old retry waits for pending errors. The optional third argument
// controls only no-events skips and no-events-related pending retry waits.
// Replica safety is enforced independently by includeReplicas.
func recheckFailuresOnResume(db *sql.DB,includeReplicas bool,recheckNoEvents ...bool)(int64,error){
 checkNoEvents:=true
 if len(recheckNoEvents)>0{checkNoEvents=recheckNoEvents[0]}
 tx,e:=db.Begin();if e!=nil{return 0,e};defer tx.Rollback()
 where:="stage='failed_needs_review'"
 if checkNoEvents{where+=" OR stage IN ('skipped_nonsearchable_replica','skipped_no_events_in_bucket')"}
 where="("+where+")"
 if !includeReplicas{where+=" AND bucket NOT GLOB 'rb_*'"}
 // Retry from the last known failed stage when possible, retaining staged
 // artifacts. Completed deliveries are never touched.
 result,e:=tx.Exec(`UPDATE jobs SET stage=CASE
 WHEN stage IN ('skipped_nonsearchable_replica','skipped_no_events_in_bucket') THEN 'export_pending'
 WHEN failed_from_stage='transfer_running' THEN 'transfer_pending'
 WHEN failed_from_stage='gzip_running' THEN 'gzip_pending'
 WHEN csv_bytes>0 AND final_bytes>0 THEN 'transfer_pending'
 WHEN csv_bytes>0 THEN 'transfer_pending'
 ELSE 'export_pending' END,
 attempts=0,no_events_attempts=0,exporttool_attempts=0,failed_from_stage=''
 WHERE `+where)
 if e!=nil{return 0,e}
 n,e:=result.RowsAffected();if e!=nil{return 0,e}
 // Ordinary failures should always be reconsidered on restart. A disabled
 // no-events recheck preserves the scheduled retry for those errors.
 pendingFilter:="stage IN ('export_pending','gzip_pending','transfer_pending') AND error!=''"
 if !checkNoEvents{pendingFilter+=" AND LOWER(error) NOT LIKE '%no events%'"}
 if !includeReplicas{pendingFilter+=" AND bucket NOT GLOB 'rb_*'"}
 if _,e=tx.Exec("DELETE FROM retry_schedule WHERE job_id IN (SELECT id FROM jobs WHERE "+pendingFilter+")");e!=nil{return 0,e}
 if _,e=tx.Exec("DELETE FROM disk_waits WHERE job_id IN (SELECT id FROM jobs WHERE "+pendingFilter+")");e!=nil{return 0,e}
 return n,tx.Commit()
}

func markDiskWait(db *sql.DB,jobID int64,stage string,free,required uint64)error {
 _,err:=db.Exec(`INSERT INTO disk_waits(job_id,stage,free_bytes,required_bytes,updated_at) VALUES(?,?,?,?,CURRENT_TIMESTAMP)
 ON CONFLICT(job_id) DO UPDATE SET stage=excluded.stage,free_bytes=excluded.free_bytes,required_bytes=excluded.required_bytes,updated_at=CURRENT_TIMESTAMP`,
 jobID,stage,int64(free),int64(required))
 return err
}
func clearDiskWait(db *sql.DB,jobID int64)error {
 _,err:=db.Exec("DELETE FROM disk_waits WHERE job_id=?",jobID)
 return err
}

func unfinishedJobs(db *sql.DB)(bool,error){
 var exists int
 err:=db.QueryRow("SELECT EXISTS(SELECT 1 FROM jobs WHERE stage NOT IN ('done','skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review') LIMIT 1)").Scan(&exists)
 return exists!=0,err
}
