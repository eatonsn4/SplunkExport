package main

import (
 "context"
 "errors"
 "fmt"
 "log"
 "os"
 "os/exec"
 "os/signal"
 "path/filepath"
 "strings"
 "sync"
 "time"
)

var errExportNoEvents = errors.New("exporttool reported no events")
var errExportToolFailure = errors.New("exporttool command failed")

func main() {
 if err:=run();err!=nil{log.Fatal(err)}
}
// run initializes configuration, persistent inventory, optional discovery, and all worker pools.
// With periodic discovery enabled, idle workers remain alive to accept future cold buckets.
func run()error {
 args:=os.Args[1:]
 statusOnly:=len(args)>0&&args[0]=="status"
 failureDetail:=len(args)>0&&args[0]=="failuredetail"
 if statusOnly||failureDetail{args=args[1:]}
 c,err:=loadConfig(args);if err!=nil{return err}
 if statusOnly{return printCLIStatusWithConfig(c,os.Stdout)}
 if failureDetail{return printFailureDetailWithConfig(c,os.Stdout)}
 ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt);defer stop()
 if err=os.MkdirAll(c.Stage,0750);err!=nil{return err}
 if c.Protocol=="local"{if err=os.MkdirAll(c.Destination,0750);err!=nil{return err}}
 if c.Protocol=="nfs"{if err=requireNFSMount(c.Destination);err!=nil{return err}}
 if c.Sample {
  discovered,sampleErr:=discover(ctx,c)
  if sampleErr!=nil{return sampleErr}
  return runSample(ctx,c,discovered)
 }
 if err=os.MkdirAll(filepath.Dir(c.DB),0750);err!=nil{return err}
 if c.Fresh {
  for _,suffix:=range []string{"","-wal","-shm"} {
   if err=os.Remove(c.DB+suffix);err!=nil&&!os.IsNotExist(err){return err}
  }
 }
 db,err:=openState(c.DB);if err!=nil{return err};defer db.Close()
 if err=resetRunning(db);err!=nil{return err}
 reopened,recheckErr:=recheckFailuresOnResume(db,c.IncludeReplicas,c.RecheckFailuresOnResume)
 if recheckErr!=nil{return fmt.Errorf("recheck failures on resume: %w",recheckErr)}
 if reopened>0{log.Printf("resume: requeued %d previously terminal failure/skip buckets",reopened)}
 // A new default must not silently resume replica jobs queued by an older
 // binary; require an explicit review before proceeding.
 if !c.IncludeReplicas {
  var oldReplicas int64
  if err=db.QueryRow("SELECT COUNT(*) FROM jobs WHERE bucket GLOB 'rb_*' AND stage NOT IN ('done','skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review')").Scan(&oldReplicas);err!=nil{return err}
  if oldReplicas>0{return fmt.Errorf("refusing to run: SQLite inventory contains %d unfinished rb_* replica jobs from an earlier run; review/archive state before proceeding, or explicitly opt in with --include-replicas (unsafe without cluster-wide deduplication)",oldReplicas)}
 }
 discovered,err:=discoverWithState(ctx,c,db);if err!=nil{return err}
 if _,err=ingestDiscovery(db,discovered);err!=nil{return err}
 if c.DiscoverySeconds>0{go periodicDiscovery(ctx,c)}
 if c.Dashboard {go serveDashboard(db,c)}
 host,err:=os.Hostname();if err!=nil{return err}
 runID,err:=beginWorkerRuntime(db);if err!=nil{return fmt.Errorf("initialize worker monitor: %w",err)}
 defer endWorkerRuntime(db,runID)
 go heartbeatWorkerRuntime(ctx,db,runID)
 var wg sync.WaitGroup
 stage:=func(name string,n int,fn func(context.Context,Config,Job,string)error){
  for i:=0;i<n;i++{
   wg.Add(1)
   workerID:=fmt.Sprintf("%s-%02d",name,i+1)
   go func(){defer wg.Done();workLoopTracked(ctx,c,name,host,runID,workerID,fn)}()
  }
 }
 stage("export",c.ExportWorkers,doExport)
 if c.Gzip{stage("gzip",c.GzipWorkers,doGzip)}
 stage("transfer",c.TransferWorkers,doTransfer)
 wg.Wait()
 return nil
}

func stageNames(name string)(string,string) {
 switch name {
 case "export":return "export_pending","export_running"
 case "gzip":return "gzip_pending","gzip_running"
 default:return "transfer_pending","transfer_running"
 }
}

// workLoop repeatedly claims one admitted job, executes its stage, and persists
// failures for bounded-backoff retry. Disk deferrals are not failures.
func workLoop(ctx context.Context,c Config,stage,host string,process func(context.Context,Config,Job,string)error){
 workLoopTracked(ctx,c,stage,host,"","",process)
}

// workLoopTracked persists each worker's current bucket for both dashboards.
// Worker IDs describe Go worker goroutines, not OS threads.
func workLoopTracked(ctx context.Context,c Config,stage,host,runID,workerID string,process func(context.Context,Config,Job,string)error){
 db,err:=openRuntimeState(c.DB);if err!=nil{log.Printf("stage=%s worker=%s database error (worker stopped): %v",stage,workerID,err);return};defer db.Close()
 if workerID!=""{
  if err=workerState(db,runID,workerID,stage,"idle","",0,"Waiting for scheduler");err!=nil{log.Printf("stage=%s worker=%s registration failed: %v",stage,workerID,err)}
  defer func(){if e:=unregisterWorker(db,runID,workerID);e!=nil{log.Printf("stage=%s worker=%s unregister failed: %v",stage,workerID,e)}}()
 }
 pending,running:=stageNames(stage)
 lastDiskLog:=map[int64]time.Time{}
 for {
  if ctx.Err()!=nil{return}
  unfinished,checkErr:=unfinishedJobs(db);if checkErr!=nil{log.Printf("stage=%s worker=%s scheduler error: %v",stage,workerID,checkErr);return}
  if !unfinished{
   if c.DiscoverySeconds==0{return}
   if workerID!=""{
    if e:=workerState(db,runID,workerID,stage,"idle","",0,"No jobs pending; awaiting discovery");e!=nil{log.Printf("stage=%s worker=%s state update failed: %v",stage,workerID,e)}
   }
   select{case <-ctx.Done():return;case <-time.After(c.interval()):continue}
  }
  var job Job
  var claimed bool
  e:=retrySQLiteBusy(ctx,"claim job",func()error{
   var claimErr error
   job,claimed,claimErr=claimAdmissible(ctx,db,c,stage,lastDiskLog)
   return claimErr
  })
  if e!=nil{
   log.Printf("stage=%s worker=%s admission failed: %v",stage,workerID,e)
   if workerID!=""{
    if updateErr:=workerState(db,runID,workerID,stage,"idle","",0,workerAdmissionReason(e));updateErr!=nil{log.Printf("stage=%s worker=%s state update failed: %v",stage,workerID,updateErr)}
   }
   select{case <-ctx.Done():return;case <-time.After(c.interval()):continue}
  }
  if !claimed{
   if workerID!=""{
    reason,reasonErr:=idleStageReason(db,c,stage,time.Now())
    if reasonErr!=nil{reason=workerAdmissionReason(reasonErr)}
    if updateErr:=workerState(db,runID,workerID,stage,"idle","",0,reason);updateErr!=nil{log.Printf("stage=%s worker=%s state update failed: %v",stage,workerID,updateErr)}
   }
   select{case <-ctx.Done():return;case <-time.After(c.interval()):continue}
  }
  started:=time.Now()
  if workerID!=""{
   if e=workerState(db,runID,workerID,stage,"running",job.Bucket,started.UnixNano());e!=nil{log.Printf("stage=%s worker=%s activity update failed: %v",stage,workerID,e)}
  }
  log.Printf("stage=%s worker=%s starting bucket=%s",stage,workerID,job.Bucket)
  err=process(ctx,c,job,host)
  if errors.Is(err,errStatePersistence){
   log.Printf("FATAL stage=%s worker=%s bucket=%s state persistence error; stopping worker: %v",stage,workerID,job.Bucket,err)
   return
  }
  if err!=nil{
   log.Printf("stage=%s worker=%s failed bucket=%s elapsed=%s: %v",stage,workerID,job.Bucket,time.Since(started).Round(time.Millisecond),err)
   job.Error=err.Error()
   if e:=recordClassifiedFailureContext(ctx,db,job.ID,running,pending,job,c.MaxExporterRetries,stage=="export"&&errors.Is(err,errExportNoEvents),stage=="export"&&errors.Is(err,errExportToolFailure));e!=nil{
    log.Printf("FATAL stage=%s worker=%s bucket=%s failed to persist retry decision; stopping worker: %v",stage,workerID,job.Bucket,e)
    return
   }
  }else{
   log.Printf("stage=%s worker=%s completed bucket=%s elapsed=%s",stage,workerID,job.Bucket,time.Since(started).Round(time.Millisecond))
  }
  // The failed bucket's retry deadline is persisted in SQLite. That
  // bucket is deferred, not its worker: immediately claim the next eligible
  // job. Only the no-eligible-job path above waits for c.interval().
  if workerID!=""{
   if e=workerState(db,runID,workerID,stage,"idle","",0,"Checking for next job");e!=nil{log.Printf("stage=%s worker=%s activity update failed: %v",stage,workerID,e)}
  }
 }
}

func relativeFile(host string,j Job,gz bool)string{
 suffix:=".csv";if gz{suffix+=".gz"}
 return filepath.Join(host,j.Index,j.Bucket,j.Bucket+suffix)
}
// doExport invokes Splunk exporttool into a temporary CSV and advances the job
// only after a nonempty staged result is published. Exporttool syntax is not yet
// verified against a live Splunk Enterprise installation.
func doExport(ctx context.Context,c Config,j Job,host string)error{
 db,e:=openRuntimeState(c.DB);if e!=nil{return e};defer db.Close()
 final:=filepath.Join(c.Stage,relativeFile(host,j,false))
 if e=os.MkdirAll(filepath.Dir(final),0750);e!=nil{return e}
 tmp:=final+".part"
 _=os.Remove(tmp)
 defer os.Remove(tmp) // Discard partial CSVs on all export failures, including terminal skips.
 var cmd *exec.Cmd
 if c.ExportTool!=""{cmd=exec.CommandContext(ctx,c.ExportTool,j.Source,tmp,"-csv")
 }else{cmd=exec.CommandContext(ctx,c.Splunk,"cmd","exporttool",j.Source,tmp,"-csv")}
 out,e:=cmd.CombinedOutput()
 // Exporttool's message, not a particular exit code, identifies no-events.
 if strings.Contains(strings.ToLower(string(out)),"no events"){
  if e!=nil{return fmt.Errorf("%w: %w: exit %v: %s",errExportToolFailure,errExportNoEvents,e,strings.TrimSpace(string(out)))}
  return fmt.Errorf("%w: %w: output: %s",errExportToolFailure,errExportNoEvents,strings.TrimSpace(string(out)))
 }
 if e!=nil{return fmt.Errorf("%w: %v: %s",errExportToolFailure,e,strings.TrimSpace(string(out)))}
 st,e:=os.Stat(tmp);if e!=nil{return e};if st.Size()==0{return fmt.Errorf("empty export file: %s",j.Bucket)}
 if _,statErr:=os.Stat(final);statErr==nil{
  if c.Fresh{return fmt.Errorf("fresh run staged CSV already exists: %s",final)}
  // The process may have crashed after publishing the CSV but before
  // committing its SQLite transition. Never silently overwrite it.
  same,compareErr:=sameFileSHA256(tmp,final)
  if compareErr!=nil{return compareErr}
  if !same{return fmt.Errorf("existing CSV conflicts with export: %s",final)}
  if e=os.Remove(tmp);e!=nil{return e}
 }else{
  if !os.IsNotExist(statErr){return statErr}
  if e=os.Rename(tmp,final);e!=nil{return e}
 }
 j.CSV=final;j.BytesCSV=st.Size();j.Error=""
 next:="transfer_pending";if c.Gzip{next="gzip_pending"}
 return transitionContext(ctx,db,j.ID,"export_running",next,j)
}
// doGzip compresses and validates the staged CSV, commits its next stage,
// then optionally deletes the uncompressed staging artifact.
func doGzip(ctx context.Context,c Config,j Job,host string)error{
 db,e:=openRuntimeState(c.DB);if e!=nil{return e};defer db.Close()
 if j.CSV==""{return fmt.Errorf("missing staged CSV location")}
 output,n,e:=compressCSV(j.CSV);if e!=nil{return e}
 if e=verifyGzip(output);e!=nil{return fmt.Errorf("gzip validation: %w",e)}
 if ctx.Err()!=nil{return ctx.Err()}
 j.Final=output;j.BytesFinal=n;j.Error=""
 if e=transitionContext(ctx,db,j.ID,"gzip_running","transfer_pending",j);e!=nil{return e}
 if !c.KeepUncompressedAfterGzip{if e=os.Remove(j.CSV);e!=nil{log.Printf("cleanup CSV %s: %v",j.CSV,e)}}
 return nil
}
// doTransfer delivers a staged CSV or gzip artifact via local/NFS copy, SCP, or
// SFTP; after successful delivery it commits completion in SQLite.
func doTransfer(ctx context.Context,c Config,j Job,host string)error{
 db,e:=openRuntimeState(c.DB);if e!=nil{return e};defer db.Close()
 source:=j.CSV
 if c.Gzip{source=j.Final}
 if source==""{return fmt.Errorf("missing transfer artifact")}
 // Record the beginning of this attempt. Completed transfers include
 // their wall-clock duration even when multiple workers run concurrently.
 if e=retrySQLiteBusy(ctx,"start transfer timing",func()error{
  _,writeErr:=db.ExecContext(ctx,`INSERT INTO transfer_timings(job_id,started_unix_ns,completed_unix_ns,bytes)
 VALUES(?,?,NULL,NULL) ON CONFLICT(job_id) DO UPDATE SET
 started_unix_ns=excluded.started_unix_ns,completed_unix_ns=NULL,bytes=NULL`,j.ID,time.Now().UnixNano())
  return writeErr
 });e!=nil{return persistenceError("start transfer timing",e)}
 rel:=relativeFile(host,j,c.Gzip)
 if c.Protocol=="local"||c.Protocol=="nfs"{
  if c.Protocol=="nfs"{if e=requireNFSMount(c.Destination);e!=nil{return e}}
  target:=filepath.Join(c.Destination,rel)
  var guard func()error
  if c.Protocol=="nfs"{guard=func()error{return requireNFSMount(c.Destination)}}
  var proof verifiedCopyResult
  var copyErr error
  if c.VerificationMode=="size"{proof,copyErr=copySizeWithResult(ctx,source,target,guard)
  }else{proof,copyErr=copyVerifiedWithResult(ctx,source,target,guard)}
  if copyErr!=nil{
   // A final may have been published before the previous run could
   // commit its SQLite completion. Reconcile it using the configured mode.
   if c.Fresh||!errors.Is(copyErr,errDestinationExists){return copyErr}
   if guard!=nil{if checkErr:=guard();checkErr!=nil{return checkErr}}
   if c.VerificationMode=="size"{
    e=completeSizeDelivery(ctx,db,j,source,target,guard)
   }else{
    e=completeVerifiedDelivery(ctx,db,j,source,target,guard)
   }
   if e!=nil{return e}
  }else{
   // Normal newly copied delivery: do not read 9-50 GB files again.
   if e=completeVerifiedDeliveryWithProof(ctx,db,j,source,target,guard,proof);e!=nil{return e}
  }
 }else{
  if e=deliverRemote(ctx,c,source,rel);e!=nil{return e}
  j.Error=""
  if e=transition(db,j.ID,"transfer_running","done",j);e!=nil{return e}
  // Remote transfer path retains its existing completion semantics.
  // Timing is best-effort if the remote delivery lacks integrity metadata.
  if st,statErr:=os.Stat(source);statErr==nil{
   if _,timingErr:=db.ExecContext(ctx,"UPDATE transfer_timings SET completed_unix_ns=?,bytes=? WHERE job_id=?",time.Now().UnixNano(),st.Size(),j.ID);timingErr!=nil{log.Printf("transfer timing update: %v",timingErr)}
  }
 }
 if c.Protocol!="local"&&!c.KeepStagedFile{if e=os.Remove(source);e!=nil{log.Printf("cleanup staged output: %v",e)}}
 return nil
}
