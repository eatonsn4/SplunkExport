package main

import (
 "context"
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

func main() {
 if err:=run();err!=nil{log.Fatal(err)}
}
func run()error {
 c,err:=loadConfig(os.Args[1:]);if err!=nil{return err}
 ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt);defer stop()
 if err=os.MkdirAll(c.Stage,0750);err!=nil{return err}
 if err=os.MkdirAll(filepath.Dir(c.DB),0750);err!=nil{return err}
 if c.Fresh {
  for _,suffix:=range []string{"","-wal","-shm"} {
   if err=os.Remove(c.DB+suffix);err!=nil&&!os.IsNotExist(err){return err}
  }
 }
 db,err:=openState(c.DB);if err!=nil{return err};defer db.Close()
 if err=resetRunning(db);err!=nil{return err}
 discovered,err:=discover(ctx,c);if err!=nil{return err}
 for _,j:=range discovered{if err=addJob(db,j);err!=nil{return err}}
 if c.Dashboard {go serveDashboard(db,c)}
 if c.Sample{return fmt.Errorf("sample mode not implemented; production work remains")}
 host,err:=os.Hostname();if err!=nil{return err}
 var wg sync.WaitGroup
 stage:=func(name string,n int,fn func(context.Context,Config,Job,string)error){
  for i:=0;i<n;i++{
   wg.Add(1)
   go func(){defer wg.Done();workLoop(ctx,c,name,host,fn)}()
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

func workLoop(ctx context.Context,c Config,stage,host string,process func(context.Context,Config,Job,string)error){
 db,err:=openState(c.DB);if err!=nil{log.Printf("%s database error: %v",stage,err);return};defer db.Close()
 pending,running:=stageNames(stage)
 lastDiskLog:=map[int64]time.Time{}
 for {
  if ctx.Err()!=nil{return}
  jobs,err:=allJobs(db);if err!=nil{log.Printf("scheduler: %v",err);return}
  activeMax:=int64(0);completed:=true
  for _,j:=range jobs{
   if j.Stage!="done"{completed=false}
   if j.Stage==running && j.Size>activeMax{activeMax=j.Size}
  }
  if completed{return}
  var selected *Job
  var free,need uint64
  // Jobs are ordered by discovery sequence (ID). Try FIFO first and
  // skip only those candidates that cannot pass the current disk threshold.
  for i:=range jobs{
   j:=jobs[i];if j.Stage!=pending{continue}
   largest:=largestWithCandidate([]int64{activeMax},j.Size)
   multiplier,workers:=1.0,c.TransferWorkers
   dir:=c.Stage
   switch stage{
   case "export":multiplier=c.Multiplier;workers=c.ExportWorkers
   case "gzip":workers=c.GzipWorkers
   }
   if stage=="transfer"&&c.Protocol!="local"{
    if c.Protocol=="sftp" {
     available,probeErr:=remoteFreeSpace(c)
     if probeErr==nil{
      required:=requiredSpace(largest,workers,1,c.minBytes())
      if available<required{free,need=available,required;continue}
     }else{
      // Some SFTP servers do not implement the statvfs extension.
      log.Printf("remote free space unavailable (proceeding): %v",probeErr)
     }
    }
    selected=&jobs[i];break
   }
   ok,available,required,e:=canStart(dir,largest,workers,multiplier,c.minBytes())
   if e!=nil{log.Printf("%s disk check: %v",stage,e);break}
   if ok{selected=&jobs[i];break}
   free,need=available,required
   if e:=markDiskWait(db,j.ID,stage,available,required);e!=nil{log.Printf("persist disk wait %s: %v",j.Bucket,e)}
   if time.Since(lastDiskLog[j.ID])>=5*time.Minute{
    log.Printf("deferred disk stage=%s bucket=%s free=%d required=%d",stage,j.Bucket,available,required)
    lastDiskLog[j.ID]=time.Now()
   }
  }
  if selected==nil{
   if need>0{log.Printf("%s waiting for space: free=%d needed=%d",stage,free,need)}
   select{case <-ctx.Done():return;case <-time.After(c.interval()):continue}
  }
  job:=*selected
  if e:=clearDiskWait(db,job.ID);e!=nil{log.Printf("clear disk wait %s: %v",job.Bucket,e)}
  if err=transition(db,job.ID,pending,running,job);err!=nil{
   // Another worker has already claimed this job.
   continue
  }
  if e:=clearDiskWait(db,job.ID);e!=nil{log.Printf("clear disk wait %s: %v",job.Bucket,e)}
  log.Printf("%s starting bucket=%s",stage,job.Bucket)
  err=process(ctx,c,job,host)
  if err!=nil{
   log.Printf("%s failed bucket=%s: %v",stage,job.Bucket,err)
   job.Error=err.Error()
   if e:=recordFailure(db,job.ID,running,pending,job);e!=nil{log.Printf("persist retry: %v",e)}
   select{case <-ctx.Done():return;case <-time.After(c.interval()):}
  }
 }
}

func relativeFile(host string,j Job,gz bool)string{
 suffix:=".csv";if gz{suffix+=".gz"}
 return filepath.Join(host,j.Index,j.Bucket,j.Bucket+suffix)
}
func doExport(ctx context.Context,c Config,j Job,host string)error{
 db,e:=openState(c.DB);if e!=nil{return e};defer db.Close()
 final:=filepath.Join(c.Stage,relativeFile(host,j,false))
 if e=os.MkdirAll(filepath.Dir(final),0750);e!=nil{return e}
 tmp:=final+".part"
 _=os.Remove(tmp)
 var cmd *exec.Cmd
 if c.ExportTool!=""{cmd=exec.CommandContext(ctx,c.ExportTool,j.Source,tmp,"-csv")
 }else{cmd=exec.CommandContext(ctx,c.Splunk,"cmd","exporttool",j.Source,tmp,"-csv")}
 out,e:=cmd.CombinedOutput()
 if e!=nil{return fmt.Errorf("exporttool error: %w: %s",e,strings.TrimSpace(string(out)))}
 st,e:=os.Stat(tmp);if e!=nil{return e};if st.Size()==0{return fmt.Errorf("empty export file: %s",j.Bucket)}
 if _,statErr:=os.Stat(final);statErr==nil{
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
 return transition(db,j.ID,"export_running",next,j)
}
func doGzip(ctx context.Context,c Config,j Job,host string)error{
 db,e:=openState(c.DB);if e!=nil{return e};defer db.Close()
 if j.CSV==""{return fmt.Errorf("missing staged CSV location")}
 output,n,e:=compressCSV(j.CSV);if e!=nil{return e}
 if e=verifyGzip(output);e!=nil{return fmt.Errorf("gzip validation: %w",e)}
 if ctx.Err()!=nil{return ctx.Err()}
 j.Final=output;j.BytesFinal=n;j.Error=""
 if e=transition(db,j.ID,"gzip_running","transfer_pending",j);e!=nil{return e}
 if !c.KeepCSV{if e=os.Remove(j.CSV);e!=nil{log.Printf("cleanup CSV %s: %v",j.CSV,e)}}
 return nil
}
func doTransfer(ctx context.Context,c Config,j Job,host string)error{
 db,e:=openState(c.DB);if e!=nil{return e};defer db.Close()
 source:=j.CSV
 if c.Gzip{source=j.Final}
 if source==""{return fmt.Errorf("missing transfer artifact")}
 rel:=relativeFile(host,j,c.Gzip)
 if c.Protocol=="local"{
  target:=filepath.Join(c.Destination,rel)
  if e=copyLocal(ctx,source,target);e!=nil{
   // An interrupted run can leave a complete destination with no SQLite
   // completion record. Reconcile it by matching the staged byte length.
   same,checkErr:=sameFileSHA256(source,target)
   if checkErr!=nil||!same{return e}
  }
 }else{
  if e=deliverRemote(ctx,c,source,rel);e!=nil{return e}
 }
 j.Error=""
 if e=transition(db,j.ID,"transfer_running","done",j);e!=nil{return e}
 if c.Protocol!="local"&&!c.KeepFinal{if e=os.Remove(source);e!=nil{log.Printf("cleanup staged output: %v",e)}}
 return nil
}
