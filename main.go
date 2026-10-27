package main
import(
 "context"
 "fmt"
 "log"
 "os"
 "os/exec"
 "os/signal"
 "path/filepath"
 "strings"
 "time"
)
func main(){
 c,e:=loadConfig(os.Args[1:]);if e!=nil{log.Fatal(e)}
 ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt);defer stop()
 if e:=os.MkdirAll(c.Stage,0750);e!=nil{log.Fatal(e)}
 if e:=os.MkdirAll(filepath.Dir(c.DB),0750);e!=nil{log.Fatal(e)}
 if c.Fresh{if e:=os.Remove(c.DB);e!=nil&&!os.IsNotExist(e){log.Fatal(e)}}
 db,e:=openState(c.DB);if e!=nil{log.Fatal(e)};defer db.Close()
 if e=resetRunning(db);e!=nil{log.Fatal(e)}
 discovered,e:=discover(ctx,c);if e!=nil{log.Fatal(e)}
 for _,j:=range discovered{if e:=addJob(db,j);e!=nil{log.Fatal(e)}}
 if c.Dashboard {go serveDashboard(db,c)}
 if c.Sample{log.Print("sample option requires an exporttool version-specific verification; not implemented");os.Exit(2)}
 host,_:=os.Hostname()
 for {
  jobs,e:=allJobs(db);if e!=nil{log.Fatal(e)}
  active:=0;pending:=0
  for _,j:=range jobs{
   if ctx.Err()!=nil{return}
   if j.Stage=="export_done"||j.Stage=="done"{continue}
   pending++
   if j.Stage!="export_pending"{continue}
   if active>=c.ExportWorkers{break}
   ok,free,required,e:=canStart(c.Stage,j.Size,c.ExportWorkers,c.Multiplier,c.minBytes())
   if e!=nil{log.Printf("disk check failed: %v",e);continue}
   if !ok{log.Printf("waiting disk %s free=%d required=%d",j.Bucket,free,required);continue}
   active++
   relative:=filepath.Join(host,j.Index,j.Bucket,j.Bucket+".csv")
   target:=filepath.Join(c.Stage,relative)
   if e:=os.MkdirAll(filepath.Dir(target),0750);e!=nil{log.Print(e);continue}
   if e:=transition(db,j.ID,j.Stage,"export_running",j);e!=nil{log.Print(e);continue}
   log.Printf("export %s",j.Source)
   args:=[]string{"cmd","exporttool",j.Source,target,"-csv"}
   var cmd *exec.Cmd
   if c.ExportTool!=""{cmd=exec.CommandContext(ctx,c.ExportTool,j.Source,target,"-csv")}else{cmd=exec.CommandContext(ctx,c.Splunk,args...)}
   out,err:=cmd.CombinedOutput()
   if err!=nil{
    j.Error=fmt.Sprintf("exporttool: %v: %s",err,strings.TrimSpace(string(out)))
    log.Print(j.Error);_ =transition(db,j.ID,"export_running","export_pending",j)
    continue
   }
   st,err:=os.Stat(target);if err!=nil||st.Size()==0{j.Error="missing/empty CSV";_ =transition(db,j.ID,"export_running","export_pending",j);continue}
   j.CSV=target;j.BytesCSV=st.Size()
   if e:=transition(db,j.ID,"export_running","export_done",j);e!=nil{log.Print(e)}
  }
  if pending==0{log.Print("initial export phase completed; gzip and remote delivery are not implemented in this branch");return}
  // Later pipeline stages are intentionally not activated in this initial implementation.
  log.Print("initial build: exported files remain staged; gzip/delivery pipeline not yet implemented")
  select{case <-ctx.Done():return;case <-time.After(c.interval()):}
 }
}
