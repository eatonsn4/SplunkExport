package main

import (
 "bytes"
 "fmt"
 "net/http"
 "net/http/httptest"
 "os"
 "path/filepath"
 "strings"
 "testing"
 "time"
)

// Ensure the web and CLI remain consumers of one canonical snapshot.
func TestStatusCLIWebMetricParity(t *testing.T){
 root:=t.TempDir()
 dbPath:=filepath.Join(root,"state.sqlite")
 db,err:=openState(dbPath);if err!=nil{t.Fatal(err)}
 defer db.Close()
 records:=[]struct{stage string;bytes int64;message string}{
  {"export_pending",1024,""},
  {"export_running",2048,""},
  {"transfer_pending",4096,"retry"},
  {"transfer_running",8192,""},
  {"done",16384,""},
 }
 for i,v:=range records{
  _,err=db.Exec(`INSERT INTO jobs(idx,bucket,source,source_size,stage,csv_bytes,error)
 VALUES(?,?,?,?,?,?,?)`,"idx",fmt.Sprintf("bucket%d",i),fmt.Sprintf("source%d",i),
   v.bytes,v.stage,v.bytes,v.message)
  if err!=nil{t.Fatal(err)}
 }
 now:=time.Now()
 start:=now.Add(-20*time.Second).UnixNano()
 finish:=now.Add(-10*time.Second).UnixNano()
 if _,err=db.Exec("INSERT INTO transfer_timings(job_id,started_unix_ns,completed_unix_ns,bytes) VALUES(5,?,?,?)",start,finish,int64(10<<20));err!=nil{t.Fatal(err)}
 c:=defaults()
 c.DB=dbPath
 c.Stage=root
 c.Destination=root
 c.Protocol="local"
 c.Gzip=false
 c.MinFreeGB=0
 var cli bytes.Buffer
 if err=printCLIStatusWithConfig(c,&cli);err!=nil{t.Fatal(err)}
 rr:=httptest.NewRecorder()
 req:=httptest.NewRequest(http.MethodGet,"/",nil)
 dashboardHandler(db,c).ServeHTTP(rr,req)
 if rr.Code!=http.StatusOK{t.Fatalf("dashboard HTTP %d: %s",rr.Code,rr.Body.String())}
 web:=rr.Body.String()
 shared,err:=collectStatus(db,c,time.Now());if err!=nil{t.Fatal(err)}
 checks:=[]struct{cli,web string}{
  {fmt.Sprintf("Export:       %d / %d files (%d%%)",shared.ExportDone,shared.Total,shared.ExportPct),
   fmt.Sprintf("%d / %d files",shared.ExportDone,shared.Total)},
  {fmt.Sprintf("Delivery:     %d / %d files (%d%%)",shared.TransferDone,shared.Total,shared.TransferPct),
   fmt.Sprintf("%d / %d files",shared.TransferDone,shared.Total)},
  {fmt.Sprintf("Jobs with errors: %d",shared.ErrorJobs),
   fmt.Sprintf("Jobs with errors: %d",shared.ErrorJobs)},
  {fmt.Sprintf("%.2f MiB/s",shared.Throughput.MiBPerSecond),
   fmt.Sprintf("%.2f",shared.Throughput.MiBPerSecond)},
 }
 for _,check:=range checks{
  if !strings.Contains(cli.String(),check.cli){t.Errorf("missing CLI metric %q:\n%s",check.cli,cli.String())}
  if !strings.Contains(web,check.web){t.Errorf("missing web metric %q",check.web)}
 }
 for _,stage:=range shared.Stages{
  if !strings.Contains(cli.String(),stage.Name)||!strings.Contains(web,stage.Name){
   t.Errorf("stage %q not shown in both views",stage.Name)
  }
 }
 for _,disk:=range shared.Disks{
  if !strings.Contains(cli.String(),disk.Name)||!strings.Contains(web,disk.Name){
   t.Errorf("disk panel %q not shown in both views",disk.Name)
  }
 }
}

func TestStatusCLIDoesNotNeedMountedNFS(t *testing.T){
 root:=t.TempDir()
 path:=filepath.Join(root,"state.sqlite")
 db,err:=openState(path);if err!=nil{t.Fatal(err)}
 db.Close()
 c:=defaults();c.DB=path;c.Stage=root;c.Protocol="nfs";c.Destination=filepath.Join(root,"unmounted")
 var output bytes.Buffer
 if err=printCLIStatusWithConfig(c,&output);err!=nil{t.Fatal(err)}
 if !strings.Contains(output.String(),"NFS delivery"){t.Fatal("missing NFS disk panel")}
 if !strings.Contains(output.String(),"Unavailable"){t.Fatal("unavailable mount not reported")}
 if _,err=os.Stat(c.Destination);!os.IsNotExist(err){t.Fatalf("status created NFS destination: %v",err)}
}
