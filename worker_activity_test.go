package main

import (
 "bytes"
 "net/http"
 "net/http/httptest"
 "path/filepath"
 "strings"
 "testing"
 "time"
)

func TestWorkerActivityAndCLIDashboardParity(t *testing.T){
 root:=t.TempDir()
 c:=defaults()
 c.DB=filepath.Join(root,"state.sqlite")
 c.Stage=root;c.Destination=root;c.ExportWorkers=2;c.TransferWorkers=1;c.DiscoverySeconds=0
 db,err:=openState(c.DB);if err!=nil{t.Fatal(err)}
 defer db.Close()
 runID,err:=beginWorkerRuntime(db);if err!=nil{t.Fatal(err)}
 if err=workerState(db,runID,"export-01","export","running","db_100_10_1",time.Now().Add(-5*time.Second).UnixNano());err!=nil{t.Fatal(err)}
 if err=workerState(db,runID,"export-02","export","idle","",0);err!=nil{t.Fatal(err)}
 if err=workerState(db,runID,"transfer-01","transfer","idle","",0);err!=nil{t.Fatal(err)}
 d,err:=collectStatus(db,c,time.Now());if err!=nil{t.Fatal(err)}
 if !d.WorkerOnline{t.Fatal("active runtime marked offline")}
 if len(d.Workers)!=3||len(d.WorkerSummary)!=2{t.Fatalf("unexpected workers %+v, summary %+v",d.Workers,d.WorkerSummary)}
 if d.WorkerSummary[0].Configured!=2||d.WorkerSummary[0].Running!=1||d.WorkerSummary[0].Idle!=1{t.Fatalf("unexpected export summary %+v",d.WorkerSummary[0])}
 if d.Workers[0].Bucket!="db_100_10_1"||d.Workers[0].RunningSeconds<4{t.Fatalf("missing active bucket and elapsed time: %+v",d.Workers[0])}
 var cli bytes.Buffer
 if err=printCLIStatusWithConfig(c,&cli);err!=nil{t.Fatal(err)}
 for _,expected:=range []string{"export-01","db_100_10_1","configured=2 running=1 idle=1","transfer-01"}{
  if !strings.Contains(cli.String(),expected){t.Fatalf("CLI missing %q: %s",expected,cli.String())}
 }
 web:=httptest.NewRecorder()
 dashboardHandler(db,c).ServeHTTP(web,httptest.NewRequest(http.MethodGet,"/",nil))
 if web.Code!=http.StatusOK{t.Fatalf("HTTP status %d",web.Code)}
 for _,expected:=range []string{"export-01","db_100_10_1","transfer-01","Worker activity"}{
  if !strings.Contains(web.Body.String(),expected){t.Fatalf("web missing %q",expected)}
 }
 if err=unregisterWorker(db,runID,"export-01");err!=nil{t.Fatal(err)}
 endWorkerRuntime(db,runID)
 after,err:=collectStatus(db,c,time.Now());if err!=nil{t.Fatal(err)}
 if after.WorkerOnline||after.Workers[0].Status!="offline"||after.WorkerSummary[0].Running!=0{t.Fatalf("stale worker shown active: %+v",after.Workers)}
}

func TestWorkerHeartbeatExpiry(t *testing.T){
 root:=t.TempDir()
 c:=defaults();c.DB=filepath.Join(root,"state.sqlite");c.Stage=root;c.Destination=root
 db,err:=openState(c.DB);if err!=nil{t.Fatal(err)};defer db.Close()
 id,err:=beginWorkerRuntime(db);if err!=nil{t.Fatal(err)}
 if err=workerState(db,id,"export-01","export","running","db_old",time.Now().Add(-time.Minute).UnixNano());err!=nil{t.Fatal(err)}
 if _,err=db.Exec("UPDATE worker_runtime SET heartbeat_unix_ns=? WHERE id=1",time.Now().Add(-20*time.Second).UnixNano());err!=nil{t.Fatal(err)}
 workers,_,online,err:=collectWorkerMetrics(db,c,time.Now());if err!=nil{t.Fatal(err)}
 if online||workers[0].Status!="offline"||workers[0].Bucket!=""{t.Fatalf("expired heartbeat incorrectly reported active: %+v",workers[0])}
}
