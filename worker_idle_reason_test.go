package main

import(
 "bytes"
 "database/sql"
 "net/http"
 "net/http/httptest"
 "path/filepath"
 "strings"
 "testing"
 "time"
)

func TestWorkerIdleReasonClassification(t *testing.T){
 db,err:=openState(filepath.Join(t.TempDir(),"state.db"));if err!=nil{t.Fatal(err)}
 defer db.Close()
 c:=defaults();c.DiscoverySeconds=0
 now:=time.Now()
 check:=func(stage,want string){
  t.Helper()
  got,e:=idleStageReason(db,c,stage,now);if e!=nil{t.Fatal(e)}
  if got!=want{t.Fatalf("%s: got %q, want %q",stage,got,want)}
 }
 check("export","No jobs pending")
 _,err=db.Exec("INSERT INTO jobs(idx,bucket,source,stage) VALUES('i','b1','s1','export_pending')");if err!=nil{t.Fatal(err)}
 check("transfer","Waiting for upstream stage")
 check("export","Waiting for scheduler")
 _,err=db.Exec("INSERT INTO retry_schedule(job_id,next_attempt_unix) VALUES(1,?)",now.Add(time.Minute).Unix());if err!=nil{t.Fatal(err)}
 got,err:=idleStageReason(db,c,"export",now);if err!=nil{t.Fatal(err)}
 if !strings.HasPrefix(got,"Retry backoff until "){t.Fatalf("retry reason: %q",got)}
 _,err=db.Exec("DELETE FROM retry_schedule");if err!=nil{t.Fatal(err)}
 _,err=db.Exec("INSERT INTO disk_waits(job_id,stage,free_bytes,required_bytes,updated_at) VALUES(1,'export',10,100,CURRENT_TIMESTAMP)");if err!=nil{t.Fatal(err)}
 check("export","Disk too full to start")
}

func TestWorkerIdleReasonCliWebParity(t *testing.T){
 root:=t.TempDir();c:=defaults();c.DB=filepath.Join(root,"state.db");c.Stage=root;c.Destination=root
 db,err:=openState(c.DB);if err!=nil{t.Fatal(err)};defer db.Close()
 runID,err:=beginWorkerRuntime(db);if err!=nil{t.Fatal(err)}
 reason:="Disk too full to start"
 if err=workerState(db,runID,"export-01","export","idle","",0,reason);err!=nil{t.Fatal(err)}
 var output bytes.Buffer
 if err=printCLIStatusWithConfig(c,&output);err!=nil{t.Fatal(err)}
 if !strings.Contains(output.String(),reason){t.Fatalf("missing CLI reason: %s",output.String())}
 rr:=httptest.NewRecorder();dashboardHandler(db,c).ServeHTTP(rr,httptest.NewRequest(http.MethodGet,"/",nil))
 if rr.Code!=200||!strings.Contains(rr.Body.String(),reason){t.Fatalf("missing web reason: status=%d",rr.Code)}
}

func TestLegacyWorkerTableReasonMigration(t *testing.T){
 path:=filepath.Join(t.TempDir(),"legacy.db")
 db,err:=sql.Open("sqlite",path);if err!=nil{t.Fatal(err)}
 _,err=db.Exec(`CREATE TABLE worker_activity(run_id TEXT NOT NULL, worker_id TEXT NOT NULL,stage TEXT NOT NULL,status TEXT NOT NULL,bucket TEXT NOT NULL DEFAULT '',started_unix_ns INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(run_id,worker_id))`)
 if err!=nil{t.Fatal(err)}
 _,err=db.Exec("INSERT INTO worker_activity(run_id,worker_id,stage,status) VALUES('legacy','export-01','export','idle')");if err!=nil{t.Fatal(err)}
 db.Close()
 migrated,err:=openState(path);if err!=nil{t.Fatal(err)};defer migrated.Close()
 if err=workerState(migrated,"legacy","export-01","export","idle","",0,"No jobs pending");err!=nil{t.Fatal(err)}
 var reason string
 if err=migrated.QueryRow("SELECT reason FROM worker_activity WHERE run_id='legacy'").Scan(&reason);err!=nil{t.Fatal(err)}
 if reason!="No jobs pending"{t.Fatalf("incorrect migrated reason: %q",reason)}
}
