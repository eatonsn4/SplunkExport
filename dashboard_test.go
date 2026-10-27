package main

import (
 "net/http"
 "net/http/httptest"
 "path/filepath"
 "strings"
 "testing"
)

func TestDashboardShowsPersistedDiskWait(t *testing.T){
 db,err:=openState(filepath.Join(t.TempDir(),"jobs.sqlite"));if err!=nil{t.Fatal(err)};defer db.Close()
 if err=addJob(db,Job{Index:"main",Bucket:"db_12_1_2",Source:"bucket",Size:100});err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 if err=markDiskWait(db,jobs[0].ID,"export",12,225);err!=nil{t.Fatal(err)}
 c:=defaults();c.Stage=t.TempDir();c.Destination=t.TempDir();c.MinFreeGB=0
 handler:=dashboardHandler(db,c)
 req:=httptest.NewRequest("GET","/?sort=bucket&dir=asc",nil)
 result:=httptest.NewRecorder()
 handler.ServeHTTP(result,req)
 if result.Code!=http.StatusOK{t.Fatalf("status: %d; body: %s",result.Code,result.Body.String())}
 body:=result.Body.String()
 for _,v:=range []string{"db_12_1_2","Waiting: free 12 B; required 225 B","Local delivery"}{
  if !strings.Contains(body,v){t.Fatalf("missing %q from dashboard",v)}
 }
 if result.Header().Get("Content-Security-Policy")==""{t.Fatal("missing CSP")}
 req=httptest.NewRequest("POST","/",nil)
 result=httptest.NewRecorder()
 handler.ServeHTTP(result,req)
 if result.Code!=http.StatusMethodNotAllowed{t.Fatalf("POST status: %d",result.Code)}
}
