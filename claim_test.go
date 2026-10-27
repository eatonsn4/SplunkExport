package main

import(
 "context"
 "path/filepath"
 "sync"
 "sync/atomic"
 "testing"
 "time"
)
func TestAtomicClaimsRespectWorkerCap(t *testing.T){
 dir:=t.TempDir()
 db,err:=openState(filepath.Join(dir,"state.db"));if err!=nil{t.Fatal(err)};defer db.Close()
 for i:=0;i<12;i++{
  j:=Job{Index:"test",Bucket:string(rune('a'+i)),Source:string(rune('a'+i)),Size:1}
  if err=addJob(db,j);err!=nil{t.Fatal(err)}
 }
 c:=defaults();c.Stage=dir;c.ExportWorkers=3;c.MinFreeGB=0
 var wg sync.WaitGroup
 var admitted atomic.Int32
 for i:=0;i<12;i++{
  wg.Add(1);go func(){
   defer wg.Done()
   workerDB,e:=openState(filepath.Join(dir,"state.db"));if e!=nil{t.Error(e);return};defer workerDB.Close()
   ctx,cancel:=context.WithTimeout(context.Background(),15*time.Second);defer cancel()
   _,ok,e:=claimAdmissible(ctx,workerDB,c,"export",map[int64]time.Time{})
   if e!=nil{t.Error(e);return}
   if ok{admitted.Add(1)}
  }()
 }
 wg.Wait()
 if admitted.Load()!=3{t.Fatalf("expected 3 active claims, got %d",admitted.Load())}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 running:=0;for _,j:=range jobs{if j.Stage=="export_running"{running++}}
 if running!=3{t.Fatalf("database has %d active jobs",running)}
}
