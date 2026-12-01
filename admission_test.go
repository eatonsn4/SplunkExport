package main

import (
 "path/filepath"
 "sync"
 "sync/atomic"
 "testing"
)

func TestSmallerJobAdmittedBeforeOversized(t *testing.T){
 jobs:=[]Job{{ID:1,Size:50_000_000_000},{ID:2,Size:6_000_000_000}}
 selected,ok:=selectFittingCandidate(jobs,[]int64{12_000_000_000},82_000_000_000,3,2.25,0)
 if !ok||selected.ID!=2{t.Fatalf("expected smaller job, got %+v, admitted=%v",selected,ok)}
 selected,ok=selectFittingCandidate(jobs,nil,1,3,2.25,0)
 if ok{t.Fatalf("unexpected admission %+v",selected)}
}

func TestConcurrentSQLiteClaimOnlyOnce(t *testing.T){
 db,e:=openState(filepath.Join(t.TempDir(),"state.sqlite"));if e!=nil{t.Fatal(e)};defer db.Close()
 if e=addJob(db,Job{Index:"idx",Bucket:"db_1_0_1",Source:"source",Size:12});e!=nil{t.Fatal(e)}
 jobs,e:=allJobs(db);if e!=nil||len(jobs)!=1{t.Fatalf("jobs %v: %v",jobs,e)}
 var successes atomic.Int32
 var wg sync.WaitGroup
 for n:=0;n<24;n++{
  wg.Add(1)
  go func(){
   defer wg.Done()
   if transition(db,jobs[0].ID,"export_pending","export_running",jobs[0])==nil {successes.Add(1)}
  }()
 }
 wg.Wait()
 if successes.Load()!=1{t.Fatalf("duplicate claims: %d",successes.Load())}
}

func TestOversizedJobRemainsPending(t *testing.T){
 db,e:=openState(filepath.Join(t.TempDir(),"state.sqlite"));if e!=nil{t.Fatal(e)};defer db.Close()
 if e=addJob(db,Job{Index:"idx",Bucket:"oversized",Source:"oversized",Size:100_000_000_000});e!=nil{t.Fatal(e)}
 jobs,e:=allJobs(db);if e!=nil{t.Fatal(e)}
 _,ok:=selectFittingCandidate(jobs,nil,10_000_000_000,2,2.25,0)
 if ok{t.Fatal("oversized job admitted")}
 again,e:=allJobs(db);if e!=nil{t.Fatal(e)}
 if again[0].Stage!="export_pending"||again[0].Attempts!=0{
  t.Fatalf("oversized job incorrectly failed: %+v",again[0])
 }
}
