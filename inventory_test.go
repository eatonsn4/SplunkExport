package main

import (
 "path/filepath"
 "testing"
)
func TestNewBucketInventoryDoesNotResetExistingJobs(t *testing.T){
 db,err:=openState(filepath.Join(t.TempDir(),"jobs.db"));if err!=nil{t.Fatal(err)};defer db.Close()
 first:=Job{Index:"main",Bucket:"db_10_1_1",Source:"old",Size:100}
 count,err:=ingestDiscovery(db,[]Job{first});if err!=nil||count!=1{t.Fatalf("first %d %v",count,err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 if err=transition(db,jobs[0].ID,"export_pending","done",jobs[0]);err!=nil{t.Fatal(err)}
 second:=Job{Index:"main",Bucket:"db_20_11_1",Source:"new",Size:200}
 count,err=ingestDiscovery(db,[]Job{first,second});if err!=nil||count!=1{t.Fatalf("second %d %v",count,err)}
 count,err=ingestDiscovery(db,[]Job{first,second});if err!=nil||count!=0{t.Fatalf("duplicate scan %d %v",count,err)}
 moved:=Job{Index:"main",Bucket:first.Bucket,Source:"colddb/"+first.Bucket,Size:100}
 count,err=ingestDiscovery(db,[]Job{moved})
 if err!=nil||count!=0{t.Fatalf("warm/cold duplicate %d %v",count,err)}
 jobs,err=allJobs(db);if err!=nil{t.Fatal(err)}
 if jobs[0].Stage!="done"||jobs[0].Source!="old"{t.Fatalf("completed bucket changed: %+v",jobs[0])}
 if len(jobs)!=2||jobs[0].Stage!="done"||jobs[1].Stage!="export_pending"{t.Fatalf("inventory states: %+v",jobs)}
}
