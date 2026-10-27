package main

import(
 "os"
 "path/filepath"
 "testing"
)
func TestInventoryPrefersColdOverWarm(t *testing.T){
 root:=t.TempDir()
 db,err:=openState(filepath.Join(root,"state.db"));if err!=nil{t.Fatal(err)};defer db.Close()
 warm:=filepath.Join(root,"main","db","db_10_1_1")
 cold:=filepath.Join(root,"main","colddb","db_10_1_1")
 for _,p:=range []string{warm,cold}{if err=os.MkdirAll(p,0750);err!=nil{t.Fatal(err)}}
 warmJob:=Job{Index:"main",Bucket:"db_10_1_1",Source:warm,Size:100}
 coldJob:=Job{Index:"main",Bucket:"db_10_1_1",Source:cold,Size:100}
 if _,err=ingestDiscovery(db,[]Job{warmJob,coldJob,warmJob});err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 if len(jobs)!=1||jobs[0].Source!=cold{t.Fatalf("expected single cold location %+v",jobs)}
}
