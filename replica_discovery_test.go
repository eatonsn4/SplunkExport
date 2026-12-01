package main

import(
 "context"
 "os"
 "path/filepath"
 "testing"
)

func TestReplicaBucketsExcludedByDefault(t *testing.T){
 root:=t.TempDir()
 for _,name:=range []string{"db_100_10_1_GUID","rb_100_10_1_GUID"}{
  bucket:=filepath.Join(root,"main","colddb",name)
  if err:=os.MkdirAll(bucket,0750);err!=nil{t.Fatal(err)}
  if err:=os.WriteFile(filepath.Join(bucket,"foo"),[]byte("x"),0600);err!=nil{t.Fatal(err)}
 }
 c:=defaults();c.IndexRoot=root
 jobs,err:=discover(context.Background(),c);if err!=nil{t.Fatal(err)}
 if len(jobs)!=1||jobs[0].Bucket!="db_100_10_1_GUID"{t.Fatalf("default must skip replicas: %+v",jobs)}
 c.IncludeReplicas=true
 jobs,err=discover(context.Background(),c);if err!=nil{t.Fatal(err)}
 if len(jobs)!=2{t.Fatalf("explicit replica opt-in should see both copies: %+v",jobs)}
}
func TestReplicaSettingCLIAndINI(t *testing.T){
 c,err:=loadConfig(nil);if err!=nil{t.Fatal(err)}
 if c.IncludeReplicas{t.Fatal("replicas must be disabled by default")}
 c,err=loadConfig([]string{"--include-replicas"});if err!=nil{t.Fatal(err)}
 if !c.IncludeReplicas{t.Fatal("CLI replica opt-in not applied")}
 file:=filepath.Join(t.TempDir(),"export.ini")
 if err:=os.WriteFile(file,[]byte("[main]\ninclude_replicas = true\n"),0600);err!=nil{t.Fatal(err)}
 c,err=loadConfig([]string{"--config",file});if err!=nil{t.Fatal(err)}
 if !c.IncludeReplicas{t.Fatal("INI replica opt-in not applied")}
}
