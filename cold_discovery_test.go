package main

import (
 "context"
 "os"
 "path/filepath"
 "testing"
)

func TestColdOnlyDefaultAndWarmOptIn(t *testing.T){
 root:=t.TempDir()
 warm:=filepath.Join(root,"main","db","db_10_1_1")
 cold:=filepath.Join(root,"main","colddb","db_20_11_1")
 for _,p:=range []string{warm,cold}{
  if err:=os.MkdirAll(p,0750);err!=nil{t.Fatal(err)}
  if err:=os.WriteFile(filepath.Join(p,"rawdata"),[]byte("test"),0600);err!=nil{t.Fatal(err)}
 }
 c:=defaults();c.IndexRoot=root
 jobs,err:=discover(context.Background(),c);if err!=nil{t.Fatal(err)}
 if len(jobs)!=1||jobs[0].Bucket!="db_20_11_1"{t.Fatalf("default must only find cold: %+v",jobs)}
 c.IncludeWarm=true
 jobs,err=discover(context.Background(),c);if err!=nil{t.Fatal(err)}
 if len(jobs)!=2{t.Fatalf("warm opt-in should find both buckets: %+v",jobs)}
}
