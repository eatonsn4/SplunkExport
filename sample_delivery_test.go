//go:build !windows

package main

import (
 "context"
 "os"
 "path/filepath"
 "strings"
 "testing"
)

func TestSampleEndToEndCopyDoesNotModifySQLite(t *testing.T){
 root:=t.TempDir()
 bucket:=filepath.Join(root,"indexes","main","colddb","db_100_10_1")
 if err:=os.MkdirAll(filepath.Join(bucket,"rawdata"),0700);err!=nil{t.Fatal(err)}
 if err:=os.WriteFile(filepath.Join(bucket,"rawdata","journal.zst"),[]byte("fixture"),0600);err!=nil{t.Fatal(err)}
 script:=filepath.Join(root,"mock-exporttool")
 if err:=os.WriteFile(script,[]byte("#!/bin/sh\nprintf '_time,_raw\\n1,hello\\n2,world\\n' > \"$2\"\n"),0700);err!=nil{t.Fatal(err)}
 c:=defaults()
 c.Stage=filepath.Join(root,"stage")
 c.DB=filepath.Join(root,"must-not-be-created.sqlite")
 c.Destination=filepath.Join(root,"destination")
 c.Protocol="local"
 c.ExportTool=script
 c.IndexRoot=filepath.Join(root,"indexes")
 c.MinFreeGB=0
 for _,p:=range []string{c.Stage,c.Destination}{if err:=os.MkdirAll(p,0700);err!=nil{t.Fatal(err)}}
 jobs,err:=discover(context.Background(),c);if err!=nil{t.Fatal(err)}
 if len(jobs)!=1{t.Fatalf("expected one candidate, got %d",len(jobs))}
 if err=runSample(context.Background(),c,jobs);err!=nil{t.Fatal(err)}
 validation:=filepath.Join(c.Destination,"_validation")
 seen:=0
 err=filepath.WalkDir(validation,func(path string,d os.DirEntry,walkErr error)error{
  if walkErr!=nil{return walkErr}
  if !d.IsDir()&&strings.HasSuffix(path,".csv"){
   seen++
   b,e:=os.ReadFile(path);if e!=nil{return e}
   if string(b)!="_time,_raw\n1,hello\n2,world\n"{t.Fatalf("unexpected delivered sample: %s",b)}
  }
  return nil
 })
 if err!=nil{t.Fatal(err)}
 if seen!=1{t.Fatalf("expected one delivered sample, got %d",seen)}
 if _,err=os.Stat(c.DB);!os.IsNotExist(err){t.Fatalf("sample touched migration DB: %v",err)}
}

func TestSampleLocalOnlyDoesNotDeliver(t *testing.T){
 root:=t.TempDir()
 bucket:=filepath.Join(root,"indexes","main","colddb","db_100_10_1")
 if err:=os.MkdirAll(filepath.Join(bucket,"rawdata"),0700);err!=nil{t.Fatal(err)}
 if err:=os.WriteFile(filepath.Join(bucket,"rawdata","journal.gz"),[]byte("fixture"),0600);err!=nil{t.Fatal(err)}
 script:=filepath.Join(root,"mock-exporttool")
 if err:=os.WriteFile(script,[]byte("#!/bin/sh\nprintf '_time,_raw\\n1,hello\\n' > \"$2\"\n"),0700);err!=nil{t.Fatal(err)}
 c:=defaults();c.Stage=filepath.Join(root,"stage");c.Destination=filepath.Join(root,"destination")
 c.IndexRoot=filepath.Join(root,"indexes");c.MinFreeGB=0;c.ExportTool=script;c.SampleLocalOnly=true
 if err:=os.MkdirAll(c.Stage,0700);err!=nil{t.Fatal(err)}
 jobs,err:=discover(context.Background(),c);if err!=nil{t.Fatal(err)}
 if err=runSample(context.Background(),c,jobs);err!=nil{t.Fatal(err)}
 if _,err=os.Stat(c.Destination);!os.IsNotExist(err){t.Fatalf("local-only sample unexpectedly created destination: %v",err)}
 c2,err:=loadConfig([]string{"--sample-local-only"});if err!=nil{t.Fatal(err)}
 if !c2.Sample||!c2.SampleLocalOnly{t.Fatalf("local-only flag should imply sample: %+v",c2)}
}
