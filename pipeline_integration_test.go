//go:build !windows

package main

import (
 "context"
 "os"
 "path/filepath"
 "testing"
)

func TestLocalPipelineAndRecovery(t *testing.T) {
 dir:=t.TempDir()
 bucket:=filepath.Join(dir,"db_100_50_1")
 if err:=os.MkdirAll(bucket,0700);err!=nil{t.Fatal(err)}
 tool:=filepath.Join(dir,"mock-exporttool")
 script:="#!/bin/sh\n# arguments: source output -csv\nprintf 'time,event\\n1,hello\\n' > \"$2\"\n"
 if err:=os.WriteFile(tool,[]byte(script),0700);err!=nil{t.Fatal(err)}
 config:=defaults()
 config.Stage=filepath.Join(dir,"stage")
 config.Destination=filepath.Join(dir,"dest")
 config.DB=filepath.Join(dir,"state.db")
 config.ExportTool=tool
 config.Gzip=true
 if err:=os.MkdirAll(config.Stage,0700);err!=nil{t.Fatal(err)}
 db,err:=openState(config.DB);if err!=nil{t.Fatal(err)}
 j:=Job{Index:"main",Bucket:filepath.Base(bucket),Source:bucket,Size:100}
 if err=addJob(db,j);err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil||len(jobs)!=1{t.Fatalf("jobs %v, %v",jobs,err)}
 job:=jobs[0]
 if err=transition(db,job.ID,"export_pending","export_running",job);err!=nil{t.Fatal(err)}
 if err=doExport(context.Background(),config,job,"testindexer");err!=nil{t.Fatal(err)}
 jobs,_=allJobs(db);job=jobs[0]
 if job.Stage!="gzip_pending"||job.BytesCSV==0{t.Fatalf("export state %+v",job)}
 // Simulate an interrupted worker before completing gzip.
 if err=transition(db,job.ID,"gzip_pending","gzip_running",job);err!=nil{t.Fatal(err)}
 if err=resetRunning(db);err!=nil{t.Fatal(err)}
 jobs,_=allJobs(db);job=jobs[0]
 if job.Stage!="gzip_pending"{t.Fatalf("recovery stage %s",job.Stage)}
 if err=transition(db,job.ID,"gzip_pending","gzip_running",job);err!=nil{t.Fatal(err)}
 if err=doGzip(context.Background(),config,job,"testindexer");err!=nil{t.Fatal(err)}
 jobs,_=allJobs(db);job=jobs[0]
 if job.Stage!="transfer_pending"{t.Fatalf("gzip stage %s",job.Stage)}
 if err=transition(db,job.ID,"transfer_pending","transfer_running",job);err!=nil{t.Fatal(err)}
 if err=doTransfer(context.Background(),config,job,"testindexer");err!=nil{t.Fatal(err)}
 jobs,_=allJobs(db)
 if jobs[0].Stage!="done"{t.Fatalf("final stage %s",jobs[0].Stage)}
 target:=filepath.Join(config.Destination,relativeFile("testindexer",job,true))
 if err=verifyGzip(target);err!=nil{t.Fatalf("delivered gzip invalid: %v",err)}
 if _,err=os.Stat(job.CSV);!os.IsNotExist(err){t.Fatalf("CSV not cleaned after gzip: %v",err)}
 if err=db.Close();err!=nil{t.Fatal(err)}
}
