package main

import (
 "context"
 "errors"
 "fmt"
 "os"
 "path/filepath"
 "testing"
)

func TestLocalTransferNeverMarksConflictingFinalDone(t *testing.T){
 root:=t.TempDir()
 c:=defaults()
 c.Protocol="local"
 c.VerificationMode="sha256"
 c.Destination=filepath.Join(root,"output")
 c.Stage=filepath.Join(root,"stage")
 c.DB=filepath.Join(root,"jobs.sqlite")
 if err:=os.MkdirAll(c.Destination,0750);err!=nil{t.Fatal(err)}
 if err:=os.MkdirAll(c.Stage,0750);err!=nil{t.Fatal(err)}
 db,err:=openState(c.DB);if err!=nil{t.Fatal(err)};defer db.Close()
 source:=filepath.Join(c.Stage,"staged.csv")
 if err=os.WriteFile(source,[]byte("header\nreal source content\n"),0600);err!=nil{t.Fatal(err)}
 j:=Job{Index:"index",Bucket:"db_10_1_1",Source:"original",Size:100,CSV:source}
 if err=addJob(db,j);err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 j=jobs[0];j.CSV=source
 if err=transition(db,j.ID,"export_pending","transfer_pending",j);err!=nil{t.Fatal(err)}
 if err=transition(db,j.ID,"transfer_pending","transfer_running",j);err!=nil{t.Fatal(err)}
 target:=filepath.Join(c.Destination,relativeFile("indexer",j,false))
 if err=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
 if err=os.WriteFile(target,[]byte("header\nCORRUPT FILE\n"),0600);err!=nil{t.Fatal(err)}
 if err=doTransfer(context.Background(),c,j,"indexer");err==nil{t.Fatal("conflicting destination accepted")}
 jobs,err=allJobs(db);if err!=nil{t.Fatal(err)}
 if jobs[0].Stage!="transfer_running"{t.Fatalf("bad transition after checksum conflict: %s",jobs[0].Stage)}
 if err=os.Remove(target);err!=nil{t.Fatal(err)}
 // Interrupted run may have already fully published its final artifact but
 // crashed before its SQLite transaction. A matching final is reconciled.
 if err=os.WriteFile(target,[]byte("header\nreal source content\n"),0600);err!=nil{t.Fatal(err)}
 if err=doTransfer(context.Background(),c,j,"indexer");err!=nil{t.Fatal(err)}
 jobs,err=allJobs(db);if err!=nil{t.Fatal(err)}
 if jobs[0].Stage!="done"{t.Fatalf("matching destination not reconciled: %s",jobs[0].Stage)}
 var digest string;var bytes int64
 if err=db.QueryRow("SELECT sha256,bytes FROM delivery_integrity WHERE job_id=?",j.ID).Scan(&digest,&bytes);err!=nil{t.Fatal(err)}
 expected,err:=hashFile(source);if err!=nil{t.Fatal(err)}
 st,err:=os.Stat(source);if err!=nil{t.Fatal(err)}
 if digest!=fmt.Sprintf("%x",expected)||bytes!=st.Size(){t.Fatalf("integrity audit mismatch: %s %d",digest,bytes)}
 if _,err=os.Stat(target);err!=nil{t.Fatal(err)}
 if _,err=os.Stat(target+".part");!errors.Is(err,os.ErrNotExist){t.Fatalf("unneeded partial: %v",err)}
}

func TestFreshTransferNeverReconcilesOldFinal(t *testing.T){
 root:=t.TempDir();c:=defaults()
 c.Protocol="local";c.Fresh=true;c.Destination=filepath.Join(root,"dst");c.DB=filepath.Join(root,"db.sqlite")
 if err:=os.MkdirAll(c.Destination,0750);err!=nil{t.Fatal(err)}
 db,err:=openState(c.DB);if err!=nil{t.Fatal(err)};defer db.Close()
 src:=filepath.Join(root,"csv")
 if err=os.WriteFile(src,[]byte("content"),0600);err!=nil{t.Fatal(err)}
 j:=Job{Index:"idx",Bucket:"bucket",Source:"src",Size:10,CSV:src}
 if err=addJob(db,j);err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)};j=jobs[0];j.CSV=src
 if err=transition(db,j.ID,"export_pending","transfer_running",j);err!=nil{t.Fatal(err)}
 target:=filepath.Join(c.Destination,relativeFile("host",j,false))
 if err=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
 if err=os.WriteFile(target,[]byte("content"),0600);err!=nil{t.Fatal(err)}
 if err=doTransfer(context.Background(),c,j,"host");err==nil{t.Fatal("fresh run incorrectly reconciled old destination")}
}

func TestSizeModeReconcilesPublishedDestinationByByteCount(t *testing.T){
 root:=t.TempDir()
 c:=defaults()
 c.Protocol="local"
 c.VerificationMode="size"
 c.Destination=filepath.Join(root,"output")
 c.Stage=filepath.Join(root,"stage")
 c.DB=filepath.Join(root,"jobs.sqlite")
 if err:=os.MkdirAll(c.Stage,0750);err!=nil{t.Fatal(err)}
 db,err:=openState(c.DB);if err!=nil{t.Fatal(err)}
 defer db.Close()
 source:=filepath.Join(c.Stage,"staged.csv")
 if err=os.WriteFile(source,[]byte("original source"),0600);err!=nil{t.Fatal(err)}
 j:=Job{Index:"idx",Bucket:"bucket",Source:"original",Size:15,CSV:source}
 if err=addJob(db,j);err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 j=jobs[0];j.CSV=source
 if err=transition(db,j.ID,"export_pending","transfer_running",j);err!=nil{t.Fatal(err)}
 target:=filepath.Join(c.Destination,relativeFile("host",j,false))
 if err=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
 // Size mode intentionally accepts different contents of the same byte length.
 if err=os.WriteFile(target,[]byte("another content"),0600);err!=nil{t.Fatal(err)}
 if err=doTransfer(context.Background(),c,j,"host");err!=nil{t.Fatal(err)}
 jobs,err=allJobs(db);if err!=nil{t.Fatal(err)}
 if jobs[0].Stage!="done"{t.Fatalf("reconciled stage=%s",jobs[0].Stage)}
 var digest,mode string
 var n int64
 if err=db.QueryRow("SELECT sha256,verification_mode,bytes FROM delivery_integrity WHERE job_id=?",j.ID).Scan(&digest,&mode,&n);err!=nil{t.Fatal(err)}
 if digest!=""||mode!="size"||n!=int64(len("original source")){t.Fatalf("wrong size recovery proof: %q %q %d",digest,mode,n)}
 if _,err=os.Stat(source);err!=nil{t.Fatalf("staged source was removed: %v",err)}
}

func TestSizeModeRejectsPublishedDestinationWithWrongByteCount(t *testing.T){
 root:=t.TempDir()
 c:=defaults()
 c.Protocol="local"
 c.VerificationMode="size"
 c.Destination=filepath.Join(root,"output")
 c.DB=filepath.Join(root,"jobs.sqlite")
 db,err:=openState(c.DB);if err!=nil{t.Fatal(err)}
 defer db.Close()
 source:=filepath.Join(root,"staged.csv")
 if err=os.WriteFile(source,[]byte("source data"),0600);err!=nil{t.Fatal(err)}
 j:=Job{Index:"idx",Bucket:"bucket",Source:"original",Size:11,CSV:source}
 if err=addJob(db,j);err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 j=jobs[0];j.CSV=source
 if err=transition(db,j.ID,"export_pending","transfer_running",j);err!=nil{t.Fatal(err)}
 target:=filepath.Join(c.Destination,relativeFile("host",j,false))
 if err=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
 if err=os.WriteFile(target,[]byte("short"),0600);err!=nil{t.Fatal(err)}
 if err=doTransfer(context.Background(),c,j,"host");err==nil{t.Fatal("wrong-size published final accepted")}
 jobs,err=allJobs(db);if err!=nil{t.Fatal(err)}
 if jobs[0].Stage=="done"{t.Fatal("wrong-size delivery marked done")}
}
