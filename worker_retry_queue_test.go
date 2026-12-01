package main

import (
 "context"
 "errors"
 "path/filepath"
 "testing"
 "time"
)

// A failed bucket's backoff is per JOB, not per WORKER. An eligible bucket
// must start immediately even if retry_seconds is set to a full minute.
func TestExportWorkerImmediatelyClaimsNextBucketAfterFailure(t *testing.T){
 root:=t.TempDir()
 c:=defaults()
 c.DB=filepath.Join(root,"state.sqlite")
 c.Stage=root
 c.Destination=root
 c.Protocol="local"
 c.ExportWorkers=1
 c.MinFreeGB=0
 c.Multiplier=1
 c.RetrySeconds=60
 c.DiscoverySeconds=0
 db,err:=openState(c.DB);if err!=nil{t.Fatal(err)}
 for _,bucket:=range []string{"db_first","db_second"}{
  if err=addJob(db,Job{Index:"idx",Bucket:bucket,Source:"/mock/"+bucket,Size:1});err!=nil{t.Fatal(err)}
 }
 db.Close()
 ctx,cancel:=context.WithCancel(context.Background())
 defer cancel()
 startedSecond:=make(chan struct{},1)
 finished:=make(chan struct{})
 go func(){
  defer close(finished)
  workLoop(ctx,c,"export","host",func(ctx context.Context,c Config,j Job,host string)error{
   if j.Bucket=="db_first"{return errors.New("temporary export failure")}
   if j.Bucket=="db_second"{
    startedSecond<-struct{}{}
    cancel()
    return nil
   }
   return errors.New("unexpected job")
  })
 }()
 select{
 case <-startedSecond:
 case <-time.After(5*time.Second):
  cancel()
  t.Fatal("worker slept after failed job instead of immediately claiming next bucket")
 }
 select{
 case <-finished:
 case <-time.After(5*time.Second):t.Fatal("worker did not stop after context cancellation")
 }
 check,err:=openRuntimeState(c.DB);if err!=nil{t.Fatal(err)}
 defer check.Close()
 var stage string;var attempts int
 if err=check.QueryRow("SELECT stage,attempts FROM jobs WHERE bucket='db_first'").Scan(&stage,&attempts);err!=nil{t.Fatal(err)}
 if stage!="export_pending"||attempts!=1{t.Fatalf("first job retry not persisted before starting second: stage=%q attempts=%d",stage,attempts)}
 var retryDeadline int64
 if err=check.QueryRow("SELECT next_attempt_unix FROM retry_schedule WHERE job_id=(SELECT id FROM jobs WHERE bucket='db_first')").Scan(&retryDeadline);err!=nil{t.Fatal(err)}
 if retryDeadline<=time.Now().Unix(){t.Fatalf("retry deadline not saved: %d",retryDeadline)}
}
