package main

import (
 "context"
 "database/sql"
 "errors"
 "path/filepath"
 "testing"
 "time"
)

// Two independent handles are intentionally used, matching real workers.
// A pending state write must remain on the same job until the lock clears.
func TestTransitionWaitsForConcurrentSQLiteWriter(t *testing.T){
 path:=filepath.Join(t.TempDir(),"state.sqlite")
 keeper,err:=openState(path);if err!=nil{t.Fatal(err)}
 defer keeper.Close()
 j:=Job{Index:"index",Bucket:"db_1_0_1",Source:"source",Size:100}
 if err=addJob(keeper,j);err!=nil{t.Fatal(err)}
 if err=keeper.QueryRow("SELECT id FROM jobs WHERE bucket=?",j.Bucket).Scan(&j.ID);err!=nil{t.Fatal(err)}
 worker,err:=openRuntimeState(path);if err!=nil{t.Fatal(err)}
 defer worker.Close()
 if _,err=worker.Exec("PRAGMA busy_timeout=100");err!=nil{t.Fatal(err)}
 blocker,err:=keeper.Conn(context.Background());if err!=nil{t.Fatal(err)}
 defer blocker.Close()
 if _,err=blocker.ExecContext(context.Background(),"BEGIN IMMEDIATE");err!=nil{t.Fatal(err)}
 released:=false
 defer func(){if !released{blocker.ExecContext(context.Background(),"ROLLBACK")}}()
 ctx,cancel:=context.WithTimeout(context.Background(),8*time.Second)
 defer cancel()
 done:=make(chan error,1)
 go func(){done<-transitionContext(ctx,worker,j.ID,"export_pending","export_running",j)}()
 select{
 case err=<-done:t.Fatalf("transition returned during SQLite lock: %v",err)
 case <-time.After(250*time.Millisecond):
 }
 var stage string
 // WAL permits independent readers during an active writer transaction.
 observer,observerErr:=openRuntimeState(path);if observerErr!=nil{t.Fatal(observerErr)}
 defer observer.Close()
 if err=observer.QueryRow("SELECT stage FROM jobs WHERE id=?",j.ID).Scan(&stage);err!=nil{t.Fatal(err)}
 if stage!="export_pending"{t.Fatalf("premature state update %s",stage)}
 if _,err=blocker.ExecContext(context.Background(),"ROLLBACK");err!=nil{t.Fatal(err)}
 released=true
 if err=blocker.Close();err!=nil{t.Fatal(err)}
 select{
 case err=<-done:if err!=nil{t.Fatalf("transition did not recover: %v",err)}
 case <-ctx.Done():t.Fatalf("timed out waiting for SQLite transition")
 }
 if err=keeper.QueryRow("SELECT stage FROM jobs WHERE id=?",j.ID).Scan(&stage);err!=nil{t.Fatal(err)}
 if stage!="export_running"{t.Fatalf("transition lost: %s",stage)}
}

func TestFailurePersistenceWaitsForLockAndCommits(t *testing.T){
 path:=filepath.Join(t.TempDir(),"state.sqlite")
 keeper,err:=openState(path);if err!=nil{t.Fatal(err)}
 defer keeper.Close()
 j:=Job{Index:"index",Bucket:"db_1_0_1",Source:"source",Size:100,Error:"temporary failure"}
 if err=addJob(keeper,j);err!=nil{t.Fatal(err)}
 if err=keeper.QueryRow("SELECT id FROM jobs WHERE bucket=?",j.Bucket).Scan(&j.ID);err!=nil{t.Fatal(err)}
 if _,err=keeper.Exec("UPDATE jobs SET stage='transfer_running' WHERE id=?",j.ID);err!=nil{t.Fatal(err)}
 worker,err:=openRuntimeState(path);if err!=nil{t.Fatal(err)}
 defer worker.Close()
 if _,err=worker.Exec("PRAGMA busy_timeout=100");err!=nil{t.Fatal(err)}
 blocker,err:=keeper.Conn(context.Background());if err!=nil{t.Fatal(err)}
 defer blocker.Close()
 if _,err=blocker.ExecContext(context.Background(),"BEGIN IMMEDIATE");err!=nil{t.Fatal(err)}
 released:=false
 defer func(){if !released{blocker.ExecContext(context.Background(),"ROLLBACK")}}()
 ctx,cancel:=context.WithTimeout(context.Background(),8*time.Second)
 defer cancel()
 done:=make(chan error,1)
 go func(){done<-recordClassifiedFailureContext(ctx,worker,j.ID,"transfer_running","transfer_pending",j,20,false,false)}()
 select{
 case err=<-done:t.Fatalf("failure persistence returned during lock: %v",err)
 case <-time.After(250*time.Millisecond):
 }
 if _,err=blocker.ExecContext(context.Background(),"ROLLBACK");err!=nil{t.Fatal(err)}
 released=true
 if err=blocker.Close();err!=nil{t.Fatal(err)}
 select{
 case err=<-done:if err!=nil{t.Fatalf("failure state not committed: %v",err)}
 case <-ctx.Done():t.Fatal("retry never committed")
 }
 var stage string;var attempts int;var message string
 if err=keeper.QueryRow("SELECT stage,attempts,error FROM jobs WHERE id=?",j.ID).Scan(&stage,&attempts,&message);err!=nil{t.Fatal(err)}
 if stage!="transfer_pending"||attempts!=1||message!="temporary failure"{
  t.Fatalf("missing durable retry record: stage=%s attempts=%d error=%q",stage,attempts,message)
 }
}

func TestSQLiteBusyRetryHonorsShutdown(t *testing.T){
 ctx,cancel:=context.WithCancel(context.Background())
 calls:=0
 cancel()
 err:=retrySQLiteBusy(ctx,"cancelled",func()error{calls++;return nil})
 if !errors.Is(err,context.Canceled)||calls!=0{t.Fatalf("cancelled operation ran: error=%v calls=%d",err,calls)}
}

func TestNonBusyDatabaseErrorNeverLoops(t *testing.T){
 path:=filepath.Join(t.TempDir(),"state.sqlite")
 db,err:=sql.Open("sqlite",path);if err!=nil{t.Fatal(err)};defer db.Close()
 calls:=0
 err=retrySQLiteBusy(context.Background(),"invalid SQL",func()error{
  calls++
  _,e:=db.Exec("SELECT * FROM nonexistent_table")
  return e
 })
 if err==nil||calls!=1{t.Fatalf("permanent DB error retried: %v calls=%d",err,calls)}
}
