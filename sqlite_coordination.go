package main

import (
 "context"
 "database/sql"
 "errors"
 "fmt"
 "log"
 "time"

 sqlite "modernc.org/sqlite"
)

var errStatePersistence=errors.New("persistent SQLite state update failed")

// SQLite serializes writers. This helper waits *outside* a failed transaction
// and retries the entire short operation, never holding a lock while sleeping.
// Do not use it around exporttool, network copies, hashing, or other I/O.
func retrySQLiteBusy(ctx context.Context, operation string, fn func()error)error{
 delay:=25*time.Millisecond
 logged:=false
 for {
  if err:=ctx.Err();err!=nil{return err}
  err:=fn()
  if err==nil{return nil}
  if !isSQLiteBusy(err){return err}
  if !logged{log.Printf("sqlite busy operation=%s; waiting for lock and retrying",operation);logged=true}
  select{
  case <-ctx.Done():return ctx.Err()
  case <-time.After(delay):
  }
  if delay<time.Second{delay*=2;if delay>time.Second{delay=time.Second}}
 }
}

func isSQLiteBusy(err error)bool{
 var se *sqlite.Error
 if errors.As(err,&se){
  code:=se.Code()&0xff
  return code==5||code==6 // SQLITE_BUSY or SQLITE_LOCKED, including extended codes
 }
 return false
}

// A worker's main DB handle owns no transaction while calling an external
// command, copying an artifact, or waiting. Startup alone handles schema/WAL.
func openRuntimeState(path string)(*sql.DB,error){
 db,err:=sql.Open("sqlite",path);if err!=nil{return nil,err}
 db.SetMaxOpenConns(1)
 if _,err=db.Exec("PRAGMA busy_timeout=5000");err!=nil{db.Close();return nil,fmt.Errorf("configure SQLite busy timeout: %w",err)}
 return db,nil
}

// Only use for DB state persistence errors. Callers should stop a worker on a
// non-BUSY failure rather than start a new bucket with unresolved state.
func persistenceError(operation string,err error)error{
 return fmt.Errorf("%w (%s): %w",errStatePersistence,operation,err)
}
