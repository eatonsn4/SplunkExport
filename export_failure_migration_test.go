package main

import(
 "database/sql"
 "path/filepath"
 "testing"
)

func TestLegacyNoEventsErrorBackfilledAsOneKnownOccurrence(t *testing.T){
 path:=filepath.Join(t.TempDir(),"legacy-noevents.db")
 raw,err:=sql.Open("sqlite",path);if err!=nil{t.Fatal(err)}
 _,err=raw.Exec(`CREATE TABLE jobs(id INTEGER PRIMARY KEY,idx TEXT,bucket TEXT,source TEXT UNIQUE,source_size INTEGER,stage TEXT DEFAULT 'export_pending',csv TEXT DEFAULT '',final TEXT DEFAULT '',csv_bytes INTEGER DEFAULT 0,final_bytes INTEGER DEFAULT 0,attempts INTEGER DEFAULT 0,error TEXT DEFAULT '')`)
 if err!=nil{t.Fatal(err)}
 _,err=raw.Exec("INSERT INTO jobs(idx,bucket,source,stage,attempts,error) VALUES('i','rb_1','p','export_pending',4,'exporttool: no events')")
 if err!=nil{t.Fatal(err)}
 raw.Close()
 db,err:=openState(path);if err!=nil{t.Fatal(err)};defer db.Close()
 var count int
 if err=db.QueryRow("SELECT no_events_attempts FROM jobs WHERE bucket='rb_1'").Scan(&count);err!=nil{t.Fatal(err)}
 if count!=1{t.Fatalf("expected one known historic occurrence, got %d",count)}
}

func TestExistingJobsTableGetsNoEventsCounter(t *testing.T){
 path:=filepath.Join(t.TempDir(),"legacy.db")
 legacy,err:=sql.Open("sqlite",path);if err!=nil{t.Fatal(err)}
 _,err=legacy.Exec(`CREATE TABLE jobs(id INTEGER PRIMARY KEY,idx TEXT,bucket TEXT,source TEXT UNIQUE,source_size INTEGER,stage TEXT DEFAULT 'export_pending',csv TEXT DEFAULT '',final TEXT DEFAULT '',csv_bytes INTEGER DEFAULT 0,final_bytes INTEGER DEFAULT 0,attempts INTEGER DEFAULT 0,error TEXT DEFAULT '')`)
 if err!=nil{t.Fatal(err)}
 _,err=legacy.Exec("INSERT INTO jobs(idx,bucket,source,attempts) VALUES('idx','rb_test','old-source',1)")
 if err!=nil{t.Fatal(err)}
 legacy.Close()
 db,err:=openState(path);if err!=nil{t.Fatal(err)}
 defer db.Close()
 var count int
 if err=db.QueryRow("SELECT no_events_attempts FROM jobs WHERE bucket='rb_test'").Scan(&count);err!=nil{t.Fatal(err)}
 if count!=0{t.Fatalf("legacy counter not defaulted: %d",count)}
 // Backfill a known legacy no-events diagnostic when that column is introduced.
 if err=db.Close();err!=nil{t.Fatal(err)}
 reopened,err:=openState(path);if err!=nil{t.Fatal(err)};defer reopened.Close()
 if err=reopened.QueryRow("SELECT no_events_attempts FROM jobs WHERE bucket='rb_test'").Scan(&count);err!=nil{t.Fatal(err)}
}
