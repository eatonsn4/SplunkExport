package main

import (
 "context"
 "log"
 "time"
 "database/sql"
)

// ingestDiscovery never resets a previously tracked bucket's processing state.
// Source path is unique in SQLite; later scans only insert unseen buckets.
func ingestDiscovery(db *sql.DB,jobs []Job)(int,error){
 inserted:=0
 for _,j:=range jobs{
  // The same bucket name can move between warm and cold paths. Preserve
  // progress; only update its path while export has not started.
  _,err:=db.Exec("UPDATE jobs SET source=?,source_size=? WHERE idx=? AND bucket=? AND stage='export_pending'",j.Source,j.Size,j.Index,j.Bucket)
  if err!=nil{return inserted,err}
  result,err:=db.Exec("INSERT INTO jobs(idx,bucket,source,source_size) VALUES(?,?,?,?) ON CONFLICT DO NOTHING",j.Index,j.Bucket,j.Source,j.Size)
  if err!=nil{return inserted,err}
  n,err:=result.RowsAffected();if err!=nil{return inserted,err}
  inserted+=int(n)
 }
 return inserted,nil
}
func periodicDiscovery(ctx context.Context,c Config){
 db,err:=openState(c.DB);if err!=nil{log.Printf("discovery database error: %v",err);return}
 defer db.Close()
 ticker:=time.NewTicker(time.Duration(c.DiscoverySeconds)*time.Second)
 defer ticker.Stop()
 for{
  select{case <-ctx.Done():return;case <-ticker.C:
   jobs,err:=discover(ctx,c)
   if err!=nil{log.Printf("bucket discovery: %v",err);continue}
   added,err:=ingestDiscovery(db,jobs)
   if err!=nil{log.Printf("bucket inventory update: %v",err);continue}
   if added>0{log.Printf("discovered %d new eligible buckets (inventory %d in current scan)",added,len(jobs))}
  }
 }
}
