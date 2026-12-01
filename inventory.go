package main

import (
 "context"
 "log"
 "time"
 "database/sql"
 "os"
 "path/filepath"
)

// ingestDiscovery inserts newly eligible logical (index, bucket) identities.
// Rediscovery preserves running/completed states, while a still-pending job may
// update its source path when a bucket rolls to cold. The cold path wins.
func ingestDiscovery(db *sql.DB,jobs []Job)(int,error){
 inserted:=0
 for _,j:=range jobs{
  var oldSource,stage string
  queryErr:=db.QueryRow("SELECT source,stage FROM jobs WHERE idx=? AND bucket=? LIMIT 1",j.Index,j.Bucket).Scan(&oldSource,&stage)
  if queryErr!=nil&&queryErr!=sql.ErrNoRows{return inserted,queryErr}
  if queryErr==nil{
   if stage=="export_pending" {
    newCold:=filepath.Base(filepath.Dir(j.Source))=="colddb"
    oldCold:=filepath.Base(filepath.Dir(oldSource))=="colddb"
    _,oldMissing:=os.Stat(oldSource)
    if (newCold&&!oldCold)||(!oldCold&&os.IsNotExist(oldMissing))||(newCold&&oldCold){
     if _,err:=db.Exec("UPDATE jobs SET source=?,source_size=? WHERE idx=? AND bucket=? AND stage='export_pending'",j.Source,j.Size,j.Index,j.Bucket);err!=nil{return inserted,err}
    }
   }
   continue
  }
  result,err:=db.Exec("INSERT INTO jobs(idx,bucket,source,source_size) VALUES(?,?,?,?) ON CONFLICT DO NOTHING",j.Index,j.Bucket,j.Source,j.Size)
  if err!=nil{return inserted,err}
  n,err:=result.RowsAffected();if err!=nil{return inserted,err}
  inserted+=int(n)
 }
 return inserted,nil
}
// periodicDiscovery rescans at the configured interval and inserts new jobs
// without stopping active workers. It terminates with the process context.
func periodicDiscovery(ctx context.Context,c Config){
 db,err:=openState(c.DB);if err!=nil{log.Printf("discovery database error: %v",err);return}
 defer db.Close()
 ticker:=time.NewTicker(time.Duration(c.DiscoverySeconds)*time.Second)
 defer ticker.Stop()
 for{
  select{case <-ctx.Done():return;case <-ticker.C:
   jobs,err:=discoverWithState(ctx,c,db)
   if err!=nil{log.Printf("bucket discovery: %v",err);continue}
   added,err:=ingestDiscovery(db,jobs)
   if err!=nil{log.Printf("bucket inventory update: %v",err);continue}
   if added>0{log.Printf("discovered %d new eligible buckets (inventory %d in current scan)",added,len(jobs))}
  }
 }
}
