package main

import "database/sql"

// dashboardStats uses SQL aggregation rather than materializing the job
// inventory in process memory on every dashboard refresh.
func dashboardStats(db *sql.DB,c Config)(dashboardData,map[string]int64,map[string]int64,error){
 var d dashboardData
 var sourceTotal,sourceDone int64
 err:=db.QueryRow(`SELECT COUNT(*),
 COALESCE(SUM(source_size),0),
 COALESCE(SUM(CASE WHEN (stage NOT IN ('export_pending','export_running','skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review') OR (stage IN ('skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review') AND csv_bytes>0)) THEN source_size ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN (stage NOT IN ('export_pending','export_running','skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review') OR (stage IN ('skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review') AND csv_bytes>0)) THEN 1 ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN stage IN ('transfer_pending','transfer_running','done') THEN 1 ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN stage='done' THEN 1 ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN (stage NOT IN ('export_pending','export_running','skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review') OR (stage IN ('skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review') AND csv_bytes>0)) THEN csv_bytes ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN stage='done' THEN CASE WHEN final_bytes>0 THEN final_bytes ELSE csv_bytes END ELSE 0 END),0)
 FROM jobs`).Scan(&d.Total,&sourceTotal,&sourceDone,&d.ExportDone,&d.CompressDone,&d.TransferDone,&d.CSVBytes,&d.DeliveredBytes)
 if err!=nil{return d,nil,nil,err}
 if !c.Gzip{d.CompressDone=d.Total}
 if sourceTotal>0{d.ExportPct=int(sourceDone*100/sourceTotal)}
 if d.Total>0{d.CompressPct=d.CompressDone*100/d.Total;d.TransferPct=d.TransferDone*100/d.Total}
 active,candidates:=map[string]int64{},map[string]int64{}
 for _,stage:=range []string{"export","gzip","transfer"}{
  pending,running:=stageNames(stage)
  var max,min sql.NullInt64
  if err=db.QueryRow(`SELECT
  (SELECT MAX(source_size) FROM jobs WHERE stage=?),
  (SELECT MIN(source_size) FROM jobs WHERE stage=?)`,running,pending).Scan(&max,&min);err!=nil{return d,nil,nil,err}
  if max.Valid{active[stage]=max.Int64}
  if min.Valid{candidates[stage]=min.Int64}
 }
 return d,active,candidates,nil
}
