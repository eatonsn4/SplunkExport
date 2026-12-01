package main

import (
 "database/sql"
 "fmt"
 "time"
)

// stageMetric and throughputMetric are shared by the web and CLI views.
// All displays consume the same statusSnapshot instead of reimplementing SQL.
type stageMetric struct{ Name string; Buckets,SourceBytes int64 }
type throughputMetric struct{ Bytes,Transfers int64; MiBPerSecond float64; Available bool }

func collectStatus(db *sql.DB,c Config,now time.Time)(dashboardData,error){
 d,active,candidate,err:=dashboardStats(db,c)
 if err!=nil{return d,err}
 err=db.QueryRow("SELECT COALESCE(COUNT(*),0) FROM jobs WHERE error != ''").Scan(&d.ErrorJobs)
 if err!=nil{return d,err}
 rows,err:=db.Query("SELECT stage,COUNT(*),COALESCE(SUM(source_size),0) FROM jobs GROUP BY stage ORDER BY stage")
 if err!=nil{return d,err}
 for rows.Next(){
  var m stageMetric
  if err=rows.Scan(&m.Name,&m.Buckets,&m.SourceBytes);err!=nil{rows.Close();return d,err}
  d.Stages=append(d.Stages,m)
 }
 if err=rows.Err();err!=nil{rows.Close();return d,err}
 rows.Close()
 // Terminal reason codes always appear, including a zero count.
 for _,code:=range []string{stageSkippedReplica,stageSkippedNoEvents,stageFailedReview}{
  present:=false
  for _,m:=range d.Stages{if m.Name==code{present=true;d.FailureCodes=append(d.FailureCodes,m);break}}
  if !present{m:=stageMetric{Name:code};d.FailureCodes=append(d.FailureCodes,m);d.Stages=append(d.Stages,m)}
 }

 cutoff:=now.Add(-time.Hour).UnixNano()
 var bytes,first,last,count int64
 err=db.QueryRow(`SELECT COALESCE(SUM(bytes),0),COALESCE(MIN(started_unix_ns),0),
 COALESCE(MAX(completed_unix_ns),0),COUNT(*)
 FROM transfer_timings
 WHERE completed_unix_ns IS NOT NULL AND completed_unix_ns>=?
 AND completed_unix_ns>started_unix_ns AND bytes>0`,cutoff).Scan(&bytes,&first,&last,&count)
 if err!=nil{return d,fmt.Errorf("read transfer timings: %w",err)}
 if count>0&&last>first{
  d.Throughput=throughputMetric{Bytes:bytes,Transfers:count,
   MiBPerSecond:float64(bytes)/(float64(last-first)/float64(time.Second))/(1<<20),Available:true}
 }
 d.Workers,d.WorkerSummary,d.WorkerOnline,err=collectWorkerMetrics(db,c,now)
 if err!=nil{return d,fmt.Errorf("read worker activity: %w",err)}
 // Disk admission is also calculated once, using exactly the same rules
 // for both views. Unavailable mount/disk probes are explicitly labeled.
 stages:=[]struct{name,label string;workers int;multiplier float64;path string}{
  {"export","CSV staging",c.ExportWorkers,c.Multiplier,c.Stage},
  {"gzip","Gzip staging",c.GzipWorkers,1,c.Stage},
 }
 for _,st:=range stages{
  if st.name=="gzip"&&!c.Gzip{continue}
  panel:=diskPanel{Name:st.label}
  if free,e:=diskFree(st.path);e==nil{
   panel.Free=fmt.Sprintf("%.1f GiB",float64(free)/(1<<30))
   largest:=active[st.name];if candidate[st.name]>largest{largest=candidate[st.name]}
   if candidate[st.name]==0{panel.Required="N/A";panel.Status="No pending job"
   }else{
    need:=requiredSpace(largest,st.workers,st.multiplier,c.minBytes())
    panel.Required=fmt.Sprintf("%.1f GiB",float64(need)/(1<<30))
    if free>=need{panel.Status="Ready"}else{panel.Status="Waiting for space"}
   }
  }else{panel.Free="Unavailable";panel.Required="Unavailable";panel.Status=e.Error()}
  d.Disks=append(d.Disks,panel)
 }
 if c.Protocol=="local"||c.Protocol=="nfs"{
  name:="Local delivery";if c.Protocol=="nfs"{name="NFS delivery"}
  panel:=diskPanel{Name:name}
  if free,e:=deliveryFree(c);e==nil{
   panel.Free=fmt.Sprintf("%.1f GiB",float64(free)/(1<<30))
   largest:=active["transfer"];if candidate["transfer"]>largest{largest=candidate["transfer"]}
   if candidate["transfer"]==0{panel.Required="N/A";panel.Status="No pending job"
   }else{
    need:=requiredSpace(largest,c.TransferWorkers,1,c.minBytes())
    panel.Required=fmt.Sprintf("%.1f GiB",float64(need)/(1<<30))
    if free>=need{panel.Status="Ready"}else{panel.Status="Waiting for space"}
   }
  }else{panel.Free="Unavailable";panel.Required="Unavailable";panel.Status=e.Error()}
  d.Disks=append(d.Disks,panel)
 }else{
  d.Disks=append(d.Disks,diskPanel{Name:"Remote destination",Free:"Unknown or stale",Required:"Calculated at transfer admission",Status:"Remote probe is not performed by dashboard or CLI"})
 }
 return d,nil
}
