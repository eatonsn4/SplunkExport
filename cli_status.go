package main

import (
 "database/sql"
 "fmt"
 "io"
 "os"
 "time"

 _ "modernc.org/sqlite"
)

// printCLIStatus reads persisted state only. It doesn't touch bucket files,
// mount paths, or running worker state.
func printCLIStatus(path string,w io.Writer) error{
 if _,err:=os.Stat(path);err!=nil{return fmt.Errorf("open migration inventory %s: %w",path,err)}
 db,err:=sql.Open("sqlite",path);if err!=nil{return err}
 defer db.Close()
 var total,done,errorsCount int64
 var delivered int64
 err=db.QueryRow(`SELECT COUNT(*),
 COALESCE(SUM(CASE WHEN stage='done' THEN 1 ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN error!='' THEN 1 ELSE 0 END),0),
 COALESCE(SUM(CASE WHEN stage='done'
 THEN CASE WHEN final_bytes>0 THEN final_bytes ELSE csv_bytes END
 ELSE 0 END),0) FROM jobs`).Scan(&total,&done,&errorsCount,&delivered)
 if err!=nil{return fmt.Errorf("read migration summary: %w",err)}
 fmt.Fprintln(w,"SplunkExport migration status")
 fmt.Fprintf(w,"Inventory: %s\n",path)
 fmt.Fprintf(w,"Completed: %d / %d buckets (%.1f%%)\n",done,total,percent(done,total))
 fmt.Fprintf(w,"Delivered CSV data: %.2f GiB (%.3f TiB)\n",float64(delivered)/(1<<30),float64(delivered)/(1<<40))
 fmt.Fprintf(w,"Jobs with errors: %d\n",errorsCount)
 fmt.Fprintln(w,"\nStage breakdown:")
 rows,err:=db.Query("SELECT stage,COUNT(*),COALESCE(SUM(source_size),0) FROM jobs GROUP BY stage ORDER BY stage")
 if err!=nil{return err}
 for rows.Next(){
  var stage string;var count,bytes int64
  if err=rows.Scan(&stage,&count,&bytes);err!=nil{rows.Close();return err}
  fmt.Fprintf(w,"  %-19s %9d buckets   %10.2f GiB source\n",stage,count,float64(bytes)/(1<<30))
 }
 if err=rows.Err();err!=nil{rows.Close();return err}
 rows.Close()
 fmt.Fprintln(w,"\nTransfer throughput (completed transfers only):")
 // The current rolling estimate is summed completed bytes divided by the
 // wall-clock span from the earliest included transfer start to the latest
 // included completion, not the sum of overlapping worker durations.
 cutoff:=time.Now().Add(-time.Hour).UnixNano()
 var bytes,first,last int64
 var count int64
 err=db.QueryRow(`SELECT COALESCE(SUM(bytes),0),COALESCE(MIN(started_unix_ns),0),
 COALESCE(MAX(completed_unix_ns),0),COUNT(*)
 FROM transfer_timings
 WHERE completed_unix_ns IS NOT NULL AND completed_unix_ns>=?
 AND completed_unix_ns>started_unix_ns AND bytes>0`,cutoff).Scan(&bytes,&first,&last,&count)
 if err!=nil{
  // Old databases without timing rows can still show stage breakdown.
  // Surface the reason without inventing throughput.
  fmt.Fprintf(w,"  Last hour: unavailable (%v)\n",err)
 }else if count==0||last<=first{
  fmt.Fprintln(w,"  Last hour: N/A (no completed timed transfers)")
 }else{
  elapsed:=float64(last-first)/float64(time.Second)
  fmt.Fprintf(w,"  Last hour: %.2f MiB/s across %d completed transfers (%.2f GiB)\n",float64(bytes)/elapsed/(1<<20),count,float64(bytes)/(1<<30))
  fmt.Fprintln(w,"  Rate is aggregate completed-file throughput over observed elapsed time; not instantaneous NFS speed.")
 }
 return nil
}

func percent(done,total int64)float64{
 if total==0{return 0}
 return float64(done)*100/float64(total)
}
