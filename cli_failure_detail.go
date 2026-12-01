package main

import (
 "database/sql"
 "fmt"
 "io"
 "os"

 _ "modernc.org/sqlite"
)

// printFailureDetailWithConfig reports terminal failure classifications and
// retrying jobs, without modifying inventory state or requiring live workers.
func printFailureDetailWithConfig(c Config,w io.Writer)error{
 if _,err:=os.Stat(c.DB);err!=nil{return fmt.Errorf("open migration inventory %s: %w",c.DB,err)}
 db,err:=sql.Open("sqlite",c.DB);if err!=nil{return err}
 defer db.Close()
 fmt.Fprintln(w,"SplunkExport failure detail")
 fmt.Fprintf(w,"Inventory: %s\n",c.DB)
 rows,err:=db.Query(`SELECT stage,COUNT(*) FROM jobs
 WHERE stage IN ('skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review')
 GROUP BY stage ORDER BY stage`)
 if err!=nil{return err}
 fmt.Fprintln(w,"Terminal failure codes:")
 total:=int64(0)
 for rows.Next(){
  var code string;var count int64
  if err=rows.Scan(&code,&count);err!=nil{rows.Close();return err}
  total+=count
  fmt.Fprintf(w,"  %-34s %d\n",code,count)
 }
 if err=rows.Err();err!=nil{rows.Close();return err}
 rows.Close()
 if total==0{fmt.Fprintln(w,"  (none)")}
 fmt.Fprintln(w,"\nBucket details (terminal states and jobs with retryable errors):")
 fmt.Fprintln(w,"index | bucket | failure_code/stage | attempts | exporttool_attempts | no_events | source | last error")
 details,err:=db.Query(`SELECT idx,bucket,stage,attempts,exporttool_attempts,no_events_attempts,source,error FROM jobs
 WHERE error!='' OR stage IN ('skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review')
 ORDER BY CASE WHEN stage IN ('skipped_nonsearchable_replica','skipped_no_events_in_bucket','failed_needs_review') THEN 0 ELSE 1 END,
 stage,idx,bucket`)
 if err!=nil{return err}
 defer details.Close()
 found:=false
 for details.Next(){
  var idx,bucket,code,source,lastError string;var attempts,toolAttempts,noEvents int
  if err=details.Scan(&idx,&bucket,&code,&attempts,&toolAttempts,&noEvents,&source,&lastError);err!=nil{return err}
  found=true
  fmt.Fprintf(w,"%s | %s | %s | %d | %d | %d | %s | %s\n",idx,bucket,code,attempts,toolAttempts,noEvents,source,lastError)
 }
 if err=details.Err();err!=nil{return err}
 if !found{fmt.Fprintln(w,"(none)")}
 return nil
}
