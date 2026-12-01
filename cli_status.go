package main

import (
 "database/sql"
 "fmt"
 "io"
 "os"
 "time"

 _ "modernc.org/sqlite"
)

// printCLIStatus is the historical helper used by tests and older callers.
// Both output surfaces now use collectStatus for identical metric definitions.
func printCLIStatus(path string,w io.Writer)error{
 c:=defaults()
 c.DB=path
 return printCLIStatusWithConfig(c,w)
}

func printCLIStatusWithConfig(c Config,w io.Writer)error{
 if _,err:=os.Stat(c.DB);err!=nil{return fmt.Errorf("open migration inventory %s: %w",c.DB,err)}
 db,err:=sql.Open("sqlite",c.DB);if err!=nil{return err}
 defer db.Close()
 d,err:=collectStatus(db,c,time.Now());if err!=nil{return fmt.Errorf("read migration metrics: %w",err)}
 fmt.Fprintln(w,"SplunkExport migration status")
 fmt.Fprintf(w,"Inventory: %s\n",c.DB)
 fmt.Fprintf(w,"Export:       %d / %d files (%d%%) | %d CSV bytes\n",d.ExportDone,d.Total,d.ExportPct,d.CSVBytes)
 if c.Gzip{
  fmt.Fprintf(w,"Compression:  %d / %d files (%d%%)\n",d.CompressDone,d.Total,d.CompressPct)
 }else{
  fmt.Fprintf(w,"Compression:  disabled (dashboard equivalent: %d / %d)\n",d.CompressDone,d.Total)
 }
 fmt.Fprintf(w,"Delivery:     %d / %d files (%d%%) | %d delivered bytes (%.3f TiB)\n",
  d.TransferDone,d.Total,d.TransferPct,d.DeliveredBytes,float64(d.DeliveredBytes)/(1<<40))
 fmt.Fprintf(w,"Completed: %d / %d buckets (%.1f%%)\n",d.TransferDone,d.Total,percent(int64(d.TransferDone),int64(d.Total)))
 fmt.Fprintf(w,"Jobs with errors: %d\n",d.ErrorJobs)
 fmt.Fprintln(w,"\nTerminal failure codes:")
 for _,code:=range d.FailureCodes{fmt.Fprintf(w,"  %-34s %d buckets\n",code.Name,code.Buckets)}
 fmt.Fprintln(w,"  Details: splunkexport failuredetail --config <same-config>")
 fmt.Fprintln(w,"\nWorker activity:")
 if d.WorkerOnline{fmt.Fprintln(w,"  Exporter: online")}else{fmt.Fprintln(w,"  Exporter: offline (no recent heartbeat)")}
 for _,group:=range d.WorkerSummary{
  fmt.Fprintf(w,"  %-10s configured=%d running=%d idle=%d\n",group.Stage,group.Configured,group.Running,group.Idle)
 }
 fmt.Fprintln(w,"  Worker ID        State       Elapsed     Current bucket / idle reason")
 for _,worker:=range d.Workers{
  fmt.Fprintf(w,"  %-16s %-11s %6ds     %s\n",worker.ID,worker.Status,worker.RunningSeconds,worker.Bucket+worker.Reason)
 }
 fmt.Fprintln(w,"\nStage breakdown:")
 for _,m:=range d.Stages{
  fmt.Fprintf(w,"  %-19s %9d buckets   %10.2f GiB source\n",m.Name,m.Buckets,float64(m.SourceBytes)/(1<<30))
 }
 fmt.Fprintln(w,"\nTransfer throughput (last hour; completed transfers only):")
 if !d.Throughput.Available{
  fmt.Fprintln(w,"  Last hour: N/A (no completed timed transfers)")
 }else{
  fmt.Fprintf(w,"  Last hour: %.2f MiB/s across %d completed transfers (%.2f GiB)\n",
   d.Throughput.MiBPerSecond,d.Throughput.Transfers,float64(d.Throughput.Bytes)/(1<<30))
  fmt.Fprintln(w,"  Aggregate completed-file rate over observed elapsed time, not instantaneous NFS speed.")
 }
 fmt.Fprintln(w,"\nDisk admission:")
 for _,disk:=range d.Disks{
  fmt.Fprintf(w,"  %-18s free=%s  required=%s  status=%s\n",disk.Name,disk.Free,disk.Required,disk.Status)
 }
 return nil
}

func percent(done,total int64)float64{
 if total==0{return 0}
 return float64(done)*100/float64(total)
}
