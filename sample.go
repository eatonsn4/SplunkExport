package main

import (
 "context"
 "encoding/csv"
 "errors"
 "fmt"
 "io"
 "log"
 "os"
 "os/exec"
 "path/filepath"
 "strings"
)

// runSample creates an independent CSV sample without claiming or mutating
// migration jobs. Exporttool is assumed to produce CSV at the supplied path.
// Only 100 event records (excluding the CSV header) are written to the sample.
func runSample(ctx context.Context,c Config,jobs []Job)error{
 if len(jobs)==0{return errors.New("sample: no eligible cold/warm buckets")}
 // Prefer the smallest bucket with a recognized raw journal. A directory
 // alone is not evidence of exportable events; do not classify failures as
 // empty buckets or silently remove them from the migration inventory.
 var j Job
 var journal string
 for _,candidate:=range jobs{
  file,probeErr:=bucketJournal(candidate.Source)
  if probeErr!=nil{
   log.Printf("sample: skipping candidate index=%s bucket=%s: %v",candidate.Index,candidate.Bucket,probeErr)
   continue
  }
  if journal==""||candidate.Size<j.Size{j=candidate;journal=file}
 }
 if journal==""{return fmt.Errorf("sample: none of %d discovered buckets has a readable journal.zst, journal.gz, or journal.lz4",len(jobs))}
 log.Printf("sample: selected index=%s bucket=%s journal=%s source_bytes=%d",j.Index,j.Bucket,journal,j.Size)
 fits,free,required,err:=canStart(c.Stage,j.Size,1,c.Multiplier,c.minBytes())
 if err!=nil{return err}
 if !fits{return fmt.Errorf("sample needs staging space: free=%d required=%d",free,required)}
 sampleDir:=filepath.Join(c.Stage,"samples",j.Index)
 if err:=os.MkdirAll(sampleDir,0750);err!=nil{return err}
 staging,err:=os.CreateTemp(c.Stage,"splunkexport-sample-*.csv")
 if err!=nil{return err}
 temporary:=staging.Name()
 if err=staging.Close();err!=nil{os.Remove(temporary);return err}
 defer os.Remove(temporary)
 var cmd *exec.Cmd
 if c.ExportTool!=""{cmd=exec.CommandContext(ctx,c.ExportTool,j.Source,temporary,"-csv")
 }else{cmd=exec.CommandContext(ctx,c.Splunk,"cmd","exporttool",j.Source,temporary,"-csv")}
 output,err:=cmd.CombinedOutput()
 if err!=nil{return fmt.Errorf("sample exporttool failed for index=%s bucket=%s journal=%s (journal exists but is not proof exporttool can decode it): %w: %s",j.Index,j.Bucket,journal,err,strings.TrimSpace(string(output)))}
 dst:=filepath.Join(sampleDir,j.Bucket+".sample.csv")
 if err=copyCSVSample(temporary,dst,100);err!=nil{return err}
 fmt.Printf("Wrote up to 100 events to %s\n",dst)
 return nil
}
func copyCSVSample(source,target string,limit int)error{
 if limit<1||limit>100{return fmt.Errorf("sample limit must be 1..100")}
 in,err:=os.Open(source);if err!=nil{return err};defer in.Close()
 reader:=csv.NewReader(in);reader.FieldsPerRecord=-1
 header,err:=reader.Read()
 if err!=nil{return fmt.Errorf("CSV sample header: %w",err)}
 if err=os.MkdirAll(filepath.Dir(target),0750);err!=nil{return err}
 out,err:=os.OpenFile(target,os.O_WRONLY|os.O_CREATE|os.O_EXCL,0600)
 if err!=nil{return fmt.Errorf("sample output already exists or cannot be created: %w",err)}
 good:=false
 defer func(){out.Close();if !good{os.Remove(target)}}()
 writer:=csv.NewWriter(out)
 if err=writer.Write(header);err!=nil{return err}
 for i:=0;i<limit;i++{
  record,e:=reader.Read()
  if errors.Is(e,io.EOF){break}
  if e!=nil{return fmt.Errorf("sample CSV record: %w",e)}
  if err=writer.Write(record);err!=nil{return err}
 }
 writer.Flush()
 if err=writer.Error();err!=nil{return err}
 if err=out.Sync();err!=nil{return err}
 if err=out.Close();err!=nil{return err}
 good=true
 return nil
}
