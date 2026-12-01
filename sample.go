package main

import (
 "context"
 "encoding/hex"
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
 // exporttool creates its output file itself. Do not leave a mode-0600
 // placeholder that a Splunk child process may be unable to overwrite.
 if err=os.Remove(temporary);err!=nil{return err}
 defer os.Remove(temporary)
 var cmd *exec.Cmd
 if c.ExportTool!=""{cmd=exec.CommandContext(ctx,c.ExportTool,j.Source,temporary,"-csv")
 }else{cmd=exec.CommandContext(ctx,c.Splunk,"cmd","exporttool",j.Source,temporary,"-csv")}
 output,err:=cmd.CombinedOutput()
 if err!=nil{return fmt.Errorf("sample exporttool failed for index=%s bucket=%s journal=%s (journal exists but is not proof exporttool can decode it): %w: %s",j.Index,j.Bucket,journal,err,strings.TrimSpace(string(output)))}
 // Unique names keep repeated diagnostic runs independent and prevent
 // accidental overwrites of previously verified samples.
 reservation,err:=os.CreateTemp(sampleDir,j.Bucket+".sample-*.csv")
 if err!=nil{return err}
 dst:=reservation.Name()
 if err=reservation.Close();err!=nil{_ =os.Remove(dst);return err}
 if err=os.Remove(dst);err!=nil{return err}
 if err=copyCSVSample(temporary,dst,100);err!=nil{return err}
 fmt.Printf("Wrote up to 100 events to %s\n",dst)
 if c.SampleLocalOnly{
  fmt.Println("Sample local-only: destination transfer not tested")
  return nil
 }
 // A sample is never entered into the migration jobs table or marked done.
 // Use the real filesystem delivery primitive to validate copy, publication,
 // and content hashes while keeping the production namespace distinct.
 if c.Protocol!="local"&&c.Protocol!="nfs"{
  return fmt.Errorf("end-to-end sample currently supports filesystem delivery (local or nfs); protocol %q is not verified",c.Protocol)
 }
 source:=dst
 if c.Gzip{
  compressed,_,compressErr:=compressCSV(dst)
  if compressErr!=nil{return fmt.Errorf("sample compression: %w",compressErr)}
  source=compressed
 }
 host,err:=os.Hostname();if err!=nil{return err}
 target:=filepath.Join(c.Destination,"_validation",host,j.Index,filepath.Base(source))
 var guard func()error
 if c.Protocol=="nfs"{
  guard=func()error{return requireNFSMount(c.Destination)}
  if err=guard();err!=nil{return err}
 }
 var proof verifiedCopyResult
 if c.VerificationMode=="size"{proof,err=copySizeWithResult(ctx,source,target,guard)
 }else{proof,err=copyVerifiedWithResult(ctx,source,target,guard)}
 if err!=nil{return fmt.Errorf("sample delivery: %w",err)}
 if guard!=nil{if err=guard();err!=nil{return err}}
 st,err:=os.Lstat(target);if err!=nil{return err}
 if !st.Mode().IsRegular()||!os.SameFile(st,proof.FinalInfo)||st.Size()!=proof.Bytes{
  return fmt.Errorf("sample delivered file changed after verification: %s",target)
 }
 if proof.Mode=="sha256"{
  fmt.Printf("Verified sample delivery to %s (%d bytes; SHA-256 %s)\n",target,st.Size(),hex.EncodeToString(proof.SHA256[:]))
 }else{
  fmt.Printf("Size-verified sample delivery to %s (%d bytes; sync and rename successful; no checksum performed)\n",target,st.Size())
 }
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
