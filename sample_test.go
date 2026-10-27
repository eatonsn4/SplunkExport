package main

import(
 "encoding/csv"
 "os"
 "path/filepath"
 "strconv"
 "testing"
)
func TestCopyCSVSampleCapsEvents(t *testing.T){
 dir:=t.TempDir()
 source:=filepath.Join(dir,"events.csv")
 f,e:=os.Create(source);if e!=nil{t.Fatal(e)}
 w:=csv.NewWriter(f)
 if e=w.Write([]string{"_time","_raw"});e!=nil{t.Fatal(e)}
 for i:=0;i<150;i++{
  if e=w.Write([]string{strconv.Itoa(i),"hello, world"});e!=nil{t.Fatal(e)}
 }
 w.Flush();if e=w.Error();e!=nil{t.Fatal(e)};f.Close()
 target:=filepath.Join(dir,"samples","bucket.sample.csv")
 if e=copyCSVSample(source,target,100);e!=nil{t.Fatal(e)}
 out,e:=os.Open(target);if e!=nil{t.Fatal(e)};defer out.Close()
 records,e:=csv.NewReader(out).ReadAll();if e!=nil{t.Fatal(e)}
 if len(records)!=101{t.Fatalf("expected header plus 100 records got %d",len(records))}
 if e=copyCSVSample(source,target,100);e==nil{t.Fatal("sample overwrote existing output")}
}
