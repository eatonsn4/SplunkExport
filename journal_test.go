package main

import(
 "os"
 "path/filepath"
 "strings"
 "testing"
)

func TestBucketJournalRecognizesFormats(t *testing.T){
 for _,extension:=range []string{".gz",".zst",".lz4"}{
  t.Run(extension,func(t *testing.T){
   root:=t.TempDir()
   raw:=filepath.Join(root,"rawdata")
   if err:=os.MkdirAll(raw,0700);err!=nil{t.Fatal(err)}
   file:=filepath.Join(raw,"journal"+extension)
   if err:=os.WriteFile(file,[]byte("compressed payload marker"),0600);err!=nil{t.Fatal(err)}
   got,err:=bucketJournal(root)
   if err!=nil||got!=file{t.Fatalf("journal=%q error=%v",got,err)}
  })
 }
}
func TestBucketJournalDoesNotAcceptAbsentOrEmptyFile(t *testing.T){
 root:=t.TempDir()
 if _,err:=bucketJournal(root);err==nil||!strings.Contains(err.Error(),"journal.zst"){t.Fatalf("missing journal accepted: %v",err)}
 raw:=filepath.Join(root,"rawdata")
 if err:=os.MkdirAll(raw,0700);err!=nil{t.Fatal(err)}
 if err:=os.WriteFile(filepath.Join(raw,"journal.zst"),nil,0600);err!=nil{t.Fatal(err)}
 if _,err:=bucketJournal(root);err==nil||!strings.Contains(err.Error(),"empty"){t.Fatalf("empty journal accepted: %v",err)}
}
