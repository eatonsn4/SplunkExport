package main

import(
 "compress/gzip"
 "os"
 "path/filepath"
 "testing"
)

func TestGzipValidationRejectsTruncation(t *testing.T){
 dir:=t.TempDir()
 name:=filepath.Join(dir,"events.csv.gz")
 f,err:=os.Create(name);if err!=nil{t.Fatal(err)}
 writer:=gzip.NewWriter(f)
 _,err=writer.Write([]byte("one,two\nthree,four\n"));if err!=nil{t.Fatal(err)}
 if err=writer.Close();err!=nil{t.Fatal(err)}
 if err=f.Close();err!=nil{t.Fatal(err)}
 if err=verifyGzip(name);err!=nil{t.Fatalf("valid gzip: %v",err)}
 b,err:=os.ReadFile(name);if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(name,b[:len(b)-4],0600);err!=nil{t.Fatal(err)}
 if err=verifyGzip(name);err==nil{t.Fatal("truncated gzip unexpectedly accepted")}
}
func TestLocalReconciliationUsesContent(t *testing.T){
 dir:=t.TempDir()
 a:=filepath.Join(dir,"a.csv");b:=filepath.Join(dir,"b.csv")
 if err:=os.WriteFile(a,[]byte("ABC"),0600);err!=nil{t.Fatal(err)}
 if err:=os.WriteFile(b,[]byte("XYZ"),0600);err!=nil{t.Fatal(err)}
 same,err:=sameFileSHA256(a,b);if err!=nil{t.Fatal(err)}
 if same{t.Fatal("same-sized but different content accepted")}
 if err:=os.WriteFile(b,[]byte("ABC"),0600);err!=nil{t.Fatal(err)}
 same,err=sameFileSHA256(a,b);if err!=nil||!same{t.Fatalf("identical content rejected: %v",err)}
}
