package main

import (
 "compress/gzip"
 "crypto/sha256"
 "fmt"
 "io"
 "os"
)

func verifyGzip(filename string)error{
 f,err:=os.Open(filename);if err!=nil{return err};defer f.Close()
 zr,err:=gzip.NewReader(f);if err!=nil{return err}
 _,err=io.Copy(io.Discard,zr)
 closeErr:=zr.Close()
 if err!=nil{return err}
 return closeErr
}

func hashFile(filename string)([32]byte,error){
 var zero [32]byte
 f,err:=os.Open(filename);if err!=nil{return zero,err};defer f.Close()
 h:=sha256.New()
 if _,err=io.Copy(h,f);err!=nil{return zero,err}
 var result [32]byte
 copy(result[:],h.Sum(nil))
 return result,nil
}

func sameFileSHA256(a,b string)(bool,error){
 ai,err:=os.Stat(a);if err!=nil{return false,err}
 bi,err:=os.Stat(b);if err!=nil{return false,err}
 if ai.Size()!=bi.Size(){return false,nil}
 ah,err:=hashFile(a);if err!=nil{return false,fmt.Errorf("source hash: %w",err)}
 bh,err:=hashFile(b);if err!=nil{return false,fmt.Errorf("target hash: %w",err)}
 return ah==bh,nil
}
