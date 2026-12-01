package main

import (
 "compress/gzip"
 "context"
 "io"
 "os"
)

// compressCSV streams a staged CSV to a gzip .part file, flushes and syncs
// it, then publishes the resulting .gz file on the staging filesystem.
func compressCSV(src string)(string,int64,error){
 in,e:=os.Open(src);if e!=nil{return "",0,e};defer in.Close()
 target:=src+".gz"
 tmp:=target+".part"
 out,e:=os.OpenFile(tmp,os.O_CREATE|os.O_TRUNC|os.O_WRONLY,0600);if e!=nil{return "",0,e}
 zw:=gzip.NewWriter(out)
 _,e=io.Copy(zw,in)
 if ce:=zw.Close();e==nil{e=ce}
 if e==nil{e=out.Sync()}
 if ce:=out.Close();e==nil{e=ce}
 if e!=nil{_ =os.Remove(tmp);return "",0,e}
 if e=os.Rename(tmp,target);e!=nil{return "",0,e}
 stat,e:=os.Stat(target);if e!=nil{return "",0,e}
 return target,stat.Size(),nil
}

// copyLocal uses an existing verified partial transfer when possible and
// validates SHA-256 before atomically publishing a final destination.
func copyLocal(ctx context.Context,source,target string)error{
 return copyVerified(ctx,source,target,nil)
}
