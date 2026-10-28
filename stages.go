package main

import (
 "compress/gzip"
 "context"
 "errors"
 "fmt"
 "io"
 "os"
 "path/filepath"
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

// copyLocal transfers an artifact to the local destination without treating
// it as an SQLite completion until the caller's subsequent state transition.
func copyLocal(ctx context.Context,source,target string)error{
 if e:=os.MkdirAll(filepath.Dir(target),0750);e!=nil{return e}
 if _,e:=os.Stat(target);e==nil{return fmt.Errorf("destination exists: %s",target)}
 in,e:=os.Open(source);if e!=nil{return e};defer in.Close()
 tmp:=target+".part"
 out,e:=os.OpenFile(tmp,os.O_CREATE|os.O_TRUNC|os.O_WRONLY,0600);if e!=nil{return e}
 _,e=io.Copy(out,in)
 if e==nil{e=out.Sync()}
 if ce:=out.Close();e==nil{e=ce}
 if e!=nil{_ =os.Remove(tmp);return e}
 if ctx.Err()!=nil{return ctx.Err()}
 if _,e:=os.Stat(target);e==nil{return errors.New("destination already exists")}
 return os.Rename(tmp,target)
}
