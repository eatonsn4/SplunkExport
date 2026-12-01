package main

import (
 "context"
 "errors"
 "fmt"
 "io"
 "log"
 "os"
 "path/filepath"
)

// copySizeWithResult validates complete transfer by written bytes, Sync,
// filesystem-reported file length, same-filesystem rename and final identity.
// It deliberately does NOT claim that matching sizes prove matching contents.
// Existing .part files are discarded and recopied because size-only checks
// cannot establish which prefix was previously written.
func copySizeWithResult(ctx context.Context,source,target string,guard func()error)(verifiedCopyResult,error){
 var proof verifiedCopyResult
 if err:=ctx.Err();err!=nil{return proof,err}
 if guard!=nil{if err:=guard();err!=nil{return proof,err}}
 if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{return proof,err}
 lock:=target+".splunkexport-lock"
 if err:=os.Mkdir(lock,0700);err!=nil{
  if errors.Is(err,os.ErrExist){return proof,fmt.Errorf("destination locked by another transfer: %s",target)}
  return proof,fmt.Errorf("create transfer lock: %w",err)
 }
 defer func(){if err:=os.Remove(lock);err!=nil{log.Printf("remove transfer lock %s: %v",lock,err)}}()
 if _,err:=os.Lstat(target);err==nil{return proof,fmt.Errorf("%w: %s",errDestinationExists,target)
 }else if !errors.Is(err,os.ErrNotExist){return proof,err}

 src,err:=os.Open(source);if err!=nil{return proof,err}
 defer src.Close()
 srcInfo,err:=src.Stat();if err!=nil{return proof,err}
 if !srcInfo.Mode().IsRegular(){return proof,fmt.Errorf("source is not regular: %s",source)}

 partial:=target+".part"
 if info,err:=os.Lstat(partial);err==nil{
  if !info.Mode().IsRegular(){return proof,fmt.Errorf("partial is not regular: %s",partial)}
 }else if !errors.Is(err,os.ErrNotExist){return proof,err}
 dst,err:=os.OpenFile(partial,os.O_RDWR|os.O_CREATE,0600)
 if err!=nil{return proof,err}
 defer dst.Close()
 info,err:=dst.Stat();if err!=nil{return proof,err}
 if !info.Mode().IsRegular(){return proof,fmt.Errorf("partial is not regular: %s",partial)}
 if err=verifyOpenPartial(partial,info);err!=nil{return proof,err}
 // Restart an old partial. Its prefix cannot be trusted without a checksum.
 if info.Size()>0{log.Printf("size verification: restarting existing partial %s",partial)}
 if err=dst.Truncate(0);err!=nil{return proof,err}
 if _,err=dst.Seek(0,io.SeekStart);err!=nil{return proof,err}
 copied,err:=io.Copy(dst,&contextReader{ctx:ctx,r:src})
 if err!=nil{return proof,fmt.Errorf("copy CSV to Data Box: %w",err)}
 if err=ctx.Err();err!=nil{return proof,err}
 if copied!=srcInfo.Size(){return proof,fmt.Errorf("incomplete copy: wrote %d of %d bytes",copied,srcInfo.Size())}
 if err=dst.Sync();err!=nil{return proof,fmt.Errorf("sync partial: %w",err)}
 if guard!=nil{if err=guard();err!=nil{return proof,err}}
 if err=verifySourceUnchanged(src,source,srcInfo);err!=nil{return proof,err}
 if err=verifyOpenPartial(partial,info);err!=nil{return proof,err}
 partInfo,err:=dst.Stat();if err!=nil{return proof,err}
 if partInfo.Size()!=srcInfo.Size(){return proof,fmt.Errorf("partial file size mismatch: %d != %d",partInfo.Size(),srcInfo.Size())}
 if err=dst.Close();err!=nil{return proof,fmt.Errorf("close synced partial: %w",err)}
 if err=ctx.Err();err!=nil{return proof,err}
 if _,err=os.Lstat(target);err==nil{return proof,fmt.Errorf("%w: %s",errDestinationExists,target)
 }else if !errors.Is(err,os.ErrNotExist){return proof,err}
 if err=os.Rename(partial,target);err!=nil{return proof,fmt.Errorf("rename completed CSV: %w",err)}
 if guard!=nil{if err=guard();err!=nil{return proof,err}}
 if err=ctx.Err();err!=nil{return proof,err}
 if err=verifySourceUnchanged(src,source,srcInfo);err!=nil{return proof,err}
 finalInfo,err:=os.Lstat(target);if err!=nil{return proof,err}
 if !finalInfo.Mode().IsRegular()||!os.SameFile(partInfo,finalInfo)||finalInfo.Size()!=srcInfo.Size(){
  return proof,fmt.Errorf("final file identity or size mismatch: %s",target)
 }
 proof.Mode="size"
 proof.Bytes=copied
 proof.SourceInfo=srcInfo
 proof.FinalInfo=finalInfo
 return proof,nil
}
